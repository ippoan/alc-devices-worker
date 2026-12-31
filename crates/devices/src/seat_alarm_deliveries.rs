//! 席の警報と IT点呼の呼び出しを携帯へ送った記録 (migration 303・304 の `seat_alarm_deliveries`。Refs ippoan/alc-app#1340)。
//!
//! 送るのは [`crate::notify`]。携帯 1 台に 1 回送るごとに 1 行で、送る直前に行を作り ([`begin`]。何台でも 1 回の INSERT)、
//! その id を FCM の data (`delivery_id`) に入れて送り、FCM が受け付けたかを書く ([`finish`])。
//! **記録に失敗しても送信は止めない** (ログに残すだけ)。
//!
//! 口 (どちらも `X-Tenant-ID` 必須):
//! - `PUT /devices/seat-alarm-receipt` — 携帯からの「届いた」「止めた」と、呼び出しの結果 (204。行が端末・テナント・種類と
//!   合わなければ 404)
//! - `GET /devices/seat-alarm-deliveries?limit=50` — 記録の一覧 (種類ごとに新しい `limit` 件を、送った時刻の新しい順に)
//!
//! 時刻は worker の時計で決める。携帯は出来事からの経過 (`elapsed_ms`) だけを送り、携帯の時計のずれを持ち込まない。

use std::collections::HashMap;

use alc_core_wasm::TenantId;
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::routing::{get, put};
use axum::{Extension, Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::Error;
use uuid::Uuid;

use crate::AppState;

pub mod sql {
    /// 送る直前に、端末ごとに作る行 → (device_id, id, 乗務員の氏名, 点呼の場所)。時刻は unix ms。氏名と場所は、同じテナントの点呼
    /// $9 のもの (無ければ NULL)。DB の往復を増やさないよう 1 文で引く。
    /// $1 tenant_id / $2 端末の ID の配列 / $3 kind / $4 seat_id / $5 label / $6 action / $7 at / $8 sent_at /
    /// $9 点呼の id (呼び出しでなければ NULL)
    pub const BEGIN: &str = "WITH d AS (INSERT INTO alc_api.seat_alarm_deliveries \
         (tenant_id, device_id, kind, seat_id, label, action, at, sent_at) \
         SELECT $1, d, $3, $4, $5, $6, 'epoch'::timestamptz + $7 * INTERVAL '1 millisecond', \
                'epoch'::timestamptz + $8 * INTERVAL '1 millisecond' \
           FROM unnest($2) d \
         RETURNING device_id, id) \
         SELECT d.device_id, d.id, e.name, s.location FROM d \
           LEFT JOIN alc_api.tenko_sessions s ON s.tenant_id = $1 AND s.id = $9 \
           LEFT JOIN alc_api.employees e ON e.tenant_id = s.tenant_id AND e.id = s.employee_id";

    /// FCM が受け付けたか。$1 tenant_id / $2 送った id の配列 / $3 そのうち受け付けた id の配列
    pub const FINISH: &str = "UPDATE alc_api.seat_alarm_deliveries SET sent_ok = (id = ANY($3)) \
          WHERE tenant_id = $1 AND id = ANY($2)";

    /// 届いた (最初の 1 回だけ書く)。$1 tenant_id / $2 id / $3 device_id / $4 時刻 (unix ms) / $5 優先度
    pub const RECEIVED: &str = "UPDATE alc_api.seat_alarm_deliveries \
            SET received_at = COALESCE(received_at, 'epoch'::timestamptz + $4 * INTERVAL '1 millisecond'), \
                priority = COALESCE(priority, $5) \
          WHERE tenant_id = $1 AND id = $2 AND device_id = $3";

    /// 「止める」を押した (最初の 1 回だけ書く)。$1 tenant_id / $2 id / $3 device_id / $4 時刻 (unix ms)
    pub const STOPPED: &str = "UPDATE alc_api.seat_alarm_deliveries \
            SET stopped_at = COALESCE(stopped_at, 'epoch'::timestamptz + $4 * INTERVAL '1 millisecond') \
          WHERE tenant_id = $1 AND id = $2 AND device_id = $3 AND kind = 'seat_alarm'";

    /// 呼び出しの結果と、終わった時刻 (最初の 1 回だけ書く)。警報の行には書かない。
    /// $1 tenant_id / $2 id / $3 device_id / $4 時刻 (unix ms) / $5 結果
    pub const RESULT: &str = "UPDATE alc_api.seat_alarm_deliveries \
            SET result = COALESCE(result, $5), \
                stopped_at = COALESCE(stopped_at, 'epoch'::timestamptz + $4 * INTERVAL '1 millisecond') \
          WHERE tenant_id = $1 AND id = $2 AND device_id = $3 AND kind = 'call'";

    /// 一覧 (種類ごとに新しい $2 件。並びは送った時刻の新しい順)。$1 tenant_id / $2 種類ごとの件数
    pub const LIST: &str =
        "SELECT s.id, s.device_id, d.device_name, s.kind, s.seat_id, s.label, s.action, s.at, s.sent_at, \
                s.sent_ok, s.received_at, s.priority, s.stopped_at, s.result \
           FROM unnest(ARRAY['seat_alarm', 'call']) k(kind) \
          CROSS JOIN LATERAL (SELECT * FROM alc_api.seat_alarm_deliveries x \
                               WHERE x.tenant_id = $1 AND x.kind = k.kind \
                               ORDER BY x.sent_at DESC, x.id LIMIT $2) s \
           JOIN alc_api.devices d ON d.tenant_id = s.tenant_id AND d.id = s.device_id \
          ORDER BY s.sent_at DESC, s.id";
}

/// 席の警報の行の種類
pub const KIND_SEAT_ALARM: &str = "seat_alarm";
/// IT点呼の呼び出しの行の種類
pub const KIND_CALL: &str = "call";

/// 送る 1 通 (時刻は unix ms)。端末ごとに 1 行になる
#[derive(Debug, Clone)]
pub struct NewDelivery {
    pub kind: &'static str,
    pub seat_id: String,
    pub label: Option<String>,
    pub action: &'static str,
    pub at: i64,
    pub sent_at: i64,
    /// 呼び出しの点呼の id (氏名を引くためだけに使い、記録には書かない)
    pub session_id: Option<Uuid>,
}

/// 作った行。氏名を持つので `Debug` を付けない (ログに出さない)
#[derive(Default)]
pub(crate) struct Begun {
    /// 端末 → 行の id
    pub ids: HashMap<Uuid, Uuid>,
    /// 呼んでいる乗務員 ([`caller_text`])
    pub caller: Option<String>,
}

impl TxOutput for Begun {}

/// 呼んでいる乗務員の文「営業所 氏名」。氏名が無ければ None、営業所が無ければ氏名だけ。
///
/// `location` は「名称 (所在地)」を「、」でつないだ値で、同じ営業所が並ぶことがある (alc-app の `uniqueTenkoLocation`)。
/// 先頭の 1 か所だけを、所在地を落として使う
fn caller_text(name: Option<&str>, location: Option<&str>) -> Option<String> {
    let name = name.map(str::trim).filter(|n| !n.is_empty())?;
    let office = location
        .unwrap_or_default()
        .split('、')
        .map(|o| o.split(" (").next().unwrap_or_default().trim())
        .find(|o| !o.is_empty());
    Some(match office {
        Some(office) => format!("{office} {name}"),
        None => name.to_owned(),
    })
}

/// 一覧の 1 行
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Delivery {
    pub id: Uuid,
    pub device_id: Uuid,
    pub device_name: String,
    pub kind: String,
    pub seat_id: String,
    pub label: Option<String>,
    pub action: String,
    pub at: DateTime<Utc>,
    pub sent_at: DateTime<Utc>,
    pub sent_ok: Option<bool>,
    pub received_at: Option<DateTime<Utc>>,
    pub priority: Option<String>,
    pub stopped_at: Option<DateTime<Utc>>,
    pub result: Option<String>,
}

impl TxOutput for Delivery {}

// --- DB ---

async fn insert(
    pg: &mut PgClient,
    tenant_id: Uuid,
    device_ids: Vec<Uuid>,
    new: NewDelivery,
) -> Result<Begun, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let p: [(&(dyn ToSql + Sync), Type); 9] = [
                (&tenant_id, Type::UUID),
                (&device_ids, Type::UUID_ARRAY),
                (&new.kind, Type::TEXT),
                (&new.seat_id, Type::TEXT),
                (&new.label, Type::TEXT),
                (&new.action, Type::TEXT),
                (&new.at, Type::INT8),
                (&new.sent_at, Type::INT8),
                (&new.session_id, Type::UUID),
            ];
            let rows = tx.query_typed(sql::BEGIN, &p).await?;
            // 氏名と場所はどの行も同じ
            let caller = rows.first().and_then(|r| caller_text(r.get(2), r.get(3)));
            let ids = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
            Ok(Begun { ids, caller })
        })
    })
    .await
}

async fn set_sent_ok(
    pg: &mut PgClient,
    tenant_id: Uuid,
    ids: Vec<Uuid>,
    accepted: Vec<Uuid>,
) -> Result<u64, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let p: [(&(dyn ToSql + Sync), Type); 3] = [
                (&tenant_id, Type::UUID),
                (&ids, Type::UUID_ARRAY),
                (&accepted, Type::UUID_ARRAY),
            ];
            tx.execute_typed(sql::FINISH, &p).await
        })
    })
    .await
}

/// 携帯からの知らせを書く。行が在ったかを返す
async fn apply_receipt(
    pg: &mut PgClient,
    tenant_id: Uuid,
    body: ReceiptBody,
    happened_at: i64,
) -> Result<bool, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            // 知らない優先度は書かない (届いた時刻まで落とさない)
            let priority = body
                .priority
                .filter(|p| matches!(p.as_str(), "high" | "normal"));
            let mut p: Vec<(&(dyn ToSql + Sync), Type)> = vec![
                (&tenant_id, Type::UUID),
                (&body.delivery_id, Type::UUID),
                (&body.device_id, Type::UUID),
                (&happened_at, Type::INT8),
            ];
            let result = body.event.call_result();
            let statement = match body.event {
                ReceiptEvent::Received => {
                    p.push((&priority, Type::TEXT));
                    sql::RECEIVED
                }
                ReceiptEvent::Stopped => sql::STOPPED,
                _ => {
                    p.push((&result, Type::TEXT));
                    sql::RESULT
                }
            };
            Ok(tx.execute_typed(statement, &p).await? > 0)
        })
    })
    .await
}

pub async fn list(pg: &mut PgClient, tenant_id: Uuid, limit: i64) -> Result<Vec<Delivery>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::LIST, &[(&tenant_id, Type::UUID), (&limit, Type::INT8)])
                .await?;
            Ok(rows
                .iter()
                .map(|r| Delivery {
                    id: r.get(0),
                    device_id: r.get(1),
                    device_name: r.get(2),
                    kind: r.get(3),
                    seat_id: r.get(4),
                    label: r.get(5),
                    action: r.get(6),
                    at: r.get(7),
                    sent_at: r.get(8),
                    sent_ok: r.get(9),
                    received_at: r.get(10),
                    priority: r.get(11),
                    stopped_at: r.get(12),
                    result: r.get(13),
                })
                .collect())
        })
    })
    .await
}

// --- 送る側 (notify から呼ぶ) ---

/// 記録の失敗はログに残すだけで、送信は続ける
fn recorded<T>(state: &AppState, result: Result<T, Error>) -> Option<T> {
    result
        .map_err(|e| state.db_fail("seat alarm record", &e))
        .ok()
}

/// 送る直前の行を端末ごとに作り、行の id と呼んでいる乗務員を返す (送る相手が無ければ DB に触らない)。
/// 作れなければ空 (`delivery_id`・`caller` 無しで送る)
pub(crate) async fn begin(
    state: &AppState,
    tenant_id: Uuid,
    device_ids: Vec<Uuid>,
    new: NewDelivery,
) -> Begun {
    if device_ids.is_empty() {
        return Begun::default();
    }
    let mut pg = state.pg.lock().await;
    let rows = insert(&mut pg, tenant_id, device_ids, new).await;
    recorded(state, rows).unwrap_or_default()
}

/// 送った行 (`(行の id, FCM が受け付けたか)`) の結果を書く
pub(crate) async fn finish(state: &AppState, tenant_id: Uuid, sent: Vec<(Uuid, bool)>) {
    if sent.is_empty() {
        return;
    }
    let ids = sent.iter().map(|(id, _)| *id).collect();
    let accepted = sent.iter().filter(|(_, ok)| *ok).map(|(id, _)| *id);
    let mut pg = state.pg.lock().await;
    recorded(
        state,
        set_sent_ok(&mut pg, tenant_id, ids, accepted.collect()).await,
    );
}

// --- 口 ---

pub fn tenant_router() -> Router<AppState> {
    Router::new()
        .route("/devices/seat-alarm-receipt", put(receipt_handler))
        .route("/devices/seat-alarm-deliveries", get(list_handler))
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptEvent {
    /// 届いた (警報・呼び出しの両方)
    Received,
    /// 「止める」を押した (警報だけ)
    Stopped,
    /// 呼び出しの結果: この携帯で出た
    Answered,
    /// 呼び出しの結果: ほかの端末が出た
    AnsweredElsewhere,
    /// 呼び出しの結果: 拒否した
    Rejected,
    /// 呼び出しの結果: 出ないまま鳴り終えた
    Missed,
    /// 呼び出しの結果: 相手が切った
    Gone,
}

impl ReceiptEvent {
    /// 呼び出しの結果として書く値 (結果でなければ None)
    fn call_result(self) -> Option<&'static str> {
        match self {
            Self::Received | Self::Stopped => None,
            Self::Answered => Some("answered"),
            Self::AnsweredElsewhere => Some("answered_elsewhere"),
            Self::Rejected => Some("rejected"),
            Self::Missed => Some("missed"),
            Self::Gone => Some("gone"),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ReceiptBody {
    pub delivery_id: Uuid,
    pub device_id: Uuid,
    pub event: ReceiptEvent,
    /// 出来事から、この要求を送るまでの経過 (ms)
    pub elapsed_ms: i64,
    /// 携帯で見た FCM の優先度 (`high`・`normal`)
    #[serde(default)]
    pub priority: Option<String>,
}

/// 経過の上限 (24 時間 = 停止を FCM が預かる長さ)
const MAX_ELAPSED_MS: i64 = 86_400_000;

async fn receipt_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Json(body): Json<ReceiptBody>,
) -> Result<StatusCode, StatusCode> {
    let happened_at = (state.clock)() - body.elapsed_ms.clamp(0, MAX_ELAPSED_MS);
    let mut pg = state.pg.lock().await;
    let found = apply_receipt(&mut pg, tenant_id, body, happened_at)
        .await
        .map_err(|e| state.db_fail("seat alarm receipt", &e))?;
    if found {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct ListResponse {
    pub deliveries: Vec<Delivery>,
}

const DEFAULT_LIMIT: i64 = 50;
const MAX_LIMIT: i64 = 200;

async fn list_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ListResponse>, StatusCode> {
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let mut pg = state.pg.lock().await;
    list(&mut pg, tenant_id, limit)
        .await
        .map(|deliveries| Json(ListResponse { deliveries }))
        .map_err(|e| state.db_fail("seat alarm deliveries", &e))
}
