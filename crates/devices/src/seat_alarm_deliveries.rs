//! 席の警報を携帯へ送った記録 (migration 303 の `seat_alarm_deliveries`。Refs ippoan/alc-app#1340)。
//!
//! 送るのは [`crate::notify`]。携帯 1 台に 1 回送るごとに、送る直前に行を作り ([`begin`])、その id を FCM の data
//! (`delivery_id`) に入れて送り、FCM が受け付けたかを書く ([`finish`])。**記録に失敗しても警報は止めない** (ログに残すだけ)。
//!
//! 口 (どちらも `X-Tenant-ID` 必須):
//! - `PUT /devices/seat-alarm-receipt` — 携帯からの「届いた」「止めた」(204。行が端末・テナントと合わなければ 404)
//! - `GET /devices/seat-alarm-deliveries?limit=50` — 記録の一覧 (送った時刻の新しい順)
//!
//! 時刻は worker の時計で決める。携帯は出来事からの経過 (`elapsed_ms`) だけを送り、携帯の時計のずれを持ち込まない。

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
    /// 送る直前に作る行 → id。時刻は unix ms。$1 tenant_id / $2 device_id / $3 seat_id / $4 label / $5 action / $6 at / $7 sent_at
    pub const BEGIN: &str = "INSERT INTO alc_api.seat_alarm_deliveries \
         (tenant_id, device_id, seat_id, label, action, at, sent_at) \
         VALUES ($1, $2, $3, $4, $5, 'epoch'::timestamptz + $6 * INTERVAL '1 millisecond', \
                 'epoch'::timestamptz + $7 * INTERVAL '1 millisecond') \
         RETURNING id";

    /// FCM が受け付けたか。$1 tenant_id / $2 id / $3 sent_ok
    pub const FINISH: &str =
        "UPDATE alc_api.seat_alarm_deliveries SET sent_ok = $3 WHERE tenant_id = $1 AND id = $2";

    /// 届いた (最初の 1 回だけ書く)。$1 tenant_id / $2 id / $3 device_id / $4 時刻 (unix ms) / $5 優先度
    pub const RECEIVED: &str = "UPDATE alc_api.seat_alarm_deliveries \
            SET received_at = COALESCE(received_at, 'epoch'::timestamptz + $4 * INTERVAL '1 millisecond'), \
                priority = COALESCE(priority, $5) \
          WHERE tenant_id = $1 AND id = $2 AND device_id = $3";

    /// 「止める」を押した (最初の 1 回だけ書く)。$1 tenant_id / $2 id / $3 device_id / $4 時刻 (unix ms)
    pub const STOPPED: &str = "UPDATE alc_api.seat_alarm_deliveries \
            SET stopped_at = COALESCE(stopped_at, 'epoch'::timestamptz + $4 * INTERVAL '1 millisecond') \
          WHERE tenant_id = $1 AND id = $2 AND device_id = $3";

    /// 一覧 (送った時刻の新しい順)。$1 tenant_id / $2 件数
    pub const LIST: &str =
        "SELECT s.id, s.device_id, d.device_name, s.seat_id, s.label, s.action, s.at, s.sent_at, \
                s.sent_ok, s.received_at, s.priority, s.stopped_at \
           FROM alc_api.seat_alarm_deliveries s \
           JOIN alc_api.devices d ON d.tenant_id = s.tenant_id AND d.id = s.device_id \
          WHERE s.tenant_id = $1 ORDER BY s.sent_at DESC, s.id LIMIT $2";
}

/// 送る 1 通 (時刻は unix ms)
#[derive(Debug, Clone)]
pub struct NewDelivery {
    pub device_id: Uuid,
    pub seat_id: String,
    pub label: Option<String>,
    pub action: &'static str,
    pub at: i64,
    pub sent_at: i64,
}

/// 一覧の 1 行
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Delivery {
    pub id: Uuid,
    pub device_id: Uuid,
    pub device_name: String,
    pub seat_id: String,
    pub label: Option<String>,
    pub action: String,
    pub at: DateTime<Utc>,
    pub sent_at: DateTime<Utc>,
    pub sent_ok: Option<bool>,
    pub received_at: Option<DateTime<Utc>>,
    pub priority: Option<String>,
    pub stopped_at: Option<DateTime<Utc>>,
}

impl TxOutput for Delivery {}

// --- DB ---

async fn insert(pg: &mut PgClient, tenant_id: Uuid, new: NewDelivery) -> Result<Uuid, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let p: [(&(dyn ToSql + Sync), Type); 7] = [
                (&tenant_id, Type::UUID),
                (&new.device_id, Type::UUID),
                (&new.seat_id, Type::TEXT),
                (&new.label, Type::TEXT),
                (&new.action, Type::TEXT),
                (&new.at, Type::INT8),
                (&new.sent_at, Type::INT8),
            ];
            Ok(tx.query_typed_one(sql::BEGIN, &p).await?.get(0))
        })
    })
    .await
}

async fn set_sent_ok(
    pg: &mut PgClient,
    tenant_id: Uuid,
    id: Uuid,
    sent_ok: bool,
) -> Result<u64, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let p: [(&(dyn ToSql + Sync), Type); 3] = [
                (&tenant_id, Type::UUID),
                (&id, Type::UUID),
                (&sent_ok, Type::BOOL),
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
            let statement = match body.event {
                ReceiptEvent::Received => {
                    p.push((&priority, Type::TEXT));
                    sql::RECEIVED
                }
                ReceiptEvent::Stopped => sql::STOPPED,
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
                    seat_id: r.get(3),
                    label: r.get(4),
                    action: r.get(5),
                    at: r.get(6),
                    sent_at: r.get(7),
                    sent_ok: r.get(8),
                    received_at: r.get(9),
                    priority: r.get(10),
                    stopped_at: r.get(11),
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

/// 送る直前の行を作り、id を返す。作れなければ None (`delivery_id` 無しで送る)
pub(crate) async fn begin(state: &AppState, tenant_id: Uuid, new: NewDelivery) -> Option<Uuid> {
    let mut pg = state.pg.lock().await;
    recorded(state, insert(&mut pg, tenant_id, new).await)
}

/// FCM が受け付けたかを書く
pub(crate) async fn finish(state: &AppState, tenant_id: Uuid, id: Uuid, sent_ok: bool) {
    let mut pg = state.pg.lock().await;
    recorded(state, set_sent_ok(&mut pg, tenant_id, id, sent_ok).await);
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
    Received,
    Stopped,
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
