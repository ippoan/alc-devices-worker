//! 会社の携帯の台帳と対処の記録 (migration 297)。alc-app の「スマホの画面を共有」(キオスクに会社の携帯を USB で
//! つないで設定・更新する画面) が使う。rust-alc-api には無かった口。
//!
//! | 口 | すること |
//! |---|---|
//! | `GET /company-phones` | 台帳の一覧 (最後につないだ順) |
//! | `POST /company-phones` | 携帯の今の状態を書く。前回と比べて変わったことを記録に足す |
//! | `GET /company-phones/{id}/events` | 1 台の記録 (新しい順、200 件まで) |
//! | `POST /company-phones/{id}/events` | 画面だけが知ること (同期した・USB デバッグを切った・メモ) を足す |
//!
//! - 「版が変わった」「通話転送を設定した」「Wi-Fi につながった」は**サーバーが前回の行と比べて決める** (画面は今の状態だけ送る)。
//!   初めての携帯は比べるものが無いので `connected` だけ
//! - 記録を直す・消す口は無い
//! - 操作した端末は auth-worker が付ける `X-Device-Id` (ログインで書いたときは無し)
//! - 電話番号・メモ・端末の ID をログに出さない

use alc_core_wasm::TenantId;
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use axum::{Extension, Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Error, Row};
use uuid::Uuid;

use crate::AppState;

type Param<'a> = (&'a (dyn ToSql + Sync), Type);

pub mod sql {
    pub const LIST: &str =
        "SELECT id, phone_number, model, os_version, build, manager_version, redirect_set, \
         wifi_connected, first_connected_at, last_connected_at \
         FROM alc_api.company_phones WHERE tenant_id = $1 ORDER BY last_connected_at DESC, id";

    /// 初めての携帯なら行を作る (在れば何もしない)。後の `PREVIOUS` が必ず 1 行を掴めるようにする。
    /// 作ったときだけ 1 行変わる
    pub const INSERT: &str = "INSERT INTO alc_api.company_phones \
         (tenant_id, device_key, phone_number, model, os_version, build, manager_version, redirect_set, wifi_connected) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (tenant_id, device_key) DO NOTHING";

    /// 前回の状態。同じ携帯を 2 つの画面が同時に書いても、変化を 2 重に記録しないよう行を掴む
    pub const PREVIOUS: &str =
        "SELECT id, os_version, build, manager_version, redirect_set, wifi_connected \
         FROM alc_api.company_phones WHERE tenant_id = $1 AND device_key = $2 FOR UPDATE";

    /// 電話番号は、送られてきたときだけ書き換える (携帯から読めなかった回に消さない)
    pub const UPDATE: &str = "UPDATE alc_api.company_phones \
         SET phone_number = COALESCE($3, phone_number), model = $4, os_version = $5, build = $6, manager_version = $7, \
             redirect_set = $8, wifi_connected = $9, last_connected_at = now() \
         WHERE tenant_id = $1 AND device_key = $2 \
         RETURNING id, phone_number, model, os_version, build, manager_version, redirect_set, wifi_connected, \
             first_connected_at, last_connected_at";

    pub const ADD_EVENT: &str = "INSERT INTO alc_api.company_phone_events \
         (tenant_id, phone_id, kind, before_value, after_value, detail, device_id) \
         SELECT $1, p.id, $3, $4, $5, $6, $7 FROM alc_api.company_phones p WHERE p.tenant_id = $1 AND p.id = $2";

    pub const EVENTS: &str = "SELECT id, kind, before_value, after_value, detail, created_at \
         FROM alc_api.company_phone_events WHERE tenant_id = $1 AND phone_id = $2 \
         ORDER BY created_at DESC, id LIMIT 200";
}

#[derive(Debug, Serialize)]
pub struct Phone {
    pub id: Uuid,
    pub phone_number: Option<String>,
    pub model: String,
    pub os_version: String,
    pub build: String,
    pub manager_version: String,
    pub redirect_set: bool,
    pub wifi_connected: bool,
    pub first_connected_at: DateTime<Utc>,
    pub last_connected_at: DateTime<Utc>,
}
impl TxOutput for Phone {}

fn phone(r: &Row) -> Phone {
    Phone {
        id: r.get(0),
        phone_number: r.get(1),
        model: r.get(2),
        os_version: r.get(3),
        build: r.get(4),
        manager_version: r.get(5),
        redirect_set: r.get(6),
        wifi_connected: r.get(7),
        first_connected_at: r.get(8),
        last_connected_at: r.get(9),
    }
}

#[derive(Debug, Serialize)]
pub struct Event {
    pub id: Uuid,
    pub kind: String,
    pub before_value: Option<String>,
    pub after_value: Option<String>,
    pub detail: Option<String>,
    pub created_at: DateTime<Utc>,
}
impl TxOutput for Event {}

/// 携帯の今の状態
#[derive(Debug, Clone, Deserialize)]
pub struct Report {
    /// 携帯の製造番号の SHA-256 (hex)
    pub device_key: String,
    pub phone_number: Option<String>,
    pub model: String,
    pub os_version: String,
    pub build: String,
    pub manager_version: String,
    pub redirect_set: bool,
    pub wifi_connected: bool,
    /// つないだ直後の 1 回だけ true (`connected` を記録する)。つないだまま読み直したときは false
    #[serde(default)]
    pub connected: bool,
}

fn len_ok(s: &str, min: usize, max: usize) -> bool {
    (min..=max).contains(&s.chars().count())
}

impl Report {
    /// 表の CHECK と同じ条件 (外れたら 400)
    pub fn valid(&self) -> bool {
        self.device_key.len() == 64
            && self
                .device_key
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            && self.phone_number.as_ref().is_none_or(|n| {
                (10..=15).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit())
            })
            && len_ok(&self.model, 1, 64)
            && len_ok(&self.os_version, 0, 32)
            && len_ok(&self.build, 0, 128)
            && len_ok(&self.manager_version, 0, 64)
    }

    fn os(&self) -> String {
        os_label(&self.os_version, &self.build)
    }
}

fn os_label(version: &str, build: &str) -> String {
    // before_value・after_value の上限 160 文字に収まる ("Android " 8 + 32 + " / " 3 + 128 は超えうるので切る)
    format!("Android {version} / {build}")
        .chars()
        .take(160)
        .collect()
}

/// 前回の状態
#[derive(Debug, Clone)]
pub struct Previous {
    pub os_version: String,
    pub build: String,
    pub manager_version: String,
    pub redirect_set: bool,
    pub wifi_connected: bool,
}

/// 記録に足すこと: 種類・前・後
pub type Change = (&'static str, Option<String>, Option<String>);

/// 前回と比べて変わったこと
pub fn changes(before: &Previous, now: &Report) -> Vec<Change> {
    let mut out = Vec::new();
    let old_os = os_label(&before.os_version, &before.build);
    if old_os != now.os() {
        out.push(("os_updated", Some(old_os), Some(now.os())));
    }
    if before.manager_version != now.manager_version {
        out.push((
            "manager_updated",
            Some(before.manager_version.clone()),
            Some(now.manager_version.clone()),
        ));
    }
    if !before.redirect_set && now.redirect_set {
        out.push(("redirect_set", None, None));
    }
    if !before.wifi_connected && now.wifi_connected {
        out.push(("wifi_connected", None, None));
    }
    out
}

/// 台帳に書き、変わったことを記録する (1 つの transaction)
pub async fn report(
    pg: &mut PgClient,
    tenant_id: Uuid,
    device_id: Option<String>,
    body: Report,
) -> Result<Phone, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let state: [Param; 9] = [
                (&tenant_id, Type::UUID),
                (&body.device_key, Type::TEXT),
                (&body.phone_number, Type::TEXT),
                (&body.model, Type::TEXT),
                (&body.os_version, Type::TEXT),
                (&body.build, Type::TEXT),
                (&body.manager_version, Type::TEXT),
                (&body.redirect_set, Type::BOOL),
                (&body.wifi_connected, Type::BOOL),
            ];
            tx.execute_typed(sql::INSERT, &state).await?;
            let r = tx.query_typed_one(sql::PREVIOUS, &state[..2]).await?;
            let id: Uuid = r.get(0);
            // 今作った行は今の状態と同じなので、変化は出ない
            let before = Previous {
                os_version: r.get(1),
                build: r.get(2),
                manager_version: r.get(3),
                redirect_set: r.get(4),
                wifi_connected: r.get(5),
            };
            let row = tx.query_typed_one(sql::UPDATE, &state).await?;
            let connected = body.connected.then_some(("connected", None, None));
            for (kind, old, new) in connected.into_iter().chain(changes(&before, &body)) {
                tx.execute_typed(
                    sql::ADD_EVENT,
                    &[
                        (&tenant_id, Type::UUID),
                        (&id, Type::UUID),
                        (&kind, Type::TEXT),
                        (&old, Type::TEXT),
                        (&new, Type::TEXT),
                        (&None::<String>, Type::TEXT),
                        (&device_id, Type::TEXT),
                    ],
                )
                .await?;
            }
            Ok(phone(&row))
        })
    })
    .await
}

pub async fn list(pg: &mut PgClient, tenant_id: Uuid) -> Result<Vec<Phone>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::LIST, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(rows.iter().map(phone).collect())
        })
    })
    .await
}

pub async fn events(pg: &mut PgClient, tenant_id: Uuid, id: Uuid) -> Result<Vec<Event>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::EVENTS, &[(&tenant_id, Type::UUID), (&id, Type::UUID)])
                .await?;
            Ok(rows
                .iter()
                .map(|r| Event {
                    id: r.get(0),
                    kind: r.get(1),
                    before_value: r.get(2),
                    after_value: r.get(3),
                    detail: r.get(4),
                    created_at: r.get(5),
                })
                .collect())
        })
    })
    .await
}

/// 画面から足せる記録。ほかの種類は `report` が前回と比べて決める
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NewKind {
    Synced,
    DebuggingOff,
    Memo,
}

impl NewKind {
    fn as_str(self) -> &'static str {
        match self {
            NewKind::Synced => "synced",
            NewKind::DebuggingOff => "debugging_off",
            NewKind::Memo => "memo",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewEvent {
    pub kind: NewKind,
    pub detail: Option<String>,
}

impl NewEvent {
    /// 前後の空白を落とし、空は無しにする。メモは本文が要る
    pub fn detail(&self) -> Result<Option<String>, StatusCode> {
        let detail = self
            .detail
            .as_deref()
            .map(str::trim)
            .filter(|d| !d.is_empty());
        match detail {
            Some(d) if !len_ok(d, 1, 500) => Err(StatusCode::BAD_REQUEST),
            None if self.kind == NewKind::Memo => Err(StatusCode::BAD_REQUEST),
            d => Ok(d.map(str::to_owned)),
        }
    }
}

/// 記録を足す。携帯が無ければ (別のテナントを含む) false
pub async fn add_event(
    pg: &mut PgClient,
    tenant_id: Uuid,
    id: Uuid,
    device_id: Option<String>,
    kind: NewKind,
    detail: Option<String>,
) -> Result<bool, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let none: Option<String> = None;
            let added = tx
                .execute_typed(
                    sql::ADD_EVENT,
                    &[
                        (&tenant_id, Type::UUID),
                        (&id, Type::UUID),
                        (&kind.as_str(), Type::TEXT),
                        (&none, Type::TEXT),
                        (&none, Type::TEXT),
                        (&detail, Type::TEXT),
                        (&device_id, Type::TEXT),
                    ],
                )
                .await?;
            Ok(added > 0)
        })
    })
    .await
}

/// 操作した端末の ID (表の CHECK に合わない値は無しにする)
fn device_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get("X-Device-Id")
        .and_then(|v| v.to_str().ok())
        .filter(|v| {
            (1..=64).contains(&v.len())
                && v.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-'))
        })
        .map(str::to_owned)
}

pub fn tenant_router() -> Router<AppState> {
    Router::new()
        .route("/company-phones", get(list_handler).post(report_handler))
        .route(
            "/company-phones/{id}/events",
            get(events_handler).post(add_event_handler),
        )
}

async fn list_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<Vec<Phone>>, StatusCode> {
    let mut pg = state.pg.lock().await;
    list(&mut pg, tenant_id)
        .await
        .map(Json)
        .map_err(|e| state.db_fail("company phones list", &e))
}

async fn report_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    headers: HeaderMap,
    Json(body): Json<Report>,
) -> Result<Json<Phone>, StatusCode> {
    if !body.valid() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut pg = state.pg.lock().await;
    report(&mut pg, tenant_id, device_id(&headers), body)
        .await
        .map(Json)
        .map_err(|e| state.db_fail("company phones report", &e))
}

async fn events_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(id): Path<Uuid>,
) -> Result<Json<Vec<Event>>, StatusCode> {
    let mut pg = state.pg.lock().await;
    events(&mut pg, tenant_id, id)
        .await
        .map(Json)
        .map_err(|e| state.db_fail("company phones events", &e))
}

async fn add_event_handler(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(body): Json<NewEvent>,
) -> Result<StatusCode, StatusCode> {
    let detail = body.detail()?;
    let mut pg = state.pg.lock().await;
    match add_event(
        &mut pg,
        tenant_id,
        id,
        device_id(&headers),
        body.kind,
        detail,
    )
    .await
    {
        Ok(true) => Ok(StatusCode::NO_CONTENT),
        Ok(false) => Err(StatusCode::NOT_FOUND),
        Err(e) => Err(state.db_fail("company phones event", &e)),
    }
}
