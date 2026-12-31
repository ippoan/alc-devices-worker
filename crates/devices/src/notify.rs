//! FCM で端末に送る口 (W6b-c、Refs ippoan/rust-alc-api#680。rust の `alc-devices` の devices.rs の FCM の 7 口の写し)。
//! path・method・JSON の形・status は rust と同じ。送信は [`crate::fcm`] (鍵が無い = `AppState::fcm` が None のときの status も rust と同じ)。
//!
//! 端末・内部の口 (rust では公開。テナントのヘッダーを要らない):
//! - `POST /devices/fcm-notify-call` — 着信の通知 (着信を受ける設定の端末へ。`X-Internal-Secret` を照合)。body の `rooms` が在れば、
//!   端末ごとに同じテナントの部屋だけを送る。無ければ `room_ids` を全テナントの端末へ (呼び手が `rooms` に替わるまでの間だけ)。
//!   `new_room_id` (いま端末が入った部屋) が在れば、その部屋と同じテナントの端末への送信だけを記録し ([`CallRecord`])、呼んでいる乗務員
//!   (`caller` = 「営業所 氏名」) を添える
//! - `POST /devices/fcm-dismiss-test` — 試験の通知を閉じる (端末のテナントのほかの端末へ。認証なし = rust と同じ)
//! - `POST /devices/test-fcm-all-exclude` — 試験の送信 (全テナントの着信を受ける端末へ。`X-Internal-Secret` を照合)
//! - `POST /devices/trigger-update-dev` — dev 端末の OTA (全テナントの dev 端末へ。`X-Internal-Secret` を照合)
//!
//! - `POST /devices/seat-alarm-notify` — 席の警報の開始・停止 (body のテナントの携帯へ。`X-Internal-Secret` を照合。
//!   呼び手は cf-alc-recorder だけ。Refs ippoan/alc-app#1340)
//!
//! 管理画面の口 (`X-Tenant-ID` 必須):
//! - `POST /devices/{id}/test-fcm` — 1 台へ試験の送信。`POST /devices/test-fcm-all` — テナントの全端末へ
//! - `POST /devices/trigger-update` — テナントの端末の OTA
//! - `POST /devices/{id}/seat-alarm-test` — 1 台だけ席の警報を試しに鳴らす。`POST /devices/seat-alarm-stop` — テナントの携帯の警報を全部止める
//!
//! `X-Internal-Secret` は照合の値 (worker は Secrets Store の `INTERNAL_SHARED_SECRET`、本番だけ) と定数時間で比べる。
//! **設定が無ければ 503** (fail-closed)。rust-alc-api の頃は照合の値 `FCM_INTERNAL_SECRET` が本番に無く、着信の FCM は届いていなかった。
//! 呼び手は cf-alc-signaling (Service Binding。同じ INTERNAL_SHARED_SECRET を載せる。Refs ippoan/rust-alc-api#680)。
//! 全テナントを横断する読み取りは SECURITY DEFINER の関数 (migration 158) だけを nil のテナントの transaction で流す。
//! 送り終えてから応答する (fire-and-forget にしない)。
//!
//! rust との違い:
//! - 失敗の応答 (`error`) とログに FCM の応答の本文を載せない ([`crate::fcm`])。ログは固定の語と件数だけ (端末の ID を出さない)
//! - 一覧の文に並びを足した (端末の ID の順。rust は並びを決めていなかった)

use std::collections::{BTreeMap, HashMap, HashSet};

use alc_core_wasm::TenantId;
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Extension, Json, Router};
use chrono::{DateTime, Datelike, FixedOffset, Timelike};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use crate::fcm::{Data, FcmError, FcmSend};
use crate::seat_alarm_deliveries::{self, NewDelivery, KIND_CALL, KIND_SEAT_ALARM};
use crate::AppState;

pub mod sql {
    /// 全テナントの、有効で FCM token の在る端末 (着信の通知の対象)。SECURITY DEFINER の関数
    pub const LIST_FCM_DEVICES: &str =
        "SELECT id, fcm_token, call_enabled, call_schedule FROM alc_api.list_fcm_devices() ORDER BY id";

    /// `LIST_FCM_DEVICES` の 1 つのテナントの分。$1 tenant_id
    pub const TENANT_CALL_DEVICES: &str =
        "SELECT id, fcm_token, call_enabled, call_schedule FROM alc_api.devices \
          WHERE tenant_id = $1 AND status = 'active' AND fcm_token IS NOT NULL ORDER BY id";

    /// 全テナントの、着信を受ける端末 (試験の送信の対象)。SECURITY DEFINER の関数
    pub const LIST_ALL_CALLABLE: &str =
        "SELECT id, device_name, fcm_token FROM alc_api.list_all_callable_devices() ORDER BY id";

    /// dev 端末の在るテナント。SECURITY DEFINER の関数
    pub const LIST_DEV_TENANTS: &str =
        "SELECT t FROM alc_api.list_dev_device_tenant_ids() t ORDER BY t";

    /// テナントのほかの端末の FCM token。$1 tenant_id / $2 除く端末
    pub const TENANT_TOKENS_EXCEPT: &str = "SELECT fcm_token FROM alc_api.devices \
          WHERE tenant_id = $1 AND id <> $2 AND status = 'active' AND fcm_token IS NOT NULL ORDER BY id";

    /// 1 台の FCM token (行が無ければ 0 行、token が無ければ NULL)。$1 tenant_id / $2 id
    pub const DEVICE_FCM_TOKEN: &str =
        "SELECT fcm_token FROM alc_api.devices WHERE tenant_id = $1 AND id = $2";

    /// テナントの、有効で FCM token の在る端末。$1 tenant_id
    pub const TENANT_FCM_DEVICES: &str = "SELECT id, device_name, fcm_token FROM alc_api.devices \
          WHERE tenant_id = $1 AND status = 'active' AND fcm_token IS NOT NULL ORDER BY id";

    /// 席の警報を鳴らす端末 (`TENANT_FCM_DEVICES` のうち、印の在るもの)。$1 tenant_id
    pub const SEAT_ALARM_DEVICES: &str =
        "SELECT id, device_name, fcm_token FROM alc_api.devices \
          WHERE tenant_id = $1 AND status = 'active' AND fcm_token IS NOT NULL AND seat_alarm_enabled ORDER BY id";

    /// OTA の対象 (dev だけかどうか)。$1 tenant_id / $2 dev だけ
    pub const OTA_DEVICES: &str =
        "SELECT id, device_name, fcm_token, app_version_code FROM alc_api.devices \
          WHERE tenant_id = $1 AND status = 'active' AND fcm_token IS NOT NULL \
            AND (NOT $2 OR is_dev_device = true) ORDER BY id";
}

// --- 行 ---

/// 着信の通知の対象 (rust の `FcmDeviceRow`)
#[derive(Debug, Clone, PartialEq)]
pub struct FcmDevice {
    pub id: Uuid,
    pub fcm_token: String,
    pub call_enabled: bool,
    pub call_schedule: Option<Value>,
}

impl TxOutput for FcmDevice {}

/// 送る端末 (rust の `FcmTestDeviceRow`・`OtaDeviceRow`。OTA でないときの版は None)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetDevice {
    pub id: Uuid,
    pub device_name: String,
    pub fcm_token: String,
    pub app_version_code: Option<i32>,
}

impl TxOutput for TargetDevice {}

// --- DB ---

fn fcm_device(r: &tokio_postgres::Row) -> FcmDevice {
    FcmDevice {
        id: r.get(0),
        fcm_token: r.get(1),
        call_enabled: r.get(2),
        call_schedule: r.get(3),
    }
}

pub async fn list_fcm_devices(pg: &mut PgClient) -> Result<Vec<FcmDevice>, Error> {
    pg.tenant_tx(Uuid::nil(), |tx| {
        Box::pin(async move {
            let rows = tx.query_typed(sql::LIST_FCM_DEVICES, &[]).await?;
            Ok(rows.iter().map(fcm_device).collect())
        })
    })
    .await
}

/// 1 つのテナントの、着信の通知の対象
pub async fn tenant_call_devices(
    pg: &mut PgClient,
    tenant_id: Uuid,
) -> Result<Vec<FcmDevice>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(sql::TENANT_CALL_DEVICES, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(rows.iter().map(fcm_device).collect())
        })
    })
    .await
}

fn target(r: &tokio_postgres::Row, with_version: bool) -> TargetDevice {
    TargetDevice {
        id: r.get(0),
        device_name: r.get(1),
        fcm_token: r.get(2),
        app_version_code: if with_version { r.get(3) } else { None },
    }
}

pub async fn list_all_callable(pg: &mut PgClient) -> Result<Vec<TargetDevice>, Error> {
    pg.tenant_tx(Uuid::nil(), |tx| {
        Box::pin(async move {
            let rows = tx.query_typed(sql::LIST_ALL_CALLABLE, &[]).await?;
            Ok(rows.iter().map(|r| target(r, false)).collect())
        })
    })
    .await
}

pub async fn list_dev_tenants(pg: &mut PgClient) -> Result<Vec<Uuid>, Error> {
    pg.tenant_tx(Uuid::nil(), |tx| {
        Box::pin(async move {
            let rows = tx.query_typed(sql::LIST_DEV_TENANTS, &[]).await?;
            Ok(rows.iter().map(|r| r.get(0)).collect())
        })
    })
    .await
}

/// 端末が有効ならそのテナントの、ほかの端末の FCM token。端末が無い・有効でなければ None
pub async fn dismiss_targets(
    pg: &mut PgClient,
    device_id: Uuid,
) -> Result<Option<Vec<String>>, Error> {
    let state = pg
        .tenant_tx(Uuid::nil(), move |tx| {
            Box::pin(async move { crate::devices::re_pair_state(tx, device_id).await })
        })
        .await?;
    let Some((tenant_id, _, _)) = state.filter(|(_, status, _)| status == "active") else {
        return Ok(None);
    };
    let tokens = pg
        .tenant_tx(tenant_id, move |tx| {
            Box::pin(async move {
                let rows = tx
                    .query_typed(
                        sql::TENANT_TOKENS_EXCEPT,
                        &[(&tenant_id, Type::UUID), (&device_id, Type::UUID)],
                    )
                    .await?;
                Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
            })
        })
        .await?;
    Ok(Some(tokens))
}

/// 1 台の FCM token。行が無ければ None、token が無ければ Some(None)
pub async fn device_fcm_token(
    pg: &mut PgClient,
    tenant_id: Uuid,
    id: Uuid,
) -> Result<Option<Option<String>>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            Ok(tx
                .query_typed_opt(
                    sql::DEVICE_FCM_TOKEN,
                    &[(&tenant_id, Type::UUID), (&id, Type::UUID)],
                )
                .await?
                .map(|r| r.get(0)))
        })
    })
    .await
}

/// `(tenant_id)` だけを取る文 (`TENANT_FCM_DEVICES`・`SEAT_ALARM_DEVICES`) で、送る端末を引く
pub async fn tenant_fcm_devices(
    pg: &mut PgClient,
    tenant_id: Uuid,
    statement: &'static str,
) -> Result<Vec<TargetDevice>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(statement, &[(&tenant_id, Type::UUID)])
                .await?;
            Ok(rows.iter().map(|r| target(r, false)).collect())
        })
    })
    .await
}

pub async fn ota_devices(
    pg: &mut PgClient,
    tenant_id: Uuid,
    dev_only: bool,
) -> Result<Vec<TargetDevice>, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let rows = tx
                .query_typed(
                    sql::OTA_DEVICES,
                    &[(&tenant_id, Type::UUID), (&dev_only, Type::BOOL)],
                )
                .await?;
            Ok(rows.iter().map(|r| target(r, true)).collect())
        })
    })
    .await
}

// --- 判定 ---

/// 着信の時間帯の判定 (rust の `should_notify_device`。JST で曜日 0 = 日〜6 = 土・時分を見る)
pub fn should_notify(call_enabled: bool, schedule: Option<&Value>, now_ms: i64) -> bool {
    if !call_enabled {
        return false;
    }
    let Some(schedule) = schedule else {
        return true;
    };
    if !schedule
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(true)
    {
        return false;
    }
    let jst = FixedOffset::east_opt(9 * 3600).unwrap_or_else(|| unreachable!());
    let now = DateTime::from_timestamp_millis(now_ms)
        .unwrap_or_default()
        .with_timezone(&jst);
    let day = i64::from(now.weekday().num_days_from_sunday());
    let days: Vec<i64> = schedule
        .get("days")
        .and_then(Value::as_array)
        .map(|d| d.iter().filter_map(Value::as_i64).collect())
        .unwrap_or_default();
    if !days.is_empty() && !days.contains(&day) {
        return false;
    }
    let num =
        |key: &str, default: i64| schedule.get(key).and_then(Value::as_i64).unwrap_or(default);
    let current = i64::from(now.hour() * 60 + now.minute());
    let start = num("startHour", 0) * 60 + num("startMin", 0);
    let end = num("endHour", 24) * 60 + num("endMin", 0);
    if start <= end {
        current >= start && current < end
    } else {
        current >= start || current < end
    }
}

/// `X-Internal-Secret` を照合の値 (`INTERNAL_SHARED_SECRET`) と比べる。設定が無ければ 503 (fail-closed)、違えば 401
pub fn check_internal_secret(
    expected: Option<&str>,
    headers: &HeaderMap,
) -> Result<(), StatusCode> {
    let expected = expected.ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let provided = headers
        .get("X-Internal-Secret")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if crate::devices::constant_time_eq(provided, expected) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

/// `type` と (あれば) `timestamp` の data
fn data(kind: &str, timestamp: Option<i64>) -> Data {
    let mut d = Data::new();
    d.insert("type".to_owned(), kind.to_owned());
    if let Some(ts) = timestamp {
        d.insert("timestamp".to_owned(), ts.to_string());
    }
    d
}

impl AppState {
    fn fcm_or_503(&self) -> Result<&dyn FcmSend, StatusCode> {
        self.fcm.as_deref().ok_or(StatusCode::SERVICE_UNAVAILABLE)
    }
}

/// 着信の設定を保存したとき、端末に設定を取り直させる (rust の `settings_changed`)。
/// FCM が無い・token が無い・送れないときは何もしない (応答は 204 のまま = rust と同じ)
pub async fn notify_settings_changed(state: &AppState, tenant_id: Uuid, id: Uuid) {
    let Some(fcm) = state.fcm.as_deref() else {
        return;
    };
    let token = {
        let mut pg = state.pg.lock().await;
        device_fcm_token(&mut pg, tenant_id, id).await
    };
    let Ok(Some(Some(token))) = token else {
        return;
    };
    let d = data("settings_changed", Some((state.clock)()));
    if fcm.send(&token, d).await.is_err() {
        (state.log)("devices: settings_changed fcm failed");
    }
}

// --- 本文と応答 ---

#[derive(Debug, Deserialize)]
pub struct CallRoom {
    pub room_id: String,
    pub tenant_id: Uuid,
}

#[derive(Debug, Deserialize)]
pub struct FcmNotifyCallBody {
    /// 全テナントの端末へ送る部屋 (`rooms` を渡さない呼び手だけ)
    #[serde(default)]
    pub room_ids: Vec<String>,
    /// 部屋とそのテナント。在れば `room_ids` は見ない
    #[serde(default)]
    pub rooms: Option<Vec<CallRoom>>,
    /// いま端末が入った部屋 (`rooms` の中の 1 つ)。在れば、その部屋の呼び出しとして記録する
    #[serde(default)]
    pub new_room_id: Option<String>,
    #[serde(default)]
    pub exclude_device_ids: Vec<String>,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct FcmNotifyCallResponse {
    pub sent: usize,
    pub skipped: usize,
    pub errors: usize,
}

#[derive(Debug, Deserialize)]
pub struct FcmDismissTestBody {
    pub device_id: Uuid,
}

#[derive(Debug, Deserialize)]
pub struct TestFcmAllExcludeBody {
    #[serde(default)]
    pub exclude_device_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct TestFcmResponse {
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl From<Result<(), FcmError>> for TestFcmResponse {
    fn from(r: Result<(), FcmError>) -> Self {
        Self {
            success: r.is_ok(),
            error: r.err().map(|e| e.to_string()),
        }
    }
}

#[derive(Debug, Serialize, Clone)]
pub struct DeviceResult {
    pub device_id: Uuid,
    pub device_name: String,
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TestFcmAllResponse {
    pub sent: usize,
    pub skipped: usize,
    pub errors: usize,
    pub results: Vec<DeviceResult>,
}

#[derive(Debug, Deserialize, Default)]
pub struct TriggerUpdateBody {
    #[serde(default)]
    pub device_ids: Option<Vec<Uuid>>,
    #[serde(default)]
    pub version_code: Option<i32>,
    #[serde(default)]
    pub version_name: Option<String>,
    /// true: dev 端末だけ
    #[serde(default)]
    pub dev_only: Option<bool>,
    /// 指定時はアプリがこの URL から APK を取る
    #[serde(default)]
    pub download_url: Option<String>,
}

#[derive(Debug, Serialize, Default)]
pub struct TriggerUpdateResponse {
    pub sent: usize,
    pub skipped: usize,
    pub already_updated: usize,
    pub errors: usize,
    pub results: Vec<DeviceResult>,
}

/// 席の警報の開始・停止 (cf-alc-recorder が送る)
#[derive(Debug, Deserialize)]
pub struct SeatAlarmNotifyBody {
    pub tenant_id: Uuid,
    pub seat_id: String,
    /// 画面に出す名前 (開始のときだけ使う)
    #[serde(default)]
    pub label: Option<String>,
    /// true = 開始 / false = 停止
    pub active: bool,
    /// 呼び手の時刻 (unix ms)。端末は席ごとにこの順で並べるので、そのまま渡す
    pub at: i64,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct SeatAlarmResponse {
    pub sent: usize,
    pub errors: usize,
}

// --- 口 ---

pub fn tenant_router() -> Router<AppState> {
    Router::new()
        .route("/devices/{id}/test-fcm", post(test_fcm))
        .route("/devices/test-fcm-all", post(test_fcm_all))
        .route("/devices/trigger-update", post(trigger_update))
        .route("/devices/{id}/seat-alarm-test", post(seat_alarm_test))
        .route("/devices/seat-alarm-stop", post(seat_alarm_stop))
}

pub fn public_router() -> Router<AppState> {
    Router::new()
        .route("/devices/fcm-notify-call", post(fcm_notify_call))
        .route("/devices/fcm-dismiss-test", post(fcm_dismiss_test))
        .route("/devices/test-fcm-all-exclude", post(test_fcm_all_exclude))
        .route("/devices/trigger-update-dev", post(trigger_update_dev))
        .route("/devices/seat-alarm-notify", post(seat_alarm_notify))
}

/// 着信の通知の対象
struct CallTarget {
    device: FcmDevice,
    /// 端末のテナント (`rooms` を渡さない呼び手では分からないので None)
    tenant_id: Option<Uuid>,
    /// その端末に送る部屋 (`room_ids` の JSON)
    room_ids: String,
}

/// 着信の通知の対象の端末。`rooms` が在れば、送るのは端末のテナントの部屋だけで、部屋の無いテナントの端末は入らない
async fn call_targets(
    pg: &mut PgClient,
    room_ids: Vec<String>,
    rooms: Option<Vec<CallRoom>>,
) -> Result<Vec<CallTarget>, Error> {
    let Some(rooms) = rooms else {
        if room_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids = Value::from(room_ids).to_string();
        let devices = list_fcm_devices(pg).await?.into_iter();
        return Ok(devices
            .map(|device| CallTarget {
                device,
                tenant_id: None,
                room_ids: ids.clone(),
            })
            .collect());
    };
    let mut by_tenant: BTreeMap<Uuid, Vec<String>> = BTreeMap::new();
    for room in rooms {
        by_tenant
            .entry(room.tenant_id)
            .or_default()
            .push(room.room_id);
    }
    let mut targets = Vec::new();
    for (tenant_id, ids) in by_tenant {
        let ids = Value::from(ids).to_string();
        let devices = tenant_call_devices(pg, tenant_id).await?.into_iter();
        targets.extend(devices.map(|device| CallTarget {
            device,
            tenant_id: Some(tenant_id),
            room_ids: ids.clone(),
        }));
    }
    Ok(targets)
}

const CALL_LABEL: &str = "IT点呼の呼び出し";
const CALL_TEST_LABEL: &str = "呼び出しの試し";

/// 呼び出しの記録。送る前に端末の分の行をまとめて作り、送り終えてから結果をまとめて書く (鳴り始めを遅らせない)。
/// 記録に失敗した端末には `delivery_id` を付けないだけで、送信は続ける
struct CallRecord {
    tenant_id: Uuid,
    /// 端末 → 行の id
    ids: HashMap<Uuid, Uuid>,
    /// 呼んでいる乗務員 (「営業所 氏名」)。引けなければ None
    caller: Option<String>,
    sent: Vec<(Uuid, bool)>,
}

impl CallRecord {
    async fn begin(
        state: &AppState,
        tenant_id: Uuid,
        device_ids: Vec<Uuid>,
        seat_id: &str,
        label: &str,
        session_id: Option<Uuid>,
    ) -> Self {
        let now = (state.clock)();
        let new = NewDelivery {
            kind: KIND_CALL,
            seat_id: seat_id.to_owned(),
            label: Some(label.to_owned()),
            action: "start",
            at: now,
            sent_at: now,
            session_id,
        };
        let begun = seat_alarm_deliveries::begin(state, tenant_id, device_ids, new).await;
        Self {
            tenant_id,
            ids: begun.ids,
            caller: begun.caller,
            sent: Vec::new(),
        }
    }

    /// 「試す」の記録
    async fn begin_test(state: &AppState, tenant_id: Uuid, device_ids: Vec<Uuid>) -> Self {
        Self::begin(state, tenant_id, device_ids, "test", CALL_TEST_LABEL, None).await
    }

    /// その端末の行が在れば `delivery_id` を付ける。付けたかを返す
    fn tag(&self, device_id: Uuid, d: &mut Data) -> bool {
        let Some(id) = self.ids.get(&device_id) else {
            return false;
        };
        d.insert("delivery_id".to_owned(), id.to_string());
        true
    }

    fn sent(&mut self, device_id: Uuid, ok: bool) {
        if let Some(id) = self.ids.get(&device_id) {
            self.sent.push((*id, ok));
        }
    }

    async fn finish(self, state: &AppState) {
        seat_alarm_deliveries::finish(state, self.tenant_id, self.sent).await;
    }
}

/// 部屋の点呼の id。IT点呼の部屋は `it-<点呼の id>`、遠隔点呼の部屋は点呼の id そのまま。どちらでもなければ None
fn room_session_id(room_id: &str) -> Option<Uuid> {
    let id = room_id.strip_prefix("it-").unwrap_or(room_id);
    id.parse().ok()
}

async fn fcm_notify_call(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<FcmNotifyCallBody>,
) -> Result<Json<FcmNotifyCallResponse>, StatusCode> {
    check_internal_secret(state.internal_secret.as_deref(), &headers)?;
    let fcm = state.fcm_or_503()?;
    let mut resp = FcmNotifyCallResponse {
        sent: 0,
        skipped: 0,
        errors: 0,
    };
    // 記録するのは、`rooms` の中に在る部屋だけ (テナントもそこから取る。呼び手が別に言うテナントは無い)
    let new_room = body.new_room_id.and_then(|id| {
        let mut rooms = body.rooms.iter().flatten();
        let tenant_id = rooms.find(|r| r.room_id == id)?.tenant_id;
        Some((id, tenant_id))
    });
    let targets = {
        let mut pg = state.pg.lock().await;
        call_targets(&mut pg, body.room_ids, body.rooms)
            .await
            .map_err(|e| state.db_fail("fcm notify call", &e))?
    };
    let exclude: HashSet<&str> = body.exclude_device_ids.iter().map(String::as_str).collect();
    let now = (state.clock)();
    let (targets, skipped): (Vec<_>, Vec<_>) = targets.into_iter().partition(|t| {
        !exclude.contains(t.device.id.to_string().as_str())
            && should_notify(t.device.call_enabled, t.device.call_schedule.as_ref(), now)
    });
    resp.skipped = skipped.len();
    let mut record = match &new_room {
        Some((room_id, tenant_id)) => {
            let same_tenant = targets.iter().filter(|t| t.tenant_id == Some(*tenant_id));
            let ids = same_tenant.map(|t| t.device.id).collect();
            Some((
                room_id,
                CallRecord::begin(
                    &state,
                    *tenant_id,
                    ids,
                    room_id,
                    CALL_LABEL,
                    room_session_id(room_id),
                )
                .await,
            ))
        }
        None => None,
    };
    for target in &targets {
        let device = &target.device;
        let mut d = data("incoming_call", Some((state.clock)()));
        d.insert("room_ids".to_owned(), target.room_ids.clone());
        if let Some((room_id, record)) = &record {
            if record.tag(device.id, &mut d) {
                d.insert("delivery_room_id".to_owned(), (*room_id).clone());
                if let Some(caller) = &record.caller {
                    d.insert("caller".to_owned(), caller.clone());
                }
            }
        }
        let ok = fcm.send(&device.fcm_token, d).await.is_ok();
        if ok {
            resp.sent += 1;
        } else {
            resp.errors += 1;
        }
        if let Some((_, record)) = &mut record {
            record.sent(device.id, ok);
        }
    }
    if let Some((_, record)) = record {
        record.finish(&state).await;
    }
    (state.log)(&format!(
        "devices: fcm notify call sent={} skipped={} errors={}",
        resp.sent, resp.skipped, resp.errors
    ));
    Ok(Json(resp))
}

async fn fcm_dismiss_test(
    State(state): State<AppState>,
    Json(body): Json<FcmDismissTestBody>,
) -> Result<Json<Value>, StatusCode> {
    let fcm = state.fcm_or_503()?;
    let tokens = {
        let mut pg = state.pg.lock().await;
        dismiss_targets(&mut pg, body.device_id)
            .await
            .map_err(|e| state.db_fail("fcm dismiss test", &e))?
            .ok_or(StatusCode::NOT_FOUND)?
    };
    let mut sent = 0usize;
    for token in &tokens {
        if fcm.send(token, data("test_dismiss", None)).await.is_ok() {
            sent += 1;
        }
    }
    Ok(Json(json!({ "sent": sent })))
}

async fn test_fcm_all_exclude(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TestFcmAllExcludeBody>,
) -> Result<Json<Value>, StatusCode> {
    check_internal_secret(state.internal_secret.as_deref(), &headers)?;
    let fcm = state.fcm_or_503()?;
    let rows = {
        let mut pg = state.pg.lock().await;
        list_all_callable(&mut pg)
            .await
            .map_err(|e| state.db_fail("test fcm all exclude", &e))?
    };
    let exclude: HashSet<&str> = body.exclude_device_ids.iter().map(String::as_str).collect();
    let (mut sent, mut errors) = (0usize, 0usize);
    let mut results = Vec::new();
    for device in rows
        .iter()
        .filter(|d| !exclude.contains(d.id.to_string().as_str()))
    {
        let d = data("test", Some((state.clock)()));
        match fcm.send(&device.fcm_token, d).await {
            Ok(()) => {
                sent += 1;
                results.push(json!({
                    "device_id": device.id.to_string(),
                    "device_name": device.device_name,
                    "success": true,
                }));
            }
            Err(e) => {
                errors += 1;
                results.push(json!({
                    "device_id": device.id.to_string(),
                    "device_name": device.device_name,
                    "success": false,
                    "error": e.to_string(),
                }));
            }
        }
    }
    Ok(Json(
        json!({ "sent": sent, "errors": errors, "results": results }),
    ))
}

/// 1 台への試験の送信の相手 (`test-fcm`・`seat-alarm-test` で共有)。FCM が無ければ 503、行が無ければ 404、token が無ければ 400
async fn test_target<'a>(
    state: &'a AppState,
    tenant_id: Uuid,
    id: Uuid,
    stage: &str,
) -> Result<(&'a dyn FcmSend, String), StatusCode> {
    let fcm = state.fcm_or_503()?;
    let mut pg = state.pg.lock().await;
    let token = device_fcm_token(&mut pg, tenant_id, id)
        .await
        .map_err(|e| state.db_fail(stage, &e))?
        .ok_or(StatusCode::NOT_FOUND)?
        .ok_or(StatusCode::BAD_REQUEST)?;
    Ok((fcm, token))
}

async fn test_fcm(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(id): Path<Uuid>,
) -> Result<Json<TestFcmResponse>, StatusCode> {
    let (fcm, token) = test_target(&state, tenant_id, id, "test fcm").await?;
    let mut record = CallRecord::begin_test(&state, tenant_id, vec![id]).await;
    let mut d = data("test", Some((state.clock)()));
    record.tag(id, &mut d);
    let result = fcm.send(&token, d).await;
    record.sent(id, result.is_ok());
    record.finish(&state).await;
    Ok(Json(result.into()))
}

/// 端末ごとに送って結果を返す (`test-fcm-all`・OTA で共有)
async fn send_each(
    fcm: &dyn FcmSend,
    device: &TargetDevice,
    d: Data,
    sent: &mut usize,
    errors: &mut usize,
) -> DeviceResult {
    let result = fcm.send(&device.fcm_token, d).await;
    if result.is_ok() {
        *sent += 1;
    } else {
        *errors += 1;
    }
    DeviceResult {
        device_id: device.id,
        device_name: device.device_name.clone(),
        success: result.is_ok(),
        error: result.err().map(|e| e.to_string()),
    }
}

async fn test_fcm_all(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<TestFcmAllResponse>, StatusCode> {
    let fcm = state.fcm_or_503()?;
    let rows = {
        let mut pg = state.pg.lock().await;
        tenant_fcm_devices(&mut pg, tenant_id, sql::TENANT_FCM_DEVICES)
            .await
            .map_err(|e| state.db_fail("test fcm all", &e))?
    };
    let (mut sent, mut errors) = (0usize, 0usize);
    let mut results = Vec::new();
    let ids = rows.iter().map(|d| d.id).collect();
    let mut record = CallRecord::begin_test(&state, tenant_id, ids).await;
    for device in &rows {
        let mut d = data("test", Some((state.clock)()));
        record.tag(device.id, &mut d);
        let result = send_each(fcm, device, d, &mut sent, &mut errors).await;
        record.sent(device.id, result.success);
        results.push(result);
    }
    record.finish(&state).await;
    Ok(Json(TestFcmAllResponse {
        sent,
        skipped: 0,
        errors,
        results,
    }))
}

/// OTA の共通の処理 (rust の `send_update_fcm`)
async fn send_update(
    state: &AppState,
    tenant_id: Uuid,
    body: &TriggerUpdateBody,
    dev_only: bool,
) -> Result<TriggerUpdateResponse, StatusCode> {
    let fcm = state.fcm_or_503()?;
    let rows = {
        let mut pg = state.pg.lock().await;
        ota_devices(&mut pg, tenant_id, dev_only)
            .await
            .map_err(|e| state.db_fail("trigger update", &e))?
    };
    let filter: Option<HashSet<Uuid>> = body
        .device_ids
        .as_ref()
        .map(|ids| ids.iter().copied().collect());
    let mut resp = TriggerUpdateResponse::default();
    for device in &rows {
        if filter.as_ref().is_some_and(|f| !f.contains(&device.id)) {
            resp.skipped += 1;
            continue;
        }
        if let (Some(target), Some(current)) = (body.version_code, device.app_version_code) {
            if current >= target {
                resp.already_updated += 1;
                resp.results.push(DeviceResult {
                    device_id: device.id,
                    device_name: device.device_name.clone(),
                    success: true,
                    error: Some("already up-to-date".to_owned()),
                });
                continue;
            }
        }
        let mut d = data("app_update", Some((state.clock)()));
        if let Some(vc) = body.version_code {
            d.insert("version_code".to_owned(), vc.to_string());
        }
        if let Some(vn) = &body.version_name {
            d.insert("version_name".to_owned(), vn.clone());
        }
        if let Some(url) = &body.download_url {
            d.insert("download_url".to_owned(), url.clone());
        }
        let r = send_each(fcm, device, d, &mut resp.sent, &mut resp.errors).await;
        resp.results.push(r);
    }
    Ok(resp)
}

async fn trigger_update(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Json(body): Json<TriggerUpdateBody>,
) -> Result<Json<TriggerUpdateResponse>, StatusCode> {
    let dev_only = body.dev_only.unwrap_or(false);
    send_update(&state, tenant_id, &body, dev_only)
        .await
        .map(Json)
}

async fn trigger_update_dev(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TriggerUpdateBody>,
) -> Result<Json<TriggerUpdateResponse>, StatusCode> {
    check_internal_secret(state.internal_secret.as_deref(), &headers)?;
    let tenants = {
        let mut pg = state.pg.lock().await;
        list_dev_tenants(&mut pg)
            .await
            .map_err(|e| state.db_fail("trigger update dev", &e))?
    };
    // テナントごとの失敗 (FCM が無い・DB) は飛ばして合算する (rust と同じ)
    let mut total = TriggerUpdateResponse::default();
    for tenant_id in tenants {
        if let Ok(resp) = send_update(&state, tenant_id, &body, true).await {
            total.sent += resp.sent;
            total.skipped += resp.skipped;
            total.already_updated += resp.already_updated;
            total.errors += resp.errors;
            total.results.extend(resp.results);
        }
    }
    Ok(Json(total))
}

// --- 席の警報 (Refs ippoan/alc-app#1340) ---

/// 端末が圏外のとき、開始を預かる秒数 (古い警報を後から鳴らさない)
const SEAT_ALARM_START_TTL_SECS: u32 = 3600;
/// 停止を預かる秒数 (開始より長く。鳴っている端末に必ず届くように)
const SEAT_ALARM_STOP_TTL_SECS: u32 = 86_400;
/// 名前が無いときに画面に出す名前
const SEAT_ALARM_DEFAULT_LABEL: &str = "点呼の席";
const SEAT_ALARM_TEST_LABEL: &str = "警報の試し";

/// 席の警報の 1 通 (FCM の data の欄は AlcoholChecker との約束)
struct SeatAlarm {
    action: &'static str,
    seat_id: String,
    /// 画面に出す名前 (開始だけ)
    label: Option<String>,
    at: i64,
    ttl_secs: u32,
}

impl SeatAlarm {
    fn start(seat_id: &str, label: &str, at: i64) -> Self {
        Self {
            action: "start",
            seat_id: seat_id.to_owned(),
            label: Some(label.to_owned()),
            at,
            ttl_secs: SEAT_ALARM_START_TTL_SECS,
        }
    }

    fn stop(seat_id: &str, at: i64) -> Self {
        Self {
            action: "stop",
            seat_id: seat_id.to_owned(),
            label: None,
            at,
            ttl_secs: SEAT_ALARM_STOP_TTL_SECS,
        }
    }

    fn data(&self, delivery_id: Option<Uuid>) -> Data {
        let mut d = data("seat_alarm", None);
        d.insert("action".to_owned(), self.action.to_owned());
        d.insert("seat_id".to_owned(), self.seat_id.clone());
        d.insert("at".to_owned(), self.at.to_string());
        if let Some(label) = &self.label {
            d.insert("label".to_owned(), label.clone());
        }
        if let Some(id) = delivery_id {
            d.insert("delivery_id".to_owned(), id.to_string());
        }
        d
    }

    /// 1 台へ送り、記録を残す。失敗したら、その場で 1 回だけ送り直す (同じ 1 通なので行は 1 つ)。
    /// 記録できなくても送る
    async fn send(
        &self,
        state: &AppState,
        fcm: &dyn FcmSend,
        tenant_id: Uuid,
        device_id: Uuid,
        token: &str,
    ) -> Result<(), FcmError> {
        let new = NewDelivery {
            kind: KIND_SEAT_ALARM,
            seat_id: self.seat_id.clone(),
            label: self.label.clone(),
            action: self.action,
            at: self.at,
            sent_at: (state.clock)(),
            session_id: None,
        };
        let begun = seat_alarm_deliveries::begin(state, tenant_id, vec![device_id], new).await;
        let delivery_id = begun.ids.get(&device_id).copied();
        let d = self.data(delivery_id);
        let ttl = Some(self.ttl_secs);
        let mut result = fcm.send_with_ttl(token, d.clone(), ttl).await;
        if result.is_err() {
            result = fcm.send_with_ttl(token, d, ttl).await;
        }
        if let Some(id) = delivery_id {
            seat_alarm_deliveries::finish(state, tenant_id, vec![(id, result.is_ok())]).await;
        }
        result
    }
}

/// テナントの携帯 (`statement` で引く) の全部へ送る (内部の口と「全部止める」で共有)
async fn send_seat_alarm(
    state: &AppState,
    tenant_id: Uuid,
    statement: &'static str,
    stage: &str,
    alarm: SeatAlarm,
) -> Result<Json<SeatAlarmResponse>, StatusCode> {
    let fcm = state.fcm_or_503()?;
    let devices = {
        let mut pg = state.pg.lock().await;
        tenant_fcm_devices(&mut pg, tenant_id, statement)
            .await
            .map_err(|e| state.db_fail(stage, &e))?
    };
    let mut resp = SeatAlarmResponse { sent: 0, errors: 0 };
    for device in &devices {
        let sent = alarm.send(state, fcm, tenant_id, device.id, &device.fcm_token);
        match sent.await {
            Ok(()) => resp.sent += 1,
            Err(_) => resp.errors += 1,
        }
    }
    (state.log)(&format!(
        "devices: {stage} sent={} errors={}",
        resp.sent, resp.errors
    ));
    Ok(Json(resp))
}

/// 開始は印の在る携帯だけ。停止は有効で token の在る携帯すべて (鳴っている間に印を外した携帯も止める)
async fn seat_alarm_notify(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SeatAlarmNotifyBody>,
) -> Result<Json<SeatAlarmResponse>, StatusCode> {
    check_internal_secret(state.internal_secret.as_deref(), &headers)?;
    let (statement, stage, alarm) = if body.active {
        let label = body.label.as_deref().unwrap_or(SEAT_ALARM_DEFAULT_LABEL);
        (
            sql::SEAT_ALARM_DEVICES,
            "seat alarm start",
            SeatAlarm::start(&body.seat_id, label, body.at),
        )
    } else {
        (
            sql::TENANT_FCM_DEVICES,
            "seat alarm stop",
            SeatAlarm::stop(&body.seat_id, body.at),
        )
    };
    send_seat_alarm(&state, body.tenant_id, statement, stage, alarm).await
}

/// 1 台だけ試しに鳴らす (印は見ない。本番の席には触らない)
async fn seat_alarm_test(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
    Path(id): Path<Uuid>,
) -> Result<Json<TestFcmResponse>, StatusCode> {
    let (fcm, token) = test_target(&state, tenant_id, id, "seat alarm test").await?;
    let alarm = SeatAlarm::start("test", SEAT_ALARM_TEST_LABEL, (state.clock)());
    let sent = alarm.send(&state, fcm, tenant_id, id, &token).await;
    Ok(Json(sent.into()))
}

/// 鳴っている警報を全部止める (席を問わない)
async fn seat_alarm_stop(
    State(state): State<AppState>,
    Extension(TenantId(tenant_id)): Extension<TenantId>,
) -> Result<Json<SeatAlarmResponse>, StatusCode> {
    let alarm = SeatAlarm::stop("*", (state.clock)());
    send_seat_alarm(
        &state,
        tenant_id,
        sql::TENANT_FCM_DEVICES,
        "seat alarm stop all",
        alarm,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-10-28 (水) 10:30 JST = 01:30 UTC
    const WED_1030_JST: i64 = 1_793_151_000_000;

    #[test]
    fn schedule_matches_rust() {
        assert!(!should_notify(false, None, WED_1030_JST));
        assert!(should_notify(true, None, WED_1030_JST));
        let s = |v: Value| should_notify(true, Some(&v), WED_1030_JST);
        assert!(!s(json!({ "enabled": false })));
        assert!(s(json!({ "enabled": true })));
        // 水 = 3
        assert!(s(json!({ "days": [1, 2, 3] })));
        assert!(!s(json!({ "days": [0, 6] })));
        assert!(s(json!({ "days": [] })));
        assert!(s(json!({ "startHour": 9, "endHour": 17 })));
        assert!(!s(json!({ "startHour": 11, "endHour": 17 })));
        assert!(!s(json!({ "startHour": 9, "endHour": 10, "endMin": 30 })));
        assert!(s(json!({ "startHour": 10, "startMin": 30, "endHour": 11 })));
        // 日をまたぐ範囲
        assert!(s(json!({ "startHour": 22, "endHour": 11 })));
        assert!(!s(json!({ "startHour": 22, "endHour": 6 })));
    }

    #[test]
    fn internal_secret_is_fail_closed() {
        let mut h = HeaderMap::new();
        assert_eq!(
            check_internal_secret(None, &h),
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        assert_eq!(
            check_internal_secret(Some("s3"), &h),
            Err(StatusCode::UNAUTHORIZED)
        );
        h.insert("X-Internal-Secret", "s3".parse().unwrap());
        assert_eq!(check_internal_secret(Some("s3"), &h), Ok(()));
        assert_eq!(
            check_internal_secret(Some("other"), &h),
            Err(StatusCode::UNAUTHORIZED)
        );
    }
}
