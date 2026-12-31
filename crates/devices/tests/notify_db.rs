//! FCM で端末に送る口 (W6b-c) と着信の設定の通知を実 DB で通す (rust-alc-api の devices の FCM の 7 口の要点)。
//! 送信は偽物を差す。接続は本番の worker と同じ実行用ロール `alc_api_rt` (RLS が効く)。
//!
//! 全テナントを横断する口 (`fcm-notify-call`・`test-fcm-all-exclude`・`trigger-update-dev`) は、同じ DB に並行して
//! 端末を作るほかのテストの行も拾う。件数は比べず、このテストが作った端末 (token は乱数) に何が送られたかで確かめる。

mod support;

use std::sync::{Arc, Mutex as StdMutex};

use devices::fcm::{Data, FcmError, FcmSend, SharedFcm};
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use support::{admin, broken_client, build_full, call_with, rt_client, tenant, App, NOW_MS};
use uuid::Uuid;

const SECRET: &str = "test-internal-secret";

/// 偽の送信。送った (token, data, ttl) を覚える。token が `bad-` で始まれば毎回、`flaky-` で始まれば最初の 1 回だけ失敗する
#[derive(Default)]
struct FakeFcm {
    sent: StdMutex<Vec<(String, Data, Option<u32>)>>,
}

impl FcmSend for FakeFcm {
    fn send_with_ttl<'a>(
        &'a self,
        token: &'a str,
        data: Data,
        ttl_secs: Option<u32>,
    ) -> BoxFuture<'a, Result<(), FcmError>> {
        let first = self.to(token).is_empty();
        self.sent
            .lock()
            .unwrap()
            .push((token.to_owned(), data, ttl_secs));
        let result = if token.starts_with("bad-") || (first && token.starts_with("flaky-")) {
            Err(FcmError::Send("FCM API returned 404".to_owned()))
        } else {
            Ok(())
        };
        Box::pin(async move { result })
    }
}

impl FakeFcm {
    /// `token` に送った data
    fn to(&self, token: &str) -> Vec<Data> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, _, _)| t == token)
            .map(|(_, d, _)| d.clone())
            .collect()
    }

    /// `token` に送った席の警報の data (乱数の delivery_id は、在ることを確かめて外す)
    fn alarms(&self, token: &str) -> Vec<Data> {
        let mut sent = self.to(token);
        for d in &mut sent {
            let id = d.remove("delivery_id").unwrap();
            assert!(id.parse::<Uuid>().is_ok());
        }
        sent
    }

    /// `token` への送信の ttl
    fn ttls(&self, token: &str) -> Vec<Option<u32>> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, _, _)| t == token)
            .map(|(_, _, ttl)| *ttl)
            .collect()
    }
}

async fn app_with(fcm: Option<Arc<FakeFcm>>, secret: Option<&str>) -> App {
    build_full(rt_client().await, None, fcm.map(|f| f as SharedFcm), secret)
}

/// 端末の行の作り方
struct Dev<'a> {
    name: &'a str,
    status: &'a str,
    token: Option<String>,
    call_enabled: bool,
    schedule: Option<Value>,
    is_dev: bool,
    version: Option<i32>,
    seat_alarm: bool,
}

impl Default for Dev<'_> {
    fn default() -> Self {
        Self {
            name: "端末",
            status: "active",
            token: None,
            call_enabled: true,
            schedule: None,
            is_dev: false,
            version: None,
            seat_alarm: false,
        }
    }
}

/// 乱数の token
fn tok(prefix: &str) -> String {
    format!("{prefix}{}", Uuid::new_v4())
}

async fn device(tenant: Uuid, d: Dev<'_>) -> Uuid {
    admin()
        .await
        .query_one(
            "INSERT INTO alc_api.devices (tenant_id, device_name, status, fcm_token, call_enabled, call_schedule, \
             is_dev_device, app_version_code, seat_alarm_enabled) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id",
            &[
                &tenant, &d.name, &d.status, &d.token, &d.call_enabled, &d.schedule, &d.is_dev, &d.version,
                &d.seat_alarm,
            ],
        )
        .await
        .unwrap()
        .get(0)
}

async fn post(
    app: &App,
    uri: &str,
    tenant: Option<Uuid>,
    secret: Option<&str>,
    body: Value,
) -> support::Got {
    let headers: Vec<(&str, &str)> = secret
        .map(|s| vec![("X-Internal-Secret", s)])
        .unwrap_or_default();
    call_with(app, "POST", uri, tenant, &headers, Some(body)).await
}

fn ts() -> String {
    NOW_MS.to_string()
}

/// 内部の 4 口: 設定が無ければ 503・違えば 401。FCM が無ければ 503 (OTA の dev だけは 0 件の 200 = rust と同じ)
#[tokio::test]
async fn internal_secret_and_missing_fcm() {
    let t = tenant().await;
    device(
        t,
        Dev {
            token: Some(tok("dev-")),
            is_dev: true,
            ..Dev::default()
        },
    )
    .await;
    let uris = [
        "/api/devices/fcm-notify-call",
        "/api/devices/test-fcm-all-exclude",
        "/api/devices/trigger-update-dev",
        "/api/devices/seat-alarm-notify",
    ];
    // どの口の本文としても読めるもの
    let body = json!({ "room_ids": ["r1"], "tenant_id": t, "seat_id": "alarm-0", "active": true, "at": 1 });
    let fcm = Arc::new(FakeFcm::default());
    let no_secret = app_with(Some(fcm.clone()), None).await;
    let with_secret = app_with(Some(fcm.clone()), Some(SECRET)).await;
    for uri in uris {
        assert_eq!(
            post(&no_secret, uri, None, Some(SECRET), body.clone())
                .await
                .status,
            503,
            "{uri}"
        );
        assert_eq!(
            post(&with_secret, uri, None, None, body.clone())
                .await
                .status,
            401,
            "{uri}"
        );
        assert_eq!(
            post(&with_secret, uri, None, Some("other"), body.clone())
                .await
                .status,
            401,
            "{uri}"
        );
    }
    assert!(fcm.sent.lock().unwrap().is_empty());

    let no_fcm = app_with(None, Some(SECRET)).await;
    for uri in [uris[0], uris[1], uris[3]] {
        assert_eq!(
            post(&no_fcm, uri, None, Some(SECRET), body.clone())
                .await
                .status,
            503,
            "{uri}"
        );
    }
    let got = post(&no_fcm, uris[2], None, Some(SECRET), json!({})).await;
    assert_eq!(got.status, 200);
    assert_eq!(
        got.json(),
        json!({ "sent": 0, "skipped": 0, "already_updated": 0, "errors": 0, "results": [] })
    );
    // 管理画面・端末の口も FCM が無ければ 503
    let d = device(
        t,
        Dev {
            token: Some(tok("t-")),
            ..Dev::default()
        },
    )
    .await;
    for (uri, tenant_id, b) in [
        (format!("/api/devices/{d}/test-fcm"), Some(t), json!({})),
        ("/api/devices/test-fcm-all".to_owned(), Some(t), json!({})),
        (
            format!("/api/devices/{d}/seat-alarm-test"),
            Some(t),
            json!({}),
        ),
        (
            "/api/devices/seat-alarm-stop".to_owned(),
            Some(t),
            json!({}),
        ),
        ("/api/devices/trigger-update".to_owned(), Some(t), json!({})),
        (
            "/api/devices/fcm-dismiss-test".to_owned(),
            None,
            json!({ "device_id": d }),
        ),
    ] {
        assert_eq!(
            post(&no_fcm, &uri, tenant_id, None, b).await.status,
            503,
            "{uri}"
        );
    }
}

/// 着信の通知: 除く端末・着信を受けない設定・時間帯の外は飛ばす。送れなければ errors。data は rust と同じ
#[tokio::test]
async fn notify_call_sends_to_callable_devices() {
    let t = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), Some(SECRET)).await;
    let (ok, bad, off, out, excluded, disabled) = (
        tok("ok-"),
        tok("bad-"),
        tok("off-"),
        tok("out-"),
        tok("ex-"),
        tok("dis-"),
    );
    device(
        t,
        Dev {
            token: Some(ok.clone()),
            ..Dev::default()
        },
    )
    .await;
    device(
        t,
        Dev {
            token: Some(bad.clone()),
            ..Dev::default()
        },
    )
    .await;
    device(
        t,
        Dev {
            token: Some(off.clone()),
            call_enabled: false,
            ..Dev::default()
        },
    )
    .await;
    // テストの今は水曜 10:30 JST
    device(
        t,
        Dev {
            token: Some(out.clone()),
            schedule: Some(json!({ "days": [0] })),
            ..Dev::default()
        },
    )
    .await;
    let ex = device(
        t,
        Dev {
            token: Some(excluded.clone()),
            ..Dev::default()
        },
    )
    .await;
    device(
        t,
        Dev {
            token: Some(disabled.clone()),
            status: "disabled",
            ..Dev::default()
        },
    )
    .await;

    // room_ids が空なら何も送らない
    let got = post(
        &app,
        "/api/devices/fcm-notify-call",
        None,
        Some(SECRET),
        json!({ "room_ids": [] }),
    )
    .await;
    assert_eq!(
        (got.status, got.json()),
        (200, json!({ "sent": 0, "skipped": 0, "errors": 0 }))
    );
    assert!(fcm.sent.lock().unwrap().is_empty());

    let body = json!({ "room_ids": ["r1", "r2"], "exclude_device_ids": [ex.to_string()] });
    let got = post(
        &app,
        "/api/devices/fcm-notify-call",
        None,
        Some(SECRET),
        body,
    )
    .await;
    assert_eq!(got.status, 200);
    let r = got.json();
    assert!(
        r["sent"].as_u64().unwrap() >= 1
            && r["errors"].as_u64().unwrap() >= 1
            && r["skipped"].as_u64().unwrap() >= 3
    );
    let want = Data::from([
        ("type".to_owned(), "incoming_call".to_owned()),
        ("room_ids".to_owned(), r#"["r1","r2"]"#.to_owned()),
        ("timestamp".to_owned(), ts()),
    ]);
    assert_eq!(fcm.to(&ok), vec![want.clone()]);
    assert_eq!(fcm.to(&bad), vec![want]);
    for skipped in [&off, &out, &excluded, &disabled] {
        assert!(fcm.to(skipped).is_empty());
    }
    assert!(app
        .logs()
        .iter()
        .any(|l| l.starts_with("devices: fcm notify call sent=")));
    support::assert_logs_clean(&app, &[ok, ex.to_string(), t.to_string()]);
}

/// 着信の通知の `rooms`: 端末には同じテナントの部屋だけを送り、部屋の無いテナントの端末には送らない。`room_ids` は見ない
#[tokio::test]
async fn notify_call_rooms_stay_in_their_tenant() {
    let (a, b, c) = (tenant().await, tenant().await, tenant().await);
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), Some(SECRET)).await;
    let tokens = [tok("a-"), tok("b-"), tok("c-"), tok("off-"), tok("dis-")];
    let on = |i: usize| Dev {
        token: Some(tokens[i].clone()),
        ..Dev::default()
    };
    device(a, on(0)).await;
    device(b, on(1)).await;
    device(c, on(2)).await;
    device(
        a,
        Dev {
            call_enabled: false,
            ..on(3)
        },
    )
    .await;
    device(
        a,
        Dev {
            status: "disabled",
            ..on(4)
        },
    )
    .await;
    let uri = "/api/devices/fcm-notify-call";
    let body = json!({ "room_ids": ["old"], "rooms": [
        { "room_id": "a1", "tenant_id": a },
        { "room_id": "b1", "tenant_id": b },
        { "room_id": "a2", "tenant_id": a },
    ] });
    let got = post(&app, uri, None, Some(SECRET), body).await;
    // テナントで絞るので、並行するほかのテストの端末は数に入らない
    assert_eq!(
        (got.status, got.json()),
        (200, json!({ "sent": 2, "skipped": 1, "errors": 0 }))
    );
    let sent = |i: usize| -> Vec<String> {
        fcm.to(&tokens[i])
            .iter()
            .map(|d| d["room_ids"].clone())
            .collect()
    };
    assert_eq!(sent(0), [r#"["a1","a2"]"#]);
    assert_eq!(sent(1), [r#"["b1"]"#]);
    for i in 2..5 {
        assert!(sent(i).is_empty());
    }

    // 空の `rooms` は「送る部屋が無い」。`room_ids` へ落ちない
    let body = json!({ "room_ids": ["old"], "rooms": [] });
    let got = post(&app, uri, None, Some(SECRET), body).await;
    assert_eq!(
        (got.status, got.json()),
        (200, json!({ "sent": 0, "skipped": 0, "errors": 0 }))
    );
    assert_eq!(fcm.sent.lock().unwrap().len(), 2);
}

/// 試験の送信 (内部): 着信を受ける全端末へ。除く端末は飛ばす。結果は端末ごと (失敗は error の文)
#[tokio::test]
async fn test_fcm_all_exclude_reports_each_device() {
    let t = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), Some(SECRET)).await;
    let (ok, bad, excluded) = (tok("ok-"), tok("bad-"), tok("ex-"));
    let ok_id = device(
        t,
        Dev {
            name: "受付",
            token: Some(ok.clone()),
            ..Dev::default()
        },
    )
    .await;
    let bad_id = device(
        t,
        Dev {
            name: "倉庫",
            token: Some(bad.clone()),
            ..Dev::default()
        },
    )
    .await;
    let ex = device(
        t,
        Dev {
            token: Some(excluded.clone()),
            ..Dev::default()
        },
    )
    .await;
    let body = json!({ "exclude_device_ids": [ex.to_string()] });
    let got = post(
        &app,
        "/api/devices/test-fcm-all-exclude",
        None,
        Some(SECRET),
        body,
    )
    .await;
    assert_eq!(got.status, 200);
    let r = got.json();
    let results = r["results"].as_array().unwrap();
    let of = |id: Uuid| {
        results
            .iter()
            .find(|x| x["device_id"] == id.to_string())
            .cloned()
    };
    assert_eq!(
        of(ok_id),
        Some(json!({ "device_id": ok_id.to_string(), "device_name": "受付", "success": true }))
    );
    assert_eq!(
        of(bad_id),
        Some(json!({
            "device_id": bad_id.to_string(), "device_name": "倉庫", "success": false,
            "error": "FCM send error: FCM API returned 404",
        }))
    );
    assert_eq!(of(ex), None);
    assert_eq!(
        fcm.to(&ok),
        vec![Data::from([
            ("type".to_owned(), "test".to_owned()),
            ("timestamp".to_owned(), ts())
        ])]
    );
    assert!(fcm.to(&excluded).is_empty());
}

/// 試験の通知を閉じる: 端末のテナントのほかの有効な端末へ。端末が無い・有効でなければ 404
#[tokio::test]
async fn dismiss_goes_to_the_other_devices_of_the_tenant() {
    let t = tenant().await;
    let other_tenant = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), None).await;
    let (me_tok, peer, bad, disabled, foreign) = (
        tok("me-"),
        tok("peer-"),
        tok("bad-"),
        tok("dis-"),
        tok("fx-"),
    );
    let me = device(
        t,
        Dev {
            token: Some(me_tok.clone()),
            ..Dev::default()
        },
    )
    .await;
    device(
        t,
        Dev {
            token: Some(peer.clone()),
            ..Dev::default()
        },
    )
    .await;
    device(
        t,
        Dev {
            token: Some(bad.clone()),
            ..Dev::default()
        },
    )
    .await;
    device(t, Dev { ..Dev::default() }).await;
    device(
        t,
        Dev {
            token: Some(disabled.clone()),
            status: "disabled",
            ..Dev::default()
        },
    )
    .await;
    device(
        other_tenant,
        Dev {
            token: Some(foreign.clone()),
            ..Dev::default()
        },
    )
    .await;
    let off = device(
        t,
        Dev {
            status: "disabled",
            ..Dev::default()
        },
    )
    .await;

    let got = post(
        &app,
        "/api/devices/fcm-dismiss-test",
        None,
        None,
        json!({ "device_id": me }),
    )
    .await;
    assert_eq!((got.status, got.json()), (200, json!({ "sent": 1 })));
    let want = vec![Data::from([("type".to_owned(), "test_dismiss".to_owned())])];
    assert_eq!(fcm.to(&peer), want);
    assert_eq!(fcm.to(&bad), want);
    for none in [&me_tok, &disabled, &foreign] {
        assert!(fcm.to(none).is_empty());
    }
    for id in [Uuid::new_v4(), off] {
        let got = post(
            &app,
            "/api/devices/fcm-dismiss-test",
            None,
            None,
            json!({ "device_id": id }),
        )
        .await;
        assert_eq!(got.status, 404);
    }
}

/// 管理画面の試験の送信: 1 台 (token が無ければ 400、ほかのテナントなら 404) と、テナントの全端末
#[tokio::test]
async fn admin_test_fcm() {
    let t = tenant().await;
    let other = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), None).await;
    let (ok, bad) = (tok("ok-"), tok("bad-"));
    let ok_id = device(
        t,
        Dev {
            name: "受付",
            token: Some(ok.clone()),
            ..Dev::default()
        },
    )
    .await;
    let bad_id = device(
        t,
        Dev {
            name: "倉庫",
            token: Some(bad.clone()),
            ..Dev::default()
        },
    )
    .await;
    let no_token = device(t, Dev::default()).await;
    device(
        t,
        Dev {
            token: Some(tok("dis-")),
            status: "disabled",
            ..Dev::default()
        },
    )
    .await;

    let one = |id: Uuid| format!("/api/devices/{id}/test-fcm");
    let got = post(&app, &one(ok_id), Some(t), None, json!({})).await;
    assert_eq!((got.status, got.json()), (200, json!({ "success": true })));
    let got = post(&app, &one(bad_id), Some(t), None, json!({})).await;
    assert_eq!(
        (got.status, got.json()),
        (
            200,
            json!({ "success": false, "error": "FCM send error: FCM API returned 404" })
        )
    );
    assert_eq!(
        post(&app, &one(no_token), Some(t), None, json!({}))
            .await
            .status,
        400
    );
    assert_eq!(
        post(&app, &one(ok_id), Some(other), None, json!({}))
            .await
            .status,
        404
    );

    let got = post(&app, "/api/devices/test-fcm-all", Some(t), None, json!({})).await;
    assert_eq!(got.status, 200);
    let mut results = got.json()["results"].as_array().unwrap().clone();
    results.sort_by_key(|r| r["device_name"].as_str().unwrap().to_owned());
    assert_eq!(got.json()["sent"], 1);
    assert_eq!(got.json()["skipped"], 0);
    assert_eq!(got.json()["errors"], 1);
    assert_eq!(
        Value::from(results),
        json!([
            { "device_id": bad_id, "device_name": "倉庫", "success": false, "error": "FCM send error: FCM API returned 404" },
            { "device_id": ok_id, "device_name": "受付", "success": true },
        ])
    );
    assert_eq!(fcm.to(&ok).len(), 2);
}

/// OTA: 端末の指定・版が新しい端末は送らない・dev だけ。data は版・名前・URL。dev の口は全テナントの dev 端末
#[tokio::test]
async fn trigger_update_and_dev() {
    let t = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), Some(SECRET)).await;
    let (old, new, dev, other) = (tok("old-"), tok("new-"), tok("dev-"), tok("oth-"));
    let old_id = device(
        t,
        Dev {
            name: "a",
            token: Some(old.clone()),
            version: Some(10),
            ..Dev::default()
        },
    )
    .await;
    let new_id = device(
        t,
        Dev {
            name: "b",
            token: Some(new.clone()),
            version: Some(20),
            ..Dev::default()
        },
    )
    .await;
    let dev_id = device(
        t,
        Dev {
            name: "c",
            token: Some(dev.clone()),
            is_dev: true,
            ..Dev::default()
        },
    )
    .await;
    let other_id = device(
        t,
        Dev {
            name: "d",
            token: Some(other.clone()),
            ..Dev::default()
        },
    )
    .await;

    let body = json!({
        "device_ids": [old_id, new_id, dev_id], "version_code": 20, "version_name": "2.0", "download_url": "https://x.test/a.apk",
    });
    let got = post(&app, "/api/devices/trigger-update", Some(t), None, body).await;
    assert_eq!(got.status, 200);
    let r = got.json();
    assert_eq!(
        (
            r["sent"].clone(),
            r["skipped"].clone(),
            r["already_updated"].clone(),
            r["errors"].clone()
        ),
        (json!(2), json!(1), json!(1), json!(0))
    );
    let new_result = r["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["device_id"] == json!(new_id))
        .cloned();
    assert_eq!(
        new_result,
        Some(
            json!({ "device_id": new_id, "device_name": "b", "success": true, "error": "already up-to-date" })
        )
    );
    let want = Data::from([
        ("type".to_owned(), "app_update".to_owned()),
        ("timestamp".to_owned(), ts()),
        ("version_code".to_owned(), "20".to_owned()),
        ("version_name".to_owned(), "2.0".to_owned()),
        ("download_url".to_owned(), "https://x.test/a.apk".to_owned()),
    ]);
    assert_eq!(fcm.to(&old), vec![want.clone()]);
    assert_eq!(fcm.to(&dev), vec![want]);
    assert!(fcm.to(&new).is_empty() && fcm.to(&other).is_empty());

    // dev だけ (body の dev_only)
    let got = post(
        &app,
        "/api/devices/trigger-update",
        Some(t),
        None,
        json!({ "dev_only": true }),
    )
    .await;
    assert_eq!(
        (
            got.json()["sent"].clone(),
            got.json()["results"].as_array().unwrap().len()
        ),
        (json!(1), 1)
    );
    let app_only = Data::from([
        ("type".to_owned(), "app_update".to_owned()),
        ("timestamp".to_owned(), ts()),
    ]);
    assert_eq!(fcm.to(&dev).last(), Some(&app_only));

    // dev の口 (内部): 全テナントの dev 端末だけ
    let got = post(
        &app,
        "/api/devices/trigger-update-dev",
        None,
        Some(SECRET),
        json!({}),
    )
    .await;
    assert_eq!(got.status, 200);
    let results = got.json()["results"].as_array().unwrap().clone();
    assert!(results.iter().any(|x| x["device_id"] == json!(dev_id)));
    assert!(!results.iter().any(|x| x["device_id"] == json!(other_id)));
    assert_eq!(fcm.to(&dev).len(), 3);
    assert!(fcm.to(&other).is_empty());
}

/// 着信の設定: どの項目を変えても、保存できたら端末に settings_changed を送る。保存できなければ送らない。送れなくても 204
#[tokio::test]
async fn call_settings_notifies_the_device() {
    let t = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), None).await;
    let (ok, bad) = (tok("ok-"), tok("bad-"));
    let ok_id = device(
        t,
        Dev {
            token: Some(ok.clone()),
            ..Dev::default()
        },
    )
    .await;
    let bad_id = device(
        t,
        Dev {
            token: Some(bad.clone()),
            ..Dev::default()
        },
    )
    .await;
    let no_token = device(t, Dev::default()).await;
    let put = |id: Uuid, body: Value| {
        let app = &app;
        async move {
            call_with(
                app,
                "PUT",
                &format!("/api/devices/{id}/call-settings"),
                Some(t),
                &[],
                Some(body),
            )
            .await
            .status
        }
    };
    let bodies = [
        json!({ "call_enabled": false }),
        json!({ "call_enabled": true, "call_schedule": { "enabled": true } }),
        json!({ "call_enabled": true, "seat_alarm_enabled": true }),
        json!({ "call_enabled": true, "always_on": true }),
        json!({ "call_enabled": false, "bp_enabled": false }),
    ];
    let want = Data::from([
        ("type".to_owned(), "settings_changed".to_owned()),
        ("timestamp".to_owned(), ts()),
    ]);
    for (i, body) in bodies.into_iter().enumerate() {
        assert_eq!(put(ok_id, body).await, 204);
        assert_eq!(fcm.to(&ok), vec![want.clone(); i + 1]);
    }
    assert_eq!(
        put(Uuid::new_v4(), json!({ "call_enabled": true })).await,
        404
    );
    assert_eq!(fcm.sent.lock().unwrap().len(), 5);
    assert_eq!(
        put(
            no_token,
            json!({ "call_enabled": true, "always_on": false })
        )
        .await,
        204
    );
    assert_eq!(
        put(bad_id, json!({ "call_enabled": true, "always_on": false })).await,
        204
    );
    assert_eq!(
        app.logs(),
        vec!["devices: settings_changed fcm failed".to_owned()]
    );
    // FCM が無くても 204 (送らない)
    let no_fcm = app_with(None, None).await;
    let got = call_with(
        &no_fcm,
        "PUT",
        &format!("/api/devices/{ok_id}/call-settings"),
        Some(t),
        &[],
        Some(json!({ "call_enabled": true, "always_on": true })),
    )
    .await;
    assert_eq!(got.status, 204);
    assert_eq!(fcm.to(&ok).len(), 5);
}

/// 席の警報の data
fn alarm(action: &str, seat_id: &str, label: Option<&str>, at: i64) -> Data {
    let mut d = Data::from([
        ("type".to_owned(), "seat_alarm".to_owned()),
        ("action".to_owned(), action.to_owned()),
        ("seat_id".to_owned(), seat_id.to_owned()),
        ("at".to_owned(), at.to_string()),
    ]);
    if let Some(l) = label {
        d.insert("label".to_owned(), l.to_owned());
    }
    d
}

/// 席の警報の携帯の組: (token, 印, 状態)。token の頭で偽の送信の成否が決まる
async fn alarm_devices(t: Uuid, rows: &[(&String, bool, &str)]) {
    for (token, seat_alarm, status) in rows {
        device(
            t,
            Dev {
                token: Some((*token).clone()),
                seat_alarm: *seat_alarm,
                status,
                ..Dev::default()
            },
        )
        .await;
    }
}

/// 席の警報 (内部): 開始は印の在る携帯だけ、停止は印を外した携帯にも。ほかのテナント・停止中の端末には送らない。
/// 失敗した携帯にはその場で 1 回だけ送り直す。`at` は呼び手の値をそのまま渡す
#[tokio::test]
async fn seat_alarm_notify_targets_the_tenant() {
    let (t, other) = (tenant().await, tenant().await);
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), Some(SECRET)).await;
    let (on, flaky, bad) = (tok("on-"), tok("flaky-"), tok("bad-"));
    let (off, disabled, foreign) = (tok("off-"), tok("dis-"), tok("fx-"));
    alarm_devices(
        t,
        &[
            (&on, true, "active"),
            (&flaky, true, "active"),
            (&bad, true, "active"),
            (&off, false, "active"),
            (&disabled, true, "disabled"),
        ],
    )
    .await;
    alarm_devices(other, &[(&foreign, true, "active")]).await;
    // 印は在るが token の無い携帯は数えない
    device(
        t,
        Dev {
            seat_alarm: true,
            ..Dev::default()
        },
    )
    .await;
    let notify = |body: Value| {
        let app = &app;
        async move {
            let got = post(
                app,
                "/api/devices/seat-alarm-notify",
                None,
                Some(SECRET),
                body,
            )
            .await;
            assert_eq!(got.status, 200);
            got.json()
        }
    };

    let at = NOW_MS - 12_345;
    let got = notify(json!({
        "tenant_id": t, "seat_id": "alarm-0011", "label": "本社の席", "active": true, "at": at,
    }))
    .await;
    assert_eq!(got, json!({ "sent": 2, "errors": 1 }));
    let start = alarm("start", "alarm-0011", Some("本社の席"), at);
    assert_eq!(fcm.alarms(&on), vec![start.clone()]);
    assert_eq!(fcm.alarms(&flaky), vec![start.clone(), start.clone()]);
    assert_eq!(fcm.alarms(&bad), vec![start.clone(), start]);
    assert_eq!(fcm.ttls(&on), vec![Some(3600)]);
    assert!(fcm.to(&off).is_empty(), "印の無い携帯に開始を送らない");

    // 停止: 印の無い携帯にも送る。label は送らない
    let got = notify(json!({
        "tenant_id": t, "seat_id": "alarm-0011", "label": "本社の席", "active": false, "at": at + 1,
    }))
    .await;
    assert_eq!(got, json!({ "sent": 3, "errors": 1 }));
    let stop = alarm("stop", "alarm-0011", None, at + 1);
    assert_eq!(fcm.alarms(&off), vec![stop.clone()]);
    assert_eq!(fcm.alarms(&on).last(), Some(&stop));
    assert_eq!(fcm.ttls(&on), vec![Some(3600), Some(86_400)]);

    // 名前が無ければ決まった名前で鳴らす
    let got =
        notify(json!({ "tenant_id": t, "seat_id": "alarm-0011", "active": true, "at": at + 2 }));
    assert_eq!(got.await["errors"], 1);
    assert_eq!(
        fcm.alarms(&on).last(),
        Some(&alarm("start", "alarm-0011", Some("点呼の席"), at + 2))
    );

    for none in [&disabled, &foreign] {
        assert!(fcm.to(none).is_empty());
    }
    assert_eq!(
        app.logs(),
        vec![
            "devices: seat alarm start sent=2 errors=1",
            "devices: seat alarm stop sent=3 errors=1",
            "devices: seat alarm start sent=2 errors=1",
        ]
    );
}

/// 席の警報 (管理画面): 試しは 1 台だけ (印は見ない)、全部止めるはテナントの携帯すべて。`at` は worker の時計
#[tokio::test]
async fn seat_alarm_test_and_stop_all() {
    let (t, other) = (tenant().await, tenant().await);
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), None).await;
    let (one, bad, peer, foreign) = (tok("one-"), tok("bad-"), tok("peer-"), tok("fx-"));
    let mut ids = Vec::new();
    for token in [Some(&one), Some(&bad), None] {
        let d = Dev {
            token: token.cloned(),
            ..Dev::default()
        };
        ids.push(device(t, d).await);
    }
    alarm_devices(t, &[(&peer, true, "active")]).await;
    alarm_devices(other, &[(&foreign, true, "active")]).await;
    let test = |id: Uuid, tenant_id: Uuid| {
        let app = &app;
        async move {
            let uri = format!("/api/devices/{id}/seat-alarm-test");
            post(app, &uri, Some(tenant_id), None, json!({})).await
        }
    };

    let got = test(ids[0], t).await;
    assert_eq!((got.status, got.json()), (200, json!({ "success": true })));
    assert_eq!(
        fcm.alarms(&one),
        vec![alarm("start", "test", Some("警報の試し"), NOW_MS)]
    );
    assert_eq!(fcm.ttls(&one), vec![Some(3600)]);
    assert_eq!(fcm.sent.lock().unwrap().len(), 1, "ほかの携帯は鳴らさない");
    let got = test(ids[1], t).await;
    assert_eq!(
        (got.status, got.json()),
        (
            200,
            json!({ "success": false, "error": "FCM send error: FCM API returned 404" })
        )
    );
    assert_eq!(fcm.alarms(&bad).len(), 2);
    assert_eq!(test(ids[2], t).await.status, 400);
    assert_eq!(test(ids[0], other).await.status, 404);

    let stop_all = "/api/devices/seat-alarm-stop";
    assert_eq!(
        post(&app, stop_all, None, None, json!({})).await.status,
        401
    );
    let got = post(&app, stop_all, Some(t), None, json!({})).await;
    assert_eq!(
        (got.status, got.json()),
        (200, json!({ "sent": 2, "errors": 1 }))
    );
    let stop = alarm("stop", "*", None, NOW_MS);
    assert_eq!(fcm.alarms(&peer), vec![stop.clone()]);
    assert_eq!(fcm.alarms(&one).last(), Some(&stop));
    assert_eq!(fcm.ttls(&peer), vec![Some(86_400)]);
    assert!(fcm.to(&foreign).is_empty());
    assert_eq!(
        app.logs(),
        vec!["devices: seat alarm stop all sent=2 errors=1"]
    );
}

/// 一覧を引く
async fn deliveries(app: &App, tenant_id: Uuid, query: &str) -> Vec<Value> {
    let uri = format!("/api/devices/seat-alarm-deliveries{query}");
    let got = call_with(app, "GET", &uri, Some(tenant_id), &[], None).await;
    assert_eq!(got.status, 200);
    got.json()["deliveries"].as_array().unwrap().clone()
}

/// 送った記録: 送るごとに 1 行 (送り直しても 1 行)。FCM に載せた delivery_id がその行で、受け付けたかが残る。
/// 一覧は自分のテナントだけ、新しい順、件数を絞れる
#[tokio::test]
async fn seat_alarm_deliveries_are_recorded() {
    let (t, other) = (tenant().await, tenant().await);
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), Some(SECRET)).await;
    let (flaky, bad) = (tok("flaky-"), tok("bad-"));
    let mut ids = Vec::new();
    for (name, token) in [("受付", &flaky), ("倉庫", &bad)] {
        let d = Dev {
            name,
            token: Some(token.clone()),
            seat_alarm: true,
            ..Dev::default()
        };
        ids.push(device(t, d).await);
    }
    let body = json!({
        "tenant_id": t, "seat_id": "alarm-0011", "label": "本社の席", "active": true, "at": NOW_MS - 60_001,
    });
    let uri = "/api/devices/seat-alarm-notify";
    let got = post(&app, uri, None, Some(SECRET), body).await;
    assert_eq!(got.json(), json!({ "sent": 1, "errors": 1 }));
    let delivery_id = |token: &str| {
        let sent = fcm.to(token);
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0], sent[1], "送り直しも同じ 1 通");
        sent[0]["delivery_id"].clone()
    };

    let rows = deliveries(&app, t, "").await;
    assert_eq!(rows.len(), 2);
    for (id, name, token, ok) in [
        (ids[0], "受付", &flaky, true),
        (ids[1], "倉庫", &bad, false),
    ] {
        let row = rows.iter().find(|r| r["device_id"] == json!(id)).unwrap();
        assert_eq!(
            row,
            &json!({
                "id": delivery_id(token), "device_id": id, "device_name": name, "kind": "seat_alarm", "seat_id": "alarm-0011",
                "label": "本社の席", "action": "start", "at": "2026-10-28T01:28:59.999Z",
                "sent_at": "2026-10-28T01:30:00Z", "sent_ok": ok, "received_at": null, "priority": null,
                "stopped_at": null, "result": null,
            })
        );
    }

    // 停止と試しも残る。新しい順・件数 (範囲の外は丸める)
    admin()
        .await
        .execute(
            "UPDATE alc_api.seat_alarm_deliveries SET sent_at = sent_at - INTERVAL '1 hour' WHERE tenant_id = $1",
            &[&t],
        )
        .await
        .unwrap();
    let test = format!("/api/devices/{}/seat-alarm-test", ids[0]);
    assert_eq!(
        post(&app, &test, Some(t), None, json!({})).await.status,
        200
    );
    let rows = deliveries(&app, t, "?limit=1").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (rows[0]["seat_id"].clone(), rows[0]["label"].clone()),
        (json!("test"), json!("警報の試し"))
    );
    assert_eq!(deliveries(&app, t, "?limit=0").await.len(), 1);
    assert_eq!(deliveries(&app, t, "?limit=100000").await.len(), 3);
    assert!(deliveries(&app, other, "").await.is_empty());
    support::assert_logs_clean(&app, &[flaky, bad, ids[0].to_string(), t.to_string()]);
}

/// 記録の行を作れなくても警報は送る (delivery_id 無し)。読み取りだけのロールで INSERT を失敗させる
#[tokio::test]
async fn seat_alarm_is_sent_even_if_the_record_fails() {
    let t = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = build_full(
        support::client_as(support::READ_ONLY_ROLE).await,
        None,
        Some(fcm.clone() as SharedFcm),
        Some(SECRET),
    );
    let on = tok("on-");
    alarm_devices(t, &[(&on, true, "active")]).await;
    let body =
        json!({ "tenant_id": t, "seat_id": "alarm-0011", "label": "席", "active": true, "at": 5 });
    let uri = "/api/devices/seat-alarm-notify";
    let got = post(&app, uri, None, Some(SECRET), body).await;
    assert_eq!(
        (got.status, got.json()),
        (200, json!({ "sent": 1, "errors": 0 }))
    );
    assert_eq!(
        fcm.to(&on),
        vec![alarm("start", "alarm-0011", Some("席"), 5)]
    );
    let logs = app.logs();
    assert_eq!(logs.len(), 2);
    assert!(logs[0].starts_with("devices: seat alarm record failed: db ("));
}

/// 携帯からの知らせ: 時刻は worker の時計 − 経過 (0〜24 時間に丸める)。各欄は最初の 1 回だけ。
/// ほかの端末・ほかのテナントの行は書けない (404)
#[tokio::test]
async fn seat_alarm_receipts() {
    let (t, other) = (tenant().await, tenant().await);
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), None).await;
    let mut phones = Vec::new();
    for tenant_id in [t, t, other] {
        let token = tok("p-");
        let d = Dev {
            token: Some(token.clone()),
            ..Dev::default()
        };
        let id = device(tenant_id, d).await;
        let uri = format!("/api/devices/{id}/seat-alarm-test");
        post(&app, &uri, Some(tenant_id), None, json!({})).await;
        phones.push((id, fcm.to(&token)[0]["delivery_id"].clone()));
    }
    let (me, mine) = phones[0].clone();
    let put = |tenant_id: Option<Uuid>, body: Value| {
        let app = &app;
        async move {
            let uri = "/api/devices/seat-alarm-receipt";
            let got = call_with(app, "PUT", uri, tenant_id, &[], Some(body)).await;
            got.status
        }
    };
    let receipt = |device_id: Uuid, delivery_id: &str, event: &str, elapsed_ms: i64| {
        json!({
            "delivery_id": delivery_id, "device_id": device_id, "event": event, "elapsed_ms": elapsed_ms, "priority": "high",
        })
    };

    // 合わない組は 404: 同じテナントのほかの端末の行・ほかのテナントの行・無い行・自分の行をほかのテナントとして
    let missing = Uuid::new_v4().to_string();
    for (tenant_id, device_id, delivery_id) in [
        (t, me, &phones[1].1),
        (t, phones[1].0, &mine),
        (t, me, &phones[2].1),
        (t, phones[2].0, &phones[2].1),
        (other, me, &mine),
        (t, me, &missing),
    ] {
        for event in ["received", "stopped"] {
            let body = receipt(device_id, delivery_id, event, 0);
            assert_eq!(put(Some(tenant_id), body).await, 404);
        }
    }
    let untouched = |rows: Vec<Value>| {
        rows.iter().all(|r| {
            r["received_at"].is_null() && r["priority"].is_null() && r["stopped_at"].is_null()
        })
    };
    assert!(untouched(deliveries(&app, t, "").await));
    assert!(untouched(deliveries(&app, other, "").await));
    // テナントのヘッダが無ければ 401、知らない出来事は 422
    let ok = receipt(me, &mine, "received", 1_500);
    assert_eq!(put(None, ok.clone()).await, 401);
    assert_eq!(put(Some(t), receipt(me, &mine, "rang", 0)).await, 422);

    let row = |id: Uuid| {
        let app = &app;
        async move {
            let rows = deliveries(app, t, "").await;
            rows.into_iter()
                .find(|r| r["device_id"] == json!(id))
                .unwrap()
        }
    };
    assert_eq!(put(Some(t), ok).await, 204);
    assert_eq!(put(Some(t), receipt(me, &mine, "stopped", -5)).await, 204);
    // 二度目は 204 で、書き換えない
    for event in ["received", "stopped"] {
        let mut again = receipt(me, &mine, event, 60_000);
        again["priority"] = json!("normal");
        assert_eq!(put(Some(t), again).await, 204);
    }
    let r = row(me).await;
    assert_eq!(r["received_at"], "2026-10-28T01:29:58.500Z");
    assert_eq!(r["priority"], "high");
    assert_eq!(r["stopped_at"], "2026-10-28T01:30:00Z");

    // 知らない優先度は書かず、届いた時刻は残す。経過は 24 時間まで
    let (peer, peer_delivery) = phones[1].clone();
    let mut odd = receipt(peer, &peer_delivery, "received", i64::MAX);
    odd["priority"] = json!("unknown");
    assert_eq!(put(Some(t), odd).await, 204);
    let r = row(peer).await;
    assert_eq!(r["received_at"], "2026-10-27T01:30:00Z");
    assert!(r["priority"].is_null() && r["stopped_at"].is_null());
    assert!(app.logs().is_empty());

    // DB の失敗は 500
    let broken = build_full(broken_client().await, None, None, None);
    let uri = "/api/devices/seat-alarm-receipt";
    let body = Some(receipt(me, &mine, "received", 0));
    let got = call_with(&broken, "PUT", uri, Some(t), &[], body).await;
    assert_eq!(got.status, 500);
    let uri = "/api/devices/seat-alarm-deliveries";
    let got = call_with(&broken, "GET", uri, Some(t), &[], None).await;
    assert_eq!(got.status, 500);
    let logs = broken.logs();
    assert!(logs[0].starts_with("devices: seat alarm receipt failed: db ("));
    assert!(logs[1].starts_with("devices: seat alarm deliveries failed: db ("));
}

const NOTIFY_CALL: &str = "/api/devices/fcm-notify-call";

/// 着信を受ける端末
async fn phone(tenant_id: Uuid, token: &str) -> Uuid {
    let d = Dev {
        token: Some(token.to_owned()),
        ..Dev::default()
    };
    device(tenant_id, d).await
}

/// 呼び出しの記録: `new_room_id` の部屋と同じテナントの、実際に送った端末だけ。呼び出すたびに別の行になる。
/// ほかのテナントの端末には、別の部屋が在っても無くても、行も `delivery_id` も `delivery_room_id` も渡らない
#[tokio::test]
async fn calls_are_recorded_only_for_the_tenant_of_the_new_room() {
    let (a, b, c) = (tenant().await, tenant().await, tenant().await);
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), Some(SECRET)).await;
    let tokens = [
        tok("a-"),
        tok("bad-"),
        tok("off-"),
        tok("ex-"),
        tok("b-"),
        tok("c-"),
    ];
    let [ok, bad, off, ex, other, roomless] = &tokens;
    let (ok_id, bad_id) = (phone(a, ok).await, phone(a, bad).await);
    let off_dev = Dev {
        token: Some(off.clone()),
        call_enabled: false,
        ..Dev::default()
    };
    device(a, off_dev).await;
    let ex_id = phone(a, ex).await;
    phone(b, other).await;
    phone(c, roomless).await;
    let body = |new_room: Option<&str>| {
        json!({
            "rooms": [
                { "room_id": "b1", "tenant_id": b },
                { "room_id": "a1", "tenant_id": a },
                { "room_id": "a2", "tenant_id": a },
            ],
            "exclude_device_ids": [ex_id.to_string()],
            "new_room_id": new_room,
        })
    };
    let call = |body: Value| {
        let app = &app;
        async move { post(app, NOTIFY_CALL, None, Some(SECRET), body).await }
    };
    // 同じ部屋の 2 回の呼び出し
    for _ in 0..2 {
        let got = call(body(Some("a2"))).await;
        assert_eq!(
            (got.status, got.json()),
            (200, json!({ "sent": 2, "skipped": 2, "errors": 1 }))
        );
    }

    let rows = deliveries(&app, a, "").await;
    assert_eq!(rows.len(), 4);
    for (id, token, sent_ok) in [(ok_id, ok, true), (bad_id, bad, false)] {
        let sent = fcm.to(token);
        assert_eq!(sent.len(), 2);
        assert_ne!(sent[0]["delivery_id"], sent[1]["delivery_id"]);
        for d in sent {
            assert_eq!(
                d,
                Data::from([
                    ("type".to_owned(), "incoming_call".to_owned()),
                    ("room_ids".to_owned(), r#"["a1","a2"]"#.to_owned()),
                    ("timestamp".to_owned(), ts()),
                    ("delivery_id".to_owned(), d["delivery_id"].clone()),
                    ("delivery_room_id".to_owned(), "a2".to_owned()),
                ])
            );
            let row = rows.iter().find(|r| r["id"] == json!(d["delivery_id"]));
            assert_eq!(
                row.unwrap(),
                &json!({
                    "id": d["delivery_id"], "device_id": id, "device_name": "端末", "kind": "call", "seat_id": "a2",
                    "label": "IT点呼の呼び出し", "action": "start", "at": "2026-10-28T01:30:00Z",
                    "sent_at": "2026-10-28T01:30:00Z", "sent_ok": sent_ok, "received_at": null, "priority": null,
                    "stopped_at": null, "result": null,
                })
            );
        }
    }
    // 別の部屋が在るテナント: 今までどおりの data だけ。部屋の無いテナント: 何も送らない
    let plain = |room_ids: &str| {
        Data::from([
            ("type".to_owned(), "incoming_call".to_owned()),
            ("room_ids".to_owned(), room_ids.to_owned()),
            ("timestamp".to_owned(), ts()),
        ])
    };
    assert_eq!(fcm.to(other), vec![plain(r#"["b1"]"#); 2]);
    for none in [off, ex, roomless] {
        assert!(fcm.to(none).is_empty());
    }

    // 記録しない: `new_room_id` が無い・`rooms` に無い部屋・`rooms` を渡さない呼び手
    let old = json!({ "room_ids": ["a1"], "new_room_id": "a1" });
    for (body, room_ids) in [
        (body(None), r#"["a1","a2"]"#),
        (body(Some("a3")), r#"["a1","a2"]"#),
        (old, r#"["a1"]"#),
    ] {
        assert_eq!(call(body).await.status, 200);
        assert_eq!(fcm.to(ok).last(), Some(&plain(room_ids)));
    }
    assert_eq!(deliveries(&app, a, "").await.len(), 4);
    for tenant_id in [b, c] {
        assert!(deliveries(&app, tenant_id, "").await.is_empty());
    }
    support::assert_logs_clean(&app, &[ok.clone(), ok_id.to_string(), a.to_string()]);
}

/// 点呼を 1 件作る (superuser で)
async fn session(tenant_id: Uuid, employee: Uuid, location: Option<&str>) -> Uuid {
    admin()
        .await
        .query_one(
            "INSERT INTO alc_api.tenko_sessions (tenant_id, employee_id, tenko_type, responsible_manager_name, location) \
             VALUES ($1, $2, 'pre_operation', '', $3) RETURNING id",
            &[&tenant_id, &employee, &location],
        )
        .await
        .unwrap()
        .get(0)
}

/// 呼んでいる乗務員 (`caller`) は、`new_room_id` の部屋の点呼から引き、同じテナントの端末にだけ添える
#[tokio::test]
async fn calls_carry_the_caller() {
    let (a, b) = (tenant().await, tenant().await);
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), Some(SECRET)).await;
    let (first, second, other) = (tok("a1-"), tok("a2-"), tok("b-"));
    for (t, token) in [(a, &first), (a, &second), (b, &other)] {
        phone(t, token).await;
    }
    let name = "試験 太郎";
    let taro = support::employee(a, name).await;
    let blank = support::employee(a, " ").await;
    let foreign = support::employee(b, "別会社 花子").await;
    let twice = "本社営業所 (長崎)、本社営業所 (長崎)";
    let kushiro = session(a, taro, Some("釧路営業所 (釧路)")).await;
    let dev = session(a, taro, None).await;
    let mark_dev = "UPDATE alc_api.tenko_sessions SET is_dev = true WHERE id = $1";
    admin().await.execute(mark_dev, &[&dev]).await.unwrap();
    let cases = [
        // IT点呼と遠隔点呼の部屋
        (format!("it-{kushiro}"), Some("釧路営業所 試験 太郎")),
        (kushiro.to_string(), Some("釧路営業所 試験 太郎")),
        // 同じ営業所の重なり・複数の営業所・所在地なし
        (
            session(a, taro, Some(twice)).await.to_string(),
            Some("本社営業所 試験 太郎"),
        ),
        (
            session(a, taro, Some("、大阪営業所、北九州営業所 (北九州)"))
                .await
                .to_string(),
            Some("大阪営業所 試験 太郎"),
        ),
        // 営業所が無ければ氏名だけ、氏名が無ければ付けない
        (session(a, taro, None).await.to_string(), Some(name)),
        (session(a, taro, Some(" ")).await.to_string(), Some(name)),
        (
            session(a, blank, Some("釧路営業所")).await.to_string(),
            None,
        ),
        // 別のテナントの点呼・開発用の端末の点呼・無い点呼・点呼の id でない部屋
        (
            session(b, foreign, Some("別営業所")).await.to_string(),
            None,
        ),
        (dev.to_string(), None),
        (Uuid::new_v4().to_string(), None),
        ("it-".to_owned(), None),
        ("room-1".to_owned(), None),
    ];
    for (room, caller) in &cases {
        let body = json!({
            "rooms": [{ "room_id": room, "tenant_id": a }, { "room_id": "b1", "tenant_id": b }],
            "new_room_id": room,
        });
        let got = post(&app, NOTIFY_CALL, None, Some(SECRET), body).await;
        assert_eq!(
            (got.status, got.json()),
            (200, json!({ "sent": 3, "skipped": 0, "errors": 0 }))
        );
        for token in [&first, &second] {
            let sent = fcm.to(token);
            let d = sent.last().unwrap();
            assert_eq!(d.get("caller").map(String::as_str), *caller, "{room}");
            assert_eq!(&d["delivery_room_id"], room);
            assert!(d.contains_key("delivery_id"));
        }
    }
    // `new_room_id` の無い送信と、別のテナントの端末には付けない
    let body = json!({ "rooms": [{ "room_id": kushiro.to_string(), "tenant_id": a }] });
    let got = post(&app, NOTIFY_CALL, None, Some(SECRET), body).await;
    assert_eq!(got.status, 200);
    assert!(!fcm.to(&first).last().unwrap().contains_key("caller"));
    let to_other = fcm.to(&other);
    assert_eq!(to_other.len(), cases.len());
    assert!(to_other.iter().all(|d| d.len() == 3));

    // 氏名は記録にもログにも出ない
    let rows = deliveries(&app, a, "?limit=200").await;
    assert_eq!(rows.len(), cases.len() * 2);
    assert!(!Value::from(rows).to_string().contains(name));
    support::assert_logs_clean(&app, &[name.to_owned(), "釧路".to_owned()]);
}

/// 「試す」(1 台・テナントの全端末) も、呼び出しとして残る
#[tokio::test]
async fn test_calls_are_recorded() {
    let t = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), None).await;
    let (ok, bad) = (tok("ok-"), tok("bad-"));
    let ids = [phone(t, &ok).await, phone(t, &bad).await];
    let one = format!("/api/devices/{}/test-fcm", ids[0]);
    for uri in [one.as_str(), "/api/devices/test-fcm-all"] {
        assert_eq!(post(&app, uri, Some(t), None, json!({})).await.status, 200);
    }
    let rows = deliveries(&app, t, "").await;
    assert_eq!(rows.len(), 3);
    for (id, token, count, sent_ok) in [(ids[0], &ok, 2, true), (ids[1], &bad, 1, false)] {
        let sent = fcm.to(token);
        assert_eq!(sent.len(), count);
        for d in sent {
            let row = rows.iter().find(|r| r["id"] == json!(d["delivery_id"]));
            let row = row.unwrap();
            assert_eq!(row["device_id"], json!(id));
            assert_eq!(
                [&row["kind"], &row["seat_id"], &row["label"]],
                ["call", "test", "呼び出しの試し"]
            );
            assert_eq!(row["sent_ok"], json!(sent_ok));
            assert_eq!((d["type"].as_str(), d.len()), ("test", 3));
        }
    }
    // 端末の無いテナントでは DB に書かず、0 件で返す
    let empty = tenant().await;
    let uri = "/api/devices/test-fcm-all";
    let got = post(&app, uri, Some(empty), None, json!({})).await;
    assert_eq!((got.status, &got.json()["sent"]), (200, &json!(0)));
    assert!(app.logs().is_empty());
}

/// 一覧の件数は種類ごと: 呼び出しが続いても警報は残る。並びは種類を混ぜて、送った時刻の新しい順
#[tokio::test]
async fn the_list_is_limited_per_kind() {
    let t = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), None).await;
    let id = phone(t, &tok("p-")).await;
    // 古い順に 警報 2・呼び出し 3
    for path in [
        "seat-alarm-test",
        "seat-alarm-test",
        "test-fcm",
        "test-fcm",
        "test-fcm",
    ] {
        admin()
            .await
            .execute(
                "UPDATE alc_api.seat_alarm_deliveries SET sent_at = sent_at - INTERVAL '1 hour' WHERE tenant_id = $1",
                &[&t],
            )
            .await
            .unwrap();
        let uri = format!("/api/devices/{id}/{path}");
        assert_eq!(post(&app, &uri, Some(t), None, json!({})).await.status, 200);
    }
    let all = deliveries(&app, t, "").await;
    let kinds = |rows: &[Value]| -> Vec<String> {
        rows.iter()
            .map(|r| r["kind"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(
        kinds(&all),
        ["call", "call", "call", "seat_alarm", "seat_alarm"]
    );
    let two = deliveries(&app, t, "?limit=2").await;
    assert_eq!(
        two,
        [&all[0], &all[1], &all[3], &all[4]].map(Clone::clone),
        "種類ごとに新しい 2 件"
    );
}

/// 呼び出しの結果: 最初の 1 回だけ書く。警報の行・ほかの端末・ほかのテナントの行には書けない (404)
#[tokio::test]
async fn call_results() {
    let (t, other) = (tenant().await, tenant().await);
    let fcm = Arc::new(FakeFcm::default());
    let app = app_with(Some(fcm.clone()), None).await;
    let events = [
        "answered",
        "answered_elsewhere",
        "rejected",
        "missed",
        "gone",
    ];
    let token = tok("p-");
    let me = phone(t, &token).await;
    let peer = phone(t, &tok("q-")).await;
    let foreign = phone(other, &tok("f-")).await;
    let test = |path: &str| {
        let (app, fcm, token) = (&app, &fcm, &token);
        let uri = format!("/api/devices/{me}/{path}");
        async move {
            post(app, &uri, Some(t), None, json!({})).await;
            fcm.to(token).last().unwrap()["delivery_id"].clone()
        }
    };
    let put = |tenant_id: Uuid, device_id: Uuid, id: &str, event: &str, elapsed_ms: i64| {
        let app = &app;
        let body = json!({
            "delivery_id": id, "device_id": device_id, "event": event, "elapsed_ms": elapsed_ms,
        });
        async move {
            let uri = "/api/devices/seat-alarm-receipt";
            let got = call_with(app, "PUT", uri, Some(tenant_id), &[], Some(body)).await;
            got.status
        }
    };
    let row = |id: String| {
        let app = &app;
        async move {
            let rows = deliveries(app, t, "").await;
            rows.into_iter().find(|r| r["id"] == json!(id)).unwrap()
        }
    };

    // 警報の行に結果は書けず、呼び出しの行に「止めた」は書けない
    let alarm_id = test("seat-alarm-test").await;
    let call_id = test("test-fcm").await;
    let untouched = [row(alarm_id.clone()).await, row(call_id.clone()).await];
    for event in events {
        assert_eq!(put(t, me, &alarm_id, event, 0).await, 404, "{event}");
        for (tenant_id, device_id) in [(t, peer), (other, me), (other, foreign)] {
            assert_eq!(put(tenant_id, device_id, &call_id, event, 0).await, 404);
        }
    }
    assert_eq!(put(t, me, &call_id, "stopped", 0).await, 404);
    assert_eq!(
        untouched,
        [row(alarm_id).await, row(call_id).await],
        "404 のときは何も書かない"
    );

    for event in events {
        let id = test("test-fcm").await;
        assert_eq!(put(t, me, &id, "received", 2_000).await, 204);
        assert_eq!(put(t, me, &id, event, 1_000).await, 204);
        // 二度目は 204 で、書き換えない
        for again in events {
            assert_eq!(put(t, me, &id, again, 0).await, 204);
        }
        let r = row(id).await;
        assert_eq!(r["result"], event);
        assert_eq!(r["received_at"], "2026-10-28T01:29:58Z");
        assert_eq!(r["stopped_at"], "2026-10-28T01:29:59Z");
    }
    assert!(app.logs().is_empty());
}

/// 記録の行を作れなくても呼び出しは送る (`delivery_id`・`delivery_room_id` 無し)
#[tokio::test]
async fn calls_are_sent_even_if_the_record_fails() {
    let t = tenant().await;
    let fcm = Arc::new(FakeFcm::default());
    let app = build_full(
        support::client_as(support::READ_ONLY_ROLE).await,
        None,
        Some(fcm.clone() as SharedFcm),
        Some(SECRET),
    );
    let token = tok("p-");
    let id = phone(t, &token).await;
    let body = json!({ "rooms": [{ "room_id": "r1", "tenant_id": t }], "new_room_id": "r1" });
    let got = post(&app, NOTIFY_CALL, None, Some(SECRET), body).await;
    assert_eq!(
        (got.status, got.json()),
        (200, json!({ "sent": 1, "skipped": 0, "errors": 0 }))
    );
    for uri in [
        format!("/api/devices/{id}/test-fcm"),
        "/api/devices/test-fcm-all".to_owned(),
    ] {
        assert_eq!(post(&app, &uri, Some(t), None, json!({})).await.status, 200);
    }
    let sent = fcm.to(&token);
    assert_eq!(sent.len(), 3);
    for d in sent {
        for key in ["delivery_id", "delivery_room_id", "caller"] {
            assert!(!d.contains_key(key));
        }
    }
    let failed = |l: &&String| l.starts_with("devices: seat alarm record failed: db (");
    assert_eq!(app.logs().iter().filter(failed).count(), 3);
}

/// (uri, テナント, X-Internal-Secret, 本文, ログの段の名前)
type Case = (
    String,
    Option<Uuid>,
    Option<&'static str>,
    Value,
    &'static str,
);

#[tokio::test]
async fn db_failures_are_500_with_fixed_logs() {
    let fcm = Arc::new(FakeFcm::default());
    let app = build_full(
        broken_client().await,
        None,
        Some(fcm as SharedFcm),
        Some(SECRET),
    );
    let t = Uuid::new_v4();
    let id = Uuid::new_v4();
    let cases: Vec<Case> = vec![
        (
            "/api/devices/fcm-notify-call".into(),
            None,
            Some(SECRET),
            json!({ "room_ids": ["r"] }),
            "fcm notify call",
        ),
        (
            "/api/devices/fcm-dismiss-test".into(),
            None,
            None,
            json!({ "device_id": id }),
            "fcm dismiss test",
        ),
        (
            "/api/devices/test-fcm-all-exclude".into(),
            None,
            Some(SECRET),
            json!({}),
            "test fcm all exclude",
        ),
        (
            "/api/devices/trigger-update-dev".into(),
            None,
            Some(SECRET),
            json!({}),
            "trigger update dev",
        ),
        (
            format!("/api/devices/{id}/test-fcm"),
            Some(t),
            None,
            json!({}),
            "test fcm",
        ),
        (
            "/api/devices/test-fcm-all".into(),
            Some(t),
            None,
            json!({}),
            "test fcm all",
        ),
        (
            "/api/devices/trigger-update".into(),
            Some(t),
            None,
            json!({}),
            "trigger update",
        ),
        (
            "/api/devices/seat-alarm-notify".into(),
            None,
            Some(SECRET),
            json!({ "tenant_id": t, "seat_id": "alarm-0", "active": true, "at": 1 }),
            "seat alarm start",
        ),
        (
            "/api/devices/seat-alarm-notify".into(),
            None,
            Some(SECRET),
            json!({ "tenant_id": t, "seat_id": "alarm-0", "active": false, "at": 1 }),
            "seat alarm stop",
        ),
        (
            format!("/api/devices/{id}/seat-alarm-test"),
            Some(t),
            None,
            json!({}),
            "seat alarm test",
        ),
        (
            "/api/devices/seat-alarm-stop".into(),
            Some(t),
            None,
            json!({}),
            "seat alarm stop all",
        ),
    ];
    for (uri, tenant_id, secret, body, stage) in cases {
        let got = post(&app, &uri, tenant_id, secret, body).await;
        assert_eq!(got.status, 500, "{stage}");
        assert!(
            app.logs()
                .iter()
                .any(|l| l.starts_with(&format!("devices: {stage} failed: db ("))),
            "{stage} のログ"
        );
    }
    support::assert_logs_clean(&app, &[id.to_string(), t.to_string()]);
}
