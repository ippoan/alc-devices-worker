//! 会社の携帯の台帳と対処の記録を、口から実 DB まで通す (接続は本番と同じ `alc_api_rt`)

mod support;

use serde_json::{json, Value};
use support::{app, assert_logs_clean, broken_client, build, call, call_with, tenant};
use uuid::Uuid;

const NUMBER: &str = "09000000000";

fn state(key: char, over: Value) -> Value {
    let mut v = json!({
        "device_key": key.to_string().repeat(64), "phone_number": null, "model": "SHV43", "os_version": "10",
        "build": "03.00.08", "manager_version": "9.18.0.21", "redirect_set": false, "wifi_connected": false,
    });
    for (k, x) in over.as_object().unwrap() {
        v[k] = x.clone();
    }
    v
}

async fn kinds(app: &support::App, t: Uuid, id: &str) -> Vec<Value> {
    let got = call(
        app,
        "GET",
        &format!("/api/company-phones/{id}/events"),
        Some(t),
        None,
    )
    .await;
    assert_eq!(got.status, 200);
    let mut v = got.json().as_array().unwrap().clone();
    v.reverse();
    v
}

#[tokio::test]
async fn records_what_changed_since_the_last_time() {
    let (app, t) = (app().await, tenant().await);
    let kiosk = [("X-Device-Id", "kiosk-1")];
    let first = call_with(
        &app,
        "POST",
        "/api/company-phones",
        Some(t),
        &kiosk,
        Some(state(
            'a',
            json!({"connected": true, "phone_number": NUMBER}),
        )),
    )
    .await;
    assert_eq!(first.status, 200);
    let id = first.json()["id"].as_str().unwrap().to_owned();

    // つないだまま更新・設定して読み直す。電話番号を送らなくても消えない
    let now = json!({"manager_version": "10.6.0.6", "redirect_set": true, "wifi_connected": true, "build": "03.00.09"});
    for _ in 0..2 {
        let got = call(
            &app,
            "POST",
            "/api/company-phones",
            Some(t),
            Some(state('a', now.clone())),
        )
        .await;
        assert_eq!(got.status, 200);
        assert_eq!(got.json()["id"], id.as_str());
        assert_eq!(got.json()["phone_number"], NUMBER);
        assert_eq!(got.json()["manager_version"], "10.6.0.6");
    }

    for (body, status) in [
        (
            json!({"kind": "synced", "detail": "2026/12/23 12:59:26"}),
            204,
        ),
        (
            json!({"kind": "memo", "detail": "  画面割れ。交換予定 "}),
            204,
        ),
        (json!({"kind": "debugging_off"}), 204),
        (json!({"kind": "memo", "detail": "  "}), 400),
        (json!({"kind": "memo"}), 400),
        (json!({"kind": "memo", "detail": "あ".repeat(501)}), 400),
        (json!({"kind": "connected"}), 422),
    ] {
        let got = call(
            &app,
            "POST",
            &format!("/api/company-phones/{id}/events"),
            Some(t),
            Some(body),
        )
        .await;
        assert_eq!(got.status, status);
    }

    let ev = kinds(&app, t, &id).await;
    let of = |i: usize, k: &str| ev[i][k].clone();
    assert_eq!(
        ev.iter()
            .map(|e| e["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "connected",
            "os_updated",
            "manager_updated",
            "redirect_set",
            "wifi_connected",
            "synced",
            "memo",
            "debugging_off"
        ],
        "2 回目の読み直しでは増えない"
    );
    assert_eq!(of(1, "before_value"), "Android 10 / 03.00.08");
    assert_eq!(of(1, "after_value"), "Android 10 / 03.00.09");
    assert_eq!(
        (of(2, "before_value"), of(2, "after_value")),
        (json!("9.18.0.21"), json!("10.6.0.6"))
    );
    assert_eq!(of(6, "detail"), "画面割れ。交換予定");

    let device: Option<String> = support::admin()
        .await
        .query_one(
            "SELECT device_id FROM alc_api.company_phone_events WHERE tenant_id = $1 AND kind = 'connected'",
            &[&t],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(device.as_deref(), Some("kiosk-1"));
    assert_logs_clean(&app, &[NUMBER.into(), id]);
}

#[tokio::test]
async fn other_tenant_sees_and_writes_nothing() {
    let (app, a, b) = (app().await, tenant().await, tenant().await);
    let bad_device = [("X-Device-Id", "だめ")];
    let got = call_with(
        &app,
        "POST",
        "/api/company-phones",
        Some(a),
        &bad_device,
        Some(state('b', json!({"connected": true}))),
    )
    .await;
    let id = got.json()["id"].as_str().unwrap().to_owned();
    // 同じ携帯でも会社が違えば別の行
    let other = call(
        &app,
        "POST",
        "/api/company-phones",
        Some(b),
        Some(state('b', json!({}))),
    )
    .await;
    assert_ne!(other.json()["id"], id.as_str());

    let events = format!("/api/company-phones/{id}/events");
    assert_eq!(
        call(&app, "GET", &events, Some(b), None).await.json(),
        json!([])
    );
    let memo = Some(json!({"kind": "memo", "detail": "x"}));
    assert_eq!(call(&app, "POST", &events, Some(b), memo).await.status, 404);
    assert_eq!(kinds(&app, a, &id).await.len(), 1);
    let list = call(&app, "GET", "/api/company-phones", Some(a), None)
        .await
        .json();
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(
        call(&app, "GET", "/api/company-phones", None, None)
            .await
            .status,
        401
    );
}

#[tokio::test]
async fn rejects_values_the_table_would_reject() {
    let (app, t) = (app().await, tenant().await);
    for over in [
        json!({"device_key": "short"}),
        json!({"device_key": "G".repeat(64)}),
        json!({"phone_number": "090-0000-0000"}),
        json!({"phone_number": "123"}),
        json!({"model": ""}),
        json!({"os_version": "1".repeat(33)}),
        json!({"build": "1".repeat(129)}),
        json!({"manager_version": "1".repeat(65)}),
    ] {
        let got = call(
            &app,
            "POST",
            "/api/company-phones",
            Some(t),
            Some(state('c', over)),
        )
        .await;
        assert_eq!(got.status, 400);
    }
    // 上限いっぱいの版の変化も記録できる
    let long = json!({"os_version": "1".repeat(32), "build": "2".repeat(128)});
    for over in [json!({}), long] {
        assert_eq!(
            call(
                &app,
                "POST",
                "/api/company-phones",
                Some(t),
                Some(state('c', over))
            )
            .await
            .status,
            200
        );
    }
}

#[tokio::test]
async fn database_failure_is_500_with_a_fixed_log() {
    let t = tenant().await;
    let events = format!("/api/company-phones/{}/events", Uuid::new_v4());
    for (method, uri, body) in [
        ("GET", "/api/company-phones", None),
        ("POST", "/api/company-phones", Some(state('d', json!({})))),
        ("GET", events.as_str(), None),
        ("POST", events.as_str(), Some(json!({"kind": "synced"}))),
    ] {
        let app = build(broken_client().await);
        assert_eq!(call(&app, method, uri, Some(t), body).await.status, 500);
        assert_eq!(app.logs().len(), 1);
        assert_logs_clean(&app, &[]);
    }
}
