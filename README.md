# alc-devices-worker

alc の端末の登録・管理の Cloudflare Worker `alc-devices`。rust-alc-api (Cloud Run) の `crates/alc-devices` を移したもの
(W6b、Refs ippoan/rust-alc-api#680)。型は ippoan/alc-people-worker と同じ。呼び手は auth-worker の Service Binding だけ。

## 口 (path・method・JSON の形・status は rust-alc-api と同じ)

管理画面 (`X-Tenant-ID` 必須):

| path | method | 中身 |
|---|---|---|
| `/api/devices` | GET | 端末の一覧 (作成の新しい順) |
| `/api/devices/pending` | GET | 承認待ちの登録 (自分のテナントとテナント未定、期限内) |
| `/api/devices/register/create-token` | POST | URL の登録のコード (24 時間) と URL |
| `/api/devices/register/create-permanent-qr` | POST | QR 永久の登録のコード |
| `/api/devices/register/create-device-owner-token` | POST | Device Owner の登録のコード |
| `/api/devices/approve/{id}`・`/api/devices/approve-by-code/{code}` | POST | 承認 (端末を作り、登録を approved に) |
| `/api/devices/reject/{id}`・`/disable/{id}`・`/enable/{id}` | POST | 却下・停止・再開 (204。無ければ 404) |
| `/api/devices/{id}` | DELETE | 削除 (204。無ければ 404) |
| `/api/devices/{id}/call-settings` | PUT | 着信の設定 (204) |

端末 (テナントは端末の ID から引く):

| path | method | 中身 |
|---|---|---|
| `/api/devices/register/request` | POST | QR 一時の登録の申請 (10 分) |
| `/api/devices/register/status/{code}` | GET | 登録の状態 (approved までは端末・テナントを返さない) |
| `/api/devices/register/claim` | POST | 受け取り (URL・Device Owner は即登録、QR 永久は承認待ち) |
| `/api/devices/settings/{device_id}` | GET | 端末の設定 (`X-Device-Token` を照合) |
| `/api/devices/register-fcm-token`・`update-last-login`・`report-version`・`report-watchdog` | PUT | 端末からの更新 (204) |

内部: `GET /api/internal/devices/{device_id}/pairing-tenant` — 有効な端末のテナント (auth-worker の device credential 発行)。

再ペアリング (W6b-b): `POST /api/devices/re-pair` (端末) と `POST /api/devices/{id}/authorize-repair` (管理画面)。

FCM で端末に送る口 (W6b-c、`crates/devices/src/notify.rs`):

| 口 | method | 中身 |
|---|---|---|
| `/api/devices/fcm-notify-call` | POST | 着信の通知 (`X-Internal-Secret`)。`new_room_id` の部屋と同じテナントの端末には、呼んでいる乗務員 `caller` (「営業所 氏名」) を添える |
| `/api/devices/fcm-dismiss-test` | POST | 試験の通知を閉じる (端末のテナントのほかの端末へ) |
| `/api/devices/test-fcm-all-exclude` | POST | 試験の送信 (`X-Internal-Secret`) |
| `/api/devices/trigger-update-dev` | POST | dev 端末の OTA (`X-Internal-Secret`) |
| `/api/devices/{id}/test-fcm`・`/api/devices/test-fcm-all` | POST | 管理画面の試験の送信 |
| `/api/devices/trigger-update` | POST | 管理画面の OTA |
| `/api/devices/seat-alarm-notify` | POST | 席の警報の開始・停止 (`X-Internal-Secret`。cf-alc-recorder だけ) |
| `/api/devices/{id}/seat-alarm-test` | POST | 管理画面から 1 台だけ席の警報を試す |
| `/api/devices/seat-alarm-stop` | POST | 管理画面からテナントの携帯の警報を全部止める |
| `/api/devices/seat-alarm-receipt` | PUT | 携帯からの「届いた」「止めた」と、呼び出しの結果 (`answered`・`answered_elsewhere`・`rejected`・`missed`・`gone`)。テナント・端末・行・種類が合わなければ 404 |
| `/api/devices/seat-alarm-deliveries` | GET | 席の警報と IT点呼の呼び出しを送った記録 (送った時刻の新しい順、`?limit=` は種類 (`kind`) ごとの件数) |

着信の設定 (`call-settings`) を保存すると、端末に `settings_changed` を送る。

## 開発

`CLAUDE.md` のコマンドを参照。デプロイは `.github/workflows/deploy.yml` (main = staging、タグ `v*` = 本番)。
