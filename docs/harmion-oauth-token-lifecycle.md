# Harmion OAuth Refresh Token Family 30日固定 — 調査メモ

更新日: 2026-12-19
目的: `systemw` の `ext-harmion` が各ノードで Harmion App API の資格情報を長期運用する際の制約と、将来の改善案検討用の周辺情報。

現時点の運用方針: **30日ごとの再認可で進める**。ただし常設 Linux ノードを長期間アクセスせずに使う場合に困るため、将来の改善を検討する。

---

## 1. 確認した事実

### 1.1 トークンと期限の定数

Harmion ノード実装 `crates/node/src/oauth.rs`:

- `FAMILY_TTL = 30 * 24 * 60 * 60 * SECOND`（30日、[oauth.rs:19]）
- `ACCESS_TTL_SECONDS = 10 * 60`（access token は最長10分）
- `REFRESH_REPLAY_GRACE = 120 * SECOND`（refresh token ローテーション直後の再送猶予）
- `CODE_TTL = 60 * SECOND`（認可コード）
- `PENDING_TTL = 5 * 60 * SECOND`（OAuth 承認待ち・接続要求の期限）
- `MAX_PENDING = 128`

### 1.2 発行と更新の挙動

- family の発行時、絶対期限は `now + FAMILY_TTL` を `app.expires_at` で上限を切った値（`issue_for_app_in_tx` 相当）。`connect` 完了時も同じ。
- `refresh` は新しい access/refresh token を発行するが、**family の期限は延長しない**。新しいトークンの期限は `family.expires_at.min(app.expires_at)`。
- refresh token は使用のたびにローテーションする。
  - 使用済み token の再送は、消費から120秒以内なら同じ family の別トークンとして発行され、family は失効しない
  - 120秒を超えた使用済み token の再送は再利用とみなされ、**その family の access token と refresh token が失効**する
- アプリ側の `expires_at` は `change-grants` で現在時刻から最大10年先まで更新できる（ManageApps と owner 承認が必要）。ただし既存 family の30日は延びない。新規認可で作る family も `app.expires_at` で切られるが、基本は `now + 30日` が上限になる。
- `revoke-self` / 管理操作 / アプリ失効で family は失効する。
- OAuth クライアント登録時に作られる内部アプリ行の初期 `expires_at` は `i64::MAX`（`register_client_in_tx`, [oauth.rs:186-210]）。

### 1.3 ノードごとに独立

- App の grant と OAuth 資格情報は**ノードローカル**で、同期しない。
- 同じ systemw アプリでも、各 Harmion ノードで個別に OAuth 認可（アプリ登録・所有者承認・family 発行）が必要。
- Android ノードと Linux ノードはそれぞれ別の App grant/family を持つ。

### 1.4 Android 側

- Android SDK は access/refresh token を Android Keystore の AES-GCM 鍵で暗号化し、アプリ専用領域（noBackupFilesDir 系）に保存する。
- access token 期限切れまたは 401 時に refresh を試み、失敗すると `reauthorize` として再承認 UI（ApprovalActivity）へ誘導する。
- 承認画面ではアプリの期限延長（30日 / 90日 / 1年）を選べるが、**family の30日は別**なので、90日/1年を選んでも refresh は30日で切れる。
- Android の再認可は端末上の承認 UI が必要。長期間放置した端末では、利用再開時に再承認を求められる。

### 1.5 Linux / ヘッドレス環境

- 再認可は以下のどちらか:
  - OAuth Authorization Code + PKCE（ブラウザで `oauth-consent` 等を通す）
  - 統合接続フロー: アプリが `connect-start`（PKCE、5分有効の接続要求）→ 所有者が管理 UI または `harmion connect-approve <connection_id>` で承認（owner credential、owner enforcement 時は R2 署名）→ アプリが `connect-status` / `connect-complete` で新しい family とトークンを受け取る
- `connect-start` の承認はブラウザ不要にできるが、**所有者の承認操作は必須**で、30日ごとに繰り返す必要がある。
- `harmion` CLI には `connect-list` / `connect-approve` がある。CLI の `connect-approve` は `expires_at` を渡さないため、アプリ期限は既存値を維持する（新規 OAuth クライアントは `i64::MAX`）。期限を明示したい場合は管理 UI/API の `expires_at`（`ConnectionApproval` の任意フィールド）や `change-grants` を使う。
- systemw は Manage* を持たないため、`change-grants` による延長や承認操作を自律実行できない。所有者による再認可が必要。

### 1.6 複数プロセス・再起動時の注意

- refresh token は使用ごとにローテーションするため、同じ family を使って同じノードの複数プロセスが同時に refresh すると、古い token の再利用（120秒超）で family 全体が失効し得る。
- systemw はノードごとに単一のトークン管理者を置き、refresh の single-flight、ローテーション後のトークンの原子的永続化、応答喪失時の120秒猶予内の再試行を実装する必要がある。
- ノード再起動・サスペンドで refresh 応答を取りこぼした場合も、保存済みの旧 token で120秒以内に再試行できる。永続化は新トークン受領後速やかに行う。

---

## 2. 現行運用（再認可方式）の要件

- ノードごとに OAuth 認可を保持する（Secret Store に暗号化保存）。
- 期限切れ・401 検出時:
  - `ext-harmion` の健康状態を unhealthy にし、そのノードでの Harmion 連携インスタンスの配置・移管を `Prepare` で拒否する
  - systemw CLI で再認可フロー（`connect-start` → 所有者承認待ち → `connect-complete`）を案内するコマンドを用意する
- 30日ごとに所有者が各ノードで承認する運用を明記する。長期間使わないノードは利用再開時に再認可が必要。

---

## 3. 将来の改善案

### 案 A: sliding family expiry（推奨候補）

- refresh 成功時に family の期限を更新する。例:
  - 最終利用から30日のスライディング期限
  - 所有者が承認した `app.expires_at` を絶対上限とする
- 常時稼働ノードは定期的に refresh していれば再認可不要になる。30日以上アクセスしないノードは失効する。
- セキュリティ面: 盗まれた refresh token が使え続ける期間が延びる。ローテーションと再利用検出（既存）、app 失効、ノードローカルな資格情報保管が前提。必要ならアプリごとに ポリシー（固定30日 / sliding / 長期）を設ける。
- 実装変更は `oauth.rs` の family expiry 更新と、refresh 時の期限延長ロジック。既存の絶対上限（app.expires_at）は維持できる。

### 案 B: ノード長期 credential の追加

- OAuth の代わりに、systemw のようなローカル常駐アプリ向けの長期 credential（ノードの OS 保護ストア/Android Keystore に紐づく鍵、管理権限なし）を Harmion が発行する。
- ヘッドレス Linux 常設ノードと Android のオフライン運用に強い。
- 影響範囲: Harmion の認可主体・資格情報体系の追加、失効・ローテーション・監査の設計。systemw 以外のローカルアプリにも開くかは要検討。

### 案 C: 再認可の自動化支援

- Harmion 側に「所有者承認済みのアプリについて、新しい family を発行する refresh 延長」は案 A と同じ。
- 別案として、ヘッドレスノードで所有者が SSH 等から `harmion connect-approve` を実行しやすくする systemw CLI の補助（承認待ち connection_id の表示、QR/コピー可能な手順、承認期限の延長）を整備する。
- 根本的な30日制限は解消しないが、運用負担は下げられる。

### 判断ポイント

- 常設 Linux ノードを30日以上人間が触らずに動かし続けたいか
- 盗まれた refresh token の有効期間をどこまで許容するか
- Harmion の「全ノードで所有者が明示承認」という原則を、長期 credential でどう緩めるか

---

## 4. 参照

- `harmion/crates/node/src/oauth.rs`: 定数、family 発行、refresh ローテーション、再利用失効
- `harmion/docs/core/app-api.md` §6: OAuth 契約（access 10分、family 30日、refresh 回転、120秒猶予、`connect` フロー）
- `harmion/docs/apps/node/design.md` §8: 承認期限・family 期限・grant 変更
- `harmion/crates/node/src/connect.rs`: `connect` 承認と `issue_for_app_in_tx`
- `harmion/android/sdk/.../TokenStore.kt`, `SessionConnection.kt`: Android のトークン保管・refresh・reauthorize
- `harmion/apps/cli/src/cli.rs`: `connect-list`, `connect-approve`, `oauth-register`, `oauth-consent`, `change-grants`
