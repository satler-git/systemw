# Harmion Extension (`ext-harmion`) 契約メモ

更新日: 2026-12-20
状態: Phase 2 着手前の契約確定版（実装の進捗に応じて更新）
対象: `systemw-ext-harmion` / `systemw-harmion-sdk` / `[ext.harmion]` / Phase 3 の health 駆動移管

`systemw.md` §8 の実装契約と、設計判断の記録。Harmion 側 API の正本は Harmion リポジトリの
`docs/core/app-api.md` / `docs/core/frontier-api.md` / `contracts/interpreter-v1.md` など。

---

## 1. スコープと依存

- Phase 2 で実装するのは **`harmion:content`** と **`harmion:subscribe`（TriggerSource）**。
- **Interpreter (`harmion:interpreter` / `call` / `provide` / Provider WS) は保留**。Phase 2 では
  WIT・grant・Provider 登録・ルーティングを実装しない。将来の設計変更を待つ。
- systemw コア（domain / protocol / runtime / store / cluster / node）は Harmion に依存しない。
  Harmion 型が入るのは `systemw-ext-harmion` の内側だけ。
- `systemw-ext-harmion` は **`harmion-client` を固定 rev の git 依存**で取り込む。
  - `harmion-client` は Harmion workspace 内の `publish = false` クレートで、workspace 内 path 依存を持つ。
    systemw から git 依存で解決できることを CI で確認し、固定 rev と `Cargo.lock` で再現性を保つ。
  - 破壊的変更は当面予定していないが、rev 更新時に `harmion-protocol` の型・API 差分を確認する。
  - Harmion 側で `harmion-client` の frontier / frontier-wait ラッパー、構造化エラー、型付きビュー
    アクセサを実装中。整備後に systemw 側の固定 rev を更新する。
- ゲスト SDK `systemw-harmion-sdk` は `harmion-client` に依存せず、systemw が定義する `harmion:*` WIT
  だけを扱う。

---

## 2. 権限・資格情報・再認可

### 2.1 要求する grant

- 当面要求する権限は **`read:all` / `write:all`**（`manage_apps` / `manage_nodes` は要求しない）。
  - インスタンスごとの kind・属性 namespace の絞り込みは `ext-harmion` がソフトウェア側で強制する。
  - 当面 `call` / `provide` / `provide_names` は要求しない（Interpreter 保留のため）。
- 将来 Interpreter を追加するときは `call` / `provide` の grant 追加が必要になる。
  - grant 変更で既存の credential / OAuth family は失効するため、**ノードごとに所有者の再認可が必要**。
    この運用は受け入れる。
- 1 ノードにつき 1 つの Harmion App 資格情報を `ext-harmion` が共有する（ノードローカル、ノード間で同期しない）。
  - 既定の表示名は `systemw`。loopback callback は接続開始 CLI が一時ポートで用意し、認可フローごとに使う。
    所有者の承認画面に出る名前は固定する。
- 資格情報と OAuth トークンは systemw のノードローカル Secret Store に暗号化保存する。
  - `StateBundle`、Raft ログ、TOML、管理 API 応答、ログへ出さない。
  - `ConnectionInfo` の `cluster_id` / `node_id` / 証明書指紋と資格情報を紐づけ、不一致なら破棄して再認可要求。

### 2.2 トークン更新と再認可

- Access token は最長 10 分。通常の refresh は自動で行う。
  - ノードごとに単一の single-flight 管理者を置き、ローテーション後の token を応答受領後すぐ原子的に永続化する。
  - 応答喪失時は 120 秒以内の旧 refresh token 再送猶予を利用して再試行する。並行 refresh をしない。
  - `OAuthTokens` の生値はログ・Debug・エラーに含めない。
- Refresh token family は初回発行から最長 30 日。失効または `invalid_grant` は再認可が必要。
- **再認可フロー**:
  1. `connect-start`（systemw が必要な grant / callback / PKCE を提示）
  2. 所有者が Harmion 管理 UI または `harmion connect-approve` で承認
  3. `connect-status` → `connect-complete` で新トークンを受け取る
- **自動化の範囲**:
  - systemw は `connect-approve` を代行しない（所有者操作）。
  - 再認可（`connect-start`）は自動では開始しない。接続失効・refresh 失敗を検知したら unhealthy にして
    「再認可が必要」と表示し、所有者が明示的に CLI 操作したときだけフローを開始する。
  - Access token の通常 refresh は「再認可」ではないため自動で行う。
- 失効・失敗時の対応:
  - 401 は single-flight refresh を 1 回試す。`invalid_grant` / refresh 不能なら再認可要求。
  - 403 は grant 不足・縮小として unhealthy。
  - Android は Kotlin ホスト / Bound Service / Harmion SDK から接続情報・トークンを受け渡す。
    refresh の責任所在（Kotlin か Rust か）は FFI 設計時に決めるが、トークン更新経路は単一にする。

---

## 3. `harmion:content`（WIT `@0.1.0`）

### 3.1 含める操作

ゲストに検索・一括保存・バイナリ原本も含めて提供する（制限しない）。

- Query / Get（読み取り、編集トークン付き／表示専用）
- Save / Delete / 競合取得・解決
- Search（`search` / 検索カーソル）
- `save-batch`（原子的な一括保存。単件へ勝手に分割しない）
- 画像原本（`original-prepare` / `original-commit` / `original-open` 相当のバイナリ API）
- 競合詳細・検査（必要なものを WIT に写す）

`save-batch` は旧ノード互換のための制限を設けない（V1 のみのノードは対象外）。
機能差は Harmion の `capabilities` で確認し、非対応時は明示エラーにする。

### 3.2 型とゲスト向け表現

- Content ID など 32 バイト ID は `list<u8>`。
- `created_at` / `updated_at` は `s64`（Unix epoch マイクロ秒）。
- 編集トークンは**可変長の不透明バイト列**。32 バイト固定と仮定しない。
- `body_update_id` は明示的に返す。保存結果の `update_id` と区別し、購読通知・取得結果の照合や
  冪等化には `body_update_id` を使う。
- ゲストが使いやすいよう、`systemw-harmion-sdk` が型付きラッパー・Query AST・編集トークン保持・
  冪等化ヘルパを提供する。
- WIT パッケージ名・バージョンは `harmion:content@0.1.0`。

### 3.3 編集トークン

- **常に V2（`x-harmion-edit-token-format: 2`）を要求する**。V1 しか使えないノードは対象外。
- ただし現行 Harmion は basis が 125 件を超える Content では 32 バイトの V1 トークンにフォールバックする。
  これは旧ノード対応ではなく現行挙動なので、**V1 フォールバックの 32 バイトトークンも受理**し、
  長さで V1/V2 を判別しない。
- V2 を含む編集トークンは Harmion ノードローカル鍵で封じられ、**別 Harmion ノードでは無効**。
  systemw のノード移管後は再利用できない。410 `token_expired` は `get` で取り直す。
- 編集トークンを版 ID として使わない。長期間 KV に保存して使い回さない（編集直前に取得し直す）。

### 3.4 冪等性・失敗

- `save` は `request_id` で冪等。応答喪失時の再送は同じ `request_id` を使う。
- `save-batch` は全件を単一トランザクションで評価し、途中で失敗したら全却下。単件へ分割しない。
- エラーはゲスト向けに安定した分類へ写す:
  認証不能・要再認可 / 権限なし / 見つからない / 入力不正 / 編集トークン期限切れ /
  競合 / 応答サイズ超過 / 容量・レート / 一時的利用不能 / タイムアウト。
  本文・トークン・Secret を含めない。
- Harmion の上限（要求 1 MiB、応答 8 MiB、Content 1 MiB、原本 10 MiB 等）は
  事前検査と runtime 側上限に反映し、途中で切り捨てない。

---

## 4. `harmion:subscribe`（TriggerSource）

- 当面は **`instance.toml` の `[ext.harmion]` に静的に購読条件を書く**形で始める。
  - 条件の具体的な TOML スキーマと、変更時にゲストを呼ぶ専用 trigger export の名前・バージョンは
    WIT 詳細設計で提示する。
  - ゲストが能動的に購読を開始・終了する WIT API は当面設けない（ホスト管理の TriggerSource のみ）。
    ユースケース上必要になれば追加する。
- ホストの TriggerSource が Harmion の `subscribe` / `resume` / `unsubscribe` を回す。
  - 初期スナップショットは状態同期用。**副作用のある通常トリガーを初期スナップショット全件で発火させない**。
    ゲストへ渡す場合は `snapshot` フラグ付きの同期イベントにする。
  - 通常のトリガー発火は `changes` のみ。
- 購読状態は**メモリのみ**（プロセス内）。`SubscriptionCache` は使わない。
  - 再起動・ノード移管後は新規に `subscribe` して初期スナップショットからやり直す。
  - ゲストは `body_update_id` などの版 ID を KV に記録して冪等化する。
  - 初期スナップショットの再送で二重処理しないよう、`systemw-harmion-sdk` の冪等化ヘルパを提供する。
- Harmion の `reset_required` / grant 変更 / 資格情報失効 / `idle` をホストで処理し、
  再購読・unhealthy・再認可要求を適切に切り替える。
- Harmion の購読上限（同時 16、購読あたり可視 Content 10 万、変更履歴 4096、無通信 5 分）を
  超える場合の方針は実装時に明示エラー・再購読で扱う。

---

## 5. Interpreter（保留）

- Phase 2 では次を実装しない:
  - `harmion:interpreter` WIT
  - `call` / `provide` / `provide_names` grant
  - Provider 登録、Provider WS 接続、`interpreter.invoke` の受付・ルーティング
  - ゲストからの Harmion Interpreter 呼び出し
- 将来の設計変更後に別契約として詰める。追加時に grant 拡大とノードごとの再認可が必要になる。

---

## 6. Health と実行不能時の扱い・移管（Phase 2 / Phase 3）

### 6.1 `ext-harmion` が返す health

- `ok`
- `reauth_required`（refresh 失敗、family 失効、`invalid_grant`）
- `token_invalid`（401 など）
- `grant_missing` / `grant_narrowed`
- `harmion_unreachable` / 接続情報・証明書不一致
- など、機械可読な理由を返す。

`ext-harmion` は移管・スケジューリングの判断を持たない。health と配置判定だけを提供する。

### 6.2 Phase 2（単体ノード）

- unhealthy のノードでは、Harmion 依存インスタンスの新規配置と `Prepare` を拒否する。
- 稼働中のインスタンスは停止しない。Harmion を呼ぶトリガー実行だけを
  `reauth_required` 等の typed error で失敗させる。
- 単体ノードには移管先がないため、自動移管は行わない。再認可後に health を戻し、次のトリガーから再開する。
- `connect-start` の自動開始はしない（§2.2）。

### 6.3 Phase 3（マルチノード）: 健康なノードへの移管

方針: **「Harmion を扱える別ノードへ systemw インスタンスの実行を移す」**。

- 移せるのは systemw のインスタンス（KV 状態・所有権・トリガー実行）だけ。ローカル Harmion デーモンや
  そのデータは移さない。
- 移管先 B の必要条件:
  - B 自身のローカル Harmion に有効な grant / OAuth 資格情報がある（資格情報はノードローカル）
  - B の Harmion が A と同じ Harmion クラスタに属し、A から同期可能（`strict` では frontier-wait が成功する）
  - B で `ext-harmion` が healthy
- 動き:
  1. A の health 悪化を検知
  2. A で対象インスタンスの新規トリガー受付を止め、実行中を完了／ドレイン
  3. 他の Active ノードから healthy な `ext-harmion` を持つ B を選ぶ
  4. 通常の Graceful Handoff を実行（`strict` は frontier 待機を含む）
  5. 所有権 Commit 後、B で再開
  6. healthy な移管先がなければ A で unhealthy のまま停止・再認可待ち
- 移管しても解決しないケース:
  - クラスタに他の健全ノードがない
  - Harmion 自体がダウンしている、または全ノードで grant が失効している
  - B に grant / トークンがない（B での再認可が必要）
- 役割分担:
  - `ext-harmion`: health 理由を返し、配置判定で拒否する（変更は小さい）
  - systemw ノード／クラスタ（Phase 3）: health に基づく配置制約、新規トリガー停止、移管先選択、
    Graceful Handoff、クールダウンによるピンポン防止
- Phase 2 では health 報告と配置拒否までを実装する。Phase 3 でまず手動移管、その後必要なら
  クールダウン付き自動移管を追加する（自動化の開始時期・条件は Phase 3 の設計時に確定）。

---

## 7. フロンティア・移管フック（Phase 3 向け設計）

Harmion 側の `POST /app/v1/frontier` / `frontier-wait` は Harmion `ad37357` で実装済み
（正本: Harmion `docs/core/frontier-api.md`）。

- `strict`:
  - `on_freeze` はゲストの最終 checkpoint と Harmion への全書き込み完了後に現在フロンティアを取得し、
    `ext_state` に保存する。
  - `on_before_resume` は `frontier-wait` を移管全体・HTTP プロキシホールド予算（目安 5〜10 秒）以内で呼ぶ。
  - タイムアウト、404（未知・退役 Peer）、409（旧 epoch）、429（容量超過）、不正フロンティアは
    Raft Commit 前に移管を中止する（FAIL CLOSED）。
  - `ext_state` はバージョン付き固定長エンコード（例: ヘッダ + 72 バイト）を提案。形式は実装時に確定。
- `optimistic`: フロンティア待機はしない。§8.4 の KV/Content ID 規約を使う。
- `bounded-lease`: 待機するかは未決（推奨: `strict` のみ必須、`bounded-lease` は待たない）。
- `Prepare` の先行待機（温め）は任意。必須の安全条件ではない。
- 詳細な要求・エラーは [harmion-frontier-api.md](harmion-frontier-api.md) を参照。

---

## 8. 決定・委任事項と残課題

### 8.1 決定・委任済み（Phase 2）

- **WIT 詳細設計**: 上記の方針（`harmion:content@0.1.0`、ID/時刻/編集トークン/`body_update_id`、
  操作範囲）に沿って、関数シグネチャ・エラー型・Search 型・画像原本の受け渡し・`[ext.harmion]` の
  TOML スキーマ・Subscribe trigger export の名前とバージョンを systemw 側で決めて実装する。
- **App 名・接続詳細**: 表示名は `systemw`、1 ノード 1 資格情報、loopback callback は CLI が一時ポートで用意。
- **アクセス不能時のゲスト挙動**: インスタンスは停止せず、Harmion を呼ぶトリガー実行だけを
  `reauth_required` 等の typed error で失敗させる。health は unhealthy になり、配置・`Prepare` を拒否する。
  再認可は自動開始しない。

### 8.2 残課題（Phase 2 を止めない）

1. **Frontier / 移管ポリシー**: `bounded-lease` で frontier を待つか、`ext_state` のエンコード形式、
   `strict` で `ext_state` 欠落・不正時の FAIL CLOSED 扱い、`Prepare` 温め待機の有無。
2. **Phase 3 health 駆動移管**: まず手動移管だけにするか、最初から自動移管（クールダウン付き）も入れるか。
   health 状態をノード間でどう共有するか。移管先がないときのインスタンス状態。
3. **Interpreter 将来契約**: `harmion:interpreter` WIT、`call` / `provide` grant、Provider 名とルーティング、
   Provider WS の再接続・タイムアウト・キャンセル。追加時の grant 再認可を許容する。
4. **Harmion 側の進行待ち**: `harmion-client` の frontier ラッパー、構造化エラー
   （`token_expired` / `frontier_epoch_mismatch` / `frontier_capacity` など）、型付き `ReadView` / `SaveResult`、
   2 ノード同期・OAuth 短縮テスト環境。整備後に git 固定 rev を更新する。
5. **任意改善**: OAuth family の残り期限を Harmion の connect-complete / refresh 応答へ追加するか
   （なくても systemw 側で初回認可時刻を記録できる）。
