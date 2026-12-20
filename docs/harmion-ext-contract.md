# Harmion Extension (`ext-harmion`) 契約メモ

更新日: 2026-12-20
状態: Phase 2 実装・受入完了（詳細契約確定、実 Harmion で受入確認済み）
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
  - 現在の固定 rev は `536ae9df1341e88bf5ef9a6e273534f431f74052`。frontier / frontier-wait ラッパー、
    構造化エラー、型付きビューアクセサを含む。上流 API 変更時に互換性を確認して更新する。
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

### 3.5 `harmion:content@0.1.0` WIT 詳細

正本は `wit/deps/harmion-content.wit`。型の要点:

- ID（Content ID、Update ID、編集トークン）は `list<u8>`。Content ID / Update ID は 32 バイト、
  編集トークンは可変長（V2 は 32 バイト固定ではない）。空の編集トークンは表示専用の read view を表す。
- 時刻は `s64`（Unix epoch マイクロ秒）。
- 属性は `record attribute { namespace, key, value-json }` の列で返す。`value-json` は
  Harmion の `AttributeValue` を JSON 化したもので、数値は正確な10進を保つ。WIT に再帰型を
  持ち込まないための表現であり、SDK が `serde_json::Value` 相当へ変換する。
- `read-view` は `id` / `body` / `attributes` / `kinds` / `edit-token` / `created-at` /
  `updated-at` / `body-update-id` / `conflicts` / `deletion-conflict` を持つ。
  `body-update-id` と保存結果の `update-id` は別物として明示する。
- 保存コマンドは `save-command` variant（create / edit / resolve / delete / keep / restore /
  select / restore-from）。`field-value`（edit/create 用）と `field-change`
  （replaces 明示の resolve 用）を分ける。`save-batch` の操作は create / edit / delete のみで、
  それ以外は `invalid-request`。一括結果は操作ごとの `update-id` と `edit-token` を返す。
- 取得は `get` / `get-conflicts` / `query` / `query-next` / `search` / `search-next`。
  `edit-tokens: bool` が `false` の読み取りは表示専用で、`edit-token` を空にする。
  ホストは常に `x-harmion-edit-token-format: 2` を要求し、Harmion が basis > 125 で
  32 バイト V1 にフォールバックしたトークンもそのまま返す。
- 画像原本は `original-prepare`（最大 10 MiB を渡し、不透明な descriptor バイト列を得る）/
  `original-commit`（descriptor 群 + ページの保存）/ `original-open`（原本バイト列）を提供する。
- エラーは安定した `enum error`: `unauthenticated` / `reauth-required` / `forbidden` /
  `not-found` / `invalid-request` / `token-expired` / `cursor-expired` / `conflict` /
  `response-too-large` / `capacity` / `unavailable` / `timeout` / `unsupported`。
  本文・編集トークン・Secret はエラーに含めない。ホストは詳細をノードログに残してよいが、
  その場合も該当値を含めない。

### 3.6 Query / Subscribe 条件 JSON（`condition-json`）

WIT の `query` / `search` と `[ext.harmion.subscribe].condition_json` は、Harmion の
`Condition` を次の UTF-8 JSON で表す。SDK の Query AST はこの形を生成・検証する。

```json
{"type":"and","items":[...]}
{"type":"or","items":[...]}
{"type":"not","item":{...}}
{"type":"kind","name":"mote"}
{"type":"last-edited-at","operator":"lt","utc-micros":1766155539000000}
{"type":"attribute","namespace":"capture","key":"status","predicate":{...}}
{"type":"conflicted"}
```

- `last-edited-at.operator` は `lt` / `lte` / `gt` / `gte`。
- `attribute.predicate` は次のいずれか:
  - `{"type":"exists"}`
  - `{"type":"eq","value":<AttributeValue JSON>}`
  - `{"type":"compare","operator":"lt|lte|gt|gte","value":{"kind":"number","decimal":"9007199254740993"}}`
    または `{"kind":"string","value":"alpha"}`
  - `{"type":"contains","value":<AttributeValue JSON>}`
  - `{"type":"contains-any","values":[<AttributeValue>...]}` /
    `{"type":"contains-all","values":[<AttributeValue>...]}`
- 深さは最大 16、条件ノード総数は最大 128（Harmion の上限と同じ）。未知フィールド・未知の
  `type`・上限超過・数値の不正は `invalid-request`。

## 4. `harmion:subscribe@0.1.0`（TriggerSource）

- 当面は **`instance.toml` の `[ext.harmion]` に静的に購読条件を書く**形で始める。
  ゲストが能動的に購読を開始・終了する WIT API は当面設けない（ホスト管理の TriggerSource のみ）。
  ユースケース上必要になれば追加する。
- 正本は `wit/deps/harmion-subscribe.wit`。ゲストは `harmion:subscribe/trigger@0.1.0` の
  `handle: async func(event: event)` を export する。
- `event` は `snapshot: bool` / `snapshot-end: bool` / `reset: bool` /
  `sequence: u64` / `cursor: list<u8>` / `upserts: list<read-view>` /
  `removes: list<list<u8>>`。
  - 初期スナップショットは最大32件ごとの chunk を `snapshot = true`, `sequence = 0`,
    `removes = []` として渡す。通常の変更通知は `snapshot = false` で、`changes` の
    upsert/remove と `sequence` をそのまま渡す。
  - 初期スナップショットで通常の変更トリガーを発火させない。ゲストは snapshot イベントを
    状態同期にだけ使う。
  - スナップショットの最後に upsert が空でも `snapshot = true, snapshot-end = true` の
    完了イベントを1回渡す。カーソル喪失や5分無通信・保持上限超過時は
    `reset = true` のイベントを渡してから新規 `subscribe` を開始する。
  - ホストはゲストの `handle` 成功時だけカーソルと配信済み ID 集合を確定する。
    失敗・trap 時は同じイベントを再取得するよう `resume` を再試行し、
    トークン/バックオフで失敗を繰り返す場合は新規スナップショットへ戻す。
- 購読条件はインスタンスごとに1つで、`[ext.harmion.subscribe].condition_json` に書く。
  購読状態（購読 ID・カーソル・キャッシュ）はホストのメモリだけに置き、永続化・移管しない。
  `reset_required` / 資格情報失効 / grant 変更 / 5分無通信・保持上限超過では購読を破棄して
  `reset = true` を通知し、新規 `subscribe` からやり直す。ゲストは `body_update_id` 等を
  KV に記録して冪等化する。
  Harmion の `idle` はホストで処理し、必要なら `resume` を続ける。
- ゲストが能動的に購読を開始・終了する WIT API は設けない。`simple` は他のトリガーと併用できない
  ため、`harmion:subscribe/trigger` export も `simple` との併用を拒否する。

### 4.1 `[ext.harmion]` TOML スキーマ

インスタンスの `[ext.harmion]` テーブル。未知キーは拒否する。

```toml
[ext.harmion]
# 省略時は全 kind / 全属性名前空間。指定時はリストに含まれるものだけを許可する。
read_kinds = ["mote"]
write_kinds = ["srs"]
read_namespaces = ["mote"]
write_namespaces = ["srs"]

[ext.harmion.subscribe]
condition_json = '{"type":"kind","name":"mote"}'
```

- `read_kinds` / `write_kinds` / `read_namespaces` / `write_namespaces` は任意の文字列配列。
  空配列はその方向の権限を一切許可しない。`read_namespaces` は read view から対象外の属性を
  除外し、`write_namespaces` は対象外の属性への書き込みを拒否する。kind フィルタは Content の
  kind 集合が許可リストの部分集合であることを要求する。
- `subscribe` は任意。指定する場合は `condition_json` 必須で、コンポーネントは
  `harmion:subscribe/trigger@0.1.0` を export しなければならない。逆に export だけがあって
  `[ext.harmion.subscribe]` がないインスタンスは適用できない。
- `harmion:content/content@0.1.0` を import するコンポーネントは `[ext.harmion]` が必須で、
  ノードに `ext-harmion` が登録・healthy である必要がある。新規配置（`instance apply`）は
  unhealthy 時は拒否するが、稼働中インスタンスのトリガーは止めず、Harmion 呼び出しを
  typed error で失敗させる。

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
2. **Phase 3 health 駆動移管**: 決定・実装済み（[phase3.md §1](phase3.md)）。手動移管に加え、
   ローカル Extension health が Ready でない所有インスタンスを他ノードへ自動移管する。health は
   ノードローカルに主権があり、移管先は Prepare 時に自分の provisioning / health / Secret / node_types を確認する。
   移管先がなければ admission gate を閉じて停止し、health 回復で再開する。リバランス用クールダウンは未実装。
3. **Interpreter 将来契約**: `harmion:interpreter` WIT、`call` / `provide` grant、Provider 名とルーティング、
   Provider WS の再接続・タイムアウト・キャンセル。追加時の grant 再認可を許容する。
4. **Harmion 側の進行待ち**: 2 ノード同期・OAuth 短縮テスト環境。固定 rev は frontier ラッパー・
   構造化エラー・型付き `ReadView` / `SaveResult` を含む版に更新済み。
5. **任意改善**: OAuth family の残り期限を Harmion の connect-complete / refresh 応答へ追加するか
   （なくても systemw 側で初回認可時刻を記録できる）。

---

## 9. 実装・受入状況（2026-12-20）

### 9.1 実装

- `systemw-runtime`: `harmion:content` DTO と `ContentProvider`、`ContentError`、`Extension` の
  WIT 検証・能力登録・健康理由・TriggerSource、`harmion_host` の WIT 変換、Subscribe トリガー実行、
  単一ノード内部 HTTP ルーター（`InternalHttpRouter`、宛先 `<instance>.systemw.internal`、
  呼び出しチェーンによるループ検出とホップ上限）。
- `systemw-node`: Extension 登録、`[ext.*]` 解決と WIT ポリシー合成、`ContentProvider` の
  トリガーへの受け渡し、配置時の health 拒否、Subscribe TriggerSource の調停・停止、
  実行ごとの capability 登録（`register_capabilities`）、内部 HTTP のローカルインスタンスへのルーティング。
- `systemw-ext-harmion`: App API クライアント、Secret Store 資格情報、PKCE/OAuth connect フロー、
  access token の single-flight refresh、health 理由、`harmion:content` の主要操作と kind/namespace フィルタ、
  `harmion:subscribe` の Raw プロトコル購読（メモリ状態、snapshot/changes、ack 連動 cursor、backoff、reset、
  timeout 再購読）。
- `systemw-protocol` / `systemwd` / `systemw`: `harmion` 管理 API（status / connect-start / poll / complete）、
  Extension health の NodeStatus 表示、CLI `harmion status` / `harmion connect`（loopback callback と
  所有者承認待ち）、`ext-harmion` 機能（既定有効）、再認可開始の明示操作。
- `systemw-harmion-sdk`: 条件 JSON AST、編集トークンセッション、`VersionLedger` 冪等化、
  wasm32 向け generated bindings と Query/Get/Save/Save-Batch/Search/Conflicts/原本ラッパー、
  `is_not_found()`。
- リファレンスワークロード: `fixtures/workloads/billing_collector`（`strict`、Worker pull →
  Harmion email/payment 保存 → checkpoint → ACK、再配信冪等）、`fixtures/workloads/mote_router` +
  `llm_gateway`（`bounded-lease`、Subscribe → 画像原本取得 → 内部 HTTP → `mote-summary` 書き戻し）。

### 9.2 検証

- `cargo test --workspace`。加えて実 Wasm ゲストを使う
  `crates/systemw-runtime/tests/harmion_capability.rs`（WIT ABI、主要 Content API、Subscribe 配信と重複排除）、
  `crates/systemw-node/tests/harmion_extension.rs`（health 理由による配置拒否、provider 配線、
  TriggerSource 調停）、`crates/systemw-node/tests/internal_http.rs`（内部メッシュと監査イベント）。
- `scripts/acceptance-phase2.sh`: 実 `harmiond`（0.3 系）を起動し、所有者 CLI 承認による
  connect 完了、health `ok`、fixture ゲストの V2 編集トークン保存・取得・Query/Search/Conflicts/
  Save-Batch/原本、Subscribe 変更配信、daemon 再起動後の初期 snapshot 重複排除、
  Harmion 停止時の typed error と稼働中インスタンス継続を確認。
- `scripts/acceptance-phase2-workloads.sh`: Billing Collector の初回保存・ACK と Worker リセット後の
  再配信で重複なし、Mote の画像原本付き購読・内部 `llm-gateway` 呼び出し・`mote-summary` 書き戻し・
  同一 source の新 version 更新（本文変更・画像解除・既存 summary の in-place 編集）・
  再起動後 snapshot 重複排除を確認。
- 制限: 実 Cloudflare Worker は外部依存のため、同一 HTTP 契約のローカル mock Worker で受入を実施。
  LLM ゲートウェイは外部 API 資格情報なしで受入できる決定的ルール実装。access token の実時間満了に
  よる自動 refresh の実サーバー長時間待機・実 OAuth エンドポイントの障害応答テストは未実施。
  refresh 経路はコード上で single-flight・401 再試行・一時エラー分類を実装し、エラー分類と
  health 遷移・connect の状態保護を unit テストで確認している（実 refresh 通信は未実行）。
  `harmion_capability` の実 Wasm テストは fixture wasm 未ビルド時に skip するため、
  検証を強制する環境では事前に fixtures をビルドすること。acceptance scripts は
  Harmion バイナリ欠如時に**既定で失敗**し、未検証を成功として扱わない。意図的に skip する
  場合だけ `ALLOW_SKIP_HARMION=1` を指定する（終了コード 77 = SKIP）。`REQUIRE_HARMION=1` は
  従来どおり即失敗する。
