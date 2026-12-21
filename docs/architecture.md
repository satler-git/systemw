# systemw 本番実装アーキテクチャと実装順序

更新日: 2026-12-20
状態: Phase 1 完了、Phase 2 完了（Harmion 連携 + リファレンスワークロード 2 種）、Phase 3 完了（マルチノードクラスタ: Iroh / iroh-blobs / OpenRaft / 5 ステップ移管 / 透過 HTTP プロキシ / health 駆動移管）。設計判断は [phase3.md](phase3.md)

正本の設計は [systemw.md](../systemw.md)。本書は本番 Cargo workspace の
依存方向・境界・実装順序を固定し、実装と文書がずれた場合の正本を
`systemw.md` とコードに置く。本書はその要約と作業順序を担う。

---

## 1. 全体アーキテクチャ

`systemw` は「制御プレーン（Raft で合意された所有権・epoch・リース）」と
「データプレーン（各オーナーノード上の WASM 実行・KV・alarm・HTTP プロキシ）」を分離する。
1 インスタンスは常に高々 1 ノードで実行され、状態は `StateBundle` として移管時に転送される。

```text
                  ┌────────────────────────── apps/systemw (CLI) ──────────────────────────┐
                  │  resolves control socket: --socket > $SYSTEMW_CONTROL_SOCKET > XDG_RUNTIME_DIR/systemw/control.sock
                  │                                                                        │
                  │  control.sock (UDS, dir 0700 / socket 0600 / SO_PEERCRED same UID)     │
                  ▼                                                                        │
┌────────────────────────────────────── apps/systemwd ───────────────────────────────────────┐
│  - admin server: versioned JSON envelopes, raw-byte secret intake path                    │
│  - boots systemw-node; SIGINT/SIGTERM graceful shutdown                                   │
│                                                                                             │
│   ┌──────────────── systemw-node ───────────────┐    ┌────── systemw-ext-harmion ──────┐   │
│   │ Node: persistent id/type, store, runtime,   │◄───│ Phase 2 optional extension      │   │
│   │ injected ControlPlane, Extension list       │    │ (one-way dep; feature-gated in  │   │
│   │ trigger execution / serialization (Step 2)  │    │  systemwd; wired by default)       │   │
│   │ handoff orchestration (Step 5)              │    └─────────────────────────────────┘   │
│   └───────┬───────────────────────┬─────────────┘                                          │
│           ▼                       ▼                                                        │
│  ┌─ systemw-runtime ─┐   ┌─ systemw-store ─┐   ┌─ systemw-cluster ─┐                       │
│  │ Wasmtime 51 (p3)  │   │ SQLite migrations│   │ ControlPlane trait│                       │
│  │ opaque handles    │   │ KV+alarm atomic  │   │ StandaloneControl │                       │
│  │ KvBuffer token    │   │ raft_control     │   │ (Phase 1)         │                       │
│  │ AlarmBuffer       │   │ approvals        │   │ Iroh/OpenRaft     │                       │
│  │ Extension trait   │   │ secrets schema   │   │ (Phase 3, same    │                       │
│  └────────┬──────────┘   └────────┬─────────┘   │  crate only)      │                       │
│           │                       │             └─────────┬─────────┘                       │
└───────────┼───────────────────────┼───────────────────────┼─────────────────────────────────┘
            │  domain only          │  domain only          │  domain only
            └───────────────────────┴───────────────────────┘
                                    │
        ┌────────────────── systemw-protocol ───────────────────┐
        │ TOML manifests + validation, canonical URL patterns,   │
        │ WIT allowlist, EffectiveCapabilities/approval diff,     │
        │ admin API v4 envelopes + socket resolution             │
        └──────────────────────────┬────────────────────────────┘
                                   │
        ┌────────────────── systemw-domain ─────────────────────┐
        │ IDs, NodeType, ConsistencyPolicy, KV/StateBundle data, │
        │ ControlState (clock contract, linearizable observed,   │
        │ epoch/lease/handoff/takeover, ActiveMembership guards) │
        └───────────────────────────────────────────────────────┘

  systemw-client ──► systemw-protocol (admin envelopes only; no node/runtime dependency)
  Guest side (wasm32-wasip3, contracts from wit/): systemw-sdk / systemw-harmion-sdk (Phase 2)
  Platform boundary: systemw-android-ffi (Phase 4 placeholder)
```

### 実際の Cargo 依存方向（現時点）

```text
systemw-domain   (serde, thiserror only)
   ▲
systemw-protocol (domain + serde/toml/serde_json/sha2/chrono-tz)
   ▲
systemw-node     (domain, protocol, runtime, store, cluster + tokio/chrono)
   ▲
apps/systemwd    (node, cluster, protocol, domain, runtime)
apps/systemw     (client, cluster, protocol, domain, node, runtime, ext-harmion; `dev` runs the in-process node)

systemw-store    (domain + rusqlite/aes-gcm/rand)
systemw-runtime  (domain + wasmtime/wasmtime-wasi/wasmtime-wasi-http + reqwest/url)
systemw-cluster  (domain + async-trait + iroh/iroh-blobs/openraft/rusqlite/bincode; OpenRaft/Iroh の型は crate 外へ出さない)
systemw-client   (protocol + tokio)

systemw-sdk      (serde/serde_json + systemw-sdk-macros; wit-bindgen guest bindings are wasm32-only)
systemw-sdk-macros (proc-macro: scheduled/oneshot/simple/alarm/http attributes)
systemw-ext-harmion / systemw-harmion-sdk (Phase 2, implemented) / systemw-android-ffi (placeholder, Phase 4)
```

ルール:

- `systemw-domain` は I/O クレート（tokio, rusqlite, wasmtime, iroh, chrono-tz）に依存しない。
- **Wasmtime の型・API は `systemw-runtime` の公開 API に現れない**。コンパイル結果は不透明な
  `CompiledComponent`、エラーは所有文字列に射影する。内部ホストバインディングだけが
  crate 内で Wasmtime を触る。
- `OpenRaft` / `Iroh` の型・API は `systemw-cluster` の外へ漏らさない。`ControlPlane` は
  domain の `CommittedControl` / `Epoch` だけを使う。
- コア（domain/protocol/runtime/store/cluster/node）は Harmion に依存しない。
  Harmion 連携は `systemw-ext-harmion` から `systemw-node` / `systemw-runtime` への一方向依存のみ。
  `systemwd` には Step 4 で `ext-harmion` feature（optional dependency）を設け、`Arc<Node>` 化前に登録する。
- Secret の生値はノードローカルに閉じる。`StateBundle`・Raft ログ・TOML 定義・JSON 応答・ログへ出さない。
- 制御プレーンの時刻境界:
  - `lease_until` は制御プレーン時刻。ノードはローカル時計で `local_now < lease_until` の間だけ実行する。
  - 別ノードは自分のローカル時計が `lease_until + 2 × 最大時計ズレ` 以上になるまで takeover できない。
  - owner/epoch/lease を変更するノード操作は線形化読み出しの観測値（`observed`）を必須とし、
    確定状態と一致しなければ `StaleControlView` で拒否する（domain の API 契約）。
  - この時計エンベロープと takeover 後の `StartOwner` を TLA+ モデルにも反映済み（§11 参照）。
- 承認対象 Capability（`EffectiveCapabilities`）は、正規化 URL パターン、Secret スロット、
  Secret ヘッダ注入（host は HTTPS 許可対象で有効なもののみ）、非ベースライン WIT import、
  有効トリガー端点、有効 `[ext.<id>]` の正規化 TOML を含む。diff はパターン包含と host 部分集合で
  判定し、追加・拡大のみ承認を要求する。fingerprint は SHA-256 で、`CapabilityApproval` に記録する。

---

## 2. 確定した契約（scaffold + Step 1 修正）

| 層 | クレート | 確定内容 |
|---|---|---|
| 共有・契約 | `systemw-domain` | 検証付き ID、`NodeType`、`ConsistencyPolicy`、`KvDelta`、`AlarmUpdate`、`StateBundle`。`ControlState` はローカル時計／制御時刻を別引数にし、`begin_handoff`/`commit_handoff`/`activate`/`abort_before_commit`/`renew_lease`/`takeover` に線形化観測 `observed` を必須化。`Epoch(0)`・空 Active 集合・不整合 handoff を deserialize で拒否。Active Membership の removed は単一 owner のみ検証し、joint consensus は cluster 責務 |
| | `systemw-protocol` | `systemw-app.toml` / `instance.toml` のパースと検証（`schema_version` 省略可/1 固定、相対パス、必須 config、Secret スロット完全一致、アプリ ID 一致、正規 URL パターン、Secret ヘッダの予約名・重複・`{secret}` 1 回、cron 5 フィールドの範囲/名前/リスト/範囲/ステップ、IANA timezone、simple 排他、node_types、app_revision の `sha256:<64hex>`）。`WitContract`/WIT allowlist（`wasi:cli` の許可 interface と `wasi:cli/run` 拒否を明文化）、`EffectiveCapabilities` / `ApprovalDiff` / fingerprint、管理 API v4 エンベロープ・成果物参照・承認・Secret raw 入力・logs/KV read DTO・cluster status/leave DTO・Extension 中立な `ExtensionCall`/`ExtensionResult`（op と JSON payload は Extension が定義） |
| コア実行基盤 | `systemw-runtime` | Wasmtime 51.0.2 の公開境界は不透明（型非公開）。`wit/` から scheduled/oneshot/simple/alarm/http の別ワールドを生成し、`wasi:state`・`alarm`・`keyvalue/store`・`config/store`・`logging`・`cli`（空環境/stdout/stderr はログ捕捉）・clock/random、HTTP 有効時のみ `wasi:http/types` + `client` をリンク（filesystem/sockets/cli-run は非リンク）。WIT メタデータ抽出は `Component::component_type()` から import/export 名を返す。`KvBuffer` 世代トークン checkpoint、`AlarmBuffer` firing 消費/set・clear 優先/trap rollback、auto-checkpoint と trap rollback、`simple` の drain + 期限切れ epoch callback、全トリガーの呼び出しタイムアウト（専用 epoch ticker スレッド + ストア別 callback で他ストアを巻き込まない）、メモリ上限（既定 128 MiB）。HTTP は URL 正規化・allowlist・全解決 IP の SSRF 検査と1アドレスピン留め・redirect 禁止・`no_proxy`・Secret ヘッダ上書き注入（HTTPS/許可 host のみ）・リクエスト/レスポンス 16 MiB 上限の逐次検査・DNS/リクエスト/DNS タイムアウトを実装。`http://<instance>.systemw.internal/...` はノード提供の `InternalHttpRouter` へ渡し、Phase 2 は単一ノード内ルーターで宛先インスタンスの `wasi:http/handler` を呼ぶ（呼び出しチェーンでループ検出・ホップ上限 8、インスタンス間は平文 HTTP を許可するがホスト外へは出ない）。`Extension` の 5 フック、`harmion:content` capability 登録、`harmion:subscribe` トリガー実行、健康理由付き `HealthStatus` を実装 |
| | `systemw-store` | マイグレーション v3: `capability_approvals`、instance ごとの有効 capability ベースライン `instance_capabilities`、上限付き logs（インスタンスあたり 5000 行に剪定）。`apps/app_revisions` は不変コンテンツ（同一 revision の異内容上書きを拒否）。`commit_control`/`load_control`、KV/alarm/kv_meta 原子 checkpoint と epoch フェンシング、`load_alarm`。Secret Store は AES-256-GCM（ランダム 96-bit nonce、CR/LF/NUL 拒否）、ノードローカル `<db>.key`（32 byte、0600・所有者検査・親ディレクトリ fsync）。 |
| | `systemw-cluster` | `ControlPlane` trait（Phase 3 拡張メソッド含む）と `StandaloneControlPlane`、`ClusterNode`（`ClusterConfig` / `ClusterNode::start`）。Iroh 1.7.0 の4 ALPN（control/state/blobs/http）、`iroh-blobs` 0.105.0 の FsStore、OpenRaft 0.10.2 adapter（SQLite `cluster/raft.sqlite3` にログ・vote・state machine・snapshot）、leader 転送付き client write と線形化読み出し、5 ステップ Handoff、State Bundle 転送、strict 複製 ACK、HTTP プロキシ保留、Active Membership（add/remove/join）、takeover。Node へは `Node::open_with_control` と `Node::attach_cluster` / `NodeHost` で注入する。【Phase 3 実装済み、詳細は [phase3.md](phase3.md)】 |
| | `systemw-node` | `Node::open` / `open_with_control`。データディレクトリに `node.id` / `node.type` を永続化。CAS 成果物配置（SHA-256/サイズ検証、revision ID は manifest+wasm+assets の内容アドレス）、publish/plan/apply（承認 fingerprint 必須、実行時も承認ベースラインと照合し未承認の権限拡大を拒否）、所有権/epoch/リース検査、実行中のリース継続更新（実行ごとの lease keeper）と checkpoint sink / 外部 HTTP の自己フェンシング（`LeaseFence`）、Scheduled/Oneshot/Simple/Alarm/HTTP/Extension Subscribe 実行、simple resident の起動・停止、cron tick と alarm 発火（失敗時は指数バックオフ、初回+最大 6 回再試行）、KV/logs/Secret API。Extension 登録、`[ext.*]` 設定検証と WIT 契約検証、能力登録（`ContentProvider`）、配置時の health 拒否、TriggerSource 調停、単一ノード内部 HTTP ルーターを実装 |
| オプショナル拡張 | `systemw-ext-harmion` | `harmion:content` / `harmion:subscribe` の実装。`harmion-client` 固定 rev (`536ae9df...`) を内包し、App API loopback HTTPS/OAuth 接続・単一 flight refresh・PKCE connect フロー、Secret Store 資格情報、health 理由、kind/namespace 読み書きフィルタ、Query/Get/Save/Save-Batch/Delete/Conflict/Search/画像原本、subscribe 変換と TriggerSource を提供。`harmion:interpreter` は保留 |
| 実行体・SDK | `systemw-client` | 管理 API v4 エンベロープを送受信しバージョン不一致を拒否。`request` / `request_ok` / `request_with_payload` / `secret_set` / `put_blob` / `ping` / `node_status` |
| | `systemw-sdk` | 型付き KV JSON ヘルパと `MemoryKv`、`ConfigProvider`/`MemoryConfig`。wasm32 では `wit-bindgen` でゲスト WIT バインディング（`systemw_sdk::wasm`）を生成し checkpoint/alarm/KV/config/log ヘルパを提供。`systemw-sdk-macros` が `#[scheduled]` / `#[oneshot]` / `#[simple]` / `#[alarm]` / `#[http]` 属性マクロを提供 |
| | `systemw-harmion-sdk` | ゲスト側 Harmion SDK。条件 JSON の型付き AST と検証、編集トークンセッション（V2、受領時ローテーション）、`VersionLedger` / `MemoryVersionStore` による購読冪等化、`wasm32-wasip3` 向け生成バインディング・KV 版 `WasmVersionStore`・Query/Search/Save/Save-Batch/原本ラッパー |
| | `apps/systemwd` | 管理 API 全ハンドラ、raw Secret/成果物チャネル（過大ペイロード時は接続を閉じる）、Loopback Surface（`127.0.0.1:<port>`、`<instance>.localhost:<port>` Host 検査、同一 Origin 必須/GET 以外の Origin 必須、`Sec-Fetch-Site` 検査、`ingress="local"` のみ）、cron/alarm ticker、SIGINT/SIGTERM graceful shutdown（所有インスタンスの handoff と Active 離脱を含む）と resident drain、`cluster status` / `cluster members` / `cluster leave` 管理 API。`ext-harmion` feature（既定有効）で Extension 登録、10 秒 health probe、TriggerSource 調停、`harmion status` / `connect-start/poll/complete` 管理 API |
| | `apps/systemw` | `status` / `dev` / `app build` / `app publish`（CAS アップロード・assets tar 対応）/ `instance apply`（diff 表示 + 対話または `--yes` 承認）/ `ps` / `logs` / `run` / `handoff` / `stop` / `rm` / `kv` / `secret set`（端末ではエコー無効）/ `list` / `rm` / `harmion status` / `harmion connect`（一時 loopback callback + 所有者承認待ちポーリング） |
| | `systemw-android-ffi` | Phase 4 プレースホルダ（`cdylib`） |

Phase 1・2・3 の範囲は実装・検証済み。未実装は Phase 4 以降の担当:
- Phase 4 Android FFI / Kotlin Surface ホスト
- Phase 3 の既知の制限（リバランス/クールダウン、`optimistic` 孤立即起動、strict 複製失敗時の明示的停止・再同期）は [phase3.md](phase3.md) §4 を参照

Phase 1 の既知の制限（Phase 2 以降の利用形態に影響しないもの）:
- `systemw dev` は一時ノードで指定トリガーを実行するワンショット（常駐 Surface・ファイル変更監視によるホットリロードは未実装。`SYSTEMW_SECRET_<REF>` 環境変数で開発用 Secret を注入）
- `systemw dev` は `ext-harmion` を登録しないため、Harmion import を含むコンポーネントは `systemwd` で実行する
- `instance logs` は末尾取得のみ（follow 未実装）
- `app.assets` は publish 時の検証・CAS ステージまで（実行時の配信コンシューマは未実装）
- 単体ノード（非クラスタ）の `instance handoff` は `not_supported` 相当の `unavailable` を返す。クラスタ構成では実動作する

---

## 3. 実装順序

Phase 1〜4 の大枠は [systemw.md §10](../systemw.md) のとおり。本番実装では
「縦に動く最小スライス」を各段で作ってから横へ広げる。

### Step 0. Scaffold（完了）
- workspace・クレート境界・依存ピン・形式検証/状態機械の土台・デーモン/CLI の起動経路。

### Step 1. 契約と純粋ロジックの固め（完了）
1. `systemw-domain` のリース時計契約・線形化読み出し必須化・Deserialize 不変条件、TLA+ の
   時計エンベロープと takeover 後起動（`StartOwner`）を整合させ、TLC を再実行して違反なしを確認。
2. `systemw-protocol` の manifest 検証を仕上げた（正規 URL パターン、Secret ヘッダ、cron/timezone、
   app ID 一致、revision digest、schema version）。WIT allowlist と `wasi:cli` 方針を確定し、
   `EffectiveCapabilities` / `ApprovalDiff` / fingerprint を実装。
3. 管理 API を v4 エンベロープにし、PublishApp の成果物参照、承認 fingerprint、Secret の raw 入力経路、
   logs/KV read DTO を定義。`systemwd` の SO_PEERCRED・stale socket・SIGTERM・socket 解決統一を実装。

### Step 2. ランタイム最小縦スライス（完了）
1. `systemw-runtime` に `wit/` から Wasmtime 51 のホストバインディングを生成し、
   `systemw:state` / `systemw:alarm` / `wasi:keyvalue` / `wasi:config` / `wasi:logging` /
   `wasi:cli`（空環境・stdout/stderr はログ捕捉）を実装。`Extension` の `CapabilityRegistry` と
   `TriggerSource` の具体的な WIT 登録は `harmion:*` が入る Phase 2 で接続する（フック境界は確定済み）。
2. コンポーネントの WIT メタデータ抽出器を実装し、`WitContract` を `validate_component_wit` に渡す。
3. トリガー呼び出しランナー: イベント駆動は正常終了で auto-checkpoint、trap で rollback。
   `simple` は drain-requested → 最終 checkpoint → epoch interruption。
4. HTTP: URL 正規化器（パターンと同じ正規形規則）、resolve 後 IP 検査/SSRF、allowlist、Secret 注入フック。
5. `KvBuffer::snapshot_checkpoint` → `Store::apply_checkpoint` → `commit_checkpoint(token)` と
   `AlarmBuffer` の firing 消費をノードオーケストレータで 1 本に接続。
6. インメモリ/ローカル store で `systemw dev` を動かし、ゲスト 1 本が KV/checkpoint できることを確認。

### Step 3. 単体ノード完成（完了・Phase 1 完了）
1. `systemw-store` と `systemw-node` の全機能化（app/instance/承認/secret 暗号文/alarm/制御表）。
2. トリガー駆動（HTTP/Scheduled/Oneshot/Simple/Alarm）、リース更新と自己フェンシング、`simple` の Drain。
3. `systemwd` の各管理 API ハンドラ（Plan/Apply の承認、PublishApp の成果物ステージ連携、logs/KV、
   Secret の暗号化保存と raw チャネル処理）、Surface ローカル入口（`127.0.0.1:<port>` + Host/Origin 検査）。
4. `systemw` CLI: `app build/publish`, `instance apply/ps/logs/handoff/stop/rm/kv`, `run`, `secret`, `dev`。
5. `systemw-sdk` の WIT バインディング生成と属性マクロ、ユニットテスト用モック。
6. 受入: ローカル 1 台で「ゲスト登録 → HTTP/Scheduled 起動 → KV checkpoint → 再起動復元 →
   Secret 注入付き外部 HTTPS 送信」。

### Step 4. Harmion 連携（Phase 2）
契約詳細は [Harmion Extension 契約メモ](harmion-ext-contract.md)。確定方針:
- `harmion-client` は固定 rev の git 依存で `systemw-ext-harmion` のみが取り込む。コアは Harmion に依存しない。
- 権限は当面 `read:all` / `write:all`。Interpreter は保留し、`call` / `provide` grant・`harmion:interpreter`・Provider WS は実装しない（将来追加時は grant 変更に伴いノードごとの再認可）。
- WIT `harmion:content@0.1.0` は Query / Get / Save / Delete / 競合 / Search / `save-batch` / 画像原本を含める。ID は 32 バイト `list<u8>`、時刻は `s64` マイクロ秒、編集トークンは可変長の不透明バイト列、`body_update_id` を明示。編集トークンは V2 を常に要求し、basis >125 の V1 32 バイトフォールバックは受理する（V1 のみのノードは対象外）。
- `harmion:subscribe` は `[ext.harmion]` の静的条件＋ホスト TriggerSource。初期スナップショットは同期用、通常トリガーは `changes` のみ。購読状態はメモリのみで、`SubscriptionCache` は使わない。再起動・移管後は再購読＋版 ID による冪等化。
- 再認可は `connect-start` → 所有者 `connect-approve` → `connect-complete`。access token の通常 refresh は自動、再認可フローの自動開始はせず、所有者の明示 CLI 操作を起点にする。
- `ext-harmion` health に理由を返し、Phase 2 は unhealthy ノードでの配置・Prepare を拒否し、Harmion 呼び出しを typed error にする。

実装（完了）:
1. `systemw-ext-harmion` の 5 フック実装と `harmion:content` / `harmion:subscribe` WIT、`systemwd` の `ext-harmion` feature 配線。`systemwd` は起動時と配置後に Subscribe TriggerSource を調停し、失敗をインスタンスログへ残す。
2. `systemw-harmion-sdk`（Query AST、編集トークン、Search / Save-Batch / 原本、Subscribe 冪等化）。
3. リファレンスワークロード 2 種（`fixtures/workloads/billing_collector` / `fixtures/workloads/mote_router` + `llm_gateway`）を実機相当で稼働。単一ノード内部メッシュ `http://<instance>.systemw.internal/...` を in-process ルーターで実装し、ハンドラー export コンポーネントは `http_outgoing` 空でも `wasi:http/types` import を許可する一方、`wasi:http/client` import は従来どおり allowlist 必須とした。

### Step 5. マルチノード（Phase 3、完了）
設計判断・実装範囲・制限は [phase3.md](phase3.md) に記録した。実装:
1. `systemw-cluster`: Iroh トランスポート（4 ALPN 分離）、`iroh-blobs` による `.wasm`/assets 配布、
   OpenRaft 0.10.2 の SQLite adapter（型を外へ出さない）。control ALPN に Raft RPC・leader 転送・
   線形化読み出し・handoff 制御・strict 複製 ACK を載せ、state ALPN で State Bundle を転送する。
2. リース更新・`strict` 複製 ACK・`epoch` フェンシング、State Bundle 転送と 5 ステップ移管、
   移管中 HTTP プロキシのホールド（Surface は 503 + `Retry-After`）、Active Membership の
   add_learner → `change_membership`（OpenRaft の joint consensus）、除名後の Raft RPC 拒否。
3. Extension health に基づく配置制約（Prepare で node_types・Secret・provisioning・health を確認）と、
   health 悪化時に healthy な別ノードへ移す health 駆動移管を自動化。healthy な移管先がなければ
   admission gate を閉じて停止する。手動移管は `instance handoff [--to]`。リバランス用クールダウンは未実装。
   `strict` は frontier 待機フックを Phase 2 の `on_freeze`/`on_before_resume` 経由で利用する。
4. 統合テスト: 2 ノードの bootstrap/join/転送/移管/strict 複製/プロキシ/除名（cluster crate）、
   実 Wasm ゲストでの strict 移管と合成 Extension の health 駆動移管（node crate）、
   `scripts/acceptance-phase3.sh`（2 daemon）。分断・再構成の網羅的な長時間テストは今後の拡張。

### Step 6. Android（Phase 4）
1. `systemw-android-ffi` + 薄い Kotlin ホスト（ライフサイクル、オンデマンド起動、ローカルプロキシ）。
2. 実機で Cranelift JIT / Pulley の最小 WASI 0.3 コンポーネント実行を判定し経路を固定。

---

## 4. 検証と次の着手点

### テストの実行方法（重要）

**`cargo test --workspace -- --test-threads=1` で実行すること。** 既定の並列実行では
`systemw-cluster` の 2 ノード Iroh クラスタテストと `systemw-node` の実 Wasm 移管テストが
ソケット・CPU・Iroh エンドポイントを奪い合い、**コードの不具合ではない失敗**を起こす。
CI を追加する場合も `--test-threads=1` を必須とすること。

マシンの load average が 20 を超えると、負荷起因で次が落ちることがある（変更を stash した
ベースラインでも再現することを確認済み）:
`non_strict_replication_and_optimistic_isolated_start`、
`health_driven_handoff_respects_minimum_residency`。非同期複製の「最終的に収束する」待ち時間は
`SYSTEMW_TEST_CONVERGENCE_SECS` で延長できる。

受入スクリプト側にも既知のフレークがある。`acceptance-phase2-workloads.sh` の
「worker did not record ACK」は Billing Collector の ACK 待ちが負荷で間に合わないもので、
再実行すると通る（無関係な変更の検証中にも同じ失敗が出ることを確認済み）。落ちたら再実行すること。

`cargo test -p systemw-node` を単独で実行する場合、既定 feature では `ext-harmion` が無効なため
`tests/harmion_extension.rs` は skip される（`#![cfg(feature = "ext-harmion")]`）。
実行するには `cargo test -p systemw-node --features ext-harmion`。
`cargo test --workspace` は feature が統一されるため `systemwd` の既定 `ext-harmion` 経由で有効になる。

`cargo fmt --all -- --check` は差分 0 を保つこと。

### 安全性の不変条件は「突然変異で落ちるテスト」で固定する

規約: **不変条件を守っていると認めるのは、その不変条件を破る変更（突然変異）を入れたときに
実際に FAIL することを確認したテストだけ**とする。テストが存在するだけでは認めない。
対象コードに到達していない・常に真になる「空虚なテスト」を防ぐのが目的
（過去に、有権者を落とす strict テストが checkpoint に到達していないことが検証で判明した）。

現在この規約で固定している不変条件:

| 不変条件 | テスト | 突然変異（確認方法） |
|---|---|---|
| strict 複製失敗時にローカル `kv_seq` が前進しない | `a_failed_strict_replication_does_not_advance_the_local_cut`（`crates/systemw-node/tests/cluster.rs`） | 失敗時にローカル確定させると FAIL |
| baseline には承認行が必要 | `apply_instance_atomic_rolls_back_every_write_when_the_baseline_is_unapproved`（`crates/systemw-store/tests/store.rs`） | 承認検査を外すと FAIL |
| unhealthy な Extension のノードは配置候補にならない | `unhealthy_extension_rejects_placement_and_ready_extension_runs_triggers`（`crates/systemw-node/tests/harmion_extension.rs`、`ext-harmion` feature） | health チェックを無効化すると FAIL |
| 除名ノードは再参加できない（リーダー再起動後も） | `a_removed_node_stays_removed_after_the_leader_restarts`（`crates/systemw-cluster/tests/cluster.rs`） | 除名集合をメモリに戻すと FAIL |
| strict checkpoint は複製 ACK が先 | `three_node_strict_replication_requires_majority`（`crates/systemw-cluster/tests/cluster.rs`） | 順序を戻すと FAIL |

新しい不変条件を足すときは、同じく突然変異で FAIL することを確認してからこの表に載せる。
突然変異の内容と結果は PR / コミットメッセージ、または `docs/audit-2026-12-20.md` の
残リストに記録する。

Phase 1 の検証:
- `cargo test --workspace`（runtime/store/node/protocol/client/CLI/daemon のユニット・統合テスト）
- `scripts/acceptance-phase1.sh`: daemon 起動 → `app build/publish` → `secret set` → `instance apply --yes` → oneshot/HTTP Surface → scheduled cron → 再起動復元 → 実 HTTPS（httpbin `/bearer` の応答本文で認証とゲスト指定ヘッダ上書きを確認）への Secret 注入 → `systemw dev` までを確認
- `crates/systemw-runtime/tests/guest_fixture.rs`: 実 Wasm ゲストで checkpoint/rollback/trap/alarm/simple drain/同時実行のタイムアウト分離を確認
- `crates/systemw-node/tests/runtime_manager.rs`: simple resident、cron 重複防止、alarm 発火/消費、アプリ拡張時の承認必須、SDK ゲストを確認
- 独立 subagent 監査（縦スライス / Phase 1 全体）の指摘を反映済み

Phase 2 の検証:
- `cargo test --workspace`（`systemw-ext-harmion` unit、`systemw-runtime` の実 Wasm ゲスト `harmion_capability` 2 件、`systemw-node` の Extension health/trigger と内部 HTTP、`systemw-harmion-sdk` native テスト、daemon/CLI/protocol テスト）
- `scripts/acceptance-phase2.sh`: 実 `harmiond` を起動し、`connect-start` → 所有者 CLI 承認 → `connect-complete` → health `ok`、fixture ゲストでの V2 編集トークン保存/取得/Query/Search/Conflicts/Save-Batch/原本、Subscribe 変更配信、daemon 再起動後の snapshot 重複排除、Harmion 停止時の typed error とインスタンス継続を確認
- `scripts/acceptance-phase2-workloads.sh`: Billing Collector の pull → Harmion 保存 → checkpoint → ACK、Worker リセット後の再配信で重複なし、Mote 画像付き購読 → 原本取得 → 内部 `llm-gateway` → `mote-summary` 書き戻し、新 version 更新（本文変更・画像解除・in-place 編集）、再起動後重複排除を確認
- 既知の未検証範囲: OAuth access token の実時間満了に伴う refresh の実サーバー長時間待機・実 OAuth 障害応答は未実施（single-flight、401 再試行、一時エラー分類と状態保護は unit テストで確認）。Billing の実 Cloudflare Worker は外部依存のため、同じ HTTP 契約のローカル mock Worker で受入を実施。実 Wasm テストは fixture wasm 未ビルド時に skip するため事前ビルドが必要で、acceptance scripts は Harmion バイナリ欠如時に**既定で失敗**し、`ALLOW_SKIP_HARMION=1` のときだけ skip（終了コード 77）する。`REQUIRE_HARMION=1` は従来どおり即失敗

Phase 3 の検証:
- `cargo test --workspace`（`systemw-cluster` の 2 ノード統合テスト、`systemw-node` の実 Wasm 移管・strict 複製・health 駆動移管テストを含む）
- `scripts/acceptance-phase3.sh`: 2 つの `systemwd` を `--cluster-bootstrap` / `--cluster-join` / `--cluster-peer` で起動し、publish/apply → strict 複製 → Handoff A→B→A → 旧オーナーのフェンス → Secret 非漏洩を確認
- 独立監査後の追加回帰: Raft purge デッドロック、state machine snapshot roundtrip、再起動復元、3 ノード takeover、strict 過半数 ACK、non-owner/除名ノードの認可負例。詳細は [phase3.md](phase3.md) §5
- 設計変更の形式検証: `Policy`（Strict / BoundedLease / Optimistic）、Activate の lease 再発行、optimistic 孤立起動を TLA+ に追加し、3 設定の TLC をエラーなしで完了（[formal/README.md](../formal/README.md)、[phase3.md](phase3.md) §6）
- 既知の未検証範囲は [phase3.md](phase3.md) §4（リバランス/クールダウン、`optimistic` 孤立即起動、Raft snapshot の長期運用、strict 複製失敗時の再同期、実 Harmion での Phase 3 移管）を参照

次は Step 6（Android, Phase 4）に着手する。Phase 4 は未着手。
