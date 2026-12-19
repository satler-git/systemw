# systemw 本番実装アーキテクチャと実装順序

更新日: 2026-12-19
状態: 基礎 scaffold + 監査指摘に基づく Step 1 契約修正まで完了（ランタイム実装はこれから）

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
│   │ trigger execution / serialization (Step 2)  │    │  systemwd; not wired yet)       │   │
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
        │ admin API v2 envelopes + socket resolution             │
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
systemw-node     (domain, protocol, runtime, store, cluster)
   ▲
apps/systemwd    (node, protocol, domain)

systemw-store    (domain only)
systemw-runtime  (domain + wasmtime; async-trait)
systemw-cluster  (domain + async-trait)
systemw-client   (protocol + tokio)
apps/systemw     (client + protocol)

systemw-sdk      (serde, serde_json; host-compatible helpers; guest bindings target-gated later)
systemw-ext-harmion / systemw-harmion-sdk / systemw-android-ffi (placeholders, no deps yet)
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
| | `systemw-protocol` | `systemw-app.toml` / `instance.toml` のパースと検証（`schema_version` 省略可/1 固定、相対パス、必須 config、Secret スロット完全一致、アプリ ID 一致、正規 URL パターン、Secret ヘッダの予約名・重複・`{secret}` 1 回、cron 5 フィールドの範囲/名前/リスト/範囲/ステップ、IANA timezone、simple 排他、node_types、app_revision の `sha256:<64hex>`）。`WitContract`/WIT allowlist（`wasi:cli` の許可 interface と `wasi:cli/run` 拒否を明文化）、`EffectiveCapabilities` / `ApprovalDiff` / fingerprint、管理 API v2 エンベロープ・成果物参照・承認・Secret raw 入力・logs/KV read DTO |
| コア実行基盤 | `systemw-runtime` | Wasmtime 51.0.2 の公開境界は不透明（型非公開）。`KvBuffer` は全操作で key/value/instance 上限を検証し、`snapshot_checkpoint()` の世代トークンを `commit_checkpoint(&token)` で検証（途中変更は `StaleCheckpoint`、原子的拒否）。`AlarmBuffer` は `set(at, local_now)` で `invalid-time` を検証し、発火コンテキストの checkpoint 消費（set/clear 優先、なければ旧予約を消費）と trap rollback を実装。`Extension` は 5 フックすべて（Capability Provider / Trigger Source / Health / async Handoff / Provisioning）と `ExtensionContext` を持つ |
| | `systemw-store` | マイグレーション v2: `instances` から `approvals_json` を除去し `capability_approvals` を追加。`commit_control`/`load_control` で `raft_control` を epoch 単調・owner 変更は epoch 増必須で管理。`apply_checkpoint` は KV 差分・alarm 更新・kv_meta を 1 トランザクションで適用し、`raft_control` の確定 epoch と一致しない更新（古い／未来）を拒否。`load_alarm`、承認記録/取得 |
| | `systemw-cluster` | `ControlPlane` trait と Phase 1 用 `StandaloneControlPlane`。Iroh/OpenRaft は未導入。Phase 3 で同じクレートに閉じ込め、Node へは `Node::open_with_control` で注入する |
| | `systemw-node` | `Node::open` / `open_with_control`。データディレクトリに `node.id` / `node.type` を永続化し、不一致を拒否。`with_store` は短い同期処理専用（async からは blocking worker 経由）。`NodeStatus`、`TriggerKind` |
| オプショナル拡張 | `systemw-ext-harmion` | Phase 2 プレースホルダ（`EXTENSION_ID`、feature 配線は Step 4） |
| 実行体・SDK | `systemw-client` | 管理 API v2 エンベロープを送受信しバージョン不一致を拒否。`request` / `request_ok` / `ping` / `node_status` |
| | `systemw-sdk` | 型付き KV JSON ヘルパと `MemoryKv` モック。ゲスト WIT バインディングは Step 2/3 で追加。native 互換の純粋ヘルパを維持し、wasm 専用依存は `[target.'cfg(target_arch = "wasm32")'.dependencies]` に置く。ゲストは `cargo build -p systemw-sdk --target wasm32-wasip3` のように package 指定でビルドし、`--workspace --target wasm32-*` は使わない（ホスト専用クレートを含むため） |
| | `systemw-harmion-sdk` | Phase 2 プレースホルダ |
| | `apps/systemwd` | データディレクトリ・Node 起動、`0700` dir / `0600` socket、symlink 拒否、stale socket の安全な検出と除去（接続拒否を確認し inode 再確認後のみ削除）、`SO_PEERCRED` UID 一致検査、SIGINT/SIGTERM 終了、管理 API エンベロープ検証、`secret-set` の raw バイト消費（ログ・応答に出さない）。`ping` / `node_status` / `instance_ps` が動作、他は未実装エラー |
| | `apps/systemw` | CLI 骨格。socket 解決は `systemwd` と同じ `resolve_control_socket`（`--socket` > `SYSTEMW_CONTROL_SOCKET` > XDG 既定）。`status` のみ実動作 |
| | `systemw-android-ffi` | Phase 4 プレースホルダ（`cdylib`） |

未実装点は各ファイルの `TODO(phase-...)` と `not_implemented` 応答で明示する。
特に以下は Step 2 以降の担当:
- 実コンポーネントからの WIT メタデータ抽出（`WitContract` を生成する部分）
- ランタイムの WIT ホストバインディング（`systemw:state` / `alarm`、`wasi:keyvalue` / `config` / `logging` / `cli`）
- トリガー実行ランナー、`simple` の drain、epoch interruption、HTTP プロキシ・URL 正規化/SSRF・Secret 注入フック
- 管理 API の各操作ハンドラ（`PlanInstance` / `ApplyInstance` の承認フロー、`PublishApp` の成果物ステージ連携、Secret Store 暗号化、logs/KV）
- Secret Store の暗号化方式・鍵 metadata 列・State Bundle ステージング表（§12 の未決事項確定後、additive migration で追加）
- `systemw-sdk` のゲスト向け WIT 生成コードと属性マクロ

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
3. 管理 API を v2 エンベロープにし、PublishApp の成果物参照、承認 fingerprint、Secret の raw 入力経路、
   logs/KV read DTO を定義。`systemwd` の SO_PEERCRED・stale socket・SIGTERM・socket 解決統一を実装。

### Step 2. ランタイム最小縦スライス（次）
1. `systemw-runtime` に `wit/` から Wasmtime 51 のホストバインディングを生成し、
   `systemw:state` / `systemw:alarm` / `wasi:keyvalue` / `wasi:config` / `wasi:logging` /
   `wasi:cli`（空環境・null stdio）を実装。`Extension` の `CapabilityRegistry` と
   `TriggerSource` の実体をホストバインディングに接続する。
2. コンポーネントの WIT メタデータ抽出器を実装し、`WitContract` を `validate_component_wit` に渡す。
3. トリガー呼び出しランナー: イベント駆動は正常終了で auto-checkpoint、trap で rollback。
   `simple` は drain-requested → 最終 checkpoint → epoch interruption。
4. HTTP: URL 正規化器（パターンと同じ正規形規則）、resolve 後 IP 検査/SSRF、allowlist、Secret 注入フック。
5. `KvBuffer::snapshot_checkpoint` → `Store::apply_checkpoint` → `commit_checkpoint(token)` と
   `AlarmBuffer` の firing 消費をノードオーケストレータで 1 本に接続。
6. インメモリ/ローカル store で `systemw dev` を動かし、ゲスト 1 本が KV/checkpoint できることを確認。

### Step 3. 単体ノード完成（Phase 1 完了）
1. `systemw-store` と `systemw-node` の全機能化（app/instance/承認/secret 暗号文/alarm/制御表）。
2. トリガー駆動（HTTP/Scheduled/Oneshot/Simple/Alarm）、リース更新と自己フェンシング、`simple` の Drain。
3. `systemwd` の各管理 API ハンドラ（Plan/Apply の承認、PublishApp の成果物ステージ連携、logs/KV、
   Secret の暗号化保存と raw チャネル処理）、Surface ローカル入口（`127.0.0.1:<port>` + Host/Origin 検査）。
4. `systemw` CLI: `app build/publish`, `instance apply/ps/logs/handoff/stop/kv`, `run`, `secret`, `dev`。
5. `systemw-sdk` の WIT バインディング生成と属性マクロ、ユニットテスト用モック。
6. 受入: ローカル 1 台で「ゲスト登録 → HTTP/Scheduled 起動 → KV checkpoint → 再起動復元 →
   Secret 注入付き外部 HTTPS 送信」。

### Step 4. Harmion 連携（Phase 2）
1. `systemw-ext-harmion` の 5 フック実装と `harmion:*` WIT、`systemwd` の `ext-harmion` feature 配線。
2. `systemw-harmion-sdk`（Query AST、編集トークン、Subscribe 冪等化）。
3. リファレンスワークロード 2 種（Billing Collector / Mote ルーティング）を実機相当で稼働。

### Step 5. マルチノード（Phase 3）
1. `systemw-cluster`: Iroh トランスポート（4 ALPN 分離）、`iroh-blobs` バイナリ配布、
   OpenRaft 0.10.2 の adapter（型を外へ出さない）。
2. リース更新・`strict` 複製 ACK・`epoch` フェンシング、State Bundle 転送と 5 ステップ移管、
   移管中 HTTP プロキシのホールド、Active Membership の joint consensus。
3. 障害・分断・再構成の統合テスト（TLA+ モデルの前提と突合）。

### Step 6. Android（Phase 4）
1. `systemw-android-ffi` + 薄い Kotlin ホスト（ライフサイクル、オンデマンド起動、ローカルプロキシ）。
2. 実機で Cranelift JIT / Pulley の最小 WASI 0.3 コンポーネント実行を判定し経路を固定。

---

## 4. 直近の実装着手点

Step 1 の契約修正は完了したので、次は **Step 2 のランタイム縦スライス**に着手する:
1. `systemw-runtime` の WIT ホストバインディングと `KvBuffer`/`AlarmBuffer`/Store 接続。
2. `systemw-node` のトリガー実行ランナー（scheduled 1 本）と `systemw dev` 経路。

この 2 つで「TOML → WASM 起動 → KV 書き込み → checkpoint → 再起動復元」の最初の縦スライスが通る。
