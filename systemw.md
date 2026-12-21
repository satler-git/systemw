# systemw Architecture & Design Specification

更新日: 2026-12-20

個人所有の複数端末クラスタ（Linux / Android / 常設 Linux ノード等）上で、状態（KV）を持つ WASM コンポーネントを単一実行（`n == 1`）させる分散ランタイム `systemw` の設計仕様。

関連ドキュメント:

- [Harmion 同期フロンティア API 要件](docs/harmion-frontier-api.md)
- [Harmion OAuth refresh token family 調査メモ](docs/harmion-oauth-token-lifecycle.md)
- [TLA+ 形式検証](formal/README.md)
- [Wasmtime 51 / WASI p3 spike](spikes/wasmtime-p3/README.md)

---

## 1. 目的・位置づけ・前提

### 1.1 目的

- **単一実行保証 (`n == 1`)**: 生存ノードが 1 台以上あるクラスタ上で、各インスタンスの実行数を原則 1 に保つ。
- **状態付き WASM 実行**: 各インスタンスは独立した KV 状態を持ち、ノード間で実行権を移管する際は状態も同期・引き継ぎする。
- **対称な P2P クラスタ**: 通信・バイナリ配布・状態同期は Iroh を用いる。常設ノードが存在する場合もプロトコル上の特権マスターにはせず、稼働率の高い対等ノードとして扱う。
- **コアの汎用性**: コアランタイムは外部システム（Harmion 等）に依存しない。Harmion 連携はオプショナルな Extension として実装する。
- **非目標**: インスタンス間の依存関係解決（DAG 起動順制御など）は持たない。

### 1.2 Harmion アプリの 3 軸と `systemw` の役割

Harmion に接続するソフトウェアの性質を以下の 3 軸で整理する。

- **Surface 性**: ユーザーが直接参照・操作する UI を持つか。
- **Write 性**: Harmion に新しい情報を持ち込むか。
- **Interpret 性**: Harmion の既存情報を他ソフトウェアから再利用可能な形で解釈するか。

`systemw` は、**Surface 性を持たない、あるいは希薄（HTML 1 枚程度）な Write / Interpret 処理の受け皿**として位置づける。特に Android のようにバックグラウンド常駐アプリを個別に作りにくい環境で、`systemw` ホスト 1 つに集約する。

Interpret 性には 2 つのモードがある。

- **非同期・永続化型 (Reactive Interpret)**: Harmion の Subscribe で変化を検知し、外部 API / LLM 実行を経て結果を Harmion へ書き戻す。`n == 1` により複数端末からの二重実行・二重課金を防ぐ。
- **オンデマンド・純粋型 (Harmion Interpreter)**: `ext-harmion` が Harmion の Provider WS へ接続し `interpreter.invoke` を受ける。Harmion v1 で後回しにされた「自動起動・常駐」と、通信系 Capability を与えないことによる純粋性の強制を同時に満たす。

### 1.3 他基盤・周辺ツールとの責務境界

- **外部 SaaS 連携ツール（n8n 等）との境界**: Harmion の意味モデル（項目単位競合・編集トークン・名寄せ等の状態管理）に触る処理は `systemw` で実装する。Harmion と無関係で複雑な商用 SaaS OAuth 認証や既存コネクタが主体の処理（例: Teams の Excel 取得 → LINE 通知）は外部ツールへ逃がし、`systemw` の Capability 設計を肥大化させない。
- **Folio（文芸的プログラミング）との分離**: 構成定義の正本は Harmion に置かず `systemw` 側で持つ（起動順の循環依存と、Harmion の Write 権限を持つ別アプリからの構成書き換えによる任意コード実行経路を断つため）。Folio 上で定義を編集したい場合は、所有者の明示操作で `systemw` 管理 API へ流し込む一方向デプロイ（FolioOps）とする。

### 1.4 運用姿勢（Catch-up 運用）

- OCI 等の常設ノード確保を前提にしない。Phase 1〜2 は手元 PC 起動時に未処理分をまとめて捌く Catch-up 運用で実用化し、常設ノード（自宅機・VPS 等）や Android は後から対称に追加する。
- 将来的に稼働時間のすれ違いが課題になった場合のみ、Cloudflare DO 等を「計算ノードではなく暗号化 State Bundle の退避ロッカー」として追加できる余地を残す。

---

## 2. WASM ランタイムとコンポーネント構成

### 2.1 WASM ランタイム選定

- **Wasmtime 51.0.2** を採用し、バージョンを exact pin する（Rust 1.97 以上が必要。開発環境の rustc 1.100.1 は条件を満たす）。
- WASI 0.3（Component Model async）の p3 モジュールを使う。Wasmtime の p3 実装は現時点で experimental / unstable / incomplete と明記されているため、Wasmtime 依存を `systemw-runtime` の内側に閉じ込め、月次の更新を前提にする。p3 限定の修正は LTS にバックポートされない点に留意する。
- ゲスト向け WASI 0.3 バインディングは `wasip3`（最新は `wasi-0.3.2` 向け）を使う。Wasmtime 51 のホスト WIT は `wasi:*@0.3.0` だが、Wasmtime の linker は semver-compatible な名前解決を行う。初期 spike で 0.3.2 向けゲストと 0.3.0 ホストのリンク、async import、Epoch Interruption、HTTP フック等を確認済み（`spikes/wasmtime-p3/README.md`）。
- `wasi:keyvalue` / `wasi:config` / `wasi:logging` は WASI 0.3 の中核に含まれず、Wasmtime 公式実装も p2 向けまたは存在しない。systemw が必要とする範囲の WIT を `wit/` に vendor し、ホスト実装を自前で用意する（`wasi:keyvalue` は `store` のみ実装）。
- Epoch Interruption / Fuel およびメモリ上限設定を用いて、暴走防止と移管時の `Draining` タイムアウト制御を行う。
- Android（`aarch64-linux-android`）は Linux よりサポートが手薄なため、実装初期に実機での最小 WASI 0.3 コンポーネント実行（Cranelift JIT / AOT / Pulley 経路）をスパイク検証する。Pulley は `pulley` feature と `pulley64` ターゲットで利用でき、機能面は Cranelift と同等だが性能は約 10 倍遅い。

### 2.2 Cargo Workspace 構成

コアと拡張は静的リンク・Feature Flag 方式で分離し、依存方向を一方向に固定する。

| 層 | Crate / 配置 | 主な責務 |
|---|---|---|
| **共有・契約** | `systemw-domain` | App / Instance モデル、Capability 差分判定、整合性ポリシー、`epoch`・リース・移管（5 ステップ）の純粋な状態機械。I/O 非依存。 |
| | `systemw-protocol` | Iroh クラスタプロトコル DTO、ローカル管理 API 契約、TOML スキーマパーサ。 |
| | `wit/` | `systemw:state`、`systemw:alarm`、`systemw:trigger`、`harmion:*` 等の WIT 契約定義（全言語共通の正本）。 |
| **コア実行基盤** | `systemw-runtime` | Wasmtime ホスト実装。WASI 0.3 バインディング、KV バッファリング・`checkpoint()`、HTTP Allowlist ＋ Secret ヘッダ注入、`Extension` trait 定義。 |
| | `systemw-store` | ローカル永続層（SQLite / `rusqlite`）。App / Instance 定義、承認状態、KV 本体と `(epoch, kv_seq)`、Alarm 予約、Raft 制御状態、暗号化 Secret Store。 |
| | `systemw-cluster` | Iroh 接続管理、OpenRaft による制御プレーン合意（Active Membership・オーナーシップ・epoch）、ノード参加・休止宣言、`iroh-blobs` によるバイナリ・アセット配布、透過 HTTP プロキシ（移管中ホールド含む）。 |
| | `systemw-node` | `runtime` / `store` / `cluster` / `Extension` を束ねる中核サービス。トリガー駆動、移管オーケストレーション。 |
| **オプショナル拡張** | `systemw-ext-harmion` | `systemw-node` / `systemw-runtime` に一方向依存し、`harmion-client` 経由で Harmion 連携を提供する拡張クレート。 |
| **実行体・SDK** | `systemw-client` | ローカル管理 API クライアント（CLI・将来の管理 UI・FolioOps 等から利用）。 |
| | `systemw-sdk` | Guest 向けコア SDK（Rust）。トリガー属性マクロ、型付き KV / Config ヘルパ、内部 HTTP 呼び出し、ユニットテスト用モック。 |
| | `systemw-harmion-sdk` | Guest 向け Harmion 拡張 SDK（Rust）。型付き Query AST ビルダー、編集トークンラッパー、Subscribe 冪等化ヘルパ。 |
| | `apps/systemwd` | Linux 向け常駐デーモン。管理 API、ローカル HTTP プロキシ入口、OS スリープ／終了フック。 |
| | `apps/systemw` | 開発・デプロイ・運用 CLI（`dev` / `app` / `instance` / `secret`）。 |
| | `crates/systemw-android-ffi` | Android 向け FFI 層 ＋ 薄い Kotlin ホスト（OS ライフサイクル連動、オンデマンド起動、ローカルプロキシ）。 |

---

## 3. App と Instance、TOML 定義

### 3.1 概念分離

ソフトウェアのテンプレート（**App**）と実行実体（**Instance**）をファイル・ライフサイクルともに完全分離する。構成・バイナリ・状態はすべて `systemw` 自身のコントロールプレーンと Iroh（`iroh-blobs`）で同期する。

| 概念 | 管理ファイル / コマンド | 保持する情報 | 持たない情報 |
|---|---|---|---|
| **App（構成定義）** | `systemw-app.toml`<br>`systemw app publish` | `app_id`、ビルドコマンド、`.wasm` 群・静的アセット（HTML 等）のハッシュ、要求する Config キー・Secret スロット名、ヘッダ注入テンプレート | 具体的な設定値、Secret 実体名、ユーザー固有の権限範囲、配置・整合性ポリシー |
| **Instance（実行実体）** | `instance.toml` 等<br>`systemw instance apply` | `instance_id`、参照 `app_id`（最新追従 or リビジョン固定）、具体的な `config`、Secret Store 参照マッピング、許可ドメイン・拡張権限の絞り込み、整合性ポリシー・トリガー配置条件 | ビルド手順、ソースコード依存の情報 |

### 3.2 WIT と TOML の役割分担

- **`.wasm`（WIT メタデータ）が正本**: `import` している標準／拡張インターフェース、`export` しているトリガー種別。TOML には重複記載しない。
- **TOML が正本**: WIT では表現できない運用ポリシー（`wasi:http` の許可ドメイン、Secret 注入ルール、Cron 式、ノード種別ごとの実行可否・優先順位、整合性ポリシー、Extension 固有のフィルタ、名前付きトリガーインスタンス）。
- `publish` / `apply` 時に WIT メタデータと TOML の整合性を静的検証する。

### 3.3 `systemw-app.toml`

```toml
[app]
id = "llm-router"
wasm = "dist/llm_router.wasm"
assets = "dist/assets"          # 省略可

[build]
command = "cargo component build --release"

[config]
required = ["prompt_name"]      # 省略可。インスタンスに必須の Config キー

[capabilities]
http_outgoing = ["https://api.openai.com/*"]
secrets = ["OPENAI_API_KEY"]

[[capabilities.secret_headers]]
secret = "OPENAI_API_KEY"
header = "Authorization"
template = "Bearer {secret}"
hosts = ["api.openai.com"]
```

バリデーション規則:

- `schema_version`: 省略時は `1`。現在の対応値は `1` のみで、それ以外は拒否する
- `app.id`: `[a-z][a-z0-9-]{0,62}`
- `wasm`, `assets`: TOML からの相対パス。ハッシュは `app build` / `publish` 時に計算してリビジョンに保存し、TOML には書かない
- `[config] required`: インスタンスの `[config]` に必須のキー一覧
- `capabilities.http_outgoing`: URL パターン（`scheme://host[:port]/path`、小文字 DNS host、userinfo / query / fragment 禁止、`*` は末尾の完全なパスセグメント `/*` のみ許可）。パスは正規形のみ受理し、`.` / `..` セグメント、空セグメント `//`、percent-encoding、バックスラッシュ、非 ASCII を拒否する（RFC 3986 pchar から `%` を除いた文字と `/`）。外部は `https`、`http` は `*.systemw.internal` のみ。内部通信も `http://llm-gateway.systemw.internal/*` のように明示する
- `capabilities.secrets`: Secret スロット名一覧。インスタンスは全スロットを `[secrets]` で対応付ける
- `secret_headers`: `secret` は `secrets` に含まれること、`hosts` は `http_outgoing` の許可対象内であること。**HTTPS リクエストにのみ注入し、平文 HTTP には注入しない**。Secret 値に CR/LF/NUL を含む場合は登録を拒否する。`template` は `{secret}` をちょうど 1 回含み制御文字を持たないこと、`header` は RFC 7230 token で `Host` / `Content-Length` / `Transfer-Encoding` / hop-by-hop / proxy 認証等の予約ヘッダでないこと、同じ `(header 小文字, host)` が複数ルールで重複しないこと、`hosts` 内に重複がないことを必須とする
- `wasi:filesystem` / 生の `wasi:sockets` / `wasi:cli/run`（import・export とも）や、4.8 の許可 import / export にない interface を含むコンポーネントは拒否する
- `wasi:http/client` を import するのに `http_outgoing` が空なら拒否
- Secret 注入ヘッダのテンプレート・ヘッダ名・ホスト制約は 5.7 で静的検証する
- Extension の要求は WIT import から判定し、App TOML には書かない（インスタンス側の `[ext.<id>]` で設定する）

### 3.4 `instance.toml`

```toml
[instance]
id = "mote-to-anki"
app = "llm-router"                # 最新リビジョン追従
# app_revision = "sha256:..."     # 指定時はリビジョン固定
consistency = "bounded-lease"     # strict | bounded-lease | optimistic

[config]
prompt_name = "mote_to_anki"

[secrets]
OPENAI_API_KEY = "openai-personal"

# App の要求を狭める場合だけ指定（部分集合）
[capabilities]
http_outgoing = ["https://api.openai.com/v1/*"]

[triggers.http]
ingress = "local"                  # "local" で Surface を公開。省略時は "none"（外部非公開）
node_types = ["linux", "android"]

# scheduled は名前付きエンドポイントを複数定義できる
[triggers.scheduled.poll-emails]
cron = "*/5 * * * *"
timezone = "Asia/Tokyo"
node_types = ["linux", "android"]

[triggers.scheduled.reconcile]
cron = "0 3 * * *"
timezone = "Asia/Tokyo"
node_types = ["linux"]

# 手動実行も名前付き
[triggers.oneshot.reseed]
node_types = ["linux"]

# alarm は 1 インスタンスにつき 1 つ
[triggers.alarm]
node_types = ["linux"]

[ext.harmion]
read_kinds = ["mote"]
write_kinds = ["srs"]
```

`simple` を使う場合は他のトリガーと併用できないため、`simple` 専用のインスタンスとして定義する。

```toml
[instance]
id = "mote-listener"
app = "mote-subscriber"
consistency = "bounded-lease"

[triggers.simple]
node_types = ["linux"]
```

バリデーション規則:

- `schema_version`: 省略時は `1`。現在の対応値は `1` のみで、それ以外は拒否する
- `instance.id`: `[a-z][a-z0-9-]{0,62}`（内部ドメイン `<instance>.systemw.internal` に使う）
- `app`: App ID。`app_revision` 省略時は最新追従、指定時は固定
- `consistency`: `strict` / `bounded-lease` / `optimistic`（省略時は `bounded-lease`）
- `[config]`: フラットな文字列テーブル。App の `required` キーが無ければ `apply` 時にエラー
- `[secrets]`: App の全スロットを対応付け、余分なキーは拒否
- `[capabilities] http_outgoing`: 省略時は App の値を継承。指定時は部分集合のみ許可。`[]` は全拒否
- `[triggers.<kind>]`: コンポーネントが該当 WIT インターフェースを export しているときだけ許可
  - `scheduled` / `oneshot`: `[triggers.scheduled.<name>]` / `[triggers.oneshot.<name>]` の名前付きテーブルで複数エンドポイントを定義する。テーブルが無ければそのエンドポイントは存在しない（`scheduled` は `cron` 必須）
  - `http` / `simple` / `alarm`: 1 インスタンスに 1 つ。export されていれば既定で有効。`[triggers.<kind>]` で `enabled = false`、`node_types` を設定可能
  - `[triggers.http].ingress`: `"none"`（省略時）または `"local"`。`"local"` のときだけ 5.6 の Surface（`127.0.0.1:<port>` + `<instance>.localhost`）を公開する。内部メッシュ `<instance>.systemw.internal` と外部 HTTP 入口はこれとは別
  - `simple` を export するコンポーネントは他のトリガー（`http` / `scheduled` / `oneshot` / `alarm` / Extension トリガー）を export できず、TOML でも simple と他トリガーの設定を併用できない
  - 名前は `[a-z][a-z0-9-]{0,62}`
  - `node_types`: **ノードの種別**（個別ノード名・Node ID・ホスト名ではない）の許可リスト。先頭ほど優先。省略時は全種別で実行可能、`[]` は拒否。初期版の種別はホスト由来の `linux` / `android`
  - `scheduled` の `cron` は 5 フィールド、`timezone` は IANA 名（省略時 `UTC`）
  - `enabled = false` で無効化可能（名前付きトリガーではテーブル削除でも無効化できる）
- `[ext.<id>]`: コアには不透明。Extension がスキーマを検証する。`harmion` の例は上記のとおり
- Surface のルーティングはインスタンス ID から自動導出し、初期版の TOML には持たせない

### 3.5 継続アップデートと承認の分離

- App の新リビジョンを `publish` すると、追従設定のインスタンスが更新対象になる。
- 構成定義（要求）と承認状態（許可・ノードローカルまたは所有者署名）を分離し、**要求 Capability が増えていなければ再承認なしで自動更新**、新規権限が追加された場合のみ停止して所有者の承認を求める。
- 承認対象の実効 Capability は、正規化済み `http_outgoing` パターン、Secret スロット、有効な Secret ヘッダ注入ルール、非ベースラインの WIT import、有効なトリガー端点、有効な `[ext.<id>]` 設定（正規化 TOML）を含む。差分はパターンの包含関係と Secret ヘッダの host 部分集合で判定し、追加・拡大のみ承認を要求する。承認レコードには実効 Capability 集合の SHA-256 フィンガープリント、承認者、時刻を残す。

### 3.6 CLI・開発フロー

| コマンド | 役割 |
|---|---|
| `systemw dev [--instance <path>]` | 一時ディレクトリに単体ノードを開いて指定トリガーをワンショット実行する（クラスタ不要）。`SYSTEMW_SECRET_<REF>` で開発用 Secret を注入できる。**常駐 Surface・ファイル変更監視によるホットリロード・インメモリ KV は未実装**（一時ディレクトリ上の SQLite を使う）。 |
| `systemw app build` | `systemw-app.toml` の `[build].command` を実行し、生成された `.wasm` の WIT メタデータ（import / export）と TOML 宣言の整合性を静的検証する。 |
| `systemw app publish` | CLI がビルド・検証後、`.wasm` と静的アセットをノードのコンテンツアドレス blob ストア（Phase 1 はローカル CAS、Phase 3 は `iroh-blobs`）へステージし、`systemwd` 管理 API の `PublishApp` へ manifest、リビジョン digest、成果物参照（digest / blob id / size）を送信する。daemon はビルドコマンドを実行しない。 |
| `systemw instance apply <path>` | `instance.toml` を反映する。要求 Capability の差分を表示し、権限増加がある場合のみその場で所有者承認を取る。 |
| `systemw instance <ps\|logs\|handoff\|stop\|kv>` | 稼働ノード確認、ログ追従、手動移管、停止、KV のダンプ・操作。 |
| `systemw instance run <instance> --trigger <name>` | 名前付き oneshot トリガーを手動実行する。 |
| `systemw secret <set\|list\|rm>` | Secret Store への登録・一覧・削除（生値は TOML に書かず別経路で管理）。 |
| `systemw cluster <status\|members\|leave\|endpoint-id>` | クラスタの role / leader / Active Membership / peer 一覧・手動正常離脱（所有インスタンスを移管後、Raft 構成変更で Active から外す）・peer 設定用 endpoint id 生成。`--json` で機械可読出力。 |

---

## 4. WIT 契約と実行モデル

### 4.1 `systemw:state`

```wit
package systemw:state@0.1.0;

interface state {
  enum error {
    unavailable,
    io,
    rejected,
  }

  // 未確定バッファを確定する。strict では複製 ACK 待ちを含むため async。
  checkpoint: async func() -> result<_, error>;
  rollback: func() -> result<_, error>;

  // Drain 要求中なら true。simple のループが停止判断に使う。
  drain-requested: func() -> bool;
}
```

### 4.2 `systemw:alarm`

```wit
package systemw:alarm@0.1.0;

interface alarm {
  type unix-micros = u64; // Unix epoch からのマイクロ秒 UTC

  enum error {
    invalid-time,
    unavailable,
  }

  // 次回の動的 alarm を設定する。既存の予約があれば置き換える。
  set-alarm: func(at: unix-micros) -> result<_, error>;
  clear-alarm: func() -> result<_, error>;
  get-alarm: func() -> option<unix-micros>;
}
```

### 4.3 `systemw:trigger`

```wit
package systemw:trigger@0.1.0;

interface scheduled {
  // TOML の [triggers.scheduled.<name>] の name が渡される
  handle: async func(trigger: string);
}

interface oneshot {
  handle: async func(trigger: string);
}

interface simple {
  run: async func() -> result<_, string>;
}

interface alarm {
  use systemw:alarm/alarm@0.1.0.{unix-micros};
  handle: async func(at: unix-micros);
}
```

- HTTP は `wasi:http/handler@0.3.x` を export し、outgoing は `wasi:http/client@0.3.x`（型は `wasi:http/types@0.3.x`）を import する。
- **トリガーの export は async func とする**。p3（Wasmtime 51）の Component Model async では、同期 export から async import の `systemw:state/checkpoint` を待機できない（spike で `cannot block a synchronous task before returning` を確認）。ホストは `Store::run_concurrent` 上のタスクとして各トリガーを呼び、`checkpoint().await` を直接待てるようにする。`wasi:http/handler` も WASI 0.3 で async である。
- 1 コンポーネントは複数の trigger interface を export できる。
- 同一トリガー種別の複数エンドポイントは、WIT の `export label: interface-path` を複数書くのではなく、名前付きトリガーを TOML に定義して `trigger: string` でゲストへ渡す方式にする。Rust の `wit-bindgen-rust 0.64.1` は同じ InterfaceId を2回 export すると assert で失敗するため、これを避ける。
- `scheduled` / `oneshot` は名前付きで複数、`http` / `simple` / `alarm` は 1 インスタンスに 1 つ。
- ホストはコンポーネントの WIT import/export メタデータから利用可能な Capability とトリガー種別を検査する。

トリガー種別:

- **`http` (Socket Activation)**: リクエスト到達時に起動し、アイドル後に終了。パス等のルーティングはゲスト内で行う。
- **`scheduled`**: 構成定義（TOML）の Cron で起動する定期実行。
- **`oneshot`**: 手動・単発実行。`systemw instance run --trigger <name>` で指定する。
- **`simple`**: 常駐ループ（外部 WS 維持など）。
- **動的 `alarm`**: WASM から `set_alarm(timestamp)` で予約する状態依存の次回起動（予約時刻は KV と一緒に同期）。

### 4.4 KV 仕様

提供するのは `wasi:keyvalue/store` インターフェースの範囲。

- **キー**: UTF-8 文字列（`string`）
- **値**: 任意のバイト列（`list<u8>`）。ホストは値を解釈しない。構造化データは SDK の型付きヘルパで JSON（`serde`）等をバイト列にして保存する
- **バケット**: インスタンスごとに 1 つ。ゲストは `open("default")` で取得する
- **操作**: `get` / `set` / `delete` / `exists` / `list-keys`
- **スコープ**: インスタンス単位。同じインスタンスの全トリガーから共有され、別インスタンスからは見えない。ノード間では State Bundle と一緒に移管・同期される
- **整合性**: 未確定バッファは Read-Your-Writes（`get` / `exists` / `list-keys` は書き込み直後の値を含む）。`checkpoint()` で一括して原子的に確定し、`rollback()` や trap で未確定分を破棄する
- **並び順**: `list-keys` の順序は保証しない。カーソルはホスト告示の不透明値として扱う
- **初期版で提供しないもの**: `wasi:keyvalue` proposal の `atomics` / `batch` / `watch`。集計・検索・インデックス・複数インスタンス間トランザクションは持たない
- **大きなデータ**: 不変アセットや画像原本は KV ではなく、静的アセット / Iroh Blobs / Harmion 側に置く
- **ホスト管理状態**: alarm 予約は KV バケットには見せず、ホスト管理の別状態として同じ checkpoint トランザクションで確定する
- **サイズ上限（初期値・設定可能）**: キー 1 KiB、値 1 MiB、インスタンス全体 64 MiB。上限超過は `error::other` として返し、その `checkpoint()` は部分的に確定せず失敗させる

### 4.5 実行モデルと並列性

- 1 インスタンスのトリガー呼び出しは、既定ではホストが**完全直列化**する（同時に 1 呼び出しのみ）。KV の未確定バッファ、自動 checkpoint、alarm 消費はこの直列化された実行単位で扱う。
- コンポーネントが `wasi:keyvalue/store` を import しない「ステートレス App」は、WIT メタデータの静的検査により並列実行可と判定し、同一インスタンス内の複数呼び出しを並行実行してよい。`systemw:state` / `systemw:alarm` も import しないことを判定条件に含める（状態・予約を持つため）。並列実行では外部副作用の順序や重複は保証しない（アプリ責任）。HTTP エリアでの応答遅延は許容する。
- `simple` を export するコンポーネントは他のトリガーを export できず、他トリガーとの併用を拒否する。`simple` のライフサイクルはゲスト自身が管理し、ホストからの追加通知は設けない。
- 各トリガー export は async であり、ホストはコンポーネントモデルの async タスクとして実行する。イベント駆動トリガーの正常終了時 auto-checkpoint と trap 時 rollback は、このタスクの完了・失敗を境界に行う。

### 4.6 KV トランザクションと `simple` の Drain 契約

ホストはインスタンスごとに未確定の書き込みバッファ（Read-Your-Writes）を持ち、`wasi:keyvalue` の `set` / `delete` を受ける。

- **イベント駆動系 (`http` / `scheduled` / `oneshot` / Extension トリガー)**: ハンドラ正常終了時にホストが自動で `checkpoint()`（ローカル永続化・`kv_seq` 更新・整合性ポリシーに応じた複製）を実行する。Trap 時は自動ロールバック。任意タイミングで明示的に `checkpoint()` を呼ぶことも可能。
- **常駐系 (`simple`)**: 処理の区切りで WASM 側から `systemw:state/checkpoint()` を明示的に呼び出す。

`simple` は常駐ループでハンドラが自然終了せず、WASM のメモリ状態はスナップショットできないため、Drain では確定済みの KV カットを取った位置で止める契約にする。

**ゲスト側の義務**:

- `run` の区切りで `drain-requested()` を確認し、`true` なら処理を完了して `checkpoint().await` を呼び、`run` から正常終了する。
- 通常運転中も外部 ACK や長時間処理の前など意味のある区切りで `checkpoint()` を呼ぶ。
- WASM 線形メモリ上の状態は移管されないため、再開に必要な状態はすべて KV・alarm・Extension の `ext_state` に載せる。外部接続（WebSocket 等）は再開後に張り直す。

**ホスト側の Drain 手順**:

1. 新規トリガー受付を止め、`drain-requested()` を `true` にする。実行中のハンドラは完了を待つ。
2. `simple` から `checkpoint()` が成功したら、そのスナップショットを最終カットとして保存する。
3. `run` が正常終了した場合は、残っている未確定バッファをホストが追加チェックポイントして最終カットとする。
4. 最終カットが確定したら、ゲストがまだ動いていても次の安全な境界／epoch deadline で強制停止する。このときの trap はロールバック扱いにしない。最終カットより後の書き込みは拒否または破棄し、確定済みカットは保持する。
5. `drain_timeout`（既定 30 秒、設定可能）以内に checkpoint／終了が来なければ、epoch interruption で強制停止し、最後に成功した checkpoint までを Frozen 状態とする。未確定分は破棄し、警告ログを残す。移管は最後の確定カットで続行する（中止を選べる設定にしてもよい）。
6. 確定済みの KV・alarm・Extension の `ext_state` を State Bundle に載せて移管する。

trap の扱い:

| 状況 | 扱い |
|---|---|
| 通常運転中の trap | 最後の checkpoint 以降の未確定バッファを自動ロールバック |
| Drain 中に最終 checkpoint 後に epoch interruption | 確定済み最終カットを保持し、それ以降の未確定分だけ破棄 |
| Drain timeout で強制停止 | 最後の成功 checkpoint を保持し、それ以降の未確定分を破棄して Frozen |

再開時は新しい WASM インスタンスを起動し、確定済み KV・alarm・`ext_state` を読み込んでから `simple.run` を呼ぶ。WASM メモリや実行中 Future は引き継がれない。

### 4.7 動的 Alarm の実行モデル

単一予約（Cloudflare Durable Objects の Alarms 相当）で運用する。複数のリマインダやバッチ処理が必要な場合は、ゲストが KV に予定キューを持ち、次に起動すべき最小時刻を `set_alarm` する。

- 予約は KV と同じトランザクションで未確定バッファに載せ、`checkpoint()` で確定する。
- 期限到来で `alarm` トリガーを呼ぶ。呼び出し中、予約はまだ未消化扱い。
- ハンドラが正常終了して自動／明示チェックポイントが確定したとき、ゲストが新しい `set_alarm` や `clear_alarm` をしていなければ、発火済みの旧予約を同じコミットで消費する。新しい `set_alarm` があればその時刻を、`clear_alarm` があれば空を採用する。
- trap したら通常どおり未確定バッファをロールバックし、旧予約は残る。ホストは指数バックオフで再実行する（例: 2 秒開始、倍々、最大 6 回。設定可能）。
- 同一インスタンスの alarm ハンドラは同時に 1 つだけ実行する。
- ノード停止中に期限を過ぎた予約は、次回オーナー起動時に即時発火する。

---

### 4.8 ゲスト WIT world と許可インターフェース

WIT の正本は `wit/` に置く。`wit/world.wit` は App 用の world テンプレート、`wit/deps/` に `systemw:state` / `systemw:alarm` / `systemw:trigger` と vendor した標準 WIT を置く。App はテンプレートから必要な import / export だけを残して world を定義する。

**許可 import**（すべて明示的に import されたものだけを提供する）:

- `systemw:state/state@0.1.0`、`systemw:alarm/alarm@0.1.0`
- `wasi:keyvalue/store@0.2.0-draft`（`atomics` / `batch` / `watch` は不許可）
- `wasi:config/store@0.2.0-rc.1`
- `wasi:logging/logging`（unversioned proposal）
- `wasi:clocks/{types,monotonic-clock,system-clock}@0.3.x`（`timezone` は `clocks-timezone` 機能を有効にした場合のみ）
- `wasi:random/random@0.3.x`（`insecure` / `insecure-seed` は不許可）
- `wasi:cli/{environment,exit,types,stdin,stdout,stderr,terminal-input,terminal-output,terminal-stdin,terminal-stdout,terminal-stderr}@0.3.x`（Rust `std` 向け。ホストは空の環境変数・引数・cwd、端末なし、stdin は EOF、stdout/stderr はノードログへ上限付きで取り込む。`wasi:cli/run` は import・export とも不許可）
- `wasi:http/client@0.3.x`（`http_outgoing` が空なら import 自体を拒否）と `wasi:http/types@0.3.x`
  （`http_outgoing` が空でも `wasi:http/handler` を export するコンポーネントに限り handler の型参照用として許可。
  `client` なしでは送信できないため送信権限にはならない）
- Extension WIT（有効な Extension かつ `[ext.<id>]` がある場合のみ）

**許可 export**:

- `wasi:http/handler@0.3.x`
- `systemw:trigger/{scheduled,oneshot,simple,alarm}@0.1.0`
- Extension トリガー（有効な Extension の場合のみ）

未知の import / export、`wasi:filesystem/*`、`wasi:sockets/*`、`wasi:cli/run`、許可外の `wasi:cli/*` interface、未許可バージョンは `app build` / `publish` で拒否する。Wasmtime 51 のホスト WIT は `wasi:*@0.3.0`、ゲストの `wasip3` 0.3.2 とは semver 互換（0.3.x）でリンクし、`wasi:clocks` / `wasi:random` / `wasi:cli` / `wasi:http` は `0.3.x` の patch 差を許可する（pre-release / build suffix は不許可）。`wasi:keyvalue/store@0.2.0-draft` は `list-keys` 等の標準シグネチャを vendor し、`systemw` が KV サイズ上限をホスト側で強制する。

world テンプレート（`wit/world.wit`）:

```wit
package systemw:app@0.1.0;

world app {
  // systemw
  import systemw:state/state@0.1.0;
  import systemw:alarm/alarm@0.1.0;

  // WASI / systemw capabilities
  import wasi:keyvalue/store@0.2.0-draft;
  import wasi:config/store@0.2.0-rc.1;
  import wasi:logging/logging;

  import wasi:clocks/types@0.3.0;
  import wasi:clocks/monotonic-clock@0.3.0;
  import wasi:clocks/system-clock@0.3.0;
  import wasi:random/random@0.3.0;

  // Rust std が使う WASI CLI（ホストは空環境・stdio sink を提供）
  import wasi:cli/environment@0.3.0;
  import wasi:cli/exit@0.3.0;
  import wasi:cli/types@0.3.0;
  import wasi:cli/stdin@0.3.0;
  import wasi:cli/stdout@0.3.0;
  import wasi:cli/stderr@0.3.0;
  import wasi:cli/terminal-input@0.3.0;
  import wasi:cli/terminal-output@0.3.0;
  import wasi:cli/terminal-stdin@0.3.0;
  import wasi:cli/terminal-stdout@0.3.0;
  import wasi:cli/terminal-stderr@0.3.0;

  // http_outgoing を使う場合のみ残す
  import wasi:http/types@0.3.0;
  import wasi:http/client@0.3.0;

  // triggers
  export wasi:http/handler@0.3.0;
  export systemw:trigger/scheduled@0.1.0;
  export systemw:trigger/oneshot@0.1.0;
  export systemw:trigger/simple@0.1.0;
  export systemw:trigger/alarm@0.1.0;
}
```

- ゲストの `std` が自動的に import する上記 `wasi:cli` / `wasi:clocks` / `wasi:random` 等は、リンク時にホストが標準実装を提供する。環境変数・引数・cwd は空、stdin は EOF、stdout/stderr はログへ取り込み、端末は提供しない。`wasi:cli/run` は import も export も許可しない
- `systemw:trigger/simple` は他のトリガーや Extension トリガーと同時に export できない（§4.5）
- `wasi:http/handler@0.3.x` は `[triggers.http]` がある場合のみ、Extension トリガーは Extension が有効な場合のみ有効

---

## 5. Capability モデルと Extension

### 5.1 提供する Capability

WASI Component Model に基づき **Deny by default** とする。

- **標準 WASI**: `wasi:http` (incoming / outgoing)、`wasi:keyvalue`（`store` のみ）、`wasi:clocks`、`wasi:random`、`wasi:logging`、`wasi:config`。`wasi:http` の送信先は allowlist で強制制限する。
- **`systemw` 独自**: `systemw:state` (`checkpoint`, `rollback`, `drain-requested`)、`systemw:alarm` (`set-alarm`, `clear-alarm`, `get-alarm`)、`systemw:trigger`、および Secret 注入。
- **原則非提供**: `wasi:filesystem` および生の `wasi:sockets` は提供せず、永続状態を Instance KV または Extension 先に限定する。

### 5.2 Secret Store と注入

- 生のシークレット値は `systemw secret set <name>` で Secret Store に登録し、Instance 定義には参照名（ハンドル）のみを記述する。
- WASM には生値を渡さず、構成定義に基づき許可ドメインへの `wasi:http` 送信時にホスト側でヘッダ等へ自動注入する。注入は HTTPS に限定する。
- Secret Store は**ノードローカル**であり、ノード間で同期しない。State Bundle にも含めない。保存時はノードローカル鍵で暗号化し、鍵の保護方法（OS の秘密保管等）は実装時に定める。
- 各ノードで利用する Secret はそのノードで個別に登録する。移管時の `Prepare` は移管先に必要な Secret 参照が存在するかを確認し、無ければ移管を拒否する。

### 5.3 `wasi:http` 透過プロキシと内部ルーティング

- **外部向け (Surface)**: 各ノードの loopback HTTP/HTTPS からアクセスされたリクエストを、現在インスタンスが稼働しているノードへ Iroh 経由で透過プロキシする。
- **インスタンス間通信**: 仮想内部ドメイン（`http://<instance>.systemw.internal/`）宛ての `wasi:http` を現在オーナーノードへ転送し、外部通信＋Secret を持つゲートウェイ（例: `llm-gateway`）と業務インスタンスの特権分離を行う。

### 5.4 特権分離パターン

外部通信＋Secret を持つ薄いゲートウェイと、Harmion データに触れる業務インスタンスを仮想内部ドメインで分離する。

- **`llm-gateway` インスタンス**: `api.openai.com` 等への `wasi:http` ＋ Secret 注入のみ許可。**Harmion 権限はゼロ**。プロンプト適用・リトライ・構造化出力検証を担う。
- **業務インスタンス（例: `mote-summarizer`）**: Harmion 権限（対象 `kind` のみ）＋ `http://llm-gateway.systemw.internal/` への `wasi:http` のみ許可。**外部インターネット通信も API キーも一切持たない**。

### 5.5 Extension Trait（5 つの汎用フック）

コアは外部システムの概念を持たず、以下の 5 フックで拡張と連携する。

1. **Capability Provider**: Wasmtime `Linker` へ WIT `import` を登録し、インスタンス設定の拡張ブロック（不透明データ）を受け取る。
2. **Trigger Source**: 外部イベント契機で指定インスタンスの `export` 関数を叩き、終了時に `checkpoint()` する実行口を利用する。
3. **Placement / Health Check**: 配置判定・移管 `Prepare` 時に、対象ノードで拡張が有効かつ健全かを返す。
4. **Handoff Hook**: 移管時の State Bundle に `ext_state: Map<ExtId, Bytes>` を載せる。移管元で `on_freeze() -> Option<Bytes>`、移管先で `on_before_resume(Bytes, ConsistencyPolicy)` を呼ぶ。
5. **Provisioning Hook**: ノード追加・移管 `Prepare` 時に対象ノードの拡張設定・資格情報（例: Harmion のアプリ grant）を確認し、必要なら所有者操作で事前準備する。Secret 値自体は同期せず、各有効ノードで個別に用意する。

---

### 5.6 ネットワーク境界

ネットワーク面は次の4層に分離し、用途ごとに認証・公開範囲を固定する。

1. **管理 API（制御プレーン）**: Linux は `$XDG_RUNTIME_DIR/systemw/control.sock` の Unix domain socket。ディレクトリは `0700`、socket は `0600`、symlink を拒否し、`SO_PEERCRED` の UID が起動ユーザーと一致することを検査する。TCP では公開しない。Android はアプリ内 FFI。同一 UID のプロセスは信頼境界内とする（Harmion と同様）
2. **Surface（アプリ HTTP 入口）**: `127.0.0.1:<port>` で待ち受け、インスタンスごとに `<instance_id>.localhost` をオリジンとする。Host ヘッダは `<instance_id>.localhost:<port>` に完全一致（`X-Forwarded-Host` は無視）、非 GET リクエストは `Origin` が同一オリジンであることを必須とし、`Origin` のないブラウザ要求は拒否する。`Sec-Fetch-Site` は補助的な検査に使う。GET でも副作用を起こさない。公開は `[triggers.http].ingress = "local"` の明示指定時のみで、省略時は非公開。`*.localhost` の解決はブラウザ依存なので実機確認する
3. **内部メッシュ（インスタンス間）**: `<instance>.systemw.internal` は DNS を使わず、ホスト内ルーターだけが解決する。Surface からの Host 偽装では到達できない。`http_outgoing` の allowlist に内部ドメインを明示した場合だけ宛先にできる。単一ノードではホスト内ルーターで宛先インスタンスの `wasi:http/handler` を直接呼び、外部へ平文 TCP を出さない。複数ノード間の転送は認証済み Iroh 接続上のみで、平文 TCP は許可しない。ループ検出用の呼び出しチェーンとホップ数上限を設ける
4. **外部 HTTP 入口**: Phase 1〜2 では提供しない。必要時は Surface とは別の loopback ポートまたは Unix socket の External Ingress とし、プロキシ認証、公開ホストからインスタンスへの明示対応付け、ブラウザ向け CSRF 検査とは別のルール、アプリ側の Webhook 署名検証を必須にする。Surface の Host 一致ルールを流用しない

**Iroh**: 標準リレー・ディスカバリで開始してよい。将来の自前リレーに備え、ノード設定で relay URL / discovery を差し替え可能な口を用意する。ALPN は制御 / 状態転送 / Blobs / HTTP プロキシの4チャネルに分ける。Iroh の暗号化だけを参加認証の根拠にせず、Node ID・公開鍵・Membership を確認する。

**移管中**: Draining / Frozen のノードは HTTP プロキシへ最大5〜10秒リクエストをホールドする。epoch + 1 を通知され次第、新オーナーへ再転送する。ホールド超過時は 503 + `Retry-After`。ボディ送信済みの非冪等リクエストは自動再送しない。オンデマンドの HTTP 起動は、その時点で Raft 所有権が取れ、`node_types`・Secret・Extension の要件を満たす場合のみ行う。

### 5.7 HTTP 送信 allowlist・SSRF 防御・Secret 注入

- **URL 正規化後に照合**: URL パース・正規化を完了してから allowlist と照合し、正規化後の URL をそのまま送信に使う。userinfo は拒否。host は小文字化し末尾ドットを正規化。default port を補完し、ドットセグメントと percent-encoding を正規化して二重解釈を防ぐ。`*` はパスの末尾にのみ許可し、scheme / host のワイルドカードは禁止する
- **scheme 制限**: 外部宛先は `https` のみ。`http` は `*.systemw.internal` のみ許可する
- **DNS 解決後の IP 検査**: 解決した全 IP を検査し、loopback / private / link-local / multicast / unspecified / reserved / IPv4-mapped IPv6 等を拒否する（SSRF 対策）。検証済み IP に接続を固定し、SNI・Host は元のホスト名を使う。外部 private アドレスへの許可は設けない
- **リダイレクト**: 自動追従せず 3xx をゲストへ返す。再送時は URL を再検証する
- **Secret 注入**: App の `secret_headers` ∩ Instance の `http_outgoing` 許可 ∩ HTTPS ∩ 許可ホストがすべて成立する場合だけ注入する。ゲストが同じヘッダ名を指定しても上書きさせない。ヘッダ名・テンプレートは向かう先ごとに静的検証し、Secret 値に CR/LF/NUL があれば拒否する。Secret をログ・エラー・永続化に出力しない。リダイレクト先には付けず、内部ドメイン宛てには注入しない
- **Asset / Surface**: Surface からのリクエストにホストが注入した Secret をゲストへ渡さない。レスポンスの `Set-Cookie` 等は Surface のオリジン規則に従う

---

## 6. SDK と言語サポート

正本は `wit/` の WIT パッケージとし、SDK は薄い Ergonomics 層として分離する。

### 6.1 言語サポート方針

- **Rust を第一級サポート**: `systemw-sdk`（コア）と `systemw-harmion-sdk`（拡張）を別 crate として公式提供する。
- **他言語（TypeScript / Python 等）**: 初期は専用 SDK を作らず、WIT パッケージからの自動バインディング生成（`componentize-js` 等）を基本とする。WIT の standard interface を揃えることで他言語からも利用しやすくする。

### 6.2 `systemw-sdk`（Guest Core SDK）の責務境界

- **持たせる責務**:
  - トリガー登録の属性マクロ（`#[systemw::http]`、`#[systemw::scheduled]`、`#[systemw::oneshot]` 等）。
  - 型付き KV / Config ヘルパ（`serde` による JSON 読み書き）、`checkpoint()` / `rollback()` / `alarm::set()` の簡易呼び出し。
  - HTTP 送受信・HTML 1 枚 Surface 用の簡易ルーター・内部インスタンス呼び出しヘルパ。
  - Wasmtime 不要で `cargo test` を回せるユニットテスト用モック（インメモリ KV・固定 Config）。
- **持たせない責務**: 認証、Secret 取得、外部通信のリトライ基盤、暗号化（すべてホスト側の責務）。

### 6.3 `systemw-harmion-sdk`（Guest Extension SDK）の責務

- 型付き Query AST ビルダー。
- 編集トークンを引き継ぐ保存ラッパー。
- Subscribe 冪等化ヘルパ（KV または属性に記録した処理済み版 ID と現在版 ID を照合する定型処理）。

---

## 7. 分散制御・Raft・移管

### 7.1 制御プレーンと Raft

クラスタの制御情報（Active Membership の確定、インスタンスのオーナーシップ、epoch、リース状態）は **OpenRaft 0.10.2** を pin して Raft ログで合意する。

- Raft のリーダーは term ごとに選出される一時的なコーディネータであり、特定ノードを特権マスターにはしない。
- OpenRaft は Tokio 上の非同期実行、ネットワーク・ストレージ・スナップショットの差し替え、generalized membership、線形化可能読み出しに対応する。制御状態は小さく、SQLite の専用テーブルに永続化する。
- OpenRaft は pre-1.0 で API・ディスク形式が minor 間で変わり得るため、OpenRaft の型を外へ漏らさない adapter 越しに使い、バージョン固定と移行方針を持つ。
- **Active 集合を Raft の投票集合とする**。
  - 正常離脱するノードは、Handoff 完了後に Raft の構成変更として Active 集合から外し、コミット後に休止する。1 台ずつオンラインなまま変更する。
  - 構成変更は joint consensus に従い、旧 Active 集合の過半数と新 Active 集合の過半数の両方が到達可能な場合のみコミットする。離脱ノードはオンラインで、かつインスタンスのオーナーではないこと（先に Handoff を完了していること）を条件とする。
  - 通信断やタイムアウトだけで自動的に Inactive にはしない（過半数を失った側では `strict` は停止する）。
  - 復帰したノードは非投票（learner 相当）のまま追いつき、Raft の構成変更で Active 集合へ戻す。
  - 除名済みノードからの Raft RPC はクラスタ層で拒否する。
  - Active 2 台の過半数は 2/2 なので、片方の突然死で `strict` は停止する（仕様どおり）。可用性を上げるには Active 3 台以上が必要。
- KV 本体は Raft ログに載せない。`strict` のチェックポイント複製 ACK は別経路で集め、Raft で確定した所有権・epoch と整合させる。過半数 ACK が取れない場合はローカル実行をフェンス（新規トリガー拒否・resident 停止）し、レプリカへの全量スナップショット再同期が成功するまで再開しない。bounded-lease/optimistic は非同期に差分と定期全量スナップショットを複製する。
- **所有権リースと自己フェンシング**: 確定済み制御状態は `owner`・`epoch`・`lease_until` を持つ。`lease_until` は制御プレーンの権威時刻（Raft がコミットした時刻）を基準にした UTC マイクロ秒で、各ノードのローカル時計とは区別する。オーナーは Raft にリース更新をコミットできている間だけ実行を続け、届かなくなったら**自分のローカル時計が `lease_until` に達した時点**（`local_now < lease_until` の間のみ実行可）でトリガー受付・外部 I/O・checkpoint を停止する（自己フェンシング）。各ノードのローカル時計が制御プレーン時刻から最大 `S` ずれるとすると、旧オーナーは制御時刻で最大 `lease_until + S` まで実行し得る。他ノードは**自分のローカル時計が `lease_until + 2S` 以上**になるまで（制御時刻で最大 `lease_until + S` 早くても）`epoch + 1` の引き継ぎを Raft にコミットしてはならない。これにより旧オーナーの実行可能期間（制御時刻 `< lease_until + S`）と新オーナーの開始可能期間（`>= lease_until + S`）は重ならない。リース更新・移管 Commit・takeover の新しい `lease_until` はノードのローカル時刻ではなく制御プレーン時刻で計算する。新オーナーは線形化読み出しで所有権・epoch・リースを確認してから実行を開始する。Graceful Handoff の Commit は旧オーナーが Frozen で実行を止めていることを前提に `epoch + 1` と新リースをコミットする。

### 7.2 State Bundle

```text
StateBundle {
  instance_id: InstanceId,
  epoch: u64,                     // 所有権切替ごとに単調増加する Fencing Token
  kv_seq: u64,                    // checkpoint() ごとに単調増加
  kv_data: SnapshotOrWal,         // KV 本体 + 動的 alarm 予約状態
  ext_state: Map<ExtId, Bytes>,   // Extension ごとの不透明状態
}
```

リース（`owner`・`epoch`・`lease_until`）は Raft で確定する動的な制御状態であり、State Bundle には含めない。古い `epoch` からの状態更新やリース延長は全ノードが無条件で拒否する。

### 7.3 整合性ポリシー

| ポリシー | リース獲得条件 | KV 複製条件 | 突然死・分断時の挙動 |
|---|---|---|---|
| **`strict`** | Raft で確定したアクティブ集合の過半数承認が必須 | 他アクティブノードへの同期複製後に確定。失敗時はローカル実行をフェンスし、過半数への全量スナップショット再同期後に再開 | 孤立ノードでは起動しない（停止許容） |
| **`bounded-lease`** | 正常時はハンドオフ。通信断は新オーナーのローカル時計で `lease_until + 2×時計ズレ許容` 到達後に引き継ぎ | 非同期複製（差分 + 定期全量スナップショット） | 直前数秒の KV 欠損を許容（冪等キーで吸収） |
| **`optimistic`** | 制御 quorum から孤立した場合、ローカル複製済みの最新 KV とローカル epoch で即起動可。quorum 回復後、Raft の takeover または権威状態へ調停する | 非同期複製（差分 + 定期全量スナップショット） | オフライン単体ノードでも即座に応答。旧オーナーと並行実行し得る（単一実行の保証は relaxed。形式モデルで `Policy = "Optimistic"` の条件付き不変条件として検証） |

### 7.4 移管プロトコル（Graceful Handoff）

ノード A → ノード B の移管は `Running` → `Draining` → `Frozen` → `HandedOff` の 5 ステップで行う。

1. **Prepare（無停止）**: B の `.wasm`・構成・Capability 承認・Secret・Extension 健全性を確認。バイナリ未取得なら A を動かしたまま先行転送する。
2. **Drain**: A が新規トリガー受付を止め、実行中ハンドラ完了または `simple` の最終 `checkpoint()` を待って `Frozen` に移行する（詳細は 4.6）。
3. **Transfer**: A が確定済み `StateBundle`（`on_freeze` 出力含む）を Iroh で B へ送り、B がステージング保存＋`on_before_resume` を実行する。`on_before_resume` は副作用を持たず、移管先の Secret・Extension・Harmion 同期完了などの準備確認だけを行う。
4. **Commit（唯一の所有権切替点）**: A（移管元）が、B がステージングを反映したことを確認したうえで、Raft ログに `epoch + 1` への所有権切替と新しい `lease_until` をコミットする。Commit の proposer が B ではなく A なのは、続く `Activate` が「B のローカル時計」でリース有効性を判定する契約（§7.3）を持つため、Commit と Activate を別ノードの独立した提案に分けない方が状態遷移を単純にできるからである（[phase3.md](docs/phase3.md) §1 に設計判断を記録）。
5. **Resume & Release**: B が線形化読み出しで所有権・epoch・リースを確認してからインスタンスを起動しルーティング表を更新。A は完了通知または Raft の新しい epoch を確認して旧 `epoch` を破棄する。

- **Commit 前の失敗**: 所有権は A のまま。A は Raft への線形化読み出しで自分が現在もオーナーで epoch が変わっていないことを確認できた場合に限り `Frozen` を解除して再開する。タイムアウトや B の否定応答だけでは再開しない。B はステージングを破棄する。
- **Commit 後の ACK 喪失**: A は `Frozen` 後、明示的な中止またはクラスタへの `epoch` 確認なしに再開せず、`epoch + 1` 検知時に降伏する。
- **Commit 後の Activate 遅延・lease 失効**: `handoff` が `Committed` の間は他ノードの takeover が禁止されている。B は線形化読み出しで所有権・epoch・旧リースを観測した後、`Activate` が権威時刻で新しい `lease_until` を再発行して handoff を解除する。これにより B が `lease_ttl` を超えて停止しても復旧できる（TLA+ の `Activate` で検証済み）。
- **Commit 後のターゲット恒久喪失**: B のディスク喪失などで `Activate` が恒久的に完了できない場合、`Committed` の handoff は通常の遷移（`takeover` は handoff 中を拒否し、`abort_before_commit` は `Committed` を拒否する）では解除できない。この状態はオペレータの明示操作（`systemw instance force-release <instance>`）で回復する。所有権を生存ノードへ `epoch + 1` で移して handoff を解除するため、仮に旧ターゲットが復帰しても epoch でフェンスされる。
- **移管中の HTTP プロキシ**: `Draining` を受けたプロキシは数秒間リクエストをホールドし、オーナー切替後に B へ転送する。

所有権切替のコミット結果は Raft ログを正本とし、A・B は `epoch` 確認時に Raft の確定状態を参照する。

### 7.5 移管の発動トリガーと安定化

- **正常離脱フック**: Linux は systemd / D-Bus の `PrepareForSleep`・シャットダウンシグナル、Android は OS ホストからのライフサイクル停止・バックグラウンド移行通知で自動移管を発動する。`systemwd` は SIGINT/SIGTERM で所有インスタンスの handoff と Active Membership からの離脱を期限付きで試行し、失敗時は通常のフェンス（停止 + リース失効）へフォールバックする。
- **手動移管**: CLI（`systemw instance handoff`）や管理 UI からの明示指示。
- **リバランス**: 優先ノード復帰時に自動で実行権を戻す仕組みは **Phase 3 では未実装**（health 駆動の移管に「優先ノード」の概念が無く、Active なノードが対等な候補になる）。
- **クールダウン（実装済み）**: Handoff の `Activate` でインスタンスを受け取ったノードは、`Node::set_health_handoff_cooldown` の窓（既定 `DEFAULT_HEALTH_HANDOFF_COOLDOWN` = 5 分）のあいだ、そのインスタンスを health 駆動の自動移管で動かさない（`ClusterGate::health_handoff_cooldown_until`）。窓の間は移管を試みない代わりに admission gate を閉じたままにする（ローカル Extension が unhealthy であることは変わらないため）。窓を過ぎると通常どおり移管を試みる。`systemw instance handoff` の手動移管はクールダウンで抑制されない（ただし移管先のノードには到着時点で窓が設定される）。期限はインスタンスを受け取ったノードが持ち、ノードを跨いで共有はしない（A→B→C→A の巡回でも各ノードが直近の到着から窓を持つため往復は止まる）。実装は `crates/systemw-node/src/cluster_handler.rs` の `maintain_cluster` と `activate_local_instance`、テストは `crates/systemw-node/tests/cluster.rs` の `health_driven_handoff_respects_minimum_residency`。

---

## 8. Harmion Extension (`ext-harmion`) 仕様

### 8.1 基本構成と権限

`systemw` 自体は Harmion から管理権限（`Manage*`）を除くデータ権限（Phase 2 では `read:all` / `write:all`）を事前に受け取り、`ext-harmion` がインスタンスごとに `kind` や属性名前空間単位で権限を絞り込んで提供する。

- **Capability Provider**: `harmion:content`（Query / Get / Save / Delete / 競合 / Search / `save-batch` / 画像原本を含む）、`harmion:subscribe`（当面はホスト管理の TriggerSource）を提供。ローカル `harmiond` への loopback HTTPS / OAuth 資格情報管理を隠蔽する。`harmion:interpreter` は将来の設計変更のため Phase 2 では保留し、`call` / `provide` grant も要求しない。
- **事前権限とノードローカル資格情報**: Harmion の grant と OAuth 資格情報はノードローカルで同期しない。各ノードで所有者承認により広範な権限を事前取得し、資格情報はそのノードの Secret Store に暗号化保管する。`ext-harmion` の Provisioning Hook がノード追加・移管 `Prepare` 時に有効性を確認する。権限追加（将来の Interpreter の `call` / `provide` 等）は grant 変更となり、既存 credential が失効してノードごとの再認可が必要になる。
- **OAuth 資格情報の期限**: Harmion の refresh token family は初回認可から30日で失効し、ノードごとに所有者の再認可が必要になる。現行方針は再認可方式とし、詳細と将来の改善案は [Harmion OAuth 調査メモ](docs/harmion-oauth-token-lifecycle.md) を参照する。Access token の通常 refresh は自動で行うが、**再認可（`connect-start`）は自動では開始しない**。失効検知時は unhealthy にして再認可を案内し、所有者の明示的操作で `connect-start` → 所有者承認（`connect-approve`）→ `connect-complete` を進める。`connect-approve` を systemw が代行することはない。
- **Android**: Kotlin ホストが Harmion SDK / Bound Service 経由で接続情報と認証を扱い、Rust 側へ受け渡す。Harmion App API は動的ポートの loopback HTTPS＋ピン留め証明書で、接続先・トークンは Bound Service から得る。

### 8.2 Handoff Hook（同期ギャップ対策）

- `strict` ポリシー時は、送信元ノードのローカル Harmion の受理ログのフロンティア（`node_id`・`log_epoch`・`high`）を `ext_state` として運ぶ。
- 移管先では Harmion App API の `POST /app/v1/frontier-wait` で、そのフロンティアまでローカル Harmion が追いつくのを待ってから起動する（詳細は 8.3 および [Harmion 同期フロンティア API 要件](docs/harmion-frontier-api.md)）。
- `Prepare` の段階で A の現在フロンティアを取得して B に先行待機させて同期を温め、`on_freeze` で最終フロンティアを取得する。Transfer 中の待機はプロキシのホールド予算内に収め、タイムアウトしたら Raft の Commit を行う前に移管を中止する。
- 移管後は Subscribe が初期スナップショットから再取得となるため、WASM 側は処理済み版 ID を属性または KV と照合して冪等に処理する（アプリ側規約）。

### 8.3 Harmion 同期フロンティア API

`ext-harmion` は Harmion の非管理アプリ向け App API として、以下の2つを利用する。

- `POST /app/v1/frontier`: ローカルノードの現在の受理ログ位置（node_id・log_epoch・accepted_high）を不透明な `frontier` トークンとして取得する
- `POST /app/v1/frontier-wait`: 移管元の `frontier` までローカル Harmion が追いつくのを待つ。既存の Read 権限を1つ持つアプリに限定し、新規権限は不要。応答は真偽のみでコンテンツは返さない

詳細な要求・エラー・認可・テスト項目は [Harmion 同期フロンティア API 要件](docs/harmion-frontier-api.md) を正本とする。

### 8.4 `optimistic` 時の同期ギャップ規約

`optimistic` ポリシーで突然死後に別ノードで起動した際、KV に記録済みの Content ID がローカル Harmion で Not Found だった場合は「未作成」とみなして新規生成せず、Harmion の同期待ちとしてエラー終了または `alarm` で遅延リトライする。

### 8.5 SDK 取り込み方針

`harmion-client` は Harmion workspace 内の `publish = false` クレートで、`harmion-protocol` / `harmion-local` への path 依存を含む。Phase 2 では**固定 rev の git 依存**として `systemw-ext-harmion` だけが取り込む（コアは依存しない）。Harmion 側で進行中の frontier ラッパー・構造化エラー・型付きビュー整備に合わせて固定 rev を更新する。

### 8.6 実行不能時の health と移管

`ext-harmion` は接続不能・トークン失効・grant 不足などを理由付きの health として返し、配置判定と `Prepare` で unhealthy ノードを拒否する。移管先選定や移管の実行は systemw のノード／クラスタ側の責務であり、`ext-harmion` は持たない。

- Phase 2（単体ノード）: unhealthy の間、稼働中インスタンスは停止せず、Harmion を呼ぶトリガー実行だけを typed error で失敗させる。自動移管・自動再認可は行わない。
- Phase 3（マルチノード）: health 悪化を契機に、そのインスタンスの新規トリガー受付を止めてドレインし、有効な Harmion 資格情報と同期可能なローカル Harmion を持つ healthy な別ノードへ通常の Graceful Handoff で移す（`strict` では frontier 待機を含む）。healthy な移管先がなければ unhealthy のまま停止する。Harmion 自体を移すのではなく、systemw インスタンスの実行権を移す。移管先 B にもノードローカルな grant / 資格情報が必要で、全ノードで grant が失効している場合は再認可なしに解決しない。

Phase 2 の契約詳細（WIT の型・編集トークン V2・購読のメモリ保持・health 移管の分担など）は [Harmion Extension 契約メモ](docs/harmion-ext-contract.md) を参照。

---

## 9. 実装・運用上のガードレール

- **DB ロック中のネットワーク待機禁止**: `checkpoint()` 実行時は、まず書き込みバッファの差分スナップショットを切り出してローカル永続化（またはステージング）を完了させてから、Iroh による他ノード複製を行う。`strict` ポリシー時の複製 ACK 待ちでローカル DB を長時間ロックしない。
- **ローカル store 呼び出しは同期のまま**: `Node::with_store` は async 文脈から直接呼び、`spawn_blocking` は必須としない。守るのは「ロック中に await・sleep・ネットワーク待機をしない」と「ロック内を短く保つ（点読み・単行 write に限る）」の 2 点。実測（このツリー、`/home` 上の DB）では点読みが約 11〜16 µs、200 インスタンスの `list_instances` が約 0.4 ms で、ランタイム worker を塞ぐには至らない。遅いのは `synchronous = FULL` の write で、`commit_control` / `append_logs` が約 2 ms かかる。fsync が問題になった場合は store 専用スレッド化やバッチ commit を検討する（呼び出しごとの `spawn_blocking` は同じ mutex で直列化されるため効果がない）。
- **`simple` サービスの `checkpoint()` 忘れ検知**: 常駐サービスで `wasi:keyvalue` への書き込みが発生したにもかかわらず、一定時間（例: 30 秒）または一定件数以上 `checkpoint()` が呼ばれない場合、ホスト側で警告ログを出力する。
- **リース時刻と線形化読み出しの契約**: 制御プレーンが発行する `lease_until` / リース更新時刻は権威時刻のみを使い、ノードのローカル時刻を混ぜない。所有権・epoch・リースを変更するノード操作は、クラスタ層が取得した線形化読み出しの観測値（owner・epoch・lease_until）が確定状態と一致する場合にのみ受理する（`systemw-domain` の `observed` 引数）。古い観測値による再開・activate・takeover は拒否する。
- **Wasmtime p3 の隔離**: p3 API は experimental のため、`systemw-runtime` の境界を薄く保ち、Wasmtime 更新を月次で行えるようにする。p3 の互換性・Sync/Async import の組み合わせは初期 spike で確認する。
- **OpenRaft の隔離**: pre-1.0 のため、制御プレーン adapter の内側に閉じ込めてバージョンを exact pin する。除名ノードの復帰・分断・1台→2台→1台の構成変更をテストする。
- **Secret Store**: ノードローカル暗号化。鍵の保護先（Linux / Android）とローテーション手順は実装時に定める。

---

## 10. リファレンス・ワークロードと実装フェーズ

### リファレンス・ワークロード

1. **Billing Collector (`strict`)**: Cloudflare Workers から決済メールをプルし、Harmion にメール本文（1:1 抽出）と支払い（多対 1 名寄せ）を登録。`Harmion 保存 → checkpoint() → CF Workers ACK` で At-Least-Once ＋ 冪等性を担保する。
2. **Mote → LLM ルーティング (`bounded-lease`)**: Harmion Subscribe で Mote キャプチャ（画像含む）を検知し、内部 `wasi:http` 経由で `llm-gateway` インスタンスへ渡して解釈・分類・書き戻しを行う。

### 実装フェーズ

1. **Phase 1（単体コア）**: `domain` + `protocol` + `wit/` + `runtime` + `store` + `node`（単体）+ `systemwd` + `systemw` CLI + `systemw-sdk`。ローカル Linux 1 台で WASM・KV・`checkpoint()`・HTTP プロキシ・Secret 注入を動かす。
2. **Phase 2（Harmion 連携）**: `systemw-ext-harmion` + `systemw-harmion-sdk` を実装し、リファレンス・ワークロードを稼働させる。Harmion 側の更新可視確認・待機 API 追加を含む。
3. **Phase 3（マルチノードクラスタ）**: `systemw-cluster`（Iroh、`iroh-blobs`、Raft 制御プレーン、リース、5 ステップ移管、透過 HTTP プロキシ）を実装し、複数の Linux ノード間でシームレスに実行権を移管・運用できるようにする。
4. **Phase 4（Android 参加）**: `systemw-android-ffi` ＋ Kotlin ホストを実装し、Socket Activation や外出先からの Surface 閲覧を接続する。

---

## 11. 形式検証（TLA+）

分散制御の安全性は `formal/systemw_control.tla` を TLC でモデル検査する。OpenRaft 自体は再モデル化せず、制御プレーンを「Active 集合の過半数が到達可能なときだけ線形化可能にコミットされる制御状態」として抽象化する。

検証対象:

- Graceful Handoff（`Running` → `Draining` → `Frozen` → staged → Commit → Activate）と中止・再開
- Raft の線形化読み出しで所有権と epoch を確認してからの再開
- 所有権リースの更新、失効、時計ズレ許容を用いた自己フェンシング、失効後の引き継ぎ
- Active Membership の joint consensus による追加・正常離脱（オーナーは離脱前に Handoff 必須）
- 障害（クラッシュ・分離）と時刻経過を含む到達状態での安全性

検証した不変条件: 有効な実行ノードが同時に2つ存在しない（`AtMostOneExecutable`）、オーナーは常に Active 集合に属する、Handoff 状態が整合する、stage 済みノードは移管先のみ、など。

実行方法と前提・限界は [formal/README.md](formal/README.md) を参照する。モデルは `formal/systemw_control.cfg` の有界設定（3ノード、時刻・epoch 上限、時計ズレ1）で TLC による到達状態探索が完了し、違反なしを確認済み。

---

## 12. 残る未決定事項・確認項目

Phase 1〜3 で確定した項目（Wasmtime p3 統合、`wasi:keyvalue` / `wasi:config` / `wasi:logging` のホスト実装と WIT メタデータ抽出、Raft / Iroh のワイヤプロトコルと State Bundle 転送、`strict` 複製 ACK、Secret Store のノードローカル暗号化、`harmion-client` の固定 rev 取り込み）は実装・受入済みのため、この節からは外した。実装と乖離した場合はコードを正本とする。

残っている項目:

- **Android 実機 spike**: Cranelift JIT と Pulley（`pulley64`）のどちらが安定して動くか（Phase 4）。
- **Android の鍵保護先**: Linux はノードローカル `<db>.key`（0600）で確定。Android での保存先・Keystore 利用方針は未決定（Phase 4）。
- **Harmion frontier / frontier-wait API の実装**: Harmion 側への追加が必要（[docs/harmion-frontier-api.md](docs/harmion-frontier-api.md) が要件）。`on_before_resume` のフック自体は実装済み。
- **Android Kotlin ホストとの FFI 境界**: 接続情報・認証の受け渡し具体形（Phase 4）。現状 Surface と管理 API は `apps/systemwd` のバイナリ内にあり、`systemw-android-ffi` はプレースホルダ。
- **優先ノードへのリバランス**: §7.5 のクールダウンは実装済み（既定 5 分）だが、優先ノード復帰時に自動で実行権を戻す仕組み自体は未実装（[docs/phase3.md](docs/phase3.md) §4 に既知の制限として記載）。
- **Harmion の長期認可**: 30日ごとの再認可を継続するか、sliding family expiry / 長期 credential を導入するか（[docs/harmion-oauth-token-lifecycle.md](docs/harmion-oauth-token-lifecycle.md)）。
