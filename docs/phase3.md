# Phase 3（マルチノードクラスタ）実装メモ

更新日: 2026-12-20
状態: 実装済み（設計判断・実装範囲・既知の制限を記録）

本書は Phase 3 実装時に確定した設計判断と実装境界をまとめる。正本の要求は
[systemw.md §7](../systemw.md) と [architecture.md](architecture.md) に置く。

## 1. 設計判断

| 論点 | 決定 | 理由 |
|---|---|---|
| 依存クレート | `iroh =1.7.0`、`iroh-blobs =0.105.0`、`openraft =0.10.2`（`default-features = false`, `serde`, `tokio-rt`）を exact pin | OpenRaft は pre-1.0 のため型・ディスク形式を crate 内に隔離。Iroh と iroh-blobs は互換な 1.x 系で固定 |
| Raft の永続化 | クラスタ専用 SQLite `<data_dir>/cluster/raft.sqlite3`（`raft_meta` / `raft_log` / `raft_snapshot`） | OpenRaft の型を `systemw-store` に漏らさず、vote・ログ・適用状態・スナップショットを durable に保つ |
| Raft ノード ID | ドメイン `NodeId` の文字列表現。`BasicNode.addr` に Iroh endpoint id を保存 | 既存の `NodeId`（バリデーション付き）をそのまま Raft の参加識別子にする |
| 参加認証 | Iroh endpoint id と設定済み peer directory の対応で既知ノードに限定。Raft RPC と通常 RPC は committed Active Membership に属するノードのみ受理。`Join` / `RegisterPeer` / `ClusterStatus` だけは既知の非メンバーにも許可 | Iroh の暗号化だけを認証根拠にしない。除名済みノードの Raft RPC は拒否しつつ、新規参加と peer 交換は通す |
| 4 ALPN | `systemw/control/1`（Raft・制御 RPC・複製 ACK）、`systemw/state/1`（State Bundle）、`systemw/blobs/1` = `iroh_blobs::ALPN`、`systemw/http/1`（HTTP プロキシ） | §5.6 の4チャネル分離。`.wasm`/assets は iroh-blobs の FsStore で配布 |
| フレーミング | 4 バイト big-endian 長 + bincode ペイロード（最大 512 MiB）。内部タグ付き serde enum（`KvMutation`）は self-describing 形式を要求するため、RPC 用の `WireKvDelta` に変換して送る | bincode は `deserialize_any` 非対応のため |
| 直列化・時刻 | `lease_until` は leader が proposal 時に刻む制御プレーン時刻のみを使用。`local_now` ガード（begin handoff / activate / takeover）は操作ノードが渡す。leader は proposal 時に committed membership を `active` として必ず上書きする | ノードローカル時計をリース計算に混ぜない。メンバーシップ変更中も leader の committed view で判定する |
| クライアント転送 | 非 leader の write は control ALPN で leader に転送。読み取りは leader の `ReadIndex` 線形化読み出し、非 leader は leader へ `ReadState` を転送 | OpenRaft の `ForwardToLeader` を crate 内の transport で吸収する |
| 移管の実行主体 | 移管元ノードが Prepare〜Commit を進行。Activate は移管先へ RPC し、移管先が自分のローカル時計で `ControlPlane::activate` を commit してから状態適用と起動を行う。Release は移管元がローカル制御表を更新して旧実行をフェンス | Activate の `local_now` 契約を移管先の時計で満たすため。Commit 後の失敗でも旧オーナーは再開しない |
| Prepare パッケージ | 移管元が app revision・instance 定義・Capability 承認ベースライン・承認レコードを bincode metadata にし、`.wasm`/assets を iroh-blobs で転送。移管先は CAS へ SHA-256 検証つき配置、App 検証、instance resolve、Secret/Extension/health/node_types の配置判定を行う | B の `.wasm`・構成・承認・Secret・Extension 健全性確認。Secret 値は転送しない |
| State Bundle | `StateBundle.kv_data` は `BTreeMap<String, Vec<u8>>` の bincode。`ext_state` は `Extension::on_freeze`。移管先は staging 時に `on_before_resume` を実行し、`<data_dir>/handoff/<instance>.bundle` へ原子的に保存。Activate で store の1トランザクションに KV/alarm/kv_meta を置換 | §7.2/7.4。`on_before_resume` は副作用なし、Activate は staging ファイルがあるときだけ正しい旧 epoch を要求 |
| 移管失敗 | Commit 前は所有権不変。`abort_handoff` の commit に成功した場合に限り移管元が実行を再開し、移管先 staging を破棄する。Commit 後は移管元を再開しない | stale view による再開を防ぐ |
| strict 複製 | checkpoint は「ローカル SQLite に durable commit → ロックを解放 → Active Membership の過半数の ACK を control ALPN で収集」。replica は `apply_replica_checkpoint` で `(epoch, kv_seq)` フェンシングのもと KV/alarm を更新 | §7.1/7.3 と §9 の「DB ロック中にネットワーク待機しない」ガードレール。単一ノードは自ノード1票で完了 |
| HTTP プロキシ | リクエスト受信ノードが線形化読み出しで現在オーナーを解決。移管中（handoff あり）は `proxy_hold_timeout`（既定 5 秒）までポーリングして保留。owner が他ノードなら HTTP ALPN へ転送し、owner 側で再度制御状態を確認してから実行。保留超過は Surface で 503 + `Retry-After: 1` | §5.6/§7.4。移管中のホールドと新オーナーへの再転送 |
| Active Membership | `add_member` は `add_learner(blocking)` → `change_membership`。`remove_member` はオーナーが残っていれば拒否し、除名後の Raft RPC を拒否。`join` は leader の Join RPC で learner 追加・昇格・peer 情報応答 | OpenRaft の joint consensus に委譲。正常離脱は Handoff 完了後 |
| health 駆動移管 | daemon の 500ms tick で `Node::maintain_cluster` を実行。ローカル Extension health が Ready でない所有インスタンスについて、自動で他 Active ノードへ Prepare 付き Handoff を試みる。全候補が Unavailable なら admission gate を閉じ、resident を drain して停止。health 回復で再開。手動移管は `instance handoff [--to]` | §8.6。手動と health 自動移管を実装 |
| 移管の最小滞在時間（クールダウン） | Handoff の Activate でインスタンスを受け取ったノードは、`Node::set_health_handoff_cooldown` の窓（既定 `DEFAULT_HEALTH_HANDOFF_COOLDOWN` = 5 分）のあいだ health 駆動の自動移管を行わない。窓の間は admission gate を閉じたままにする。手動移管は対象外 | §7.5。回線・health がフラップしたときのピンポン往復を防ぐ。優先ノードへの復帰（リバランス）自体は未実装 |
| failure takeover | `bounded-lease` / `optimistic` は `lease_until + 2*max_skew` をローカル時計で超えたら `takeover` を Raft に提案し、複製済み KV で起動。`strict` は自動 takeover しない（停止） | §7.3。takeover には Raft quorum が必要 |
| 単体ノード互換 | `Node::open` は従来どおり `StandaloneControlPlane`。クラスタ利用時のみ `ClusterNode::start` → `Node::open_with_control` → `attach_cluster` → `attach_host` | Phase 1/2 の挙動を変えない |

## 2. 実装範囲

- `systemw-cluster`
  - `transport.rs`: Iroh endpoint、4 ALPN 定数、peer directory、長フレーム RPC、iroh-blobs の add/fetch
  - `raft.rs`: OpenRaft TypeConfig、ControlCommand/ControlResponse、SQLite ログ・state machine・snapshot、Iroh 経由の `RaftNetworkV2`
  - `cluster.rs`: `ClusterNode`（bootstrap / join / add_member / remove_member）、leader 転送、線形化読み出し、5 ステップ Handoff、strict 複製、HTTP プロキシ保留、takeover、cluster info
  - `host.rs`: `NodeHost` trait（export/prepare/freeze/resume/stage/activate/release/discard/probe/proxy/replicate）と DTO
- `systemw-store`: `install_state_bundle`（移管 Commit 後の全量置換）、`apply_replica_checkpoint`（strict replica）
- `systemw-node`
  - `cluster_handler.rs`: NodeHost 実装、移管パッケージ、drain/freeze/stage/activate、strict レプリケーション受信、health 駆動移管、admission gate
  - trigger 入口の admission gate、ローカル制御表によるローカル所有判定、Surface/内部メッシュの HTTP プロキシ
  - `CheckpointSink` を async 化し、strict 時のみローカル commit 後に複製 ACK を待つ
- `systemwd`: `--cluster-bootstrap` / `--cluster-join` / `--cluster-peer` / `--cluster-listen` / `--cluster-n0` / `--cluster-secret-key`、`HandoffInstance` の実動作、tick での `maintain_cluster`、shutdown 時の cluster close
- `systemw`: `cluster endpoint-id --secret-key <64hex>`（peer 設定用）、`cluster status [--json]`、`cluster members [--json]`、`cluster leave`
- 管理 API v4: `ClusterStatus`（role / leader / Active Membership / peer 一覧）と `ClusterLeave`（所有インスタンスの自動 handoff 後に Raft 構成変更で離脱）

## 3. 検証

- `cargo test --workspace`
- `crates/systemw-cluster/tests/cluster.rs`: 2 ノードで bootstrap → join（add_learner/change_membership）→ follower からの読み書き転送 → Handoff A→B→A → strict 複製 ACK → HTTP ALPN プロキシ → 除名
- `crates/systemw-node/tests/cluster.rs`
  - `two_node_node_handoff_and_strict_replication`: 実 Wasm ゲストを A で実行、strict 複製で B の replica を更新、Handoff A→B で state 転送・B で継続実行・旧 A のフェンス、B→A の forward を確認
  - `health_driven_handoff_migrates_to_healthy_node`: 合成 Extension を unhealthy にすると healthy な B へ自動移管し、healthy な移管先がない場合は B の新規トリガーを拒否することを確認
  - `health_driven_handoff_respects_minimum_residency`: 移管で受け取った直後のノードは、healthy な移管先があっても最小滞在時間のあいだ自動移管しないこと、窓を過ぎると自動移管が再開することを確認
- `scripts/acceptance-phase3.sh`: 2 つの `systemwd` を cluster flag で起動し、publish/apply、secret set、strict 複製、Handoff A→B→A、旧オーナーのフェンス、Secret 非漏洩を確認

## 4. 既知の制限・未検証範囲

- 優先ノードへの復帰（リバランス）は未実装。health 悪化時の自動移管は、移管先の「優先度」という
  概念が無いため、どの Active ノードも対等な候補になる。健康な移管先がない場合は 2 秒間隔で
  再試行し、health 回復で解除する。
- クールダウンは「インスタンスが Handoff で到着したノード」にだけ設定する最小滞在時間であり、
  クラスタ全体で共有する期限ではない。A→B→C→A のように巡回する場合も、各ノードが直近の
  到着から窓のあいだ移管しないため往復は止まる。
- non-strict（`bounded-lease` / `optimistic`）は、checkpoint ごとの非同期 delta 複製と
  maintenance による定期 package / 全量 KV スナップショット複製を実装。takeover は
  prepare 済みかつ `probe_readiness` が Ready のノードで実行する。未 prepare のノードは
  自動 takeover 対象にならない（定期 package 複製で追いつく）。
- `optimistic` は制御 quorum から孤立したノードがローカル複製済み状態とローカル epoch で
  即起動できる。quorum 回復後は Raft の takeover / 権威状態へ調停する。孤立中の旧オーナーと
  の並行実行を許容する（単一実行不変条件は `Policy = "Optimistic"` では relaxed）。
- Raft スナップショットは state machine roundtrip、ログ purge デッドロック回帰、新規 follower
  への full snapshot 転送を検証済み。長時間運用での follower 復帰はこの経路でテスト済み。
- Commit 後の target が lease_ttl を超えてダウンしても、`handoff = Committed` ブロック中に
  `Activate` が権威時刻で lease を再発行して復旧できる（TLA+ と node 結合テストで確認）。
  target が恒久喪失して `Activate` を実行できない場合は、オペレータが
  `systemw instance force-release <instance> [--to <node>]`（管理 API
  `ForceReleaseInstance`）で `Committed` の handoff を強制解放し、所有権を元オーナー（既定）
  または指定ノードへ `epoch + 1` で戻す。lease/skew ガードは外すが epoch で旧 target を
  フェンスする。`remove_member` の handoff ガードも、除名対象が当該 handoff の `from`/`to` の
  ときだけ拒否する形に緩めた。
- strict 複製 ACK 失敗時はローカル実行をフェンスし、過半数への全量スナップショット再同期に
  成功すると解除する。ただし Raft quorum 自体を失った場合の再同期は制御プレーン復旧待ちになる。
- 管理 API/CLI は `cluster status` / `cluster members` / `cluster leave` を提供する。
  手動 leave は所有インスタンスを自動で handoff してから Raft 構成変更で Active から外れる。
  SIGINT/SIGTERM でも所有インスタンスの handoff と離脱を期限付きで試行する。
- 実 Harmion を使った Phase 3 の health 駆動移管受入は未実施（合成 Extension で確認済み。
  Phase 2 実 Harmion 受入は回帰確認済み）。
- OpenRaft のコマンド再適用に対する世代 ID 付き idempotency は未実装。handoff の stale 観測は
  observed / stage / actor 検証で拒否する。状態機械の apply/install_snapshot は SQLite
  1 トランザクションで永続化する。
- Iroh の n0 relay/discovery は `--cluster-n0` で選択可能だが、受入は direct-only の loopback。

## 5. 独立監査と追加検証（2026-12-20）

実装後、2 系統の読み取り専用サブエージェント監査を実施し、重大度の高い指摘を修正した。

修正した主な指摘:
- Raft ログ `purge` が同一 Mutex を再ロックして自己デッドロックする問題（DELETE と purged メタを単一トランザクション化）
- state machine の `apply` / `install_snapshot` が複数 autocommit で不整合になり得る問題とスナップショットのビュー不整合（単一トランザクション + DB ロック順序で一貫化）
- peer directory の任意上書き、learner を Active 扱いする認可、除名ノードの Join 再参加、State/HTTP/Blob ALPN の非メンバー許可、ForwardWrite の actor 検証・Takeover の `local_now` クランプ、Prepare/Discard/Activate/Replicate/Stage の送信者・handoff 状態検証
- handoff 中に lease renewal で `observed` が stale になる問題（BeginHandoff 直前の線形化再読み出し・リトライ）
- source 再起動後の Draining/Frozen 復旧、target activation のローカル先行適用と冪等再試行、maintenance による正常 handoff の誤 abort（ローカル実行中 handoff の追跡）、prepare/release のメモリ stopped 同期
- idle owner の lease 自動更新、Draining 中の in-flight strict 複製許可、health 移管の 2 秒再試行
- 移管パッケージの baseline JSON/fingerprint と承認レコード検証、内部メッシュ受信側の hop/loop 検査、RPC 全体タイムアウトと HTTP プロキシ保留予算の適用
- cluster 状態がある data_dir を cluster flag なしで起動した場合の拒否

追加実行したテスト:
- `log_store_purge_does_not_deadlock`（Raft purge）
- `state_machine_snapshot_roundtrip`（snapshot の保存・復元）
- `control_state_survives_node_restart`（Raft ログ・状態機械の再起動復元）
- `three_node_failure_takeover_after_lease_and_skew`（3 ノード quorum での lease+skew 後 takeover）
- `three_node_strict_replication_requires_majority`（過半数 ACK の成功/失敗）
- 監査指摘の回帰（non-owner の renew/replicate 拒否、除名ノードの Join 拒否）
- `scripts/acceptance-phase3.sh` 再実行（cluster status/members/leave と leave 時の自動 handoff を含む）、`scripts/acceptance-phase2.sh` 回帰（実 harmiond）
- `cargo test --workspace` / `cargo fmt --check`


## 6. 設計変更と形式検証（2026-12-20 追加）

残課題のうち制御設計を変更する項目について、TLA+ モデル（`formal/systemw_control.tla`）を
先に更新し、TLC で全ポリシーを検証してから実装した。

- **`Policy` を導入**: `Strict` / `BoundedLease` / `Optimistic` を定数で切り替える。
  - `Strict`: takeover 遷移を無効化し、孤立時は停止。
  - `BoundedLease`: 既存の lease + 2×Skew 後の Raft takeover。
  - `Optimistic`: 孤立ノードの `OptimisticLocalStart` を追加。ローカル epoch を進めて即起動し、
    `AtMostOneExecutable` は `Policy # "Optimistic"` の条件付き不変条件とする。
- **`Activate` の lease 再発行**: Commit 後に旧 lease が失効していても、`handoff = Committed`
  が競合 takeover をブロックしている間に、権威時刻で新しい `lease_until` を発行して
  handoff を解除する遷移へ変更した。
- TLC 実行結果（`formal/run-tlc.sh` が 3 設定を順に実行、2026-12-20）:
  - `BoundedLease` (`MaxTime = 4`): 26,899,315 states generated / 4,688,226 distinct、エラーなし
  - `Strict` (`MaxTime = 4`): 25,755,373 states generated / 4,486,212 distinct、エラーなし
  - `Optimistic` (`MaxTime = 3`): 24,092,819 states generated / 4,131,378 distinct、エラーなし
- 実装側の対応:
  - `activate_with_lease` と `ControlCommand::Activate` の `control_now` / `lease_ttl`
  - 非同期複製: `Replicate` の非 strict 非同期送信、`ReplicateSnapshot` による全量同期、
    `replicate_package_to_peers` による package 配布
  - strict 失敗時のフェンス (`fence_strict_failure`) と全量スナップショット再同期解除
  - optimistic のローカル takeover / ローカル lease 更新 / Raft 回復時調停
  - SIGINT/SIGTERM の正常離脱（handoff + remove_member）、管理 API v4 の `ClusterStatus` / `ClusterLeave` と CLI `cluster status` / `cluster members` / `cluster leave`
  - 追加テスト: `new_follower_receives_full_snapshot_after_log_purge`、
    `non_strict_replication_and_optimistic_isolated_start`
