# 次の作業計画（Stage 1〜2）

更新日: 2026-12-21

この文書は**新しいセッションの入口**になる。これだけ読めば Stage 1〜2 を実行できるように書いてある。
背景・監査結果・残リストは [audit-2026-12-20.md](audit-2026-12-20.md)、Extension 境界の設計は
[extension-capability-boundary.md](extension-capability-boundary.md) を参照。

現在地: Phase 1〜3 は実装・検証済み（テスト 258 件、受入 4 本、TLA+ 3 設定）。
「単一実行保証を壊す」問題はすべて解消済み。**実運用はまだ行っていない**ため、
Stage 1〜2 を終えたら実運用のタイミングまで待つ方針。

> **実施済み（2026-12-21）**: Stage 1〜2 は完了した。CI（`.github/workflows/ci.yml`）、
> 既知フレークの隔離（`scripts/ci/run-workspace-tests.sh`）、不変条件の規約
> （[architecture.md](architecture.md) §4）、死んだピア検知の実測
> （[operations.md](operations.md) §6.1）、3 ノード受入
> （`scripts/acceptance-phase3-3node.sh`）、運用ガイド（[operations.md](operations.md)）が入っている。
> 結果と新しい所見は [audit-2026-12-20.md](audit-2026-12-20.md) の「Stage 1〜2 の結果」を参照。
> **Stage 2.1 の結論: QUIC keep-alive は既定で有効であり、追加しない**（15s は `rpc_timeout` そのもの）。

## 前提: 検証の実行方法

```sh
cargo fmt --all -- --check                                  # 差分 0 を保つ
cargo check --workspace --all-targets                       # 警告 0 を保つ
cargo test --workspace --no-fail-fast -- --test-threads=1   # 258 passed が基準
cargo build -p systemwd -p systemw
SKIP_BUILD=1 bash scripts/acceptance-phase1.sh              # 同 phase2 / phase2-workloads / phase3
```

- **`--test-threads=1` は必須**。並列だと 2 ノード Iroh と実 Wasm 移管のテストが資源競合する。
- `cargo test -p systemw-node` は既定 feature で `ext-harmion` が無効なため
  `tests/harmion_extension.rs` を skip する。実行するには `--features ext-harmion`。
  **`cargo test --workspace` は feature が統一されるので有効になる**（この差で回帰を見逃したことがある）。
- 既知のフレーク 3 件（負荷起因、再実行で通る）:
  - `systemw-node` の `non_strict_replication_and_optimistic_isolated_start`
  - `systemw-node` の `health_driven_handoff_respects_minimum_residency`
  - `acceptance-phase2-workloads.sh` の「worker did not record ACK」
- phase2 系の受入は Harmion バイナリ（`target/harmion-e2e/debug/{harmiond,harmion}`）が必要。
- **`cargo clean` はしない**（ディスクが逼迫しやすい）。`target/debug/build` の削除で回復する。

---

## Stage 1: 検証の自動化と決定化

**目的**: 手元の検証を「信用できる装置」にする。今は CI が無く、フレークが 3 件あり、
feature 統一の罠もあるため、変更の正しさを人手で保証している状態。

### 1.1 CI を追加する（GitHub Actions）

`.github/workflows/ci.yml` を新設。`flake.nix` があるので nix を使うのが素直
（`nix develop` で toolchain を固定できる）。段階は:

1. `cargo fmt --all -- --check`
2. `cargo check --workspace --all-targets`（警告 0 を強制。`RUSTFLAGS="-D warnings"` を検討）
3. `cargo test --workspace --no-fail-fast -- --test-threads=1`
4. 受入 4 本

**受入の前提をどう満たすか**が設計点:
- fixture guest: `fixtures/guests/acceptance` と `fixtures/workloads` のビルドが必要
- Harmion バイナリ: `target/harmion-e2e/debug/`
- どちらも重いので `actions/cache` か nix の derivation でキャッシュする。
  **最初は「phase1 と phase3 だけ CI で回す」でも価値がある**（Harmion 依存が無いため軽い）。
  phase2 系は別ジョブにしてキャッシュが効いてから有効化する、という段取りが現実的。

### 1.2 既知フレークを隔離する

- 上記 3 件だけ**再試行を許す**仕組みにする（テストは `--test-threads=1` でも負荷で落ちる）。
  素朴には「失敗したら 1 回だけ再実行し、それでも落ちたら赤」。
- 逆に**それ以外の失敗は赤**にする。フレークを許す範囲を明示することが目的で、
  全部を再試行してはいけない。
- 恒久対策の方向: 非同期複製テストは `SYSTEMW_TEST_CONVERGENCE_SECS` で延長できる。
  workloads の ACK 待ちは待ち時間を設定可能にする（`acceptance-phase2-workloads.sh` の待機ループ）。

### 1.3 安全性の不変条件に判別テストを用意する（方針の明文化）

**突然変異で落ちることを確認したテスト**だけを「不変条件を守っている」と認める、という規約にする。
現時点で該当するもの:

| 不変条件 | テスト | 確認方法 |
|---|---|---|
| strict 複製失敗時にローカル `kv_seq` が前進しない | `a_failed_strict_replication_does_not_advance_the_local_cut` | 失敗時にローカル確定させると FAIL |
| baseline には承認行が必要 | `apply_instance_atomic_rolls_back_every_write_when_the_baseline_is_unapproved` | 承認検査を外すと FAIL |
| unhealthy な Extension のノードは配置候補にならない | `unhealthy_extension_rejects_placement_and_ready_extension_runs_triggers` | health チェックを無効化すると FAIL |
| 除名ノードは再参加できない（リーダー再起動後も） | `a_removed_node_stays_removed_after_the_leader_restarts` | 除名集合をメモリに戻すと FAIL |
| strict checkpoint は複製 ACK が先 | `three_node_strict_replication_requires_majority` | 順序を戻すと FAIL |

`docs/architecture.md` にこの規約を追記すること。

---

## Stage 2: 分散層の運用堅牢性

**目的**: Phase 3 の価値は failover の速さに直結する。今は「死んだピアへの初回 RPC が最悪
`rpc_timeout`（15s）待つ」という**推測**しか無く、計測が無い。

### 2.1 死んだピア検知を実測する（推測をデータに変える）

背景: 接続キャッシュ導入（`Transport` が `(NodeId, ALPN)` で接続を再利用）により、
**graceful close せずに死んだピアは QUIC の path idle timeout まで生きて見える**。
タイムアウト時にキャッシュを捨てるので 2 回目以降は速いが、**初回の遅延**が未計測。

計測方法の案:
- テスト内でピアの `Endpoint` を graceful close せずに落とす（`std::process::abort` は
  使えないので、`Endpoint` を drop せずに保持したまま到達不能にする、あるいは
  テスト専用に `SO_DROP` 相当を作る）。
- 落としてから `Transport::call` の所要時間を測り、`rpc_timeout` に張り付くか、
  QUIC の PTO（probe timeout）で数秒で失敗するかを確認する。

判断:
- **数秒で失敗するなら対応不要**（可用性の下限は従来と同一）。
- **15s に張り付くなら** QUIC keep-alive を入れる。`Endpoint::builder(...).transport_config(QuicTransportConfig)`
  が使えるが、**transport config の変更は direct 接続確立に影響しうる**ので、
  変更後に受入 4 本と 3 ノードテストで回帰が無いことを確認すること。

### 2.2 3 ノード以上の受入を追加する

現在 `acceptance-phase3.sh` は 2 ノード。3 ノードのロジックはテストにあるが**受入が無い**。
- 3 ノードを bootstrap / join し、strict 複製が過半数で成立すること
- **1 台を落としても残り 2 台で合意が継続すること**
- 除名（`cluster leave`）と、リーダーを除名した場合に残存ノードが**選挙タイムアウトを待たずに
  リーダーを再確立する**こと（この回帰は `dispatch_control` の認可で一度壊れた）
- スクリプトは既存の `acceptance-phase3.sh` を雛形にする（`--cluster-peer` の指定を 3 つに増やす）

### 2.3 運用ガイドを書く

`docs/operations.md`（新規）に、負荷・WAN・ノード数別の推奨値をまとめる。対象は
`ClusterConfig` の時間パラメータ（B5 で設定化済み）と接続キャッシュ:
- `rpc_timeout` / `replication_ack_timeout` / `handoff_timeout` / `join_timeout`
- `max_connections` / `max_streams`
- `Transport` の接続キャッシュ上限（64）とアイドル TTL（300s）
- `--tick-interval-ms` / `--health-probe-interval-secs` / Surface の上限
- `Node::set_health_handoff_cooldown`（既定 300s、0 で無効）

**接続キャッシュと接続上限は相互に効く**（キャッシュが効かないと 1 RPC = 1 接続になり、
サーバ側の接続 permit を圧迫する）ことも明記すること。

---

## Stage 2 の後にやること

**実運用できるタイミングまで待つ。** その間に機能を足すより、実際に動かして痛みを集める。
フィードバックが集まったら、次を決める:

- 痛みが「配置が最適でない」→ **スケジューラ / 積極リバランス**（`§7.5`）
- 痛みが「他の端末で動かしたい」→ **Phase 4 Android**（前提として Surface と管理 API の
  ライブラリ化が必要。これは独立した価値もある）

詳細と他の残項目は [audit-2026-12-20.md](audit-2026-12-20.md) の残リストを参照。

## 進め方の規律

- **受入スクリプトを契約として扱う**: 仕様変更は先に受入へ反映し、実装を合わせる。
  `systemw.md` が実装とずれたら**実装を正本として文書を直す**（この方針で確定済み）。
- **状態機械を変える変更は TLA+ を先に更新する**（`formal/`、`formal/run-tlc.sh`）。
  handoff / epoch / lease に関わる変更が対象。
- **ファイル所有範囲を分けて subagent に委任する**。並行編集で検証が交絡した実例がある
  （同じファイルを触ると、失敗がどちらの変更由来か分からなくなる）。
- **subagent の報告を鵜呑みにしない**。差分を読み、テストを自分で実行する。
  この作業では subagent の報告のうち複数が「実際には効いていない」「空虚なテストだった」
  ことが検証で判明した（例: 有権者を落とす strict テストは checkpoint に到達していなかった）。
