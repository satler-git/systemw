# systemw 運用ガイド（負荷・WAN・ノード数別の推奨値）

更新日: 2026-12-21
状態: Phase 3 完了時点のコードを正本として作成。**実運用・実測はまだ行っていない**。

> **この文書は運用ガイドであり、既定値の正本はコードである。**
> ここに書いた数値はコードから確認した既定値と、コード上の制約から導いた推奨初期値に
> すぎない。`ClusterConfig` の既定値や `Transport` の定数を変更したら、この文書も
> 必ず更新すること。記述とコードが食い違った場合はコードを正とする。
>
> 実測に基づく数値（死んだピア検知の遅延）は §6.1 に、計測日と再計測コマンド付きで
> 記録している。それ以外の推奨値はコードから導いた初期値であり、実測ではない。

## 0. 参照元

| 対象 | ファイル |
| --- | --- |
| `ClusterConfig` の全フィールドと既定値 | [cluster.rs](../crates/systemw-cluster/src/cluster.rs) |
| transport の定数と接続キャッシュ | [transport.rs](../crates/systemw-cluster/src/transport.rs) |
| Raft timing と検証 | [raft.rs](../crates/systemw-cluster/src/raft.rs) |
| CLI 引数と Surface 上限 | [main.rs](../apps/systemwd/src/main.rs) |
| health 駆動ハンドオフの cooldown | [node.rs](../crates/systemw-node/src/node.rs) |
| 背景と Stage 2.3 の要求 | [next-steps.md](next-steps.md) |
| 依存方向と境界 | [architecture.md](architecture.md) |

以下、行番号はすべて本リポジトリの `main`（`8eb2362`）時点のもの。依存クレート
（`iroh`, `openraft`）の行番号は `Cargo.lock` が指すバージョンのソースを指す。

---

## 1. `ClusterConfig` の時間パラメータ

すべて `ClusterConfig::new` の既定値（[cluster.rs:139](../crates/systemw-cluster/src/cluster.rs#L139)）。
「上げる/下げるの効果」はコード上の使われ方から読み取れる範囲だけを書く。

| パラメータ | 既定値 | 意味（定義箇所） | 上げる / 下げるの効果 | 推奨レンジ（初期値） |
| --- | --- | --- | --- | --- |
| `rpc_timeout` | 15s | 制御プレーン RPC 往復 1 回の既定予算。`RPC_TIMEOUT` と同値（[cluster.rs:150](../crates/systemw-cluster/src/cluster.rs#L150), [transport.rs:44](../crates/systemw-cluster/src/transport.rs#L44)） | 上げると高 RTT リンクで 1 回の RPC が完走しやすい。下げると死んだピアを早く諦めるが、遅いリンクで正常な RPC も落とす | LAN 15s / WAN 20–30s |
| `join_timeout` | 90s | `ClusterNode::join` 全体の予算（[cluster.rs:149](../crates/systemw-cluster/src/cluster.rs#L149)） | join は leader 側の learner 追加 + catch-up + 構成変更で 1 回が長い。下げすぎると遅い leader で起動不能になる | 30s 以上（後述の下限を参照） |
| `replication_ack_timeout` | 5s | 複製チェックポイント/スナップショット 1 ピア分の ack 待ち（[cluster.rs:156](../crates/systemw-cluster/src/cluster.rs#L156)） | 上げると高 RTT でも過半数 ack を取れる。下げると `strict` 複製が quorum 未達で失敗しやすい | LAN 5s / WAN 8–10s（`rpc_timeout` 以下では効果が頭打ち。§3 参照） |
| `handoff_timeout` | 20s | `request_handoff` 全体の予算（[cluster.rs:155](../crates/systemw-cluster/src/cluster.rs#L155)） | 上げると owner 発見と転送要求の再試行に余裕が出る。下げるとハンドオフ要求が早期に失敗する | `rpc_timeout` + 数秒以上（既定 20s は 15s + 5s） |
| `blob_connect_timeout` | 10s | ハンドオフ staging で blob 接続を張る予算（[cluster.rs:157](../crates/systemw-cluster/src/cluster.rs#L157), [transport.rs:47](../crates/systemw-cluster/src/transport.rs#L47)） | 接続確立だけの予算。転送本体は `blob_transfer_timeout` が覆う | LAN 10s / WAN 15–20s |
| `blob_transfer_timeout` | 60s | blob 転送全体の予算（[cluster.rs:158](../crates/systemw-cluster/src/cluster.rs#L158), [transport.rs:50](../crates/systemw-cluster/src/transport.rs#L50)） | 大きい State Bundle を WAN で送るなら上げる。下げると大きなバンドルが転送途中で落ちる | LAN 60s / WAN 120–300s（バンドルサイズ次第） |
| `proxy_hold_timeout` | 5s | ハンドオフ中に HTTP プロキシが要求を保持する時間（[cluster.rs:147](../crates/systemw-cluster/src/cluster.rs#L147)） | 上げるとハンドオフ中の要求が待てる。下げると `RetryAfter` を返す頻度が上がる。起動時に最低 1s にクランプされる（[cluster.rs:1622](../crates/systemw-cluster/src/cluster.rs#L1622)） | 5–10s |
| `propose_timeout` | 10s | client write（`propose`）1 回の試行ループ全体の期限（[cluster.rs:153](../crates/systemw-cluster/src/cluster.rs#L153)） | 下げると書き込みが早く失敗する | ≥ `rpc_timeout` |
| `linearizable_read_timeout` | 10s | 線形化可能な制御状態読み 1 回の期限（[cluster.rs:154](../crates/systemw-cluster/src/cluster.rs#L154)） | 下げると読みが早期に失敗する | ≥ `rpc_timeout` |
| `bootstrap_leader_timeout` | 10s | `bootstrap` が leader を待つ予算（[cluster.rs:151](../crates/systemw-cluster/src/cluster.rs#L151)） | 単一ノード bootstrap では即 leader になるため通常は影響しない | 10–30s |
| `leader_forward_timeout` | 5s | メンバー変更や強制ハンドオフ解放の前に leader を発見する予算（[cluster.rs:152](../crates/systemw-cluster/src/cluster.rs#L152)） | 下げると選挙直後に転送が失敗しやすい | ≥ `election_timeout_max` |
| `lease_ttl_micros` | 30,000,000（30s） | コミット済み所有権レコードのリース TTL（[cluster.rs:145](../crates/systemw-cluster/src/cluster.rs#L145)） | 下げると失効が早いが、時計ずれに弱くなる | `max_skew_micros` より十分大きく |
| `max_skew_micros` | 1,000,000（1s） | ノード間の許容時計ずれ（[cluster.rs:146](../crates/systemw-cluster/src/cluster.rs#L146)） | 実測の NTP ずれに合わせる | 1s（既定のまま） |

補足:

- `rpc_timeout` は `Transport` にも渡される（[cluster.rs:667](../crates/systemw-cluster/src/cluster.rs#L667)）。
- `blob_*` は `Transport::with_blob_timeouts` に渡される（[cluster.rs:668](../crates/systemw-cluster/src/cluster.rs#L668)）。
- `proxy_hold_timeout` の期限は `proxy_http` のループで使われる（[cluster.rs:2149](../crates/systemw-cluster/src/cluster.rs#L2149)）。

### 1.1 Raft timing

`RaftTiming`（[raft.rs:1325](../crates/systemw-cluster/src/raft.rs#L1325)）の既定値:

| フィールド | 既定値 | 意味 | 根拠 |
| --- | --- | --- | --- |
| `heartbeat_interval_ms` | 100 | leader のハートビート間隔 | [raft.rs:1337](../crates/systemw-cluster/src/raft.rs#L1337) |
| `election_timeout_min_ms` | 300 | 選挙タイムアウトの下限 | [raft.rs:1338](../crates/systemw-cluster/src/raft.rs#L1338) |
| `election_timeout_max_ms` | 600 | 選挙タイムアウトの上限 | [raft.rs:1339](../crates/systemw-cluster/src/raft.rs#L1339) |

これらは `raft_config` で `Config` に写され、`Config::validate()` で検証される
（[raft.rs:1349-1367](../crates/systemw-cluster/src/raft.rs#L1349-L1367)）。OpenRaft 0.10.2
（`Cargo.lock:3169`）の検証条件は次のとおり:

- `election_timeout_min < election_timeout_max`
- `election_timeout_min > heartbeat_interval`
- `heartbeat_interval != 0`

根拠: openraft `src/config/config.rs:951-969`。

高負荷ホストや高 RTT リンクでは `heartbeat_interval_ms` を上げ、それに比例して
`election_timeout_min/max_ms` を上げる（例: 250 / 1500 / 3000 はテストで検証済みの組み合わせ、
[raft.rs:1400-1411](../crates/systemw-cluster/src/raft.rs#L1400-L1411)）。ただし
`leader_forward_timeout` を `election_timeout_max_ms` 以上に保つこと。

---

## 2. 接続・ストリーム上限と接続キャッシュ

| パラメータ | 既定値 | 意味 | 根拠 |
| --- | --- | --- | --- |
| `max_connections` | 256 | 同時に受け入れる inbound クラスタ接続の上限。接続 1 本 = タスク 1 個で、上限超過はキューに入れず QUIC 層で拒否する | [cluster.rs:115](../crates/systemw-cluster/src/cluster.rs#L115), [cluster.rs:47](../crates/systemw-cluster/src/cluster.rs#L47), [cluster.rs:162](../crates/systemw-cluster/src/cluster.rs#L162) |
| `max_streams` | 1024 | 全接続合計で同時に提供する双方向ストリームの上限。ストリーム 1 本 = タスク 1 個で、上限超過は即 reset する（`STREAM_OVERLOAD_CODE = 11`） | [cluster.rs:123](../crates/systemw-cluster/src/cluster.rs#L123), [cluster.rs:51](../crates/systemw-cluster/src/cluster.rs#L51), [cluster.rs:43](../crates/systemw-cluster/src/cluster.rs#L43) |
| `max_cached_connections` | 64 | 再利用のために保持する peer 接続の上限。`0` で再利用を完全に無効化 | [transport.rs:57](../crates/systemw-cluster/src/transport.rs#L57), [transport.rs:321](../crates/systemw-cluster/src/transport.rs#L321) |
| `connection_idle_timeout` | 300s | ストリームを運ばなくなったキャッシュ接続を破棄するまでの時間 | [transport.rs:65-66](../crates/systemw-cluster/src/transport.rs#L65-L66), [transport.rs:322](../crates/systemw-cluster/src/transport.rs#L322) |
| `DEFAULT_MAX_FRAME_BYTES` | 512 MiB | 長さ前置制御フレーム 1 個の上限。`ReplicateSnapshot` が KV 全体を運ぶため大きい。設定化はされていない（定数） | [transport.rs:33](../crates/systemw-cluster/src/transport.rs#L33) |

### 2.1 `max_connections` / `max_streams` の効果

- 両者は起動時に `admission_semaphore` でセマフォに変換される（[cluster.rs:685-686](../crates/systemw-cluster/src/cluster.rs#L685-L686)）。
- `admission_semaphore` は `max.clamp(1, Semaphore::MAX_PERMITS)` を行い、**0 は 1 に、
  `Semaphore::MAX_PERMITS` 超は上限にクランプ**する（[cluster.rs:323-325](../crates/systemw-cluster/src/cluster.rs#L323-L325)）。
- 受入は `try_acquire_owned` で、空きが無ければ待たずに拒否する（接続: [cluster.rs:2522](../crates/systemw-cluster/src/cluster.rs#L2522)、
  ストリーム: [cluster.rs:2608](../crates/systemw-cluster/src/cluster.rs#L2608)）。拒否はタスクを消費しない。
- 既定値は定常状態よりはるかに大きい（「1 ピアあたり数本の短命 RPC 接続」程度）ため、
  通常運用では観測されない（[cluster.rs:107-123](../crates/systemw-cluster/src/cluster.rs#L107-L123)）。

### 2.2 接続キャッシュと接続上限は相互に効く

**重要**: 接続キャッシュが効かないと **1 RPC = 1 接続**になり、サーバ側の
`max_connections` permit を圧迫する。キャッシュが効けば 1 接続を QUIC 多重化して
多数の RPC を載せるため、サーバ側の接続 permit 消費はピア数 × ALPN 数で頭打ちになる。

- キャッシュは `(NodeId, ALPN)` をキーにする（[transport.rs:77](../crates/systemw-cluster/src/transport.rs#L77)）。
- `Transport::with_connection_cache(max_connections, idle_timeout)` で上限と TTL を
  上書きできる（[transport.rs:349-357](../crates/systemw-cluster/src/transport.rs#L349-L357)）。
- `max_cached_connections = 0` は再利用を完全に無効化し、「キャッシュ導入前の挙動
  （1 RPC = 1 接続）」に戻す（[transport.rs:343-347](../crates/systemw-cluster/src/transport.rs#L343-L347)、
  実際の分岐は [transport.rs:500](../crates/systemw-cluster/src/transport.rs#L500) と
  [transport.rs:535](../crates/systemw-cluster/src/transport.rs#L535)）。
- 期限切れ（idle）と上限超過（LRU）は `prune_cache` が掃除する（[transport.rs:568-587](../crates/systemw-cluster/src/transport.rs#L568-L587)）。
- RPC がタイムアウトした場合、その接続はキャッシュから捨てられる（[transport.rs:410-419](../crates/systemw-cluster/src/transport.rs#L410-L419)）。
  したがって死んだピアへの初回だけが遅い。2 回目以降は速いが、それは新規ダイヤルが
  速いからではなく、iroh の multipath が別の path へ迂回するため（§6.1 の実測を参照）。
  ピアが本当に死んでいる場合は迂回先も無いので、初回と同じだけ待つ。

**現状の注意（要確認）**: `ClusterConfig` から `max_cached_connections` /
`connection_idle_timeout` を設定する経路は無い。`Transport::new` が常に 64 / 300s を
使い（[transport.rs:312-323](../crates/systemw-cluster/src/transport.rs#L312-L323)）、
`with_connection_cache` はクラスタ起動経路からは呼ばれていない。チューニングするには
コード変更が必要（既定値のままなら 3 ノード構成で十分余裕がある。64 は「3 ノード × 4 チャネル
+ peer 再起動をまたぐ 1 本」を想定した値、[transport.rs:52-57](../crates/systemw-cluster/src/transport.rs#L52-L57)）。

### 2.3 推奨レンジ

| 構成 | `max_connections` | `max_streams` | キャッシュ上限 |
| --- | --- | --- | --- |
| 1 ノード | 既定 256 | 既定 1024 | 既定 64 |
| 2〜3 ノード・低負荷 | 既定のまま | 既定のまま | 既定のまま |
| 3 ノード・高負荷（多数のハンドオフ / プロキシ） | 256–512 | 1024–4096 | 64 を維持（0 にしない） |
| 多数ノード（>3） | ノード数 × 8 以上を目安 | `max_connections` × 4 以上 | ノード数 × ALPN 数（3）× 予備 |

下限の考え方: 定常の接続数は「ピア数 × 4 ALPN」程度、ストリームは制御 RPC と
プロキシが同時に載る分。上限は「超えたら拒否」なので、可用性を落とさないためには
定常の数倍を確保する。既定 256 / 1024 は 3 ノードでは十分に大きい。

---

## 3. `rpc_timeout` / `replication_ack_timeout` / `handoff_timeout` / `join_timeout` の相互関係

コードの実装から読み取れる関係は次のとおり。

1. **`join` は transport 既定より長い予算を明示的に使う。**
   `join` は `rpc_timeout = self.config.rpc_timeout.max(30s)` で 1 回の RPC を投げ、
   失敗したら `join_timeout` の期限まで 1s 間隔で再試行する（[cluster.rs:1421-1451](../crates/systemw-cluster/src/cluster.rs#L1421-L1451)）。
   つまり **`join_timeout` は `max(rpc_timeout, 30s)` より大きくないと 1 回も完走できない**。
   既定は 90s なので 30s の RPC を最大 3 回試せる。
   再試行が安全なのは、leader 側の Join ハンドラが既存メンバーに対して冪等だから
   （[cluster.rs:1415-1420](../crates/systemw-cluster/src/cluster.rs#L1415-L1420)）。

2. **`handoff_timeout` は `rpc_timeout` より長い必要がある。**
   `request_handoff` は `handoff_timeout` の期限までループし、各 RPC は transport 既定の
   `rpc_timeout`（15s）で打ち切られ、失敗後 100ms 間隔で再試行する
   （[cluster.rs:1861-1901](../crates/systemw-cluster/src/cluster.rs#L1861-L1901)）。
   `handoff_timeout` ≤ `rpc_timeout` だと、1 回目の RPC タイムアウトで全体の期限も尽きる。
   既定は 20s（15s + 余裕 5s）。

3. **`replication_ack_timeout` は transport の `rpc_timeout` の外側に被さる。**
   各ピアへの `Replicate` / `ReplicateSnapshot` は
   `tokio::time::timeout(ack_timeout, transport.call(...))` で包まれる
   （[cluster.rs:1958-1971](../crates/systemw-cluster/src/cluster.rs#L1958-L1971)、
   [cluster.rs:2014-2027](../crates/systemw-cluster/src/cluster.rs#L2014-L2027)）。
   `transport.call` の内側は `rpc_timeout`（15s）なので、実効上限は
   **`min(replication_ack_timeout, rpc_timeout)`**。既定は 5s < 15s なので 5s が効く。
   WAN で ack 待ちを伸ばしたい場合、`replication_ack_timeout` を `rpc_timeout` 以上に
   上げても `rpc_timeout` を上げなければ頭打ちになる。

4. **`proxy_hold_timeout` は読みの期限を内側から制限する。**
   `proxy_http` は残り時間 `remaining` で `read_state_linearizable` を包む
   （[cluster.rs:2149-2162](../crates/systemw-cluster/src/cluster.rs#L2149-L2162)）。
   `linearizable_read_timeout`（10s）より `proxy_hold_timeout`（5s）が短いため、
   プロキシ経路では 5s が実効上限になる。

5. **`bootstrap_leader_timeout` / `leader_forward_timeout` は待ち合わせの予算。**
   `bootstrap` は `wait_for_leader(bootstrap_leader_timeout)`（[cluster.rs:959](../crates/systemw-cluster/src/cluster.rs#L959)）、
   メンバー変更や強制ハンドオフ解放は `wait_for_leader(leader_forward_timeout)` を使う
   （[cluster.rs:1238](../crates/systemw-cluster/src/cluster.rs#L1238), [cluster.rs:1328](../crates/systemw-cluster/src/cluster.rs#L1328), [cluster.rs:1715](../crates/systemw-cluster/src/cluster.rs#L1715)）。

まとめ（既定値の関係）:

```text
join_timeout (90s)  >  max(rpc_timeout, 30s) = 30s
handoff_timeout (20s) > rpc_timeout (15s)
replication_ack_timeout (5s) < rpc_timeout (15s)  → ack 待ちは 5s が実効上限
proxy_hold_timeout (5s) < linearizable_read_timeout (10s) < rpc_timeout (15s)
blob_transfer_timeout (60s) > blob_connect_timeout (10s)
```

---

## 4. シナリオ別の推奨値

**これらはコード上の制約から導いた初期値であり、実測値ではない。** 実測が取れたら
別途記録してから更新する。変更は `ClusterConfig` のビルダー
（`with_rpc_timeout` 等）または CLI で行う。現状 systemwd は
`ClusterConfig::new` にタイムアウト上書きを渡していないため、**既定以外の値にするには
コード変更が必要**（[main.rs:454](../apps/systemwd/src/main.rs#L454)）。

### 4.1 単一ノード（クラスタなし / 単一 Raft クラスタ）

| パラメータ | 値 |
| --- | --- |
| 全タイムアウト | 既定のまま |
| `max_connections` / `max_streams` | 既定（256 / 1024） |
| 接続キャッシュ | 既定（64 / 300s） |

単一ノードでは Raft の複製もピア間 RPC も発生しないため、時間パラメータは実質影響しない。

### 4.2 2〜3 ノード・LAN・低負荷

| パラメータ | 値 | 理由 |
| --- | --- | --- |
| `rpc_timeout` | 15s（既定） | LAN RTT は小さい |
| `replication_ack_timeout` | 5s（既定） | ピア ack は速い |
| `handoff_timeout` | 20s（既定） | 既定の関係を満たす |
| `join_timeout` | 90s（既定） | 30s RPC を複数回試せる |
| `raft_timing` | 100 / 300 / 600（既定） | 選挙は速い方が failover が速い |
| `max_connections` / `max_streams` | 既定 | 定常より十分大きい |

### 4.3 3 ノード・高負荷（多数のプロキシ / ハンドオフ）

| パラメータ | 値 | 理由 |
| --- | --- | --- |
| `rpc_timeout` | 15–20s | leader 側の処理が混む時間を吸収 |
| `replication_ack_timeout` | `rpc_timeout` と同程度（15–20s） | 内側の `rpc_timeout` に頭打ちされないよう揃える |
| `handoff_timeout` | 30–40s | `rpc_timeout` + 余裕 |
| `blob_transfer_timeout` | 120–300s | 大きな State Bundle の転送 |
| `raft_timing` | 250 / 1500 / 3000 目安 | 負荷による偽選挙を避ける。`leader_forward_timeout` も 3s 以上に |
| `max_connections` | 256–512 | プロキシ経由の同時接続増 |
| `max_streams` | 1024–4096 | 同時 RPC 数増 |

### 4.4 WAN（高 RTT）

| パラメータ | 値 | 理由 |
| --- | --- | --- |
| `rpc_timeout` | 20–30s | 1 往復が RTT 数回分になる |
| `replication_ack_timeout` | 8–30s（`rpc_timeout` と同程度まで） | 過半数 ack を RTT 内で取る。`rpc_timeout` 未満では効果が頭打ち |
| `handoff_timeout` | `rpc_timeout` + 10–20s | 再試行の余地 |
| `blob_connect_timeout` | 15–20s | ハンドシェイクに RTT 数回 |
| `blob_transfer_timeout` | 120–600s | 帯域とバンドルサイズ次第 |
| `proxy_hold_timeout` | 10s 程度 | ハンドオフ中の保持を延ばす |
| `raft_timing` | 250 / 1500 / 3000 以上 | RTT でハートビートが途切れないように |
| `lease_ttl_micros` / `max_skew_micros` | 既定 + NTP 精度を確認 | 時計ずれがリース判定に効く |

---

## 5. プロセス側パラメータ（systemwd CLI）

既定値はすべて [main.rs](../apps/systemwd/src/main.rs) の `Args`。

| 引数 | 既定値 | 意味 | 根拠 |
| --- | --- | --- | --- |
| `--tick-interval-ms` | 500 | ノード tick と `maintain_cluster` の間隔。起動時に最低 1ms にクランプ | [main.rs:167-169](../apps/systemwd/src/main.rs#L167-L169), [main.rs:535-546](../apps/systemwd/src/main.rs#L535-L546) |
| `--health-probe-interval-secs` | 10 | Extension（Harmion）の health refresh ループ間隔。最低 1s にクランプ | [main.rs:171-173](../apps/systemwd/src/main.rs#L171-L173), [main.rs:505-508](../apps/systemwd/src/main.rs#L505-L508) |
| `--drain-timeout-secs` | 30 | resident（simple）ハンドラの drain 予算 | [main.rs:114-116](../apps/systemwd/src/main.rs#L114-L116) |
| `--shutdown-budget-secs` | 20 | 終了時のハンドオフ + leave 全体の予算 | [main.rs:175-178](../apps/systemwd/src/main.rs#L175-L178) |
| `--surface-addr` | 127.0.0.1:47821 | Surface HTTP の loopback アドレス。loopback 以外は起動時に拒否 | [main.rs:142-145](../apps/systemwd/src/main.rs#L142-L145), [main.rs:512-513](../apps/systemwd/src/main.rs#L512-L513) |
| `--surface-max-header-bytes` | 64 KiB | リクエスト行 + ヘッダの最大バイト数 | [main.rs:147-149](../apps/systemwd/src/main.rs#L147-L149) |
| `--surface-max-headers` | 100 | 受け入れるヘッダ数の上限 | [main.rs:151-153](../apps/systemwd/src/main.rs#L151-L153) |
| `--surface-max-body-bytes` | 16 MiB | リクエストボディの最大バイト数 | [main.rs:155-157](../apps/systemwd/src/main.rs#L155-L157) |
| `--surface-header-timeout-secs` | 5 | ヘッダ読み取りの予算 | [main.rs:159-161](../apps/systemwd/src/main.rs#L159-L161) |
| `--surface-body-timeout-secs` | 10 | ボディ 1 チャンク読み取りの予算 | [main.rs:163-165](../apps/systemwd/src/main.rs#L163-L165) |
| `--cluster-listen` | 0.0.0.0:0 | クラスタ Iroh の listen アドレス | [main.rs:194-196](../apps/systemwd/src/main.rs#L194-L196) |
| `--cluster-peer` | （なし・繰り返し可） | `<node-id>=<endpoint-id>[@addr1,addr2]` 形式の静的ピア | [main.rs:190-192](../apps/systemwd/src/main.rs#L190-L192) |
| `--cluster-n0` | false | n0 relay/discovery 既定を使う（未指定は direct-only） | [main.rs:198-200](../apps/systemwd/src/main.rs#L198-L200) |

Surface の各上限は `surface::SurfaceLimits` に渡され、リクエストごとに適用される
（[main.rs:526-532](../apps/systemwd/src/main.rs#L526-L532)）。

### 5.1 `Node::set_health_handoff_cooldown`

- 既定 `DEFAULT_HEALTH_HANDOFF_COOLDOWN = 300s`（5 分、[node.rs:35](../crates/systemw-node/src/node.rs#L35)）。
- 意味: ハンドオフでこのノードに到着したインスタンスが、**再度の health 駆動ハンドオフで
  動かされるまでの最低滞留時間**。フラッピングする拡張がインスタンスをノード間で
  往復させるのを防ぐ（[node.rs:28-35](../crates/systemw-node/src/node.rs#L28-L35)）。
- **0 を指定すると cooldown は無効**（[node.rs:375-386](../crates/systemw-node/src/node.rs#L375-L386)）。
  0 の場合、到着時に期限エントリを登録しない（[cluster_handler.rs:681-686](../crates/systemw-node/src/cluster_handler.rs#L681-L686)）。
- 手動ハンドオフ（`systemw instance handoff`）は cooldown の影響を受けない
  （[node.rs:376-377](../crates/systemw-node/src/node.rs#L376-L377)）。
- 現状 `Node` 上の設定であり、**CLI からは設定できない**。`NodeConfig` への移設が
  将来課題として明記されている（[node.rs:377-380](../crates/systemw-node/src/node.rs#L377-L380)）。
- 推奨: 安定運用では既定 300s。テストや積極リバランスを試すときだけ短縮 / 0 にする。

---

## 6. 障害時の挙動と目安

### 6.1 死んだピアへの初回 RPC（実測済み）

graceful close せずに死んだピアは、QUIC の path idle timeout まで接続が生きて見える。
接続キャッシュは RPC タイムアウト時にその接続を捨てる（[transport.rs:410-419](../crates/systemw-cluster/src/transport.rs#L410-L419)）
ため、**初回の遅延だけが問題**である（背景は [next-steps.md](next-steps.md) の Stage 2.1）。

**計測結果（2026-12-21、`a_silently_dead_path_costs_at_most_one_rpc_budget`）**

計測方法: ピアの手前に透過 UDP リレー（`SilentBlackhole`）を置き、正常な RPC で接続を
キャッシュさせてからリレーの転送を止める。ピアの `Endpoint` は生かしたままで、close は
一切送られない。`rpc_timeout` も iroh の既定も本番値のまま。

| 設定 | 初回 RPC | 2 回目 |
|---|---|---|
| 本番既定（keep-alive 5s / path idle 15s） | **15.001s**（`rpc_timeout` に張り付き、失敗） | 25.7ms（成功） |
| `default_path_max_idle_timeout = 3s` | 15.001s（同上） | 16.5ms（成功） |
| `default_path_max_idle_timeout = 1s` | 15.001s（同上） | 23.7ms（成功） |

**結論: 初回は `rpc_timeout`（15s）に張り付く。数秒では失敗しない。**

分かったこと:

- **iroh の QUIC keep-alive は既定で有効（5s、`iroh-1.7.0/src/socket.rs:109`）であり、
  検知を早めない。** むしろ keep-alive が接続（と path）を生かし続けるため、path idle
  timeout が発火せず、待ちを終わらせるのは transport 側の `rpc_timeout` だけになる。
  したがって **keep-alive を足すのは無意味**（既に入っている）。
- path idle timeout を 1s / 3s に下げても初回は 15.001s のまま。**この knob も効かない。**
- 2 回目が速いのは「新規ダイヤルが速い」からではなく、**iroh の multipath が最初の
  ハンドシェイクで学習したピアの実アドレスへ迂回した**ため（サーバは実際には生きている）。
  つまり「1 本の path が死んだ」と「ピアが死んだ」は別物で、**ピアが本当に死んでいれば
  迂回先も死んでいるので 15s がそのまま効く**。
- 有効なレバーは `rpc_timeout` を下げる（遅いリンクで正常な RPC を落とす危険と引き換え）
  か、15s を可用性の下限として受け入れるか。**既定値は変更していない**（監査の判断どおり
  可用性の下限は接続キャッシュ導入前と同一で、退行ではない）。

再計測:

```sh
cargo test -p systemw-cluster --lib -- \
  transport::tests::a_silently_dead_path_costs_at_most_one_rpc_budget --nocapture --test-threads=1
# path idle timeout を変えて試す場合（実験用。既定は未設定 = 本番値）
SYSTEMW_DEAD_PEER_PATH_IDLE_MS=3000 cargo test -p systemw-cluster --lib -- \
  transport::tests::a_silently_dead_path_costs_at_most_one_rpc_budget --nocapture --test-threads=1
```

### 6.2 接続拒否

- 接続上限超過: キューに入れず QUIC 層で拒否（タスクを消費しない、[cluster.rs:110-114](../crates/systemw-cluster/src/cluster.rs#L110-L114)）。
- ストリーム上限超過: `STREAM_OVERLOAD_CODE`（11）で即 reset（[cluster.rs:37-43](../crates/systemw-cluster/src/cluster.rs#L37-L43), [cluster.rs:2608-2613](../crates/systemw-cluster/src/cluster.rs#L2608-L2613)）。
- どちらも既定値では通常運用で観測されない。観測される場合は
  「1 RPC = 1 接続」に退化していないか（＝接続キャッシュが効いているか、`max_cached_connections != 0` か）
  を先に確認する。

### 6.3 クォーラム

- `strict` 複製は過半数（`total / 2`）の ack で成立し、届かなければ
  `strict replication quorum not reached` で失敗する（[cluster.rs:1949-1981](../crates/systemw-cluster/src/cluster.rs#L1949-L1981)）。
- 3 ノードで 1 台落ちても残り 2 台で過半数を満たせる。2 台落ちると失敗する。
- ack 待ちが短すぎると高 RTT / 高負荷で quorum 未達が増える（§3 の関係を参照）。

---

## 7. 未確認・要確認事項

- **死んだピアへの初回 RPC の実遅延**: **計測済み**。15s（`rpc_timeout`）に張り付く（§6.1）。
  QUIC keep-alive は既定で有効なので追加しない。有効なレバーは `rpc_timeout` のみ。
- **再起動した strict フォロワーの追従**: 3 ノード受入（`scripts/acceptance-phase3-3node.sh`）
  の検証で、**過半数が健全なままでは再起動したフォロワーの instance KV が再同期されない**
  ことが分かった。owner は strict checkpoint が失敗したとき（`strict_blocked`）だけ
  `sync_full_state` するため、単に落ちていただけのフォロワーは以後の delta で前へ運ばれる
  だけで、落ちている間に飛ばした checkpoint の状態を欠く。安全側（過半数 ack は満たす）だが、
  古いフォロワーが owner になれる経路があるなら要検討。監査の残リストにも記録。
- **接続キャッシュのチューニング経路**: `ClusterConfig` / CLI からは設定できない。
  変更にはコード変更が必要（§2.2）。
- **`max_connections` / `max_streams` の実負荷での適正值**: コード上の効果は分かるが、
  実際にどの負荷で上限に当たるかは未計測。既定は 3 ノードでは十分大きい。
- **`raft_timing` の WAN での適正值**: 検証条件（OpenRaft の制約）は確認済みだが、
  実 WAN での推奨値は未計測。
- **`DEFAULT_MAX_FRAME_BYTES`（512 MiB）**: 定数であり設定化されていない。
  State Bundle がこれに近づく運用は別途検討が必要。
