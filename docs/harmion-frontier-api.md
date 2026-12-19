# Harmion 同期フロンティア API 要件（systemw `ext-harmion` 用）

更新日: 2026-12-20
状態: **Harmion 側実装済み（Harmion `ad37357`）**。Harmion 側の正本は `harmion/docs/core/frontier-api.md`。
本書は systemw の `ext-harmion` が利用する要件・エラー契約として保持し、Phase 3 の移管フックで使う。

`systemw` の `ext-harmion` が `strict` ハンドオフ時に「移管先ノードのローカル Harmion が、移管元ノードの Harmion 状態に追いついたか」を確認するための、非管理アプリ向け App API 契約。

以前検討した単一 `update_id` 待機（`update-wait`）は以下を満たせないため、**受理ログのフロンティア（watermark）を待つ方式**に置き換える。

- 1回の処理で複数 Content に書き込む場合、最後の1更新 ID だけでは以前の更新の到達を保証できない
- 属性・kind 更新や削除、依存更新、読み取り・Subscribe で参照した Content も含めた「送信元ノードと同じ状態」を保証できない
- Harmion の更新レコードは kinds スナップショットを持たないため、更新 ID 単位の Read Filter 認可を定義しにくい

受理ログ全体のフロンティアを待てば、依存更新・全 kind・複数 Content の変更を一括でカバーできる。応答でコンテンツは一切返さないため、kinds 認可の問題も生じない。

---

## 1. 用語

### フロンティア（frontier）

ある時点の Harmion ノードの**コミット済み受理ログの位置**を表す不透明トークン。

```text
frontier = node_id(32 bytes) || log_epoch(32 bytes) || high(u64, big-endian)
```

- 合計 72 バイト。16進小文字 144 桁で表現する
- `node_id`: ノード ID（32 バイト）
- `log_epoch`: そのノードの現在の受理ログ世代（32 バイト）
- `high`: その時点で受け付け・コミット済みのローカル受理ログ末尾 seq（`accepted_high`）

### 受理済み（accepted）

- 自ノードのフロンティア: `frontier.node_id == 自ノード` かつ `frontier.log_epoch == 自ノードの現在の log_epoch` で、`local.accepted_high >= frontier.high`
- 他ノードのフロンティア: `peer_cursors[(sender = frontier.node_id, epoch = frontier.log_epoch)] >= frontier.high`
  - `peer_cursors` は、その送信元ノードから受信したログページを検証・コミットした位置
  - その送信元から直接同期したカーソルを参照する

---

## 2. API

既存 App API と同じく、証明書固定の loopback HTTPS・Bearer アプリ資格情報で提供する。**新しい権限スコープは追加しない。**

### 2.1 `POST /app/v1/frontier`

ローカルノードの現在のフロンティアを返す。

- 認証: 既存のアプリ資格情報。Read 権限を1つ以上持つアプリに限定する
- 要求: 本文なし
- 応答（HTTP 200）:

```json
{"frontier": "<144桁hex>"}
```

- 値はトランザクション内で `identity().node`, `identity().epoch`, `accepted_high()` から組み立てる
- コミット済み受理ログだけを対象にする（未確定のものは含めない）

### 2.2 `POST /app/v1/frontier-wait`

指定されたフロンティアまでローカルが追いつくのを待つ。

- 認証: 既存のアプリ資格情報。Read 権限を1つ以上持つアプリに限定する
- 要求 JSON:

```json
{
  "frontier": "<144桁hex>",
  "timeout_ms": 10000
}
```

- `timeout_ms`: 0〜30000、省略時 10000。`0` は即時確認のみ
- 未知フィールドは 400 `invalid_request`
- 応答（HTTP 200）:

```json
{"accepted": true, "timed_out": false}
```

タイムアウト時:

```json
{"accepted": false, "timed_out": true}
```

### 2.3 受理条件と待機

- `frontier.high == 0` は即時 `accepted: true`
- `frontier.node_id == 自ノード`:
  - `log_epoch` が自ノードの現在の log_epoch と一致し、`accepted_high >= high` なら true
  - `log_epoch` が不一致なら 409 `frontier_epoch_mismatch`（古い世代のフロンティアは達成不能）
- 他ノード:
  - `frontier.node_id` が既知の Peer でなければ 404 `not_found`
  - 退役済み Peer も 404 `not_found`
  - 既知の Peer で、その `(sender, epoch)` のカーソルがまだ存在しなくても待機する（同期が始まれば進む）
  - `cursor(sender = node_id, epoch = log_epoch) >= high` になったら true
- 待機中にカーソルが high 以上へ進んだコミット後に、プロセス内待機者を起こす
- **待機中に DB トランザクション・ロックを保持しない**
- 要求時と応答時に資格情報・Read 権限を再確認する。失効・削除時は 401 / 403 で終了
- ノード再起動で待機は消えてよい（クライアントが再試行する）
- 同時待機数の上限（初期値: ノード全体 64、アプリごと 8）を設ける

### 2.4 セキュリティ要件

- 返すのは `accepted` / `timed_out` の真偽のみ。本文・属性・kinds・更新 ID・Content ID・同期位置の数値その他は返さない
- フロンティアの node_id / log_epoch は 256bit ランダム値。応答は真偽のみで、未知フロンティアの推測に意味のある情報を与えない
- 新規の grant 権限や `Manage*` は不要。既存の Read 権限（いずれか1つ）で利用可能
- 待機はローカル状態の監視だけを行い、ネットワーク同期を起動・誘導しない。同期は通常の同期スケジューラが行う
- トークンの 16進パース、長さ、u64 範囲を厳密に検証する
- フロンティアは不透明値として扱い、外部ログや URL に載せないようクライアントに促す（秘密値ではない）

---

## 3. systemw `ext-harmion` での利用

1. **Prepare（A 稼働中、Drain 前）**
   - A のローカル Harmion で `POST /frontier` を呼び、現在のフロンティアを取得する
   - B に `POST /frontier-wait` を先行実行させ、同期を温める（任意。明確な待機保証は得られなくてよい）
2. **Freeze 時**
   - A の最終 checkpoint と全 Harmion 書き込みが完了した後に、A の `on_freeze` で再度 `POST /frontier` を呼ぶ
   - 得たフロンティアを `ext_state` に保存する
   - 以前の `(harmion_node_id, update_id)` 記録は不要
3. **Transfer 〜 Resume（`strict`）**
   - B の `on_before_resume` で `POST /frontier-wait` を呼ぶ
   - 待機予算は HTTP プロキシのホールドおよび移管全体の期限に収める（例: 5〜10 秒）
   - タイムアウトしたら **Raft の Commit を行わず移管を中止**し、A を再開する
4. **`optimistic`**
   - フロンティア待機は行わない。既存のアプリ側規約（KV に Content ID があってローカル Harmion に無ければ「未作成」とみなさず、同期待ちとしてエラー／alarm 再試行）を使う

前提:

- A と B の Harmion は同じ Harmion クラスタに属し、B は A を既知の Peer として持つ
- B は A から直接同期できる（`peer_cursors` に A の epoch が現れる）必要がある
- `ext-harmion` の Provisioning Hook / Placement は、この前提（Peer 関係、Extension 有効性、認証）を `Prepare` で確認し、満たさないノードへの移管を拒否する

---

## 4. Harmion 実装メモ

既存の保存層・同期層でほぼ実現できる。

- `tx.identity().node` / `tx.identity().epoch` / `tx.accepted_high()` が既存
- `tx.cursor(sender, epoch)` が既存の Peer カーソル（`storage.rs` / SQLite の `cursors` テーブル）
- `updates` / `accept_log` のトランザクションコミット後にカーソルが進む既存の経路に、待機者通知フックを追加する
- 自ノードの受理ログへのコミット時にも待機者へ通知する（他ノードからの要求だけでなく、移管先自身の `frontier-wait` があるため）
- `frontier` は認可済みアプリの通常 App API ルートに追加し、`sync-status` の管理権限必須ルートとは分離する
- `frontier-wait` は待機者登録とタイムアウト管理だけを持ち、DB 接続を保持して待たない

---

## 5. 受入テスト案

- 自ノードの `frontier` 取得直後、`high == 0` の空ログで `frontier-wait` が即時 true
- A の書き込み後、B が A のフロンティアまで未同期なら `frontier-wait` はタイムアウトし `accepted:false, timed_out:true`
- A→B の同期ページコミット後に待機中の `frontier-wait` が即座に true
- 複数 Content の save-batch、属性変更、kind 変更、delete を含む更新列の後、A のフロンティア待機成功で B から同じ通常表示・競合・編集トークンが取得できる
- A の log_epoch 変更（再構築）前のフロンティアを B に渡すと、旧 epoch のカーソルには一致せず、新しい epoch の同期でのみ前進する
- 未知・退役 Peer のフロンティアは 404、自ノードの旧 epoch は 409
- Read 権限のないアプリ、失効した資格情報は 403 / 401。待機中の grant 失効で終了する
- 待機中のノード再起動で待機が消え、再要求で成功する
- 同時待機上限・タイムアウト上限・不正な hex 長・u64 範囲外を検証する
- 認可されたアプリ以外に本文・更新情報が返らない
