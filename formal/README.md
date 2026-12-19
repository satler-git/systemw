# systemw 形式検証（TLA+ / TLC）

`systemw_control.tla` は、`systemw` の制御プレーン・所有権リース・Graceful Handoff・
Active Membership 変更を TLA+ でモデル化したものである。

## 実行方法

```sh
nix develop --command formal/run-tlc.sh
# または
nix develop --command tlc -config formal/systemw_control.cfg -workers auto formal/systemw_control.tla
```

`flake.nix` の default devShell に `tlaplus`（TLC）と JDK が含まれる。

## 検証範囲

- 1 インスタンス、3 ノード（`Nodes = {n1, n2, n3}`）
- 制御プレーンは Raft の実装自体を再モデル化せず、次の抽象として扱う:
  - 確定済み制御状態は線形化可能に読み出せる
  - コミット操作は現在の Active 集合の過半数が到達可能な場合のみ実行できる
  - 構成変更は旧 Active 集合と新 Active 集合の両方の過半数が到達可能な場合のみ実行できる（joint consensus）
- モデル化する操作:
  - Graceful Handoff: `Running -> Draining -> Frozen -> staged -> Commit -> Activate`
  - Commit 前の中止と、線形化読み出しで所有権・epoch を確認してからの再開
  - 所有権リースの更新と失効、時計ズレ許容（`Skew`）を用いた自己フェンシング
  - リース失効後の引き継ぎ（`epoch + 1` のコミット、新オーナーの線形化読み出し後の起動）
  - ノードのクラッシュ・分離・復帰、時刻経過
  - Active Membership の追加・正常離脱（離脱ノードはオンラインかつ非オーナー）
- 検証する不変条件（`systemw_control.cfg`）:
  - `TypeInvariant`: 状態変数の型・範囲・非空 Active 集合・所有者は Active 内
  - `OwnerInActive`: オーナーが常に Active 集合に属する
  - `AtMostOneExecutable`: 有効な実行ノード（ローカル所有権 + 有効リース + Running）が同時に 2 つ存在しない
  - `HandoffWellFormed`: Handoff の from/to・状態・stage 先の整合
  - `StagedOnlyTarget`: stage 済みノードは移管先のみ
  - `LeaseStateWellFormed`: Frozen 中の旧オーナーは実行可能でない

## モデルの前提と限界

- 時刻は有界の離散時刻（`MaxTime`）で、各ノードのローカル時計と制御プレーン時刻のずれは `Skew` 以内と仮定する。モデルでは保守的に、旧オーナーは `lease + Skew` まで実行可能、新オーナーは自身の時計が `lease + 2*Skew` を超えた後に引き継ぎをコミットできる。
- `MaxTime` / `MaxEpoch` / `LeaseLen` を有界にした**有界モデル検査**。設定は `systemw_control.cfg`。
- データプレーン（KV スナップショットの複製 ACK、`strict` 故障時のレプリカ選択、alarm の再試行）はこのモデルに含まない。制御プレーンと移管の安全性を対象とする。
- OpenRaft の実装やネットワーク層は検証対象外。実装側は OpenRaft を exact pin し、分離・クラッシュ・再構成の統合テストで補完する。

## 現在の結果

`formal/systemw_control.cfg`（`Nodes = {n1, n2, n3}`, `MaxTime = 4`, `MaxEpoch = 3`,
`LeaseLen = 2`, `Skew = 1`）で TLC を実行し、エラーなしで全到達状態を探索した。

- 生成状態数: 25,863,573
- 固有状態数: 4,502,844
- 完了状態グラフ深さ: 33
- 実行時間: 約 32 秒（16 workers）
