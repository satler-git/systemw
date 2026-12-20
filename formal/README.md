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

- 1 インスタンス、3 ノード（`Nodes = {n1, n2, n3}`）、整合性ポリシーは定数 `Policy`
  (`Strict` / `BoundedLease` / `Optimistic`) で切り替え
- 制御プレーンは Raft の実装自体を再モデル化せず、次の抽象として扱う:
  - 確定済み制御状態は線形化可能に読み出せる
  - コミット操作は現在の Active 集合の過半数が到達可能な場合のみ実行できる
  - 構成変更は旧 Active 集合と新 Active 集合の両方の過半数が到達可能な場合のみ実行できる（joint consensus）
- モデル化する操作:
  - Graceful Handoff: `Running -> Draining -> Frozen -> staged -> Commit -> Activate`
  - Commit 前の中止と、線形化読み出しで所有権・epoch・リースを確認してからの再開
  - 所有権リースの更新と失効、時計ズレ許容（`Skew`）を用いた自己フェンシング
  - リース失効後の引き継ぎ（`epoch + 1` のコミット、線形化読み出し後の新オーナー起動 `StartOwner`）
    - `Strict` では takeover を許可しない
  - Commit 後に lease が失効していても `Activate` が権威時刻で lease を再発行してよい
    （handoff が Committed の間は競合 takeover がブロックされる）
  - `Optimistic` では孤立ノードの `OptimisticLocalStart`（ローカル最新状態とローカル epoch で
    即起動）を許可し、`AtMostOneExecutable` を `Policy # "Optimistic"` の条件付き不変条件にする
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

### 時計スキューと `now` の意味

モデルの `now` は**制御プレーン時刻**である。各ノードのローカル時計は制御プレーン時刻から
`±Skew` の範囲でずれ得るが、ノードは自分のローカル時計だけで判断する:

- 旧オーナーが実行できるのは `local_clock < lease_until` の間だけ。
  ローカル時計が最大 `-Skew` 遅れ得るため、制御時刻では `now < lease_until + Skew` まで
  実行可能であり得る。モデルの `LeaseValid(n)`（`now < vLease[n] + Skew`）はこの
  **保守的な実行エンベロープ**（実際より広く実行を許す過大近似）である。
- 新オーナーが takeover できるのは自分のローカル時計が `lease_until + 2*Skew` 以上のとき。
  ローカル時計が最大 `+Skew` 進み得るため、制御時刻では `now >= lease_until + Skew` から
  可能であり得る。モデルの `Takeover` ガード（`now >= lease + Skew`）はこの**保守的な
  takeover エンベロープ**（実際より広く takeover を許す過大近似）である。

両エンベロープは制御時刻 `lease_until + Skew` を境に重ならない（実行は `<`、takeover は `>=`）。
したがって、このモデルで `AtMostOneExecutable` が成り立てば、`±Skew` の任意の独立した
ローカル時計配置に対して安全である。

`lease_until` は制御プレーン時刻を基準に発行し（`renew_lease` / `commit_handoff` /
`takeover` の `control_now`）、ノードのローカル時刻を混ぜない。Rust の `systemw-domain`
は `local_now` と `control_now` を別引数として要求し、ノード操作には線形化読み出しの
観測値（`observed`）を必須とする。

### その他の前提と限界

- 時刻は有界の離散時刻（`MaxTime`）で、**有界モデル検査**。設定は `systemw_control.cfg`。
- データプレーン（KV スナップショットの複製 ACK、`strict` 故障時のレプリカ選択、alarm の再試行）はこのモデルに含まない。制御プレーンと移管の安全性を対象とする。
- OpenRaft の実装やネットワーク層は検証対象外。実装側は OpenRaft を exact pin し、分離・クラッシュ・再構成の統合テストで補完する。
- `wasi:http` の SSRF・URL 正規化、Secret 注入は別領域（`systemw-protocol` / `systemw-runtime` の単体・結合テストと runtime 実装）で扱う。

## 現在の結果

`formal/run-tlc.sh` は 3 つの設定を順に実行し、いずれもエラーなしで全到達状態を探索した
（2026-12-20、TLC 2.19 / TLA+ 1.7.4、16 workers）。

- `BoundedLease` (`systemw_control.cfg`, `MaxTime = 4`): 26,899,315 generated / 4,688,226 distinct、
  深さ 33、約 23 秒
- `Strict` (`systemw_control_strict.cfg`, `MaxTime = 4`): 25,755,373 generated / 4,486,212 distinct、
  深さ 33、約 22 秒
- `Optimistic` (`systemw_control_optimistic.cfg`, `MaxTime = 3`): 24,092,819 generated / 4,131,378 distinct、
  深さ 36、約 21 秒

`Optimistic` では旧オーナーと新オーナーの並行実行を許容するため、`AtMostOneExecutable` は
`Policy # "Optimistic"` の条件付きで検証する。それ以外の不変条件（型、所有者の Active 所属、
handoff の整合、LeaseStateWellFormed 等）は全ポリシーで検証する。
