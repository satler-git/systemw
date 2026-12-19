# Wasmtime 51 / WASI 0.3 p3 spike

更新日: 2026-12-19
状態: **基本 spike 完了（go） / 検証専用・本番非採用**

このディレクトリは実現可能性を確認するための検証コードであり、本番実装には採用しない。
本番の `systemw-runtime` はこのホスト実装・ダミー KV・フック類を流用せず新規に実装する。
引き継ぐのは WIT 契約（async トリガーを含む）、Wasmtime 51 / p3 の制約、計測・テスト観点のみ。
本番 Cargo workspace からは切り離し、参照用に独立した workspace として残す。

`systemw` の Phase 1 が前提とする Wasmtime 51.0.2 + WASI 0.3 p3（Component Model async）の
最小検証。ホストは `spikes/wasmtime-p3/host`、ゲストは `guest-app` / `guest-simple` / `guest-wasip3`。

## 実行

```sh
nix develop --command bash -c '
  cd spikes/wasmtime-p3
  cargo build --release --target wasm32-wasip3 \
    -p spike-guest-app -p spike-guest-simple -p spike-guest-wasip3
  cargo run --release -p spike-host -- \
    target/wasm32-wasip3/release/spike_guest_app.wasm \
    target/wasm32-wasip3/release/spike_guest_simple.wasm \
    target/wasm32-wasip3/release/spike_guest_wasip3.wasm
'
```

## 確認結果（すべて PASS）

1. `wasi:config/store` / `wasi:keyvalue/store` / `wasi:logging` の独自ホスト実装
2. KV の Read-Your-Writes バッファと `systemw:state/checkpoint`（async import）の確定
3. `rollback()` による未確定書き込みの破棄と、その後の RYOW / checkpoint
4. `systemw:alarm` の set / get / clear
5. ゲスト trap 時の未確定バッファ自動破棄
6. イベント駆動トリガーの正常終了時 auto-checkpoint
7. `simple` の Drain（`drain-requested()` → 最終 `checkpoint().await` → 正常終了）
8. Epoch Interruption による実行中 async コンポーネントタスクの中断
9. `wasi:http/client` の送信をホストフックで捕捉し、許可ホストにはホスト管理の
   `Authorization` を注入（ゲスト指定値を上書き）、不許可ホストは拒否して Secret を渡さない
10. `wasip3` 0.12.0（WASI 0.3.2 向け）ゲストと Wasmtime 51（WASI 0.3.0 ホスト）の
    semver-compatible リンク

## 重要な発見と仕様への反映

- **同期 export は async import を待てない**: ゲストの同期 `handle` から
  `wit_bindgen::block_on(checkpoint())` を呼ぶと
  `wasm trap: cannot block a synchronous task before returning` になる。
  そのため `systemw:trigger` の `scheduled` / `oneshot` / `simple` / `alarm` の
  export を **async func** に変更した（`systemw.md` 4.3 反映）。
- ホストは各トリガーを `Store::run_concurrent` 上の async タスクとして呼び出し、
  正常終了で auto-checkpoint、trap でロールバックする。
- `wasi:keyvalue` / `wasi:config` / `wasi:logging` の同期 import は async コンポーネントから
  通常どおり呼べる。
- `skew`/実 HTTP 通信/永続化/OpenRaft はこの spike の範囲外。URL 正規化・SSRF・DNS ピン留めは
  `systemw-runtime` 実装時に別途テストする。

## ファイル構成

- `host/`: Wasmtime 51.0.2 ホスト。カスタム import の host trait 実装、テストランナー
- `guest-app/`: scheduled トリガー、KV/config/alarm/logging、outgoing HTTP を実装したゲスト
- `guest-simple/`: `simple` の Drain + checkpoint + epoch interruption 用ゲスト
- `guest-wasip3/`: `wasip3` 0.12.0（WASI 0.3.2 バインディング）での semver リンク確認用
