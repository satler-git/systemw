# Extension capability boundary: analysis and remaining work

更新日: 2026-12-21

対象: 「コアは外部システムに依存しない」という設計原則（[systemw.md](../systemw.md) §1.1、
[architecture.md](architecture.md)）と、`CapabilityRegistry` が汎用でないという監査指摘
（[audit-2026-12-20.md](audit-2026-12-20.md) §2.2）の現状分析と、残っている作業の記録。

## 1. 何が問題か

当初は「`CapabilityRegistry` に `register_content_provider` 1 メソッドしかなく、新しい
capability を足すたびにコアを変更する必要がある」という**メソッド数の問題**として記録していた。
調査の結果、本当の問題はもっと具体的だった。

**コア crate `systemw-runtime` が、特定 Extension（Harmion）のホストバインディングを
無条件に含んでいた。**

- `crates/systemw-runtime/src/bindings.rs` に `harmion_content` / `harmion_subscribe` の
  `wit_bindgen::generate!` モジュール
- `crates/systemw-runtime/src/harmion_host.rs`（684 行）にその実装
- `crates/systemw-runtime/src/run.rs` が linker へ `add_to_linker` し、subscribe トリガーを
  instantiate する
- `Cargo.toml` に `[features]` が無く、切り離す手段が存在しなかった

つまり `CapabilityRegistry` が汎用化できないのは、**ホストバインディングがコアに静的に
リンクされている**ことの症状である。メソッドを増やしても根本は直らない。

## 2. なぜ「完全に汎用なレジストリ」が素直には書けないか

Rust の型消去には制約がある。

- `Extension` は `Arc<dyn Extension>` として使われるため、`register_capabilities` は
  object-safe でなければならない。したがって `CapabilityRegistry` のメソッドも
  **generic にできない**（`fn register<T: Provider>(...)` は object-safe でない）。
- 型消去した `Arc<dyn CapabilityProvider>` から `Arc<dyn ContentProvider>` を取り出すには
  downcast が要るが、`Arc::downcast::<T>` は `T: Sized` を要求する。
  `T = dyn ContentProvider` は `Sized` でないので downcast できない。

したがって「interface 名で登録し、型付きで取り出す」を完全に汎用化するには、次のいずれかが必要:

1. **登録側が型付きビューを提供する**: `CapabilityProvider` に
   `fn as_content_provider(self: Arc<Self>) -> Arc<dyn ContentProvider>` のようなメソッドを
   足す。これは capability ごとにメソッドが増えるので、問題を trait の内側へ移すだけ。
2. **runtime 側に `Sized` なラッパ型を置く**: `struct ContentProviderCapability(Arc<dyn ContentProvider>)`
   を runtime が定義し、`register_content_provider` がそれを包んで
   `register_capability(interface, Arc::new(wrapper))` を呼ぶ。downcast 先はこの `Sized` な
   ラッパなので成立する。ただし capability ごとにラッパと accessor が必要で、コアの変更量は
   現状と大差ない。

つまり **メソッド数を減らす方向の改善は、労力に対して効果が小さい。**
本当に効くのは「コアが特定 Extension のコードを含まない」ことであり、それは
feature gate か crate 分離で達成する。

## 3. 実施したこと（feature gate）

`systemw-runtime` に `ext-harmion` feature を追加し、Harmion のホストバインディングを
条件コンパイルにした。

- `[features] default = []` / `ext-harmion = []`
- `mod harmion_host;`、`bindings.rs` の 2 モジュール、`run.rs` の linker 登録と
  subscribe instantiate を `#[cfg(feature = "ext-harmion")]` で gate
- `systemw-node` に `ext-harmion = ["systemw-runtime/ext-harmion"]` を追加し、
  `systemwd` の `ext-harmion` feature（既定で有効）から伝播

効果:
- feature off では Harmion のバインディングが**コンパイルされない**。
- ゲストが `harmion:content` / `harmion:subscribe` を要求しても、feature off なら
  リンクされず instantiate 時に明確なエラーになる。これは意図した挙動である:
  feature off なら Extension が登録されないため WIT allowlist がそのコンポーネントを
  apply 時に拒否し、リンク欠落は到達しない経路になる。
- `content.rs` の `ContentProvider` / `ExtensionCapabilities` は gate しない。
  プレーンな Rust 型で Harmion 依存が無く、gate すると `CapabilityRegistry` が
  メソッドを持たない marker trait になって置き換え先が無いため。

## 4. 残っている作業（より完全な分離）

feature gate でもソースは `systemw-runtime` の中に残る。完全に分離するなら:

- **案 A: バインディング専用 crate を切る**
  `systemw-ext-harmion-bindings`（仮）を新設し、`wasmtime` と `systemw-runtime` に依存させる。
  `systemw-runtime` は「ホストバインディングを追加する」ための generic なフックを公開し、
  `systemwd` が feature に応じてそれを登録する。これで `systemw-runtime` のソースから
  Harmion の語が消える。
  **実装時に判明した障壁（現状は実現困難）**: `harmion_host.rs` の bindgen 実装は
  `HostState`（`host.rs`、`pub(crate)`）に対して impl し、`add_to_linker` /
  `instantiate_async` は `Linker<HostState>` / `Store<HostState>` を要求する。
  Wasmtime をランタイム内に閉じ込める設計上 `HostState` を公開できないため、
  別 crate からリンカーへ登録する口が無い。
  → 実現には「`&mut Linker<HostState>` を受け取る汎用 host-binding 登録フック」が前提で、
  それは B2 本体（レジストリの汎用化）と同義。今回の feature gate はその前段にあたる。
- **案 B: ビルド時にバインディングを生成する**
  有効化された WIT インターフェース集合を build script で `wit_bindgen::generate!` に渡す。
  最も汎用的だが、ビルド構成が複雑になり、WIT の検証経路（`validate_component_wit`）と
  二重の真実源ができやすい。

現時点では案 A が妥当。着手する場合は、`apps/systemwd` の feature 配線と、
`systemw-runtime` のフック設計をまとめてから行うこと。

## 5. 併せて判断したこと

- `TriggerEvent::Named` は削除した。dispatch 先の WIT 契約が無く、投げても黙って
  捨てられるだけだったため。named variant を戻す場合は `wit/` のインターフェースと
  ホスト入口点を同時に用意すること。
- `service.rs` の `extension_wit_sets()`（登録済み全 Extension の和集合）と
  `resolve_instance` のインスタンス単位の集合は**意図的に別スコープ**であり、重複でも
  不整合でもない。publish は「このノードがホストできるか」、apply は「このインスタンスが
  その Extension を設定しているか」を見ている。監査時の「重複の可能性」指摘は誤りだった。
