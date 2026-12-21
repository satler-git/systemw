#!/usr/bin/env bash
#
# Harmion に依存しない受入（phase1 / phase3、存在すれば phase3-3node）を順に実行する。
# 重い phase2 系（Harmion バイナリが必要）は CI では別ジョブ・opt-in（Stage 1.1 の段取り）。
#
# ビルドの分担:
#   - phase1/phase3 は SKIP_BUILD=1 で自身のビルドを省略できる。
#   - ただし SKIP_BUILD=1 のとき fixture wasm もビルドされないので、先にここで用意する。
#   - このスクリプトは既に `nix develop` 内で動く前提なので、nested な nix develop は使わない。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

echo "=== build systemwd / systemw ==="
cargo build -p systemwd -p systemw --locked

echo "=== build acceptance fixture wasm ==="
(
  cd fixtures/guests/acceptance
  cargo build --release --target wasm32-wasip3 --locked
)

# phase3-3node.sh は別担当が作成中。存在すれば実行し、無ければスキップする
# （将来の 3 ノード受入を CI に載せる口）。
for name in phase1 phase3 phase3-3node; do
  script="scripts/acceptance-${name}.sh"
  if [[ ! -f "$script" ]]; then
    echo "=== $script === not yet present; skipped"
    continue
  fi
  echo "=== $script ==="
  SKIP_BUILD=1 bash "$script"
  echo "=== $script: ok ==="
done

echo "=== acceptance-light completed ==="
