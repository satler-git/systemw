#!/usr/bin/env bash
#
# ワークスペース全体のテストを直列で実行し、既知フレークだけを隔離する。
#
# 許容する既知フレークは次の 3 件のみ（再実行で通る。docs/next-steps.md Stage 1.2）:
#   1. systemw-node `non_strict_replication_and_optimistic_isolated_start`
#      （crates/systemw-node/tests/cluster.rs）
#   2. systemw-node `health_driven_handoff_respects_minimum_residency`
#      （同ファイル）
#   3. acceptance-phase2-workloads.sh の「worker did not record ACK」
#      （このスクリプトは cargo test を回すので 1・2 だけを扱う。3 は受入スクリプト側の責務）
#
# 規約: **それ以外の失敗は赤**。全部を再試行してはいけない
# （フレークを許す範囲を明示することが目的）。
#
# `--test-threads=1` は必須。並列だと 2 ノード Iroh と実 Wasm 移管テストが資源競合する。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

LOG_DIR="target/ci"
mkdir -p "$LOG_DIR"
LOG="$LOG_DIR/workspace-tests.log"

# 既知フレーク（cargo test が報告する完全なテスト名）。
KNOWN_FLAKES=(
  "non_strict_replication_and_optimistic_isolated_start"
  "health_driven_handoff_respects_minimum_residency"
)

is_known_flake() {
  local name="$1" known
  for known in "${KNOWN_FLAKES[@]}"; do
    [[ "$name" == "$known" ]] && return 0
  done
  return 1
}

echo "=== cargo test --workspace --no-fail-fast -- --test-threads=1 ==="
echo "log: $LOG"

set +e
cargo test --workspace --no-fail-fast --locked -- --test-threads=1 2>&1 | tee "$LOG"
status="${PIPESTATUS[0]}"
set -e

if [[ "$status" -eq 0 ]]; then
  echo "=== all workspace tests passed ==="
  exit 0
fi

echo "=== cargo test failed (exit $status); inspecting failures ===" >&2

# 失敗テスト名は `test <name> ... FAILED` の行からのみ抽出する
# （`failures:` セクションにも同名が並ぶが、FAILED 行だけを見る）。
mapfile -t failed < <(
  grep -E '^test .+ \.\.\. FAILED$' "$LOG" \
    | sed -E 's/^test (.*) \.\.\. FAILED$/\1/' \
    | sort -u
) || true

if [[ "${#failed[@]}" -eq 0 ]]; then
  echo "FAILED 行を抽出できなかった（cargo が非 0 だが失敗テスト名が無い）。再実行せず赤にする。" >&2
  exit 1
fi

echo "失敗テスト:" >&2
printf '  - %s\n' "${failed[@]}" >&2

# 既知フレーク以外が 1 件でもあれば、再実行せず即赤。
unknown=()
for name in "${failed[@]}"; do
  if ! is_known_flake "$name"; then
    unknown+=("$name")
  fi
done

if [[ "${#unknown[@]}" -gt 0 ]]; then
  echo "既知フレーク以外の失敗があるため、再実行せず失敗とする:" >&2
  printf '  - %s\n' "${unknown[@]}" >&2
  exit 1
fi

# ここに来るのは失敗が既知フレークのみの場合。1 件ずつ個別に再実行する。
for name in "${failed[@]}"; do
  echo "=== 既知フレークを再実行: $name ==="
  rerun_log="$LOG_DIR/rerun-${name}.log"
  set +e
  cargo test -p systemw-node --features ext-harmion --test cluster --locked \
    -- --test-threads=1 "$name" 2>&1 | tee "$rerun_log"
  rerun_status="${PIPESTATUS[0]}"
  set -e

  if [[ "$rerun_status" -ne 0 ]]; then
    echo "既知フレーク $name は再実行でも落ちた。赤にする。" >&2
    exit 1
  fi
  echo "既知フレークとして隔離、再実行で通過: $name"
done

echo "=== 失敗は既知フレークのみで、再実行により通過した ==="
exit 0
