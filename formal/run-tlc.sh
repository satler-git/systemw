#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
meta_dir="$(mktemp -d "${TMPDIR:-/tmp}/systemw-tlc.XXXXXX")"
trap 'rm -rf "$meta_dir"' EXIT
for cfg in systemw_control.cfg systemw_control_strict.cfg systemw_control_optimistic.cfg; do
  echo "== TLC $cfg =="
  tlc -metadir "$meta_dir" -config "$cfg" -workers auto systemw_control.tla
done
