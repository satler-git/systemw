#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
meta_dir="$(mktemp -d "${TMPDIR:-/tmp}/systemw-tlc.XXXXXX")"
trap 'rm -rf "$meta_dir"' EXIT
tlc -metadir "$meta_dir" -config systemw_control.cfg -workers auto systemw_control.tla
