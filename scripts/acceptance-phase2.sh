#!/usr/bin/env bash
# Phase 2 acceptance (single node + local Harmion):
#   OAuth owner-approved connect -> encrypted credential/health -> publish/apply
#   -> harmion:content create/edit/get/query/search/conflicts/save-batch/originals
#   -> harmion:subscribe changes -> daemon restart health + idempotent snapshot
#   -> Harmion unavailable typed error while the instance keeps running.
#
# Harmion binaries are not built by this repository. Provide HARMIOND_BIN and
# HARMION_BIN, or place them at ../harmion/target/debug or
# target/harmion-e2e/debug. When they are absent the script FAILS by default;
# set ALLOW_SKIP_HARMION=1 to skip explicitly, which exits 77 (the automake
# SKIP convention) so an aggregate run can tell "skipped" from "passed".
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  if command -v nix >/dev/null 2>&1; then
    (cd fixtures/guests/harmion_fixture && \
      nix develop "$ROOT" --command cargo build --release --target wasm32-wasip3) >/dev/null
  fi
  cargo build -p systemwd -p systemw >/dev/null
fi

find_bin() {
  local override="$1"
  shift
  if [[ -n "$override" && -x "$override" ]]; then
    echo "$override"
    return 0
  fi
  for candidate in "$@"; do
    if [[ -x "$candidate" ]]; then
      echo "$candidate"
      return 0
    fi
  done
  return 1
}

HARMIOND_BIN="$(find_bin "${HARMIOND_BIN:-}" \
  "$ROOT/../harmion/target/debug/harmiond" \
  "$ROOT/target/harmion-e2e/debug/harmiond" || true)"
HARMION_BIN="$(find_bin "${HARMION_BIN:-}" \
  "$ROOT/../harmion/target/debug/harmion" \
  "$ROOT/target/harmion-e2e/debug/harmion" || true)"
if [[ -z "$HARMIOND_BIN" || -z "$HARMION_BIN" ]]; then
  if [[ "${ALLOW_SKIP_HARMION:-0}" == "1" && "${REQUIRE_HARMION:-0}" != "1" ]]; then
    echo "SKIP: Phase 2 Harmion acceptance was not verified (missing harmiond/harmion)" >&2
    echo "set HARMIOND_BIN/HARMION_BIN to run it; ALLOW_SKIP_HARMION=1 skips with exit 77" >&2
    exit 77
  fi
  echo "missing harmiond/harmion accepted binaries" >&2
  echo "set HARMIOND_BIN/HARMION_BIN, or ALLOW_SKIP_HARMION=1 to skip with exit 77" >&2
  exit 1
fi

SYSTEMWD="$ROOT/target/debug/systemwd"
SYSTEMW="$ROOT/target/debug/systemw"
WASM="$ROOT/fixtures/guests/harmion_fixture/target/wasm32-wasip3/release/guest_harmion.wasm"
[[ -f "$WASM" ]] || { echo "missing fixture wasm: $WASM" >&2; exit 1; }
[[ -x "$SYSTEMWD" && -x "$SYSTEMW" ]] || { echo "build systemwd/systemw first" >&2; exit 1; }

TMP="$(mktemp -d "$ROOT/target/systemw-phase2.XXXXXX")"
WORK="$TMP/work"
DATA="$TMP/data"
NODE="$TMP/node-a"
SOCK="$TMP/run/systemw/control.sock"
HP=""
SP=""
CP=""
cleanup() {
  for pid in "$CP" "$SP" "$HP"; do
    if [[ -n "$pid" ]]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$TMP"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  echo "--- systemwd log ---" >&2
  tail -80 "$TMP/systemwd.log" >&2 2>/dev/null || true
  exit 1
}

mkdir -p "$WORK"
systemw() { "$SYSTEMW" --socket "$SOCK" "$@"; }
kv() { systemw instance kv harmion-demo --key "$1" 2>/dev/null | head -n1; }
wait_kv_ge() {
  local key="$1" expected="$2" value
  for _ in $(seq 1 400); do
    value="$(kv "$key")"
    if [[ "$value" =~ ^[0-9]+$ ]] && (( value >= expected )); then
      echo "$value"
      return 0
    fi
    sleep 0.1
  done
  return 1
}

cp "$WASM" "$WORK/guest_harmion.wasm"
cat > "$WORK/systemw-app.toml" <<'TOML'
[app]
id = "harmion-demo"
wasm = "guest_harmion.wasm"
TOML
cat > "$WORK/instance.toml" <<'TOML'
[instance]
id = "harmion-demo"
app = "harmion-demo"
consistency = "bounded-lease"

[ext.harmion.subscribe]
condition_json = '{"type":"kind","name":"mote"}'

[triggers.oneshot.create-edit]
[triggers.oneshot.fetch]
[triggers.oneshot.query]
[triggers.oneshot.search]
[triggers.oneshot.conflicts]
[triggers.oneshot.batch]
[triggers.oneshot.original]
[triggers.oneshot.typed-error]
TOML

echo "[1] local Harmion + systemwd + owner-approved connect"
"$HARMIOND_BIN" init "$NODE" > "$TMP/init.out" 2> "$TMP/init.err" || fail "harmiond init: $(cat "$TMP/init.err")"
"$HARMIOND_BIN" oauth-root "$NODE" > "$TMP/oauth-root.pem"
"$HARMIOND_BIN" run "$NODE" > "$TMP/harmiond.log" 2>&1 & HP=$!
for _ in $(seq 1 150); do
  python3 - "$NODE/connection.json" <<'PY' 2>/dev/null && break
import json, sys
data = json.load(open(sys.argv[1]))
sys.exit(0 if data.get("endpoint") and data.get("oauth_origin") else 1)
PY
  sleep 0.1
done

"$SYSTEMWD" --data-dir "$DATA" --node-id sw-node --control-socket "$SOCK" \
  --surface-addr 127.0.0.1:0 > "$TMP/systemwd.log" 2>&1 & SP=$!
for _ in $(seq 1 100); do systemw status >/dev/null 2>&1 && break; sleep 0.1; done
systemw harmion status > "$TMP/status-before.json"
grep -q '"health_code": "reauth_required"' "$TMP/status-before.json" || fail "initial health is not reauth_required"

systemw harmion connect --harmion-dir "$NODE" --oauth-root "$TMP/oauth-root.pem" \
  > "$TMP/connect.log" 2>&1 & CP=$!
for _ in $(seq 1 150); do
  grep -q "Waiting for owner approval" "$TMP/connect.log" 2>/dev/null && break
  kill -0 "$CP" 2>/dev/null || break
  sleep 0.1
done
grep -q "Waiting for owner approval" "$TMP/connect.log" || fail "connect did not reach owner approval"
"$HARMION_BIN" --node "$NODE" connect-list > "$TMP/list.out" 2> "$TMP/list.err" \
  || fail "connect-list: $(cat "$TMP/list.err")"
CID="$(python3 - "$TMP/list.out" <<'PY'
import re, sys
match = re.search(r"[0-9a-f]{64}", open(sys.argv[1]).read())
print(match.group(0) if match else "")
PY
)"
[[ -n "$CID" ]] || fail "no pending connection id"
"$HARMION_BIN" --node "$NODE" connect-approve "$CID" > "$TMP/approve.out" 2> "$TMP/approve.err" \
  || fail "connect-approve: $(cat "$TMP/approve.err")"
if ! wait "$CP"; then fail "harmion connect failed"; fi
CP=""
systemw harmion status > "$TMP/status-after-connect.json"
grep -q '"health_code": "ok"' "$TMP/status-after-connect.json" || fail "health is not ok after connect"

echo "[2] publish + apply"
systemw app publish --manifest "$WORK/systemw-app.toml" --no-build > "$TMP/publish.out" 2>&1 \
  || fail "publish: $(cat "$TMP/publish.out")"
systemw instance apply "$WORK/instance.toml" --yes > "$TMP/apply.out" 2>&1 \
  || fail "apply: $(cat "$TMP/apply.out")"
sleep 2

echo "[3] content create/edit + subscribe changes"
systemw instance run harmion-demo --trigger create-edit > "$TMP/run-create.out" 2>&1 \
  || fail "create-edit: $(cat "$TMP/run-create.out")"
PROCESSED="$(wait_kv_ge sub_processed 2)" || fail "subscribe did not process both create and edit changes"
echo "subscription processed=$PROCESSED snapshot_events=$(kv sub_snapshot_events) change_events=$(kv sub_change_events)"

echo "[4] search / conflicts / save-batch / originals"
for trigger in fetch query search conflicts batch original; do
  systemw instance run harmion-demo --trigger "$trigger" > "$TMP/run-$trigger.out" 2>&1 \
    || fail "$trigger: $(cat "$TMP/run-$trigger.out")"
done
[[ "$(kv body)" == "edited hello" ]] || fail "get view body mismatch"
[[ "$(kv kinds)" == "mote" ]] || fail "kind was not saved"
[[ "$(kv body_update_id_len)" == "32" ]] || fail "body_update_id missing"
[[ "$(kv token_len)" -ge 32 ]] || fail "V2 edit token missing"
[[ "$(kv query_count)" == "1" ]] || fail "query did not find mote content"
[[ "$(kv query_body)" == "edited hello" ]] || fail "query view body mismatch"
[[ "$(kv query_token_len)" == "0" ]] || fail "display-only query returned an edit token"
[[ "$(kv search_count)" -ge 1 ]] || fail "search found no hit"
[[ "$(kv conflict_token_len)" == "0" ]] || fail "display-only conflicts view returned a token"
[[ "$(kv batch_count)" == "1" && "$(kv batch_saved)" == "true" ]] || fail "save-batch failed"
[[ "$(kv original_bytes)" == "123" ]] || fail "original-open bytes mismatch"
[[ "$(kv original_commit_id_len)" == "32" ]] || fail "original-commit receipt mismatch"
echo "search=$(kv search_count) conflicts=$(kv conflict_count) batch=$(kv batch_saved) original=$(kv original_bytes)"

echo "[5] restart, persisted health, idempotent snapshot"
sleep 0.5
PROCESSED_BEFORE="$(kv sub_processed)"
SNAP_BEFORE="$(kv sub_snapshot_events)"
[[ "$SNAP_BEFORE" =~ ^[0-9]+$ ]] || SNAP_BEFORE=0
kill "$SP"
wait "$SP" 2>/dev/null || true
SP=""
"$SYSTEMWD" --data-dir "$DATA" --node-id sw-node --control-socket "$SOCK" \
  --surface-addr 127.0.0.1:0 >> "$TMP/systemwd.log" 2>&1 & SP=$!
for _ in $(seq 1 100); do systemw status >/dev/null 2>&1 && break; sleep 0.1; done
for _ in $(seq 1 100); do
  grep -q '"health_code": "ok"' <<<"$(systemw harmion status 2>/dev/null)" && break
  sleep 0.1
done
grep -q '"health_code": "ok"' <<<"$(systemw harmion status)" || fail "health not restored after restart"
wait_kv_ge sub_snapshot_events "$((SNAP_BEFORE + 1))" >/dev/null \
  || fail "subscription did not deliver an initial snapshot after restart"
[[ "$(kv sub_processed)" == "$PROCESSED_BEFORE" ]] \
  || fail "restart snapshot was processed twice ($PROCESSED_BEFORE -> $(kv sub_processed))"
echo "health restored; processed still $PROCESSED_BEFORE"

echo "[6] Harmion unavailable -> typed error, instance stays active"
kill "$HP"
wait "$HP" 2>/dev/null || true
HP=""
systemw instance run harmion-demo --trigger typed-error > "$TMP/run-typed-error.out" 2>&1 \
  || fail "typed-error trigger failed instead of completing: $(cat "$TMP/run-typed-error.out")"
TYPED="$(kv typed_error)"
[[ "$TYPED" != "ok" && "$TYPED" != "(missing)" ]] || fail "typed error was not returned to guest: $TYPED"
for _ in $(seq 1 100); do
  grep -q '"health_code": "harmion_unreachable"' <<<"$(systemw harmion status 2>/dev/null)" && break
  sleep 0.1
done
systemw harmion status > "$TMP/status-after-outage.json" || true
grep -q '"health_code": "harmion_unreachable"' "$TMP/status-after-outage.json" \
  || fail "health did not become harmion_unreachable: $(cat "$TMP/status-after-outage.json")"

echo "PHASE 2 ACCEPTANCE OK"
