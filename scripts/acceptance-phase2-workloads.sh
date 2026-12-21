#!/usr/bin/env bash
# Phase 2 reference workload acceptance (single node + local Harmion):
#   Billing Collector (strict): Worker pull -> Harmion email/payment saves ->
#     checkpoint -> ACK; replay after Worker reset is idempotent.
#   Mote -> LLM routing (bounded-lease): Subscribe change with image ->
#     original-open -> internal llm-gateway HTTP -> mote-summary write-back ->
#     restart snapshot duplicate is not reprocessed.
#
# Harmion binaries are external; see scripts/acceptance-phase2.sh.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

WORKLOAD_DIRS=(
  fixtures/guests/harmion_fixture
  fixtures/workloads/billing_collector
  fixtures/workloads/billing_worker_mock
  fixtures/workloads/mote_router
  fixtures/workloads/llm_gateway
)
if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  if command -v nix >/dev/null 2>&1; then
    for dir in "${WORKLOAD_DIRS[@]}"; do
      (cd "$dir" && nix develop "$ROOT" --command cargo build --release --target wasm32-wasip3) >/dev/null
    done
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
    echo "SKIP: Phase 2 reference workload acceptance was not verified (missing harmiond/harmion)" >&2
    echo "set HARMIOND_BIN/HARMION_BIN to run it; ALLOW_SKIP_HARMION=1 skips with exit 77" >&2
    exit 77
  fi
  echo "missing harmiond/harmion accepted binaries" >&2
  echo "set HARMIOND_BIN/HARMION_BIN, or ALLOW_SKIP_HARMION=1 to skip with exit 77" >&2
  exit 1
fi

SYSTEMWD="$ROOT/target/debug/systemwd"
SYSTEMW="$ROOT/target/debug/systemw"
WASM_HARMION="$ROOT/fixtures/guests/harmion_fixture/target/wasm32-wasip3/release/guest_harmion.wasm"
WASM_COLLECTOR="$ROOT/fixtures/workloads/billing_collector/target/wasm32-wasip3/release/billing_collector.wasm"
WASM_WORKER="$ROOT/fixtures/workloads/billing_worker_mock/target/wasm32-wasip3/release/billing_worker_mock.wasm"
WASM_ROUTER="$ROOT/fixtures/workloads/mote_router/target/wasm32-wasip3/release/mote_router.wasm"
WASM_GATEWAY="$ROOT/fixtures/workloads/llm_gateway/target/wasm32-wasip3/release/llm_gateway.wasm"
for wasm in "$WASM_HARMION" "$WASM_COLLECTOR" "$WASM_WORKER" "$WASM_ROUTER" "$WASM_GATEWAY"; do
  [[ -f "$wasm" ]] || { echo "missing guest wasm: $wasm" >&2; exit 1; }
done
[[ -x "$SYSTEMWD" && -x "$SYSTEMW" ]] || { echo "build systemwd/systemw first" >&2; exit 1; }

TMP="$(mktemp -d "$ROOT/target/systemw-workloads.XXXXXX")"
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
  tail -100 "$TMP/systemwd.log" >&2 2>/dev/null || true
  echo "--- harmion-demo logs ---" >&2
  timeout 2 "$SYSTEMW" --socket "$SOCK" instance logs harmion-demo 2>&1 | tail -30 >&2 || true
  exit 1
}
systemw() { "$SYSTEMW" --socket "$SOCK" "$@"; }
kv_of() { systemw instance kv "$1" --key "$2" 2>/dev/null | head -n1; }
wait_kv_of() { # instance key min
  local instance="$1" key="$2" expected="$3" value
  for _ in $(seq 1 400); do
    value="$(kv_of "$instance" "$key")"
    if [[ "$value" =~ ^[0-9]+$ ]] && (( value >= expected )); then
      echo "$value"
      return 0
    fi
    sleep 0.1
  done
  return 1
}
# Budget for the Billing Worker's counters. The collector's `run` returns once
# its own checkpoint is committed, but the Worker it delivered to records its
# ACK on its own turn; under load that lag is what produced the known
# "worker did not record ACK" flake. Wait for the value instead of asserting it
# immediately, and make the budget overridable so a loaded host can extend it
# (docs/next-steps.md Stage 1.2).
ACK_WAIT_ITERS="${SYSTEMW_ACK_WAIT_ITERS:-400}"
wait_kv_eq() { # instance key expected
  local instance="$1" key="$2" expected="$3" value
  for _ in $(seq 1 "$ACK_WAIT_ITERS"); do
    value="$(kv_of "$instance" "$key")"
    if [[ "$value" == "$expected" ]]; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}
wait_instance_present() { # instance
  local instance="$1"
  for _ in $(seq 1 200); do
    if systemw instance ps 2>/dev/null | python3 -c '
import json, sys
want = sys.argv[1]
try:
    instances = json.load(sys.stdin)["instances"]
except Exception:
    sys.exit(1)
sys.exit(0 if any(item["instance_id"] == want for item in instances) else 1)
' "$instance"; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}
start_systemwd() {
  "$SYSTEMWD" --data-dir "$DATA" --node-id sw-node --control-socket "$SOCK" \
    --surface-addr 127.0.0.1:0 >> "$TMP/systemwd.log" 2>&1 &
  SP=$!
  for _ in $(seq 1 100); do systemw status >/dev/null 2>&1 && break; sleep 0.1; done
  for _ in $(seq 1 100); do
    grep -q '"health_code": "ok"' <<<"$(systemw harmion status 2>/dev/null)" && break
    sleep 0.1
  done
}

mkdir -p "$WORK"
echo "[1] Harmion + systemwd + connect"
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
start_systemwd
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
"$HARMION_BIN" --node "$NODE" connect-approve "$CID" >/dev/null 2>&1 || fail "connect-approve failed"
if ! wait "$CP"; then fail "harmion connect failed"; fi
CP=""
grep -q '"health_code": "ok"' <<<"$(systemw harmion status)" || fail "health not ok after connect"

cp "$WASM_HARMION" "$WORK/guest_harmion.wasm"
cp "$WASM_COLLECTOR" "$WORK/billing_collector.wasm"
cp "$WASM_WORKER" "$WORK/billing_worker_mock.wasm"
cp "$WASM_ROUTER" "$WORK/mote_router.wasm"
cp "$WASM_GATEWAY" "$WORK/llm_gateway.wasm"

cat > "$WORK/harmion-app.toml" <<'TOML'
[app]
id = "harmion-demo"
wasm = "guest_harmion.wasm"
TOML
cat > "$WORK/harmion-instance.toml" <<'TOML'
[instance]
id = "harmion-demo"
app = "harmion-demo"
consistency = "bounded-lease"

[ext.harmion.subscribe]
condition_json = '{"type":"kind","name":"mote"}'

[triggers.oneshot.original]
[triggers.oneshot.mote-image]
[triggers.oneshot.mote-update]
[triggers.oneshot.query-summary]
[triggers.oneshot.query-billing]
TOML
cat > "$WORK/worker-app.toml" <<'TOML'
[app]
id = "billing-worker-mock"
wasm = "billing_worker_mock.wasm"
TOML
cat > "$WORK/worker-instance.toml" <<'TOML'
[instance]
id = "billing-worker"
app = "billing-worker-mock"

[triggers.http]
ingress = "none"

[triggers.oneshot.reset]
TOML
cat > "$WORK/collector-app.toml" <<'TOML'
[app]
id = "billing-collector"
wasm = "billing_collector.wasm"

[config]
required = ["billing_worker_url"]

[capabilities]
http_outgoing = ["http://billing-worker.systemw.internal/*"]
TOML
cat > "$WORK/collector-instance.toml" <<'TOML'
[instance]
id = "billing-collector"
app = "billing-collector"
consistency = "strict"

[ext.harmion]

[config]
billing_worker_url = "http://billing-worker.systemw.internal/billing"

[triggers.oneshot.poll]

[triggers.scheduled.poll]
cron = "*/5 * * * *"
TOML
cat > "$WORK/gateway-app.toml" <<'TOML'
[app]
id = "llm-gateway-ref"
wasm = "llm_gateway.wasm"
TOML
cat > "$WORK/gateway-instance.toml" <<'TOML'
[instance]
id = "llm-gateway"
app = "llm-gateway-ref"

[triggers.http]
ingress = "none"
TOML
cat > "$WORK/router-app.toml" <<'TOML'
[app]
id = "mote-router"
wasm = "mote_router.wasm"

[config]
required = ["llm_gateway_url"]

[capabilities]
http_outgoing = ["http://llm-gateway.systemw.internal/*"]
TOML
cat > "$WORK/router-instance.toml" <<'TOML'
[instance]
id = "mote-router"
app = "mote-router"
consistency = "bounded-lease"

[config]
llm_gateway_url = "http://llm-gateway.systemw.internal/v1/interpret"

[ext.harmion]
read_kinds = ["mote", "mote-summary", "attachment", "wiki"]
write_kinds = ["mote-summary"]

[ext.harmion.subscribe]
condition_json = '{"type":"kind","name":"mote"}'
TOML

publish_and_apply() { # app manifest instance manifest exemplar
  local app="$1" instance="$2" exemplar="$3"
  systemw app publish --manifest "$app" --no-build > "$TMP/publish-$exemplar.out" 2>&1 \
    || fail "publish $exemplar: $(cat "$TMP/publish-$exemplar.out")"
  systemw instance apply "$instance" --yes > "$TMP/apply-$exemplar.out" 2>&1 \
    || fail "apply $exemplar: $(cat "$TMP/apply-$exemplar.out")"
}

publish_and_apply "$WORK/harmion-app.toml" "$WORK/harmion-instance.toml" harmion
publish_and_apply "$WORK/worker-app.toml" "$WORK/worker-instance.toml" worker
publish_and_apply "$WORK/collector-app.toml" "$WORK/collector-instance.toml" collector
# `instance apply` reconciles extension trigger sources synchronously (see
# systemwd `ApplyInstance`), so poll for the applied state instead of a fixed
# sleep.
for instance in harmion-demo billing-worker billing-collector; do
  wait_instance_present "$instance" || fail "instance $instance did not become visible"
done

echo "[2] Billing Collector: pull -> Harmion saves -> checkpoint -> ACK"
systemw instance run billing-collector --trigger poll > "$TMP/billing-poll1.out" 2>&1 \
  || fail "billing poll 1: $(cat "$TMP/billing-poll1.out")"
[[ "$(kv_of billing-collector billing_emails_seen)" == "2" ]] || fail "first poll did not save 2 emails"
[[ "$(kv_of billing-collector billing_payments_seen)" == "1" ]] || fail "first poll did not fold payment"
[[ "$(kv_of billing-collector billing_acked_cursor)" == "cursor-1" ]] || fail "first poll did not ACK"
wait_kv_eq billing-worker ack_count 1 || fail "worker did not record ACK"
wait_kv_eq billing-worker deliver_count 1 || fail "worker deliver count mismatch"
systemw instance run harmion-demo --trigger query-billing > "$TMP/query-billing1.out" 2>&1 \
  || fail "query-billing 1: $(cat "$TMP/query-billing1.out")"
[[ "$(kv_of harmion-demo billing_email_count)" == "2" ]] || fail "Harmion did not store 2 emails"
[[ "$(kv_of harmion-demo billing_payment_count)" == "1" ]] || fail "Harmion did not store 1 payment"
PAYMENT_BODY="$(kv_of harmion-demo billing_payment_body)"
[[ "$PAYMENT_BODY" == *'"total_cents":3099'* ]] || fail "payment total mismatch: $PAYMENT_BODY"
[[ "$PAYMENT_BODY" == *'email-100'* && "$PAYMENT_BODY" == *'email-101'* ]] || fail "payment emails mismatch: $PAYMENT_BODY"
EMAIL_BODY="$(kv_of harmion-demo billing_email_body)"
[[ "$EMAIL_BODY" == *invoice* ]] || fail "email body mismatch: $EMAIL_BODY"
echo "first poll: 2 emails + 1 folded payment, payment total 3099"

echo "[3] Billing Worker reset -> replay idempotently without duplicate Content"
systemw instance run billing-worker --trigger reset > "$TMP/worker-reset.out" 2>&1 \
  || fail "worker reset: $(cat "$TMP/worker-reset.out")"
systemw instance run billing-collector --trigger poll > "$TMP/billing-poll2.out" 2>&1 \
  || fail "billing poll 2: $(cat "$TMP/billing-poll2.out")"
[[ "$(kv_of billing-collector billing_emails_seen)" == "2" ]] || fail "replay double-counted emails"
[[ "$(kv_of billing-collector billing_payments_seen)" == "1" ]] || fail "replay double-counted payments"
[[ "$(kv_of billing-collector billing_batches)" == "2" ]] || fail "replay did not record second batch"
wait_kv_eq billing-worker deliver_count 2 || fail "worker did not re-deliver"
wait_kv_eq billing-worker ack_count 2 || fail "worker did not re-ACK"
systemw instance run harmion-demo --trigger query-billing > "$TMP/query-billing2.out" 2>&1 \
  || fail "query-billing 2: $(cat "$TMP/query-billing2.out")"
[[ "$(kv_of harmion-demo billing_email_count)" == "2" ]] || fail "replay duplicated emails in Harmion"
[[ "$(kv_of harmion-demo billing_payment_count)" == "1" ]] || fail "replay duplicated payment in Harmion"
PAYMENT_BODY="$(kv_of harmion-demo billing_payment_body)"
[[ "$PAYMENT_BODY" == *'"total_cents":3099'* ]] || fail "replay inflated payment total: $PAYMENT_BODY"
echo "replay: still 2 emails + 1 payment, total 3099"

echo "[4] Mote routing: original image + Mote capture -> gateway -> summary"
publish_and_apply "$WORK/gateway-app.toml" "$WORK/gateway-instance.toml" gateway
publish_and_apply "$WORK/router-app.toml" "$WORK/router-instance.toml" router
for instance in llm-gateway mote-router; do
  wait_instance_present "$instance" || fail "instance $instance did not become visible"
done
systemw instance run harmion-demo --trigger original > "$TMP/original.out" 2>&1 \
  || fail "original image setup: $(cat "$TMP/original.out")"
systemw instance run harmion-demo --trigger mote-image > "$TMP/mote-image.out" 2>&1 \
  || fail "mote capture: $(cat "$TMP/mote-image.out")"
ROUTER_PROCESSED="$(wait_kv_of mote-router mote_processed 1)" \
  || fail "mote-router did not process the capture"
[[ "$(kv_of mote-router mote_last_image_len)" == "3" ]] || fail "router did not receive original image bytes"
[[ "$(kv_of mote-router mote_images)" -ge 1 ]] || fail "router image counter missing"
ROUTER_LABELS="$(kv_of mote-router mote_last_labels)"
[[ "$ROUTER_LABELS" == *'"finance"'* && "$ROUTER_LABELS" == *'"visual"'* ]] \
  || fail "gateway labels mismatch: $ROUTER_LABELS"
[[ "$(kv_of mote-router mote_last_model)" == "reference-rule-v1" ]] || fail "gateway model mismatch"
SUMMARY_BODY="$(kv_of mote-router mote_last_summary_body)"
[[ "$SUMMARY_BODY" == *"Receipt for lunch"* && "$SUMMARY_BODY" == *"[image: 3 bytes]"* ]] \
  || fail "summary body mismatch: $SUMMARY_BODY"
[[ "$(kv_of llm-gateway gateway_requests)" -ge 1 ]] || fail "llm-gateway not invoked"
[[ "$(kv_of llm-gateway gateway_last_image_bytes)" == "3" ]] || fail "gateway image payload mismatch"
[[ "$(kv_of llm-gateway gateway_last_source)" == "$(printf '24%.0s' $(seq 1 32))" ]] \
  || fail "gateway source id mismatch"
systemw instance run harmion-demo --trigger query-summary > "$TMP/query-summary.out" 2>&1 \
  || fail "query-summary: $(cat "$TMP/query-summary.out")"
[[ "$(kv_of harmion-demo summary_count)" == "1" ]] || fail "summary Content was not written to Harmion"
[[ "$(kv_of harmion-demo summary_kinds)" == "mote-summary" ]] || fail "summary kind mismatch"
[[ "$(kv_of harmion-demo summary_body)" == *"Receipt for lunch"* ]] || fail "summary Harmion body mismatch"
echo "router processed=$ROUTER_PROCESSED summary written with labels=$ROUTER_LABELS"

echo "[4b] Mote update: new version edits existing summary and clears image"
systemw instance run harmion-demo --trigger mote-update > "$TMP/mote-update.out" 2>&1 \
  || fail "mote update: $(cat "$TMP/mote-update.out")"
[[ "$(kv_of harmion-demo mote_update_ok)" == "1" ]] || fail "mote update did not save"
wait_kv_of mote-router mote_processed 2 >/dev/null \
  || fail "mote-router did not process the updated capture"
[[ "$(kv_of llm-gateway gateway_requests)" == "2" ]] \
  || fail "mote update did not call llm-gateway once"
[[ "$(kv_of llm-gateway gateway_last_image_bytes)" == "0" ]] \
  || fail "mote update still carried the removed image"
[[ "$(kv_of mote-router mote_last_summary_body)" == *"Receipt for dinner"* ]] \
  || fail "updated summary body mismatch"
systemw instance run harmion-demo --trigger query-summary > "$TMP/query-summary-update.out" 2>&1 \
  || fail "query-summary after update: $(cat "$TMP/query-summary-update.out")"
[[ "$(kv_of harmion-demo summary_count)" == "1" ]] \
  || fail "mote update duplicated summary Content"
[[ "$(kv_of harmion-demo summary_body)" == *"Receipt for dinner"* ]] \
  || fail "Harmion summary was not updated in place: $(kv_of harmion-demo summary_body)"
ROUTER_PROCESSED="$(kv_of mote-router mote_processed)"
echo "update: summary edited in place, processed=$ROUTER_PROCESSED"

echo "[5] restart: snapshot duplicate is not reprocessed"
kill "$SP"
wait "$SP" 2>/dev/null || true
SP=""
start_systemwd
wait_kv_of mote-router mote_duplicates 1 >/dev/null \
  || fail "restart snapshot was not deduplicated by VersionLedger"
[[ "$(kv_of mote-router mote_processed)" == "$ROUTER_PROCESSED" ]] \
  || fail "restart reprocessed the Mote capture"
[[ "$(kv_of llm-gateway gateway_requests)" == "2" ]] \
  || fail "restart called llm-gateway again"
systemw instance run harmion-demo --trigger query-summary > "$TMP/query-summary2.out" 2>&1 \
  || fail "query-summary after restart: $(cat "$TMP/query-summary2.out")"
[[ "$(kv_of harmion-demo summary_count)" == "1" ]] || fail "restart duplicated summary Content"
echo "restart: duplicate snapshot ignored, summary count still 1"

echo "PHASE 2 WORKLOAD ACCEPTANCE OK"
