#!/usr/bin/env bash
# Phase 1 end-to-end acceptance scenario (single local node):
#   app build/publish -> secret set -> instance apply (approval) -> oneshot/
#   scheduled/HTTP Surface triggers -> KV checkpoint -> daemon restart restore
#   -> real HTTPS request with host-controlled Secret injection.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  if command -v nix >/dev/null 2>&1; then
    nix develop --command bash -c 'cd fixtures/guests/acceptance && cargo build --release --target wasm32-wasip3' >/dev/null
  fi
  cargo build -p systemwd -p systemw >/dev/null
fi

WASM="fixtures/guests/acceptance/target/wasm32-wasip3/release/guest_acceptance.wasm"
[[ -f "$WASM" ]] || { echo "missing fixture wasm: $WASM" >&2; exit 1; }
[[ -x target/debug/systemwd && -x target/debug/systemw ]] || { echo "build systemwd/systemw first" >&2; exit 1; }

TMP="$(mktemp -d /tmp/systemw-accept.XXXXXX)"
WORK="$TMP/work"
DATA="$TMP/data"
SOCK="$TMP/run/systemw/control.sock"
SURFACE_PORT="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"
DAEMON_PID=""
cleanup() {
  if [[ -n "$DAEMON_PID" ]] && kill -0 "$DAEMON_PID" 2>/dev/null; then
    kill "$DAEMON_PID" 2>/dev/null || true
    wait "$DAEMON_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

mkdir -p "$WORK"
cp "$WASM" "$WORK/guest_acceptance.wasm"
cat > "$WORK/systemw-app.toml" <<'TOML'
[app]
id = "acceptance"
wasm = "guest_acceptance.wasm"

[build]
command = "true"

[config]
required = ["prompt_name"]

[capabilities]
http_outgoing = ["https://httpbin.org/*"]
secrets = ["OPENAI_API_KEY"]

[[capabilities.secret_headers]]
secret = "OPENAI_API_KEY"
header = "Authorization"
template = "Bearer {secret}"
hosts = ["httpbin.org"]
TOML
cat > "$WORK/instance.toml" <<'TOML'
[instance]
id = "demo"
app = "acceptance"
consistency = "bounded-lease"

[config]
prompt_name = "acceptance-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

[triggers.http]
ingress = "local"

[triggers.scheduled.poll]
cron = "* * * * *"

[triggers.scheduled.kv]
cron = "0 0 1 1 *"

[triggers.oneshot.seed]

[triggers.oneshot.http-live]
TOML

systemw() { target/debug/systemw --socket "$SOCK" "$@"; }
wait_ready() {
  for _ in $(seq 1 100); do
    if target/debug/systemw --socket "$SOCK" status >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "daemon did not become ready" >&2
  cat "$TMP/daemon.log" >&2 || true
  return 1
}
start_daemon() {
  target/debug/systemwd \
    --data-dir "$DATA" \
    --node-id accept-node \
    --control-socket "$SOCK" \
    --surface-addr "127.0.0.1:$SURFACE_PORT" \
    >>"$TMP/daemon.log" 2>&1 &
  DAEMON_PID=$!
  wait_ready
}

echo "[1] daemon start, app build/publish + status"
start_daemon
grep -q '"node_id": "accept-node"' <<<"$(systemw status)"
grep -q 'digest sha256:' <<<"$(target/debug/systemw app build --manifest "$WORK/systemw-app.toml")"
grep -q 'published' <<<"$(systemw app publish --manifest "$WORK/systemw-app.toml")"

echo "[2] secret set, instance apply approval"
grep -q 'stored' <<<"$(printf 'phase1-secret\n' | systemw secret set openai-personal)"
grep -qx 'openai-personal' <<<"$(systemw secret list)"
apply_out="$(systemw instance apply "$WORK/instance.toml" --yes)"
grep -q 'fingerprint: sha256:' <<<"$(echo "$apply_out")"
grep -q 'applied instance `demo`' <<<"$(echo "$apply_out")"
grep -q '"instance_id": "demo"' <<<"$(systemw instance ps)"

echo "[3] oneshot + external HTTPS Secret injection"
if [[ "$(systemw instance kv demo --key seed_prompt)" == "acceptance-prompt" ]]; then
  echo "unexpected pre-run seed_prompt" >&2
  exit 1
fi
grep -q 'completed' <<<"$(systemw instance run demo --trigger seed)"
[[ "$(systemw instance kv demo --key seed_prompt)" == "acceptance-prompt" ]]
[[ "$(systemw instance kv demo --key seed_count)" == "1" ]]
run_out="$(systemw instance run demo --trigger http-live)"
grep -q 'completed' <<<"$(echo "$run_out")"
[[ "$(systemw instance kv demo --key http_live_status)" == "200" ]]
[[ "$(systemw instance kv demo --key http_live_authenticated)" == "true" ]]
[[ "$(systemw instance kv demo --key http_live_guest_echo)" == "false" ]]
# A successful http-live trigger must not have recorded an error: assert the
# key is explicitly absent rather than relying on a command that exits 0 even
# for a missing key.
kv_error="$(systemw instance kv demo --key http_live_error 2>/dev/null || true)"
if [[ "$kv_error" != "(missing)" ]]; then
  echo "http-live error: $kv_error" >&2
  exit 1
fi
# The injected secret must not appear in plaintext anywhere in node data/logs.
if grep -R -a -q 'phase1-secret' "$DATA" "$TMP/daemon.log"; then
  echo "secret value leaked into node state or logs" >&2
  exit 1
fi

echo "[4] Surface local ingress + Host/Origin checks"
SURFACE="http://127.0.0.1:$SURFACE_PORT"
HDRS="$TMP/surface_headers.txt"
code="$(curl -sS -D "$HDRS" -o "$TMP/surface_body.txt" -w '%{http_code}' \
  -H "Host: demo.localhost:$SURFACE_PORT" "$SURFACE/hello/world?x=1")"
[[ "$code" == "200" ]]
grep -qi '^x-echo-path: /hello/world?x=1' "$HDRS"
grep -qi '^x-echo-method: Method::Get' "$HDRS"
[[ "$(systemw instance kv demo --key http_last_path)" == "/hello/world?x=1" ]]
[[ "$(systemw instance kv demo --key http_hits)" == "1" ]]
for bad in \
  "Host: demo.evil:$SURFACE_PORT" \
  "Host: 127.0.0.1:$SURFACE_PORT" \
  "Host: demo.localhost:$((SURFACE_PORT + 1))"; do
  code="$(curl -sS -o /dev/null -w '%{http_code}' -H "$bad" "$SURFACE/")"
  [[ "$code" == "403" ]] || { echo "expected 403 for $bad, got $code" >&2; exit 1; }
done
code="$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Host: demo.localhost:$SURFACE_PORT" \
  -H "Origin: http://evil.example" "$SURFACE/")"
[[ "$code" == "403" ]]
code="$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Host: demo.localhost:$SURFACE_PORT" "$SURFACE/")"
[[ "$code" == "403" ]]
code="$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Host: demo.localhost:$SURFACE_PORT" \
  -H "Origin: http://demo.localhost:$SURFACE_PORT" "$SURFACE/ok")"
[[ "$code" == "200" ]]

echo "[5] scheduled cron trigger via daemon tick"
now_secs="$(date +%s)"
sleep_for=$(( 61 - now_secs % 60 ))
sleep "$sleep_for"
for _ in $(seq 1 30); do
  if [[ "$(systemw instance kv demo --key schedule_prompt 2>/dev/null || true)" == "acceptance-prompt" ]]; then
    break
  fi
  sleep 0.5
done
[[ "$(systemw instance kv demo --key schedule_prompt)" == "acceptance-prompt" ]]
grep -q 'scheduled:poll' <<<"$(systemw instance logs demo)"
grep -q 'oneshot:http-live' <<<"$(systemw instance logs demo)"
grep -q 'seed_prompt' <<<"$(systemw instance kv demo)"
grep -q 'acceptance-prompt' <<<"$(systemw instance kv demo)"

echo "[6] stop blocks new triggers; handoff unsupported on standalone; secret rm"
grep -q 'stopped' <<<"$(systemw instance stop demo)"
if systemw instance run demo --trigger seed >/dev/null 2>&1; then
  echo "stopped instance still accepted a trigger" >&2
  exit 1
fi
if systemw instance handoff demo >/dev/null 2>&1; then
  echo "standalone handoff should fail" >&2
  exit 1
fi
grep -q 'removed' <<<"$(systemw secret rm openai-personal)"
[[ -z "$(systemw secret list)" ]]

echo "[7] daemon restart restores committed KV/logs"
kill "$DAEMON_PID"
wait "$DAEMON_PID" 2>/dev/null || true
DAEMON_PID=""
start_daemon
[[ "$(systemw instance kv demo --key seed_prompt)" == "acceptance-prompt" ]]
[[ "$(systemw instance kv demo --key http_last_path)" == "/ok" ]]
[[ "$(systemw instance kv demo --key schedule_prompt)" == "acceptance-prompt" ]]
grep -q '"instance_id": "demo"' <<<"$(systemw instance ps)"
grep -q 'scheduled:poll' <<<"$(systemw instance logs demo)"

echo "[8] systemw dev (ephemeral in-process runtime)"
DEV="$(SYSTEMW_SECRET_OPENAI_PERSONAL=phase1-secret target/debug/systemw dev --instance "$WORK/instance.toml" --trigger seed)"
grep -q 'dev: trigger completed' <<<"$(echo "$DEV")"
grep -q '"seed_prompt": "acceptance-prompt"' <<<"$(echo "$DEV")"

echo "PHASE1 ACCEPTANCE OK"
