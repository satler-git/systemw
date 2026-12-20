#!/usr/bin/env bash
# Phase 3 acceptance scenario (two local cluster nodes):
#   cluster bootstrap/join -> publish/apply -> secret set -> oneshot with
#   strict replication ACK -> graceful handoff A->B with State Bundle transfer
#   -> B continues state -> handoff B->A -> old owner fenced.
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

TMP="$(mktemp -d /tmp/systemw-phase3.XXXXXX)"
cleanup() {
  for pid in "${PID_A:-}" "${PID_B:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$TMP"
}
trap cleanup EXIT

read -r SURF_A SURF_B CL_PORT_A CL_PORT_B < <(python3 - <<'PY'
import socket
ports = []
for _ in range(4):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    ports.append(s.getsockname()[1])
    s.close()
print(*ports)
PY
)

WORK="$TMP/work"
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
http_outgoing = ["https://api.example.test/*"]
secrets = ["OPENAI_API_KEY"]

[[capabilities.secret_headers]]
secret = "OPENAI_API_KEY"
header = "Authorization"
template = "Bearer {secret}"
hosts = ["api.example.test"]
TOML
cat > "$WORK/instance.toml" <<'TOML'
[instance]
id = "demo"
app = "acceptance"
consistency = "strict"

[config]
prompt_name = "phase3-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

[triggers.oneshot.seed]

[triggers.http]
ingress = "local"
TOML

KEY_A="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
KEY_B="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
EP_A="$(target/debug/systemw cluster endpoint-id --secret-key "$KEY_A")"
EP_B="$(target/debug/systemw cluster endpoint-id --secret-key "$KEY_B")"

wait_ready() {
  local sock="$1"
  for _ in $(seq 1 150); do
    if target/debug/systemw --socket "$sock" status >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "daemon did not become ready: $sock" >&2
  return 1
}

start_a() {
  target/debug/systemwd \
    --data-dir "$TMP/data-a" \
    --node-id node-a \
    --control-socket "$TMP/run-a/systemw/control.sock" \
    --surface-addr "127.0.0.1:$SURF_A" \
    --cluster-bootstrap \
    --cluster-listen "127.0.0.1:$CL_PORT_A" \
    --cluster-secret-key "$KEY_A" \
    --cluster-peer "node-b=$EP_B@127.0.0.1:$CL_PORT_B" \
    >>"$TMP/daemon-a.log" 2>&1 &
  PID_A=$!
  wait_ready "$TMP/run-a/systemw/control.sock"
}

start_b() {
  target/debug/systemwd \
    --data-dir "$TMP/data-b" \
    --node-id node-b \
    --control-socket "$TMP/run-b/systemw/control.sock" \
    --surface-addr "127.0.0.1:$SURF_B" \
    --cluster-listen "127.0.0.1:$CL_PORT_B" \
    --cluster-secret-key "$KEY_B" \
    --cluster-peer "node-a=$EP_A@127.0.0.1:$CL_PORT_A" \
    --cluster-join node-a \
    >>"$TMP/daemon-b.log" 2>&1 &
  PID_B=$!
  wait_ready "$TMP/run-b/systemw/control.sock"
}

cli_a() { target/debug/systemw --socket "$TMP/run-a/systemw/control.sock" "$@"; }
cli_b() { target/debug/systemw --socket "$TMP/run-b/systemw/control.sock" "$@"; }

# Parses the `handoff committed: owner=<id> epoch=<n> ...` ack without depending
# on a fixed epoch value: prints the epoch and fails unless the owner matches
# the expected target.
handoff_epoch() { # <file> <expected-owner>
  python3 - "$1" "$2" <<'PY'
import re
import sys

text = open(sys.argv[1], encoding="utf-8", errors="replace").read()
match = re.search(r"owner=(\S+) epoch=(\d+)", text)
if match is None:
    sys.exit(f"no committed handoff in {sys.argv[1]}: {text.strip()}")
if match.group(1) != sys.argv[2]:
    sys.exit(f"handoff owner {match.group(1)} != expected {sys.argv[2]}")
print(match.group(2))
PY
}

echo "[1] start two clustered daemons"
start_a
start_b
grep -q '"node_id": "node-a"' <<<"$(cli_a status)"
grep -q '"node_id": "node-b"' <<<"$(cli_b status)"

echo "[2] publish/apply on A, node-local secret on both"
grep -q 'digest sha256:' <<<"$(cli_a app build --manifest "$WORK/systemw-app.toml")"
grep -q 'published' <<<"$(cli_a app publish --manifest "$WORK/systemw-app.toml")"
grep -q 'stored' <<<"$(printf 'phase3-secret\n' | cli_a secret set openai-personal)"
grep -q 'stored' <<<"$(printf 'phase3-secret\n' | cli_b secret set openai-personal)"
apply_out="$(cli_a instance apply "$WORK/instance.toml" --yes)"
grep -q 'applied instance `demo`' <<<"$(echo "$apply_out")"

echo "[3] strict checkpoint on A replicates to B"
grep -q 'completed' <<<"$(cli_a instance run demo --trigger seed)"
[[ "$(cli_a instance kv demo --key seed_count)" == "1" ]]
replicated=0
for _ in $(seq 1 100); do
  if [[ "$(cli_b instance kv demo --key seed_count 2>/dev/null || true)" == "1" ]]; then
    replicated=1
    break
  fi
  sleep 0.1
done
[[ "$replicated" == "1" ]] || { echo "strict replication did not reach B" >&2; exit 1; }

echo "[4] graceful handoff A -> B transfers state"
cli_a instance handoff demo --to node-b > "$TMP/handoff-ab.out" 2>&1 || true
EPOCH_AB="$(handoff_epoch "$TMP/handoff-ab.out" node-b)" \
  || { echo "handoff A->B failed: $(cat "$TMP/handoff-ab.out")" >&2; exit 1; }
[[ "$(cli_b instance kv demo --key seed_count)" == "1" ]]
if cli_a instance run demo --trigger seed >/dev/null 2>&1; then
  echo "old owner still accepted a trigger after handoff" >&2
  exit 1
fi
grep -q 'completed' <<<"$(cli_b instance run demo --trigger seed)"
[[ "$(cli_b instance kv demo --key seed_count)" == "2" ]]
back=0
for _ in $(seq 1 100); do
  if [[ "$(cli_a instance kv demo --key seed_count 2>/dev/null || true)" == "2" ]]; then
    back=1
    break
  fi
  sleep 0.1
done
[[ "$back" == "1" ]] || { echo "strict replication after handoff did not reach A" >&2; exit 1; }

echo "[5] graceful handoff B -> A and continued state"
cli_b instance handoff demo --to node-a > "$TMP/handoff-ba.out" 2>&1 || true
EPOCH_BA="$(handoff_epoch "$TMP/handoff-ba.out" node-a)" \
  || { echo "handoff B->A failed: $(cat "$TMP/handoff-ba.out")" >&2; exit 1; }
[[ "$EPOCH_BA" -gt "$EPOCH_AB" ]] \
  || { echo "handoff epoch did not increase: $EPOCH_AB -> $EPOCH_BA" >&2; exit 1; }
grep -q 'completed' <<<"$(cli_a instance run demo --trigger seed)"
[[ "$(cli_a instance kv demo --key seed_count)" == "3" ]]

if grep -R -a -q 'phase3-secret' "$TMP/data-a" "$TMP/data-b" "$TMP/daemon-a.log" "$TMP/daemon-b.log"; then
  echo "secret value leaked into node state or logs" >&2
  exit 1
fi

echo "[6] cluster status/members and manual leave"
grep -q 'active members:' <<<"$(cli_a cluster status)"
cli_a cluster status --json | python3 -c '
import json, sys
status = json.load(sys.stdin)
members = set(status["active_members"])
expected = {"node-a", "node-b"}
if members != expected:
    sys.exit(f"active_members {sorted(members)} != {sorted(expected)}")
' || { echo "active membership is not {node-a, node-b}" >&2; exit 1; }
cli_a cluster members --json | python3 -c '
import json, sys
status = json.load(sys.stdin)
peers = {peer["node_id"]: peer for peer in status["peers"]}
expected = {"node-a", "node-b"}
if set(peers) != expected:
    sys.exit(f"members {sorted(peers)} != {sorted(expected)}")
for node_id, peer in peers.items():
    if not peer.get("endpoint_id"):
        sys.exit(f"member {node_id} has no endpoint_id")
' || { echo "cluster members did not report node-a and node-b with endpoint ids" >&2; exit 1; }
# A owns demo here; leave must hand it off to B before removing A.
grep -q 'left the Active Membership' <<<"$(cli_a cluster leave)"
left=0
for _ in $(seq 1 150); do
  if cli_b cluster status --json | python3 -c 'import json,sys; status=json.load(sys.stdin); sys.exit(0 if status["active_members"] == ["node-b"] else 1)'; then
    left=1
    break
  fi
  sleep 0.1
done
[[ "$left" == "1" ]] || { echo "A did not leave the Active Membership" >&2; exit 1; }
# B must also have become the Raft leader before it can serve writes: removing
# A leaves a single-voter cluster, and B only learns it leads after the
# membership entry is applied and (if the removal triggered a hand-over) the
# hand-over completes. Running a trigger before that returns a transient
# `not leader`, which is a timing artifact rather than a defect.
leader=0
for _ in $(seq 1 150); do
  if cli_b cluster status --json | python3 -c 'import json,sys; status=json.load(sys.stdin); sys.exit(0 if status["role"] == "leader" else 1)'; then
    leader=1
    break
  fi
  sleep 0.1
done
[[ "$leader" == "1" ]] || { echo "B did not become the Raft leader after A left" >&2; exit 1; }
[[ "$(cli_b instance kv demo --key seed_count)" == "3" ]]
grep -q 'completed' <<<"$(cli_b instance run demo --trigger seed)"
[[ "$(cli_b instance kv demo --key seed_count)" == "4" ]]

echo "PHASE3 ACCEPTANCE OK"
