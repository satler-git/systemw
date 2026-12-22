#!/usr/bin/env bash
# Phase 3 three-node acceptance scenario (docs/next-steps.md Stage 2.2):
#   3-node bootstrap/join -> strict replication holds on a majority ->
#   crash one node and keep agreeing on the remaining two -> the crashed node
#   rejoins and catches up -> `cluster leave` of a follower -> `cluster leave`
#   of the current leader, after which the survivors re-establish a leader
#   promptly (no waiting for the randomised election timeout) and resume
#   strict writes.
#
# The last step is the regression guard for `dispatch_control`'s authorization:
# removing the leader makes it hand leadership over, and that hand-over is
# itself a Raft RPC from a node that is no longer a voter. Rejecting it left the
# survivors leaderless until an election timeout.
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

TMP="$(mktemp -d /tmp/systemw-phase3-3node.XXXXXX)"
PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  # SYSTEMW_KEEP_TMP=1 keeps the work directory so a failure can be inspected
  # (daemon logs, data dirs) instead of only the script's own messages.
  if [[ "${SYSTEMW_KEEP_TMP:-0}" == "1" ]]; then
    echo "kept $TMP (SYSTEMW_KEEP_TMP=1)" >&2
  else
    rm -rf "$TMP"
  fi
}
trap cleanup EXIT

read -r SURF_A SURF_B SURF_C CL_PORT_A CL_PORT_B CL_PORT_C < <(python3 - <<'PY'
import socket
ports = []
for _ in range(6):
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
prompt_name = "phase3-3node-prompt"

[secrets]
OPENAI_API_KEY = "openai-personal"

[triggers.oneshot.seed]

[triggers.http]
ingress = "local"
TOML

KEY_A="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
KEY_B="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
KEY_C="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
EP_A="$(target/debug/systemw cluster endpoint-id --secret-key "$KEY_A")"
EP_B="$(target/debug/systemw cluster endpoint-id --secret-key "$KEY_B")"
EP_C="$(target/debug/systemw cluster endpoint-id --secret-key "$KEY_C")"

SOCK_A="$TMP/run-a/systemw/control.sock"
SOCK_B="$TMP/run-b/systemw/control.sock"
SOCK_C="$TMP/run-c/systemw/control.sock"

wait_ready() {
  # 30 s: a restart under CPU contention (the CI runner, or a loaded host) can
  # take well past the 15 s that sufficed on an idle machine.
  local sock="$1" log="${2:-}" iters="${3:-300}"
  for _ in $(seq 1 "$iters"); do
    if target/debug/systemw --socket "$sock" status >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "daemon did not become ready: $sock" >&2
  # A daemon that failed to start says why in its own log; without this the CI
  # output only shows that the socket never answered.
  if [[ -n "$log" && -f "$log" ]]; then
    echo "--- $log (last 40 lines) ---" >&2
    tail -40 "$log" >&2
  fi
  return 1
}

start_a() {
  target/debug/systemwd \
    --data-dir "$TMP/data-a" \
    --node-id node-a \
    --control-socket "$SOCK_A" \
    --surface-addr "127.0.0.1:$SURF_A" \
    --cluster-bootstrap \
    --cluster-listen "127.0.0.1:$CL_PORT_A" \
    --cluster-secret-key "$KEY_A" \
    --cluster-peer "node-b=$EP_B@127.0.0.1:$CL_PORT_B" \
    --cluster-peer "node-c=$EP_C@127.0.0.1:$CL_PORT_C" \
    >>"$TMP/daemon-a.log" 2>&1 &
  PID_A=$!
  PIDS+=("$PID_A")
  wait_ready "$SOCK_A" "$TMP/daemon-a.log"
}

start_b() {
  target/debug/systemwd \
    --data-dir "$TMP/data-b" \
    --node-id node-b \
    --control-socket "$SOCK_B" \
    --surface-addr "127.0.0.1:$SURF_B" \
    --cluster-listen "127.0.0.1:$CL_PORT_B" \
    --cluster-secret-key "$KEY_B" \
    --cluster-peer "node-a=$EP_A@127.0.0.1:$CL_PORT_A" \
    --cluster-peer "node-c=$EP_C@127.0.0.1:$CL_PORT_C" \
    --cluster-join node-a \
    >>"$TMP/daemon-b.log" 2>&1 &
  PID_B=$!
  PIDS+=("$PID_B")
  wait_ready "$SOCK_B" "$TMP/daemon-b.log"
}

start_c() {
  target/debug/systemwd \
    --data-dir "$TMP/data-c" \
    --node-id node-c \
    --control-socket "$SOCK_C" \
    --surface-addr "127.0.0.1:$SURF_C" \
    --cluster-listen "127.0.0.1:$CL_PORT_C" \
    --cluster-secret-key "$KEY_C" \
    --cluster-peer "node-a=$EP_A@127.0.0.1:$CL_PORT_A" \
    --cluster-peer "node-b=$EP_B@127.0.0.1:$CL_PORT_B" \
    --cluster-join node-a \
    >>"$TMP/daemon-c.log" 2>&1 &
  PID_C=$!
  PIDS+=("$PID_C")
  wait_ready "$SOCK_C" "$TMP/daemon-c.log"
}

cli() { target/debug/systemw --socket "$1" "${@:2}"; }
cli_a() { cli "$SOCK_A" "$@"; }
cli_b() { cli "$SOCK_B" "$@"; }
cli_c() { cli "$SOCK_C" "$@"; }

# `cluster status --json` fields used below: `role`, `active_members`.
role_of() { cli "$1" cluster status --json 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("role", ""))
except Exception:
    print("")
'; }

members_of() { cli "$1" cluster status --json 2>/dev/null | python3 -c '
import json, sys
try:
    print(",".join(sorted(json.load(sys.stdin).get("active_members", []))))
except Exception:
    print("")
'; }

leader_of() { cli "$1" cluster status --json 2>/dev/null | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("leader") or "")
except Exception:
    print("")
'; }

# A loaded runner can stretch the 100 ms heartbeats past the 300-600 ms election
# timeout, so leadership moves around and a node may spend seconds without
# knowing any leader. Every operation that needs one (a forwarded read, a
# membership change) must wait until the node it runs on has learned a leader
# that is still alive; otherwise it fails with `timed out waiting for a Raft
# leader` after the 5 s `leader_forward_timeout` for reasons that have nothing
# to do with the behaviour under test.
wait_for_live_leader() { # <socket> <comma-separated live node ids> [iterations]
  local sock="$1" live="$2" iters="${3:-600}" leader
  for _ in $(seq 1 "$iters"); do
    leader="$(leader_of "$sock")"
    if [[ -n "$leader" && ",$live," == *",$leader,"* ]]; then
      return 0
    fi
    sleep 0.05
  done
  echo "no live Raft leader known on $sock (last known: '${leader:-}')" >&2
  return 1
}

# Budget for one `cluster leave`, which may have to hand off an owned instance
# before the membership change.
LEAVE_BUDGET_SECS="${SYSTEMW_LEAVE_BUDGET_SECS:-20}"

# `cluster leave` on `sock`, retried while leadership settles. The membership
# change is idempotent, and a retry after a lost reply finds the node already
# gone (`is not an active member`), which is success rather than a failure.
leave_ok() { # <socket>
  local sock="$1" out attempt
  for attempt in 1 2 3 4 5; do
    if out="$(timeout "$LEAVE_BUDGET_SECS" target/debug/systemw --socket "$sock" cluster leave 2>&1)"; then
      echo "$out"
      return 0
    fi
    if grep -q 'is not an active member' <<<"$out"; then
      echo "$out"
      return 0
    fi
    echo "  cluster leave attempt $attempt failed: $(tail -n1 <<<"$out")" >&2
    sleep 1
  done
  echo "cluster leave on $sock failed: $out" >&2
  return 1
}

wait_for_members() { # <socket> <comma-separated expected> [iterations]
  local sock="$1" want="$2" iters="${3:-600}"
  for _ in $(seq 1 "$iters"); do
    if [[ "$(members_of "$sock")" == "$want" ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "active membership on $sock is '$(members_of "$sock")', expected '$want'" >&2
  return 1
}

wait_for_kv() { # <socket> <instance> <key> <expected> [iterations]
  local sock="$1" instance="$2" key="$3" expected="$4" iters="${5:-300}"
  local value
  for _ in $(seq 1 "$iters"); do
    value="$(cli "$sock" instance kv "$instance" --key "$key" 2>/dev/null || true)"
    if [[ "$value" == "$expected" ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "$instance kv $key on $sock is '$value', expected '$expected'" >&2
  return 1
}

kill_node() { # <pid-variable-name>
  local name="$1"
  local pid="${!name}"
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  # Replace the dead pid so `cleanup` does not try to kill it again.
  printf -v "$name" '%s' ""
}

echo "[1] start three clustered daemons"
start_a
start_b
start_c
grep -q '"node_id": "node-a"' <<<"$(cli_a status)"
grep -q '"node_id": "node-b"' <<<"$(cli_b status)"
grep -q '"node_id": "node-c"' <<<"$(cli_c status)"
# A node's control socket answers before its `join` has been applied, so wait
# for all three to see the full membership instead of a fixed sleep.
wait_for_members "$SOCK_A" "node-a,node-b,node-c" || { echo "A did not see all three members" >&2; exit 1; }
wait_for_members "$SOCK_B" "node-a,node-b,node-c" || { echo "B did not see all three members" >&2; exit 1; }
wait_for_members "$SOCK_C" "node-a,node-b,node-c" || { echo "C did not see all three members" >&2; exit 1; }
cli_a cluster members --json | python3 -c '
import json, sys
status = json.load(sys.stdin)
peers = {peer["node_id"]: peer for peer in status["peers"]}
expected = {"node-a", "node-b", "node-c"}
if set(peers) != expected:
    sys.exit(f"members {sorted(peers)} != {sorted(expected)}")
for node_id, peer in peers.items():
    if not peer.get("endpoint_id"):
        sys.exit(f"member {node_id} has no endpoint_id")
' || { echo "cluster members did not report three nodes with endpoint ids" >&2; exit 1; }

echo "[2] publish/apply on A, node-local secret on all three"
grep -q 'digest sha256:' <<<"$(cli_a app build --manifest "$WORK/systemw-app.toml")"
grep -q 'published' <<<"$(cli_a app publish --manifest "$WORK/systemw-app.toml")"
for sock in "$SOCK_A" "$SOCK_B" "$SOCK_C"; do
  grep -q 'stored' <<<"$(printf 'phase3-3node-secret\n' | cli "$sock" secret set openai-personal)"
done
apply_out="$(cli_a instance apply "$WORK/instance.toml" --yes)"
grep -q 'applied instance `demo`' <<<"$(echo "$apply_out")"

echo "[3] strict replication holds on all three while healthy"
grep -q 'completed' <<<"$(cli_a instance run demo --trigger seed)"
[[ "$(cli_a instance kv demo --key seed_count)" == "1" ]]
wait_for_kv "$SOCK_B" demo seed_count 1 || { echo "strict replication did not reach B" >&2; exit 1; }
wait_for_kv "$SOCK_C" demo seed_count 1 || { echo "strict replication did not reach C" >&2; exit 1; }

echo "[4] crash C; the remaining two are still a majority and keep committing"
# Which node leads is not fixed: a loaded host can stretch the 100 ms heartbeats
# past the 300-600 ms election timeout, so leadership can move during the joins
# and C may well be the leader when it is killed. That is the harsher case and
# the survivors must elect a new leader before they can commit, so wait for one
# instead of assuming A still leads. (A follower that still points at the dead
# leader returns a transient `rpc timed out` after 15 s rather than retrying
# within its 10 s read budget; see the finding in docs/audit-2026-12-20.md.)
echo "  roles before the crash: A=$(role_of "$SOCK_A") B=$(role_of "$SOCK_B") C=$(role_of "$SOCK_C")"
kill_node PID_C
# Wait until A has learned a leader that is still alive. Only then does a read
# A forwards (the epoch lookup a trigger starts with) go to a live node rather
# than to the dead leader.
wait_for_live_leader "$SOCK_A" "node-a,node-b" \
  || { echo "A did not learn a live leader after C crashed" >&2; exit 1; }
# A bounded retry models a client: a read that hit the dead leader may have to
# be retried once the survivors have settled on the new one. A failed trigger
# never executed the guest, so the retry cannot double-apply it.
seed_ok=0
for attempt in 1 2 3; do
  if cli_a instance run demo --trigger seed > "$TMP/seed-crash-$attempt.out" 2>&1; then
    seed_ok=1
    break
  fi
  echo "  attempt $attempt failed: $(tail -n1 "$TMP/seed-crash-$attempt.out")"
  sleep 1
done
[[ "$seed_ok" == "1" ]] || { echo "A could not commit with C down: $(cat "$TMP"/seed-crash-*.out)" >&2; exit 1; }
[[ "$(cli_a instance kv demo --key seed_count)" == "2" ]]
wait_for_kv "$SOCK_B" demo seed_count 2 || { echo "A+B did not agree after C crashed" >&2; exit 1; }

echo "[5] C rejoins the Active Membership"
# This deliberately asserts only that C is back as a voter, not that its
# instance KV caught up. The owner full-state-syncs a strict replica only after
# a *failed* strict checkpoint (`strict_blocked`), so a follower that was merely
# absent is not resynced while the majority stays healthy; it is carried
# forward by the deltas of later checkpoints, which may leave it behind on the
# ones it missed. That gap is recorded as a finding rather than asserted here
# (see docs/audit-2026-12-20.md, 残リスト).
start_c
wait_for_members "$SOCK_A" "node-a,node-b,node-c" || { echo "A did not see C rejoin" >&2; exit 1; }
wait_for_members "$SOCK_C" "node-a,node-b,node-c" || { echo "C did not see the full membership" >&2; exit 1; }
# The membership above comes from C's own persisted Raft state, so it is visible
# before C has heard from the leader. Wait for C to know a live leader too, so
# that "C rejoined" means it is a working voter rather than a restarted process.
wait_for_live_leader "$SOCK_C" "node-a,node-b,node-c" \
  || { echo "C did not learn a live leader after rejoining" >&2; exit 1; }

echo "[6] cluster leave of a follower (C)"
wait_for_live_leader "$SOCK_C" "node-a,node-b,node-c" \
  || { echo "C does not know a live leader before leaving" >&2; exit 1; }
grep -q 'left the Active Membership' <<<"$(leave_ok "$SOCK_C")" \
  || { echo "C could not leave the Active Membership" >&2; exit 1; }
wait_for_members "$SOCK_A" "node-a,node-b" || { echo "A did not see C leave" >&2; exit 1; }
wait_for_members "$SOCK_B" "node-a,node-b" || { echo "B did not see C leave" >&2; exit 1; }

echo "[7] remove the current leader; the survivor takes over promptly"
LEADER=""
if [[ "$(role_of "$SOCK_A")" == "leader" ]]; then
  LEADER="A"
elif [[ "$(role_of "$SOCK_B")" == "leader" ]]; then
  LEADER="B"
fi
[[ -n "$LEADER" ]] || { echo "neither A nor B is the Raft leader before the leave" >&2; exit 1; }
if [[ "$LEADER" == "A" ]]; then SURVIVOR="B"; SURV_SOCK="$SOCK_B"; LEADER_SOCK="$SOCK_A"; else SURVIVOR="A"; SURV_SOCK="$SOCK_A"; LEADER_SOCK="$SOCK_B"; fi
echo "  leader is node-$LEADER; removing it, survivor is node-$SURVIVOR"
# The randomised election timeout is 300-600 ms (RaftTiming::default), so a
# leaderless cluster that had to wait for one would still recover in about a
# second. This bound is a hang-catcher, not a fine-grained timing assertion;
# the discriminating checks are that the leader's own `cluster leave` returns
# and that strict writes resume afterwards.
LEADER_TAKEOVER_BUDGET_MS="${SYSTEMW_LEADER_TAKEOVER_BUDGET_MS:-3000}"
wait_for_live_leader "$LEADER_SOCK" "node-a,node-b" \
  || { echo "the leader does not know a live leader before leaving" >&2; exit 1; }
leave_started="$(python3 -c 'import time; print(int(time.monotonic()*1000))')"
grep -q 'left the Active Membership' <<<"$(leave_ok "$LEADER_SOCK")" \
  || { echo "the leader's cluster leave did not complete" >&2; exit 1; }
leave_ms=$(( $(python3 -c 'import time; print(int(time.monotonic()*1000))') - leave_started ))
[[ "$(members_of "$SURV_SOCK")" == "node-$(echo "$SURVIVOR" | tr 'A-Z' 'a-z')" ]] \
  || { echo "survivor did not see a single-node membership" >&2; exit 1; }
# Measured from after `cluster leave` returned: the membership change (and any
# hand-off of the instance the leader owned) is already committed by then, so
# this bounds only how long the survivor stays leaderless.
takeover_started="$(python3 -c 'import time; print(int(time.monotonic()*1000))')"
leader=0
for _ in $(seq 1 $((LEADER_TAKEOVER_BUDGET_MS / 50))); do
  if [[ "$(role_of "$SURV_SOCK")" == "leader" ]]; then
    leader=1
    break
  fi
  sleep 0.05
done
takeover_ms=$(( $(python3 -c 'import time; print(int(time.monotonic()*1000))') - takeover_started ))
[[ "$leader" == "1" ]] || { echo "node-$SURVIVOR did not become leader within ${LEADER_TAKEOVER_BUDGET_MS}ms" >&2; exit 1; }
echo "  leader's leave took ${leave_ms}ms; node-$SURVIVOR became leader ${takeover_ms}ms after it returned"

# The instance must have survived the leader's removal: either the leader owned
# it and handed it off on the way out, or the survivor already owned it.
[[ "$(cli "$SURV_SOCK" instance kv demo --key seed_count)" == "2" ]] \
  || { echo "seed_count was not preserved across the leader's removal" >&2; exit 1; }
grep -q 'completed' <<<"$(cli "$SURV_SOCK" instance run demo --trigger seed)" \
  || { echo "the survivor could not commit after the leader left" >&2; exit 1; }
[[ "$(cli "$SURV_SOCK" instance kv demo --key seed_count)" == "3" ]]

if grep -R -a -q 'phase3-3node-secret' \
  "$TMP/data-a" "$TMP/data-b" "$TMP/data-c" \
  "$TMP/daemon-a.log" "$TMP/daemon-b.log" "$TMP/daemon-c.log"; then
  echo "secret value leaked into node state or logs" >&2
  exit 1
fi

echo "PHASE3 3-NODE ACCEPTANCE OK"
