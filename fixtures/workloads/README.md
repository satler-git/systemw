# Phase 2 reference workloads

Two executable examples built on `systemw-harmion-sdk`, `ext-harmion`, and the
single-node internal HTTP mesh. Both are exercised against a real local
`harmiond` by the acceptance scripts.

| Workload | Policy | Sources |
| --- | --- | --- |
| Billing Collector | `strict` | `billing_collector/` (collector), `billing_worker_mock/` (acceptance Worker stand-in) |
| Mote -> LLM routing | `bounded-lease` | `mote_router/` (subscribe + routing), `llm_gateway/` (internal HTTP handler) |
| shared guest helpers | - | `common/` (`reference_http_client!`, `reference_http_server!`, URL/hex helpers) |

Build each guest (standalone crate, not a workspace member):

```sh
for d in fixtures/guests/harmion_fixture fixtures/workloads/{billing_collector,billing_worker_mock,mote_router,llm_gateway}; do
  (cd "$d" && nix develop ../../.. --command cargo build --locked --release --target wasm32-wasip3)
done
```

Run acceptance locally (requires a Harmion checkout built at `../harmion/target/debug`
or `target/harmion-e2e/debug`; see `scripts/acceptance-phase2.sh`):

```sh
SKIP_BUILD=1 bash scripts/acceptance-phase2-workloads.sh
```

## Billing Collector (`strict`)

`billing_collector` polls the Worker over HTTP (`wasi:http/client`):

1. `GET <billing_worker_url>/emails?after=<cursor>` returns a batch of emails
   with `email_id`, `message_id`, body, and a `payment` object.
2. Each email is stored 1:1 as a `billing-email` Content with a deterministic
   Content ID and request ID derived from `email_id`.
3. Emails sharing a `payment_id` are folded many-to-1 into one
   `billing-payment` Content. New emails update the existing payment through
   an `EditSession` (edit-token V2); the body tracks sorted `email_ids` and the
   summed `total_cents`.
4. After all Harmion saves succeed, the collector writes local KV progress and
   calls `checkpoint()`. Only then does it `POST <billing_worker_url>/ack?...`.
5. If the Worker re-delivers a batch after a crash or reset, existing emails
   are skipped via `get` and already-folded payment email IDs are ignored, so
   no duplicate Content or inflated total is produced.

`billing_worker_mock` implements the same HTTP contract in-guest for local
acceptance. A production app manifest adds the real Worker HTTPS allowlist and
a Secret header rule (`systemw-app.toml` below) so the Worker token is injected
by the host and never exposed to the guest.

`billing_collector/systemw-app.toml` and `billing_collector/instance.toml` are
production-shaped examples. Register the node-local Secret with
`systemw secret set billing-worker-token` (or via the management API) before
`instance apply`. The Cloudflare Worker itself is external; local acceptance
uses the mock Worker at the same path/protocol.

## Mote -> LLM routing (`bounded-lease`)

`mote_router` subscribes with `[ext.harmion.subscribe]` for kind `mote`:

- The subscription trigger processes both snapshot and change upserts, using
  `VersionLedger` backed by guest KV to deduplicate a composite version
  (body, kinds, attributes and `body_update_id`) across reconnects and
  restarts, so attribute-only and kind-only edits are processed. Removal
  events clear the ledger entry, and stale `sequence` events are skipped.
- If an attribute `mote.image_id` contains a JSON string with the 64-hex ID of
  an original attachment, the router fetches the immutable image with
  `original_open`. The image bytes are hex-encoded into the gateway payload.
- The capture is sent to the internal `llm-gateway` instance at
  `http://llm-gateway.systemw.internal/v1/interpret` (no external network or
  API key capability on the router; the allowlist contains only that internal
  host).
- The gateway's JSON reply (`summary`, `labels`, `model`) is written back as a
  `mote-summary` Content, with deterministic ID and separate Create/Edit
  request IDs per source version, via create or `EditSession` update.
  Re-processing an already-current summary is a no-op, and an edit without an
  image explicitly clears the old `image_bytes` attribute. Per-capture
  failures are logged and the event is not acknowledged so the host retries
  it; successful captures are skipped by the version ledger.
- `mote_router` instance config in acceptance narrows
  `read_kinds = ["mote", "mote-summary", "attachment", "wiki"]`,
  `write_kinds = ["mote-summary"]`.

The reference gateway uses deterministic keyword classification plus a
`visual` label for images, so acceptance needs no external LLM credentials.
`llm_gateway/` documents the instance split: a production gateway can add
external HTTPS and Secret headers without giving the router network access.
Internal HTTP routing is implemented in-process on the single Phase 2 node
(`http://<instance>.systemw.internal/...`, hop/cycle limit). Phase 3 extends
the same destination policy over authenticated Iroh transport.

The screenshot/original flow uses the existing `original_commit` / `original_open`
WIT functions; `mote_router` only treats `mote.image_id` as an original ID when
present, and otherwise routes text-only captures.
