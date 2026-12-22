# AGENTS.md

## Test runner

- Use the globally installed `cargo-nextest` (`cargo nextest run ...`) for Rust tests.
  Do not use `cargo test` for normal test runs.
- The workspace has resource-contending Iroh/WASM integration tests, so run serially:
  `cargo nextest run --workspace --no-fail-fast --test-threads=1`
- Run the full workspace test suite only once after a batch of changes. Avoid
  repeatedly running the full suite during development; prefer a small targeted
  filter while iterating, then one final batched run.
- Known load-related flakes are documented in `docs/architecture.md` and
  `scripts/ci/run-workspace-tests.sh`. Do not treat them as permission to retry
  unrelated failures.
- `cargo test`-style feature unification notes still apply: `systemw-node` tests
  needing `ext-harmion` require `--features ext-harmion`, and the workspace run
  unifies features via `systemwd`.

## Other verification

- Keep `cargo fmt --all -- --check` clean.
- Keep `cargo check --workspace --all-targets` warning-free.
- Add a regression test before fixing a bug, and make sure the test would fail
  on the old behavior.
