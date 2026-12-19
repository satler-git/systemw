// Guest built against the `wasip3` crate's WASI preview 3 0.3.2 bindings.
// The host runs Wasmtime 51's built-in p3 implementation (WIT 0.3.0), checking
// semver-compatible (0.3.x) component linkage across the 0.3.2 -> 0.3.0 gap.
struct Component;

impl wasip3::exports::cli::run::Guest for Component {
    async fn run() -> Result<(), ()> {
        Ok(())
    }
}

wasip3::cli::command::export!(Component);
