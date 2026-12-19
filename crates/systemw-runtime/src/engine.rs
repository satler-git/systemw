//! Wasmtime 51 engine boundary (systemw.md §2.1, §9).
//!
//! Wasmtime types are confined to this crate: no `wasmtime` type appears in
//! any public signature. Errors are mapped to owned strings, and compiled
//! components are returned as an opaque [`CompiledComponent`] handle. The
//! runtime's host-binding modules (Step 2) consume the inner engine/component
//! privately.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use thiserror::Error;

/// Runtime-level limits and timeouts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Maximum time allowed for draining a resident (`simple`) handler before
    /// epoch interruption forces a stop (default 30 s, systemw.md §4.6).
    pub drain_timeout: Duration,
    /// Maximum wall-clock time for one non-resident trigger invocation before
    /// epoch interruption aborts it (default 30 s).
    pub invocation_timeout: Duration,
    /// Memory cap per instance/store applied via StoreLimits (default 128 MiB).
    pub max_memory_bytes: Option<usize>,
    /// Optional fuel budget per trigger invocation.
    pub fuel_per_call: Option<u64>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            drain_timeout: Duration::from_secs(30),
            invocation_timeout: Duration::from_secs(30),
            max_memory_bytes: Some(128 * 1024 * 1024),
            fuel_per_call: None,
        }
    }
}

/// Error from runtime setup or component compilation, without exposing
/// Wasmtime's error types.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RuntimeError {
    /// The Wasmtime engine could not be constructed.
    #[error("failed to initialize Wasmtime engine: {0}")]
    EngineInit(String),
    /// Component compilation failed (invalid bytes or unsupported feature).
    #[error("failed to compile component: {0}")]
    Compile(String),
    /// Component execution setup or invocation failed outside the guest.
    #[error("runtime run error: {0}")]
    Run(String),
}

/// Interface names imported and exported by a compiled component, as derived
/// from its Component Model type section.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct ComponentInterfaces {
    /// Imported interface names (e.g. `wasi:keyvalue/store@0.2.0-draft`).
    pub imports: Vec<String>,
    /// Exported interface names (e.g. `systemw:trigger/scheduled@0.1.0`).
    pub exports: Vec<String>,
}

/// Opaque compiled component handle. The inner Wasmtime component is private
/// and only consumed by host-binding modules inside this crate.
pub struct CompiledComponent {
    #[allow(dead_code)] // consumed by host bindings added in Step 2
    pub(crate) inner: wasmtime::component::Component,
}

/// Shared Wasmtime engine plus `systemw` runtime policy.
pub struct Runtime {
    engine: wasmtime::Engine,
    config: RuntimeConfig,
    ticker_stop: Arc<AtomicBool>,
    ticker: Option<JoinHandle<()>>,
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.ticker_stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.ticker.take() {
            let _ = handle.join();
        }
    }
}

impl Runtime {
    /// Creates the engine with component-model async and epoch interruption
    /// enabled (required for WASI 0.3 p3 guests and drain deadlines).
    pub fn new(config: RuntimeConfig) -> Result<Self, RuntimeError> {
        let mut engine_config = wasmtime::Config::new();
        engine_config.wasm_component_model_async(true);
        engine_config.epoch_interruption(true);
        if config.fuel_per_call.is_some() {
            engine_config.consume_fuel(true);
        }
        let engine = wasmtime::Engine::new(&engine_config)
            .map_err(|err| RuntimeError::EngineInit(err.to_string()))?;
        // Dedicated ticker thread: advances the Wasmtime epoch independently of
        // the Tokio worker pool, so a CPU-bound guest cannot starve timeout
        // enforcement. Per-store callbacks decide whether their own deadline
        // or drain deadline expired.
        let ticker_stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&ticker_stop);
        let ticker_engine = engine.clone();
        let ticker = std::thread::Builder::new()
            .name("systemw-epoch".to_owned())
            .spawn(move || {
                while !stop_flag.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                    ticker_engine.increment_epoch();
                }
            })
            .map_err(|err| {
                RuntimeError::EngineInit(format!("failed to start epoch ticker: {err}"))
            })?;
        Ok(Self {
            engine,
            config,
            ticker_stop,
            ticker: Some(ticker),
        })
    }

    /// Configured runtime policy.
    pub fn config(&self) -> &RuntimeConfig {
        &self.config
    }

    /// Compiles a component binary into an opaque handle.
    pub fn compile_component(&self, wasm: &[u8]) -> Result<CompiledComponent, RuntimeError> {
        let inner = wasmtime::component::Component::from_binary(&self.engine, wasm)
            .map_err(|err| RuntimeError::Compile(err.to_string()))?;
        Ok(CompiledComponent { inner })
    }

    /// Extracts the component's WIT interface imports/exports without
    /// exposing Wasmtime types.
    pub fn inspect_component(&self, wasm: &[u8]) -> Result<ComponentInterfaces, RuntimeError> {
        let component = self.compile_component(wasm)?;
        Ok(self.inspect_compiled(&component))
    }

    /// Extracts interface names from an already-compiled component.
    pub fn inspect_compiled(&self, component: &CompiledComponent) -> ComponentInterfaces {
        let ty = component.inner.component_type();
        let imports = ty
            .imports(&self.engine)
            .map(|(name, _)| name.to_owned())
            .collect();
        let exports = ty
            .exports(&self.engine)
            .map(|(name, _)| name.to_owned())
            .collect();
        ComponentInterfaces { imports, exports }
    }

    /// Internal engine access for host-binding modules in this crate only.
    pub(crate) fn engine(&self) -> &wasmtime::Engine {
        &self.engine
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engine_builds_with_default_config() {
        let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
        assert_eq!(runtime.config().drain_timeout, Duration::from_secs(30));
        assert_eq!(runtime.config().invocation_timeout, Duration::from_secs(30));
        assert_eq!(runtime.config().max_memory_bytes, Some(128 * 1024 * 1024));
    }

    #[test]
    fn engine_builds_with_fuel_enabled() {
        let runtime = Runtime::new(RuntimeConfig {
            fuel_per_call: Some(1_000_000),
            ..RuntimeConfig::default()
        })
        .unwrap();
        assert_eq!(runtime.config().fuel_per_call, Some(1_000_000));
    }

    #[test]
    fn invalid_component_bytes_fail_compilation_without_leaking_types() {
        let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
        assert!(matches!(
            runtime.compile_component(b"not a wasm component"),
            Err(RuntimeError::Compile(_))
        ));
    }
}
