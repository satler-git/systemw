//! Guest core SDK for `systemw` (systemw.md §6.2).
//!
//! This crate is intentionally host-independent and compiles for both native
//! targets (unit tests) and guest targets. It provides typed JSON helpers over
//! a minimal KV abstraction plus an in-memory mock for `cargo test`.
//!
//! The scaffold contains no WIT bindings yet. Step 2/3 will add, behind a
//! wasm32 guest target gate (target-specific Cargo dependencies; build guests
//! with `cargo build -p systemw-sdk --target wasm32-wasip3`, never with
//! `--workspace --target wasm32-*`):
//! - bindings generated from `wit/` (`systemw:state`, `systemw:alarm`,
//!   `wasi:keyvalue`, `wasi:config`, `wasi:http`) using `wit-bindgen` 0.64.1
//! - trigger registration attribute macros (`#[systemw::http]`, etc.)
//! - a `wasi:keyvalue`-backed `KvStore` implementation and checkpoint helpers.
//!
//! The SDK never handles authentication, Secret retrieval, host-level retries,
//! or encryption: those are host responsibilities.

use std::collections::BTreeMap;

use serde::Serialize;
use serde::de::DeserializeOwned;
use thiserror::Error;

/// SDK error.
#[derive(Debug, Error)]
pub enum SdkError {
    /// Underlying KV backend failure.
    #[error("KV backend error: {0}")]
    Backend(String),
    /// Failed to serialize a value before storing it.
    #[error("failed to serialize value for key `{key}`: {source}")]
    Serialize {
        /// Key being written.
        key: String,
        /// JSON error.
        #[source]
        source: serde_json::Error,
    },
    /// Failed to deserialize a stored value.
    #[error("failed to deserialize value for key `{key}`: {source}")]
    Deserialize {
        /// Key being read.
        key: String,
        /// JSON error.
        #[source]
        source: serde_json::Error,
    },
}

impl SdkError {
    /// Creates a backend error with a message.
    pub fn backend(message: impl Into<String>) -> Self {
        Self::Backend(message.into())
    }
}

/// Minimal byte-oriented KV abstraction matching the guest KV operations.
pub trait KvStore {
    /// Returns the raw value for `key`, or `None` if absent.
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, SdkError>;
    /// Sets a raw value.
    fn set(&mut self, key: &str, value: &[u8]) -> Result<(), SdkError>;
    /// Deletes a key (missing keys are ignored).
    fn delete(&mut self, key: &str) -> Result<(), SdkError>;
    /// Lists keys visible to the caller. The default implementation returns an
    /// empty list for minimal test doubles that do not need enumeration.
    fn list_keys(&self) -> Result<Vec<String>, SdkError> {
        Ok(Vec::new())
    }
}

/// Reads and JSON-decodes a value. Returns `None` when the key is absent.
pub fn get_json<T: DeserializeOwned>(kv: &dyn KvStore, key: &str) -> Result<Option<T>, SdkError> {
    let Some(bytes) = kv.get(key)? else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|source| SdkError::Deserialize {
            key: key.to_owned(),
            source,
        })
}

/// JSON-encodes and writes a value.
pub fn set_json<T: Serialize + ?Sized>(
    kv: &mut dyn KvStore,
    key: &str,
    value: &T,
) -> Result<(), SdkError> {
    let bytes = serde_json::to_vec(value).map_err(|source| SdkError::Serialize {
        key: key.to_owned(),
        source,
    })?;
    kv.set(key, &bytes)
}

/// In-memory KV mock for unit tests and `systemw dev`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MemoryKv {
    entries: BTreeMap<String, Vec<u8>>,
}

impl MemoryKv {
    /// Creates an empty in-memory KV store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Borrows all stored entries (for assertions).
    pub fn entries(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.entries
    }
}

impl KvStore for MemoryKv {
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, SdkError> {
        Ok(self.entries.get(key).cloned())
    }

    fn set(&mut self, key: &str, value: &[u8]) -> Result<(), SdkError> {
        self.entries.insert(key.to_owned(), value.to_vec());
        Ok(())
    }

    fn delete(&mut self, key: &str) -> Result<(), SdkError> {
        self.entries.remove(key);
        Ok(())
    }

    fn list_keys(&self) -> Result<Vec<String>, SdkError> {
        Ok(self.entries.keys().cloned().collect())
    }
}

pub use systemw_sdk_macros::{alarm, http, oneshot, scheduled, simple};

/// Minimal configuration backend for typed config helpers and host tests.
pub trait ConfigProvider {
    /// Returns the raw configuration value for `key`.
    fn get_config(&self, key: &str) -> Option<String>;
}

/// In-memory config mock for unit tests.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MemoryConfig {
    values: BTreeMap<String, String>,
}

impl MemoryConfig {
    /// Creates an empty config map.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts a config value.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.values.insert(key.into(), value.into());
    }
}

impl ConfigProvider for MemoryConfig {
    fn get_config(&self, key: &str) -> Option<String> {
        self.values.get(key).cloned()
    }
}

/// Reads and JSON-decodes a typed config value. Missing or invalid values are
/// reported as `SdkError`; use [`ConfigProvider::get_config`] directly when
/// optional semantics are wanted.
pub fn get_config_json<T: DeserializeOwned>(
    config: &dyn ConfigProvider,
    key: &str,
) -> Result<T, SdkError> {
    let Some(raw) = config.get_config(key) else {
        return Err(SdkError::Backend(format!(
            "missing configuration key `{key}`"
        )));
    };
    serde_json::from_str(&raw).map_err(|source| SdkError::Deserialize {
        key: key.to_owned(),
        source,
    })
}

/// Lists visible KV keys in deterministic order.
pub fn get_all_keys(kv: &dyn KvStore) -> Result<Vec<String>, SdkError> {
    let mut keys = kv.list_keys()?;
    keys.sort();
    Ok(keys)
}

/// Guest-side bindings and thin helpers for `wasm32-wasip3` components.
#[cfg(target_arch = "wasm32")]
pub mod wasm {
    use super::{KvStore, SdkError};

    mod bindings {
        wit_bindgen::generate!({
            path: "../../wit",
            inline: r#"
                package systemw:sdk-guest@0.1.0;

                world sdk-core {
                    import systemw:state/state@0.1.0;
                    import systemw:alarm/alarm@0.1.0;
                    import wasi:keyvalue/store@0.2.0-draft;
                    import wasi:config/store@0.2.0-rc.1;
                    import wasi:logging/logging;
                }
            "#,
            world: "sdk-core",
            with: {
                "systemw:state/state@0.1.0": generate,
                "systemw:alarm/alarm@0.1.0": generate,
                "wasi:keyvalue/store@0.2.0-draft": generate,
                "wasi:config/store@0.2.0-rc.1": generate,
                "wasi:logging/logging": generate,
            },
        });
    }

    pub use bindings::systemw::alarm::alarm;
    pub use bindings::systemw::state::state;
    pub use bindings::wasi::config::store as config;
    pub use bindings::wasi::keyvalue::store as keyvalue;
    pub use bindings::wasi::logging::logging;

    /// Awaits a guest `systemw:state.checkpoint()` call.
    pub async fn checkpoint() -> Result<(), String> {
        state::checkpoint().await.map_err(|e| format!("{e:?}"))
    }

    /// Calls `systemw:state.rollback()`.
    pub fn rollback() -> Result<(), String> {
        state::rollback().map_err(|e| format!("{e:?}"))
    }

    /// True when the host requested drain of a resident `simple` handler.
    pub fn drain_requested() -> bool {
        state::drain_requested()
    }

    /// Sets the instance's dynamic alarm (Unix microseconds).
    pub fn set_alarm(at_micros: u64) -> Result<(), String> {
        alarm::set_alarm(at_micros).map_err(|e| format!("{e:?}"))
    }

    /// Clears the dynamic alarm.
    pub fn clear_alarm() -> Result<(), String> {
        alarm::clear_alarm().map_err(|e| format!("{e:?}"))
    }

    /// Returns the visible dynamic alarm reservation.
    pub fn get_alarm() -> Option<u64> {
        alarm::get_alarm()
    }

    /// Reads a config value (`wasi:config/store`).
    pub fn config_get(key: &str) -> Option<String> {
        config::get(key).ok().flatten()
    }

    /// Emits a log line through `wasi:logging/logging`.
    pub fn log(level: logging::Level, context: &str, message: &str) {
        logging::log(level, context, message);
    }

    /// `wasi:keyvalue` bucket adapter implementing the SDK [`KvStore`] trait.
    pub struct WasmKv {
        bucket: keyvalue::Bucket,
    }

    impl WasmKv {
        /// Opens the per-instance `default` bucket.
        pub fn open_default() -> Result<Self, SdkError> {
            let bucket = keyvalue::open("default")
                .map_err(|e| SdkError::Backend(format!("open default bucket: {e:?}")))?;
            Ok(Self { bucket })
        }
    }

    impl KvStore for WasmKv {
        fn get(&self, key: &str) -> Result<Option<Vec<u8>>, SdkError> {
            self.bucket
                .get(key)
                .map_err(|e| SdkError::Backend(format!("kv get: {e:?}")))
        }

        fn set(&mut self, key: &str, value: &[u8]) -> Result<(), SdkError> {
            self.bucket
                .set(key, value)
                .map_err(|e| SdkError::Backend(format!("kv set: {e:?}")))
        }

        fn delete(&mut self, key: &str) -> Result<(), SdkError> {
            self.bucket
                .delete(key)
                .map_err(|e| SdkError::Backend(format!("kv delete: {e:?}")))
        }

        fn list_keys(&self) -> Result<Vec<String>, SdkError> {
            let mut keys = Vec::new();
            let mut cursor = None;
            loop {
                let page = self
                    .bucket
                    .list_keys(cursor)
                    .map_err(|e| SdkError::Backend(format!("kv list-keys: {e:?}")))?;
                keys.extend(page.keys);
                match page.cursor {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            Ok(keys)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Note {
        title: String,
        count: u32,
    }

    #[test]
    fn typed_json_roundtrip_through_memory_kv() {
        let mut kv = MemoryKv::new();
        assert_eq!(get_json::<Note>(&kv, "note").unwrap(), None);

        let note = Note {
            title: "hello".to_owned(),
            count: 3,
        };
        set_json(&mut kv, "note", &note).unwrap();
        assert_eq!(get_json::<Note>(&kv, "note").unwrap(), Some(note));
        assert!(kv.entries().contains_key("note"));
    }

    #[test]
    fn config_and_mocks_roundtrip_serialized_values() {
        let mut config = MemoryConfig::new();
        assert!(config.get_config("missing").is_none());
        config.insert("settings", r#"{"title":"hello","count":3}"#);
        let note: Note = get_config_json(&config, "settings").unwrap();
        assert_eq!(note.title, "hello");
        assert_eq!(note.count, 3);
        assert!(get_config_json::<Note>(&config, "missing").is_err());
    }

    #[test]
    fn invalid_json_is_reported_with_key_context() {
        let mut kv = MemoryKv::new();
        kv.set("broken", b"not-json").unwrap();
        let err = get_json::<Note>(&kv, "broken").unwrap_err();
        match err {
            SdkError::Deserialize { key, .. } => assert_eq!(key, "broken"),
            other => panic!("unexpected error: {other:?}"),
        }
    }
}
