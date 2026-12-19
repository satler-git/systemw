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
