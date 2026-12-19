//! Idempotent handling of snapshot/changes views using a version ID stored
//! in guest KV.

use std::collections::BTreeMap;

use crate::SdkError;

const MAX_KEY_BYTES: usize = 512;

/// Minimal KV persistence boundary for version IDs.
pub trait VersionStore {
    /// Reads the stored version bytes for `key`.
    fn get_version(&self, key: &str) -> Result<Option<Vec<u8>>, SdkError>;
    /// Stores version bytes for `key`.
    fn put_version(&mut self, key: &str, value: &[u8]) -> Result<(), SdkError>;
    /// Removes the stored version for `key` (used when Content is removed).
    fn remove_version(&mut self, key: &str) -> Result<(), SdkError>;
}

/// In-memory store for native tests and development.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MemoryVersionStore {
    entries: BTreeMap<String, Vec<u8>>,
}

impl MemoryVersionStore {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Borrows stored entries.
    pub fn entries(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.entries
    }
}

impl VersionStore for MemoryVersionStore {
    fn get_version(&self, key: &str) -> Result<Option<Vec<u8>>, SdkError> {
        Ok(self.entries.get(key).cloned())
    }

    fn put_version(&mut self, key: &str, value: &[u8]) -> Result<(), SdkError> {
        self.entries.insert(key.to_owned(), value.to_vec());
        Ok(())
    }

    fn remove_version(&mut self, key: &str) -> Result<(), SdkError> {
        self.entries.remove(key);
        Ok(())
    }
}

/// Result of checking a view version against the stored one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dedupe {
    /// Version has not been processed (or differs from the last version).
    New,
    /// Version equals the stored version.
    Duplicate,
}

/// Per-instance version ledger backed by guest KV (or any [`VersionStore`]).
///
/// Keys are `"{prefix}:{content_id_hex}"`; values are the raw version bytes.
/// The default `body_update_id` helper treats the view's 32-byte
/// `body_update_id` as the version; callers that also react to attribute-only
/// updates can pass any other version bytes to [`Self::check`]/[`Self::mark`].
pub struct VersionLedger<'a, S> {
    store: &'a mut S,
    prefix: String,
}

impl<'a, S: VersionStore> VersionLedger<'a, S> {
    /// Binds a ledger to a store and key prefix (for example
    /// `"harmion:seen:wiki"`).
    pub fn new(store: &'a mut S, prefix: impl Into<String>) -> Result<Self, SdkError> {
        let prefix = prefix.into();
        if prefix.is_empty() || prefix.len() > 128 {
            return Err(SdkError::InvalidId(
                "version ledger prefix must be 1..=128 bytes".to_owned(),
            ));
        }
        Ok(Self { store, prefix })
    }

    /// Computes the storage key for one Content.
    pub fn key_for(&self, content_id: &[u8]) -> Result<String, SdkError> {
        let content_id = id32(content_id, "content id")?;
        let key = format!("{}:{}", self.prefix, hex(&content_id));
        if key.len() > MAX_KEY_BYTES {
            return Err(SdkError::InvalidId(
                "version ledger key exceeds 512 bytes".to_owned(),
            ));
        }
        Ok(key)
    }

    /// Checks arbitrary version bytes for one Content.
    pub fn check(&self, content_id: &[u8], version: &[u8]) -> Result<Dedupe, SdkError> {
        let version = version_bytes(version)?;
        let key = self.key_for(content_id)?;
        Ok(match self.store.get_version(&key)? {
            Some(stored) if stored.as_slice() == version => Dedupe::Duplicate,
            _ => Dedupe::New,
        })
    }

    /// Checks the view's `body_update_id`. A missing ID is an error rather
    /// than silently processing duplicates.
    pub fn check_body_update_id(
        &self,
        content_id: &[u8],
        body_update_id: Option<&[u8]>,
    ) -> Result<Dedupe, SdkError> {
        let version = body_update_id.ok_or(SdkError::MissingVersionId)?;
        self.check(content_id, version)
    }

    /// Marks arbitrary version bytes as processed.
    pub fn mark(&mut self, content_id: &[u8], version: &[u8]) -> Result<(), SdkError> {
        let version = version_bytes(version)?;
        let key = self.key_for(content_id)?;
        self.store.put_version(&key, version)
    }

    /// Forgets the stored version for a removed Content so a later restore
    /// with the same version is processed again.
    pub fn forget(&mut self, content_id: &[u8]) -> Result<(), SdkError> {
        let key = self.key_for(content_id)?;
        self.store.remove_version(&key)
    }

    /// Marks the view's `body_update_id` as processed.
    pub fn mark_body_update_id(
        &mut self,
        content_id: &[u8],
        body_update_id: Option<&[u8]>,
    ) -> Result<(), SdkError> {
        let version = body_update_id.ok_or(SdkError::MissingVersionId)?;
        self.mark(content_id, version)
    }

    /// Runs a synchronous handler at most once per `(content_id, version)`.
    /// The version is recorded only after the handler returns `Ok`, so a
    /// crash after side effects but before marking re-runs the handler
    /// (at-least-once, not exactly-once across crashes).
    pub fn apply_once<F>(
        &mut self,
        content_id: &[u8],
        version: &[u8],
        process: F,
    ) -> Result<Dedupe, SdkError>
    where
        F: FnOnce() -> Result<(), SdkError>,
    {
        if self.check(content_id, version)? == Dedupe::Duplicate {
            return Ok(Dedupe::Duplicate);
        }
        process()?;
        self.mark(content_id, version)?;
        Ok(Dedupe::New)
    }
}

fn id32(value: &[u8], what: &str) -> Result<[u8; 32], SdkError> {
    value
        .try_into()
        .map_err(|_| SdkError::InvalidId(format!("{what} must be 32 bytes")))
}

fn version_bytes(version: &[u8]) -> Result<&[u8], SdkError> {
    if version.is_empty() || version.len() > 64 {
        return Err(SdkError::MissingVersionId);
    }
    Ok(version)
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_once_skips_duplicate_snapshot_or_change_views() {
        let mut store = MemoryVersionStore::new();
        let id = [7u8; 32];
        let version = [9u8; 32];
        let mut calls = 0;
        {
            let mut ledger = VersionLedger::new(&mut store, "harmion:seen:mote").unwrap();
            assert_eq!(
                ledger
                    .apply_once(&id, &version, || {
                        calls += 1;
                        Ok(())
                    })
                    .unwrap(),
                Dedupe::New
            );
            assert_eq!(
                ledger
                    .apply_once(&id, &version, || {
                        calls += 1;
                        Ok(())
                    })
                    .unwrap(),
                Dedupe::Duplicate
            );
            // A newer version runs again.
            let newer = [10u8; 32];
            assert_eq!(
                ledger
                    .apply_once(&id, &newer, || {
                        calls += 1;
                        Ok(())
                    })
                    .unwrap(),
                Dedupe::New
            );
            // A failed handler does not mark the version.
            let failed = [11u8; 32];
            assert!(
                ledger
                    .apply_once(&id, &failed, || Err(SdkError::Store("boom".into())))
                    .is_err()
            );
            assert_eq!(ledger.check(&id, &failed).unwrap(), Dedupe::New);
        }
        assert_eq!(calls, 2);
        assert_eq!(store.entries().len(), 1);
    }

    #[test]
    fn missing_or_malformed_versions_are_reported() {
        let mut store = MemoryVersionStore::new();
        let ledger = VersionLedger::new(&mut store, "harmion:seen").unwrap();
        assert_eq!(
            ledger
                .check_body_update_id(&[1; 32], Some(&[2; 32]))
                .unwrap(),
            Dedupe::New
        );
        assert!(matches!(
            ledger.check_body_update_id(&[1; 32], None),
            Err(SdkError::MissingVersionId)
        ));
        assert!(ledger.check(&[1; 31], &[2; 32]).is_err());
        assert!(VersionLedger::new(&mut store, "").is_err());
    }

    #[test]
    fn forgetting_a_removed_content_allows_reprocessing() {
        let mut store = MemoryVersionStore::new();
        let mut ledger = VersionLedger::new(&mut store, "harmion:seen").unwrap();
        ledger.mark(&[1; 32], &[2; 32]).unwrap();
        assert_eq!(ledger.check(&[1; 32], &[2; 32]).unwrap(), Dedupe::Duplicate);
        ledger.forget(&[1; 32]).unwrap();
        assert_eq!(ledger.check(&[1; 32], &[2; 32]).unwrap(), Dedupe::New);
    }
}
