//! Per-instance KV buffer with Read-Your-Writes and checkpoint semantics
//! (systemw.md §4.4, §4.5, §4.6, §9).
//!
//! The buffer holds the committed cut loaded from the store plus pending
//! mutations produced by guest calls. Reads observe pending writes. A
//! checkpoint is a guarded two-phase operation:
//!
//! 1. [`KvBuffer::snapshot_checkpoint`] returns an opaque [`KvCheckpoint`]
//!    token containing the dirty-key delta.
//! 2. The host persists that delta locally (outside any long-held DB lock)
//!    and, for `strict`, replicates it.
//! 3. [`KvBuffer::commit_checkpoint`] accepts the token only if the buffer's
//!    generation has not changed since the snapshot (no guest write, no other
//!    checkpoint, no rollback). It folds exactly that token's delta into the
//!    committed map. A stale token is rejected without mutating anything.
//!
//! `rollback()` discards pending mutations and invalidates outstanding tokens.
//! Key/value/instance limits are enforced for reads, writes, deletes, and
//! snapshots loaded from the store.

use std::collections::{BTreeMap, BTreeSet};

use systemw_domain::{KvDelta, KvMutation};
use thiserror::Error;

/// Size limits enforced by the host (§4.4). A violation fails the operation
/// without mutating the buffer, and therefore makes the enclosing
/// `checkpoint()` fail without a partial commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvLimits {
    /// Maximum key length in UTF-8 bytes (default 1 KiB).
    pub max_key_bytes: usize,
    /// Maximum value length in bytes (default 1 MiB).
    pub max_value_bytes: usize,
    /// Maximum total bytes of all live key/value pairs in one instance
    /// (default 64 MiB; key and value bytes both count).
    pub max_instance_bytes: usize,
}

impl Default for KvLimits {
    fn default() -> Self {
        Self {
            max_key_bytes: 1024,
            max_value_bytes: 1024 * 1024,
            max_instance_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Error produced by a KV operation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum KvError {
    /// Key exceeds `KvLimits::max_key_bytes`.
    #[error("key exceeds limit: {size} bytes > {limit} bytes")]
    KeyTooLarge {
        /// Requested key size.
        size: usize,
        /// Configured limit.
        limit: usize,
    },
    /// Value exceeds `KvLimits::max_value_bytes`.
    #[error("value exceeds limit: {size} bytes > {limit} bytes")]
    ValueTooLarge {
        /// Requested value size.
        size: usize,
        /// Configured limit.
        limit: usize,
    },
    /// The instance's total KV footprint would exceed its limit.
    #[error("instance KV size would exceed limit: {projected} bytes > {limit} bytes")]
    InstanceTooLarge {
        /// Projected live footprint after the operation.
        projected: usize,
        /// Configured limit.
        limit: usize,
    },
    /// A checkpoint token was superseded by a mutation, another checkpoint,
    /// or a rollback. Nothing was committed; re-snapshot and retry.
    #[error("checkpoint token is stale; re-snapshot before committing")]
    StaleCheckpoint,
}

/// Page returned by `list_keys`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyPage {
    /// Keys in deterministic (byte-lexicographic) order.
    pub keys: Vec<String>,
    /// Opaque continuation cursor; `None` means there are no more keys.
    pub cursor: Option<u64>,
}

/// Opaque checkpoint token: the pending delta bound to the buffer generation
/// at snapshot time. `delta` is the exact mutation set the caller must
/// persist before committing this token.
///
/// This token guards the in-memory delta against concurrent guest/host
/// mutations. Durable fencing against stale ownership is separate and is
/// enforced by `systemw-store` in the same persistence transaction using
/// `(epoch, kv_seq)`; the node orchestrator passes both from a single
/// serialized checkpoint path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvCheckpoint {
    generation: u64,
    delta: KvDelta,
}

impl KvCheckpoint {
    /// Delta to persist (and replicate under `strict`) before committing.
    pub fn delta(&self) -> &KvDelta {
        &self.delta
    }

    /// True when no KV mutation is pending in this checkpoint.
    pub fn is_empty(&self) -> bool {
        self.delta.is_empty()
    }
}

/// Committed map + pending mutation buffer for one instance.
#[derive(Debug, Clone)]
pub struct KvBuffer {
    committed: BTreeMap<String, Vec<u8>>,
    /// `Some(Some(v))` = staged put, `Some(None)` = staged delete.
    staged: BTreeMap<String, Option<Vec<u8>>>,
    limits: KvLimits,
    /// Incremented on every effective mutation/rollback/commit to invalidate
    /// outstanding checkpoint tokens.
    generation: u64,
}

impl KvBuffer {
    /// Creates a buffer over a committed snapshot after validating every
    /// loaded entry against `limits`.
    pub fn new(committed: BTreeMap<String, Vec<u8>>, limits: KvLimits) -> Result<Self, KvError> {
        let mut total = 0usize;
        for (key, value) in &committed {
            if key.len() > limits.max_key_bytes {
                return Err(KvError::KeyTooLarge {
                    size: key.len(),
                    limit: limits.max_key_bytes,
                });
            }
            if value.len() > limits.max_value_bytes {
                return Err(KvError::ValueTooLarge {
                    size: value.len(),
                    limit: limits.max_value_bytes,
                });
            }
            total = total.saturating_add(key.len()).saturating_add(value.len());
        }
        if total > limits.max_instance_bytes {
            return Err(KvError::InstanceTooLarge {
                projected: total,
                limit: limits.max_instance_bytes,
            });
        }
        Ok(Self {
            committed,
            staged: BTreeMap::new(),
            limits,
            generation: 0,
        })
    }

    /// Creates a buffer with default limits.
    pub fn from_snapshot(committed: BTreeMap<String, Vec<u8>>) -> Result<Self, KvError> {
        Self::new(committed, KvLimits::default())
    }

    /// Configured limits.
    pub fn limits(&self) -> KvLimits {
        self.limits
    }

    fn validate_key(&self, key: &str) -> Result<(), KvError> {
        if key.len() > self.limits.max_key_bytes {
            return Err(KvError::KeyTooLarge {
                size: key.len(),
                limit: self.limits.max_key_bytes,
            });
        }
        Ok(())
    }

    fn get_unchecked(&self, key: &str) -> Option<&[u8]> {
        match self.staged.get(key) {
            Some(Some(value)) => Some(value.as_slice()),
            Some(None) => None,
            None => self.committed.get(key).map(Vec::as_slice),
        }
    }

    /// Returns the value visible to the instance (pending writes win).
    pub fn get(&self, key: &str) -> Result<Option<&[u8]>, KvError> {
        self.validate_key(key)?;
        Ok(self.get_unchecked(key))
    }

    /// True when a visible value exists for `key`.
    pub fn exists(&self, key: &str) -> Result<bool, KvError> {
        Ok(self.get(key)?.is_some())
    }

    /// Writes a value into the pending buffer.
    ///
    /// Validation happens before mutation, so a failed write leaves the buffer
    /// and generation untouched.
    pub fn set(&mut self, key: &str, value: Vec<u8>) -> Result<(), KvError> {
        self.validate_key(key)?;
        if value.len() > self.limits.max_value_bytes {
            return Err(KvError::ValueTooLarge {
                size: value.len(),
                limit: self.limits.max_value_bytes,
            });
        }
        let old_contribution = self
            .get_unchecked(key)
            .map_or(0, |old| key.len().saturating_add(old.len()));
        let new_contribution = key.len().saturating_add(value.len());
        let projected = self
            .effective_size()
            .saturating_sub(old_contribution)
            .saturating_add(new_contribution);
        if projected > self.limits.max_instance_bytes {
            return Err(KvError::InstanceTooLarge {
                projected,
                limit: self.limits.max_instance_bytes,
            });
        }
        self.staged.insert(key.to_owned(), Some(value));
        self.generation = self.generation.wrapping_add(1);
        Ok(())
    }

    /// Stages deletion of `key` (deleting a missing key is a no-op).
    ///
    /// The key length limit applies to deletes as well.
    pub fn delete(&mut self, key: &str) -> Result<(), KvError> {
        self.validate_key(key)?;
        if self.get_unchecked(key).is_none() {
            return Ok(());
        }
        if self.committed.contains_key(key) {
            self.staged.insert(key.to_owned(), None);
        } else {
            // The value existed only as a staged put: cancel it outright.
            self.staged.remove(key);
        }
        self.generation = self.generation.wrapping_add(1);
        Ok(())
    }

    /// Lists visible keys with optional cursor pagination.
    ///
    /// Ordering is deterministic here (sorted), while the spec only promises
    /// that callers treat the cursor as opaque.
    pub fn list_keys(&self, cursor: Option<u64>, limit: Option<u32>) -> KeyPage {
        let mut all: BTreeSet<&str> = self.committed.keys().map(String::as_str).collect();
        for (key, value) in &self.staged {
            if value.is_some() {
                all.insert(key.as_str());
            }
        }
        let effective: Vec<&str> = all
            .into_iter()
            .filter(|key| self.get_unchecked(key).is_some())
            .collect();
        let start = cursor
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(0)
            .min(effective.len());
        let remaining = &effective[start..];
        let take = match limit {
            Some(0) => 0,
            Some(limit) => (limit as usize).min(remaining.len()),
            None => remaining.len(),
        };
        let keys = remaining[..take]
            .iter()
            .map(|key| (*key).to_owned())
            .collect();
        let end = start + take;
        let next_cursor = if take > 0 && end < effective.len() {
            Some(end as u64)
        } else {
            None
        };
        KeyPage {
            keys,
            cursor: next_cursor,
        }
    }

    /// Snapshots pending mutations into an opaque token bound to the current
    /// buffer generation. Does not modify the buffer.
    pub fn snapshot_checkpoint(&self) -> KvCheckpoint {
        let delta = KvDelta::new(
            self.staged
                .iter()
                .map(|(key, value)| match value {
                    Some(value) => KvMutation::Put {
                        key: key.clone(),
                        value: value.clone(),
                    },
                    None => KvMutation::Delete { key: key.clone() },
                })
                .collect(),
        );
        KvCheckpoint {
            generation: self.generation,
            delta,
        }
    }

    /// True when there are uncommitted mutations or a fired alarm context
    /// waiting to be consumed by a checkpoint (the alarm case is tracked by
    /// the host alongside this buffer; here only staged KV mutations count).
    pub fn has_pending(&self) -> bool {
        !self.staged.is_empty()
    }

    /// Number of dirty keys.
    pub fn pending_len(&self) -> usize {
        self.staged.len()
    }

    /// Commits the exact delta of `checkpoint` into the committed map.
    ///
    /// Fails with [`KvError::StaleCheckpoint`] without changing anything if
    /// the buffer was mutated, rolled back, or checkpointed since the token
    /// was produced. The caller must have persisted/replicated
    /// [`KvCheckpoint::delta`] before calling this method.
    pub fn commit_checkpoint(&mut self, checkpoint: &KvCheckpoint) -> Result<KvDelta, KvError> {
        if checkpoint.generation != self.generation {
            return Err(KvError::StaleCheckpoint);
        }
        checkpoint.delta.apply_to(&mut self.committed);
        self.staged.clear();
        self.generation = self.generation.wrapping_add(1);
        Ok(checkpoint.delta.clone())
    }

    /// Discards all pending mutations and invalidates outstanding tokens.
    pub fn rollback(&mut self) {
        self.staged.clear();
        self.generation = self.generation.wrapping_add(1);
    }

    /// Borrows the committed snapshot (used to build State Bundles).
    pub fn committed_snapshot(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.committed
    }

    /// Effective total bytes of live entries (key + value).
    pub fn effective_size(&self) -> usize {
        let mut total = 0usize;
        for (key, value) in &self.committed {
            if !self.staged.contains_key(key) {
                total = total.saturating_add(key.len()).saturating_add(value.len());
            }
        }
        for (key, value) in &self.staged {
            if let Some(value) = value {
                total = total.saturating_add(key.len()).saturating_add(value.len());
            }
        }
        total
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn buffer() -> KvBuffer {
        let mut committed = BTreeMap::new();
        committed.insert("a".to_owned(), b"old".to_vec());
        committed.insert("b".to_owned(), b"bee".to_vec());
        KvBuffer::from_snapshot(committed).unwrap()
    }

    #[test]
    fn read_your_writes_and_rollback() {
        let mut kv = buffer();
        assert_eq!(kv.get("a").unwrap(), Some(&b"old"[..]));
        kv.set("a", b"new".to_vec()).unwrap();
        kv.set("c", b"cee".to_vec()).unwrap();
        kv.delete("b").unwrap();

        assert_eq!(kv.get("a").unwrap(), Some(&b"new"[..]));
        assert_eq!(kv.get("c").unwrap(), Some(&b"cee"[..]));
        assert_eq!(kv.get("b").unwrap(), None);
        assert!(!kv.exists("b").unwrap());
        assert_eq!(kv.list_keys(None, None).keys, ["a", "c"]);

        kv.rollback();
        assert!(!kv.has_pending());
        assert_eq!(kv.get("a").unwrap(), Some(&b"old"[..]));
        assert_eq!(kv.get("b").unwrap(), Some(&b"bee"[..]));
        assert_eq!(kv.get("c").unwrap(), None);
    }

    #[test]
    fn checkpoint_token_commits_the_snapshotted_delta() {
        let mut kv = buffer();
        kv.set("a", b"new".to_vec()).unwrap();
        kv.delete("b").unwrap();
        kv.set("c", b"cee".to_vec()).unwrap();

        let checkpoint = kv.snapshot_checkpoint();
        assert_eq!(checkpoint.delta().len(), 3);
        assert!(kv.has_pending(), "snapshotting must not clear the buffer");

        let committed = kv.commit_checkpoint(&checkpoint).unwrap();
        assert_eq!(&committed, checkpoint.delta());
        assert!(!kv.has_pending());
        assert_eq!(kv.committed_snapshot().get("a").unwrap(), b"new");
        assert!(!kv.committed_snapshot().contains_key("b"));
        assert_eq!(kv.committed_snapshot().get("c").unwrap(), b"cee");

        // A token cannot be committed twice.
        assert_eq!(
            kv.commit_checkpoint(&checkpoint),
            Err(KvError::StaleCheckpoint)
        );
    }

    #[test]
    fn mutation_between_snapshot_and_commit_invalidates_token_atomically() {
        let mut kv = buffer();
        kv.set("a", b"new".to_vec()).unwrap();
        let checkpoint = kv.snapshot_checkpoint();

        // A write arrives while the host is persisting the snapshot.
        kv.set("later", b"keep".to_vec()).unwrap();
        assert_eq!(
            kv.commit_checkpoint(&checkpoint),
            Err(KvError::StaleCheckpoint)
        );
        // Nothing was committed; both staged mutations are still pending.
        assert_eq!(kv.committed_snapshot().get("a").unwrap(), b"old");
        assert!(!kv.committed_snapshot().contains_key("later"));
        assert_eq!(kv.pending_len(), 2);

        let fresh = kv.snapshot_checkpoint();
        assert_eq!(fresh.delta().len(), 2);
        kv.commit_checkpoint(&fresh).unwrap();
        assert_eq!(kv.committed_snapshot().get("a").unwrap(), b"new");
        assert_eq!(kv.committed_snapshot().get("later").unwrap(), b"keep");
    }

    #[test]
    fn rollback_invalidates_outstanding_tokens() {
        let mut kv = buffer();
        kv.set("a", b"new".to_vec()).unwrap();
        let checkpoint = kv.snapshot_checkpoint();
        kv.rollback();
        assert_eq!(
            kv.commit_checkpoint(&checkpoint),
            Err(KvError::StaleCheckpoint)
        );
        assert_eq!(kv.committed_snapshot().get("a").unwrap(), b"old");
    }

    #[test]
    fn limits_are_enforced_atomically_for_all_operations() {
        let mut kv = KvBuffer::new(
            BTreeMap::new(),
            KvLimits {
                max_key_bytes: 4,
                max_value_bytes: 6,
                max_instance_bytes: 12,
            },
        )
        .unwrap();
        assert_eq!(
            kv.set("12345", vec![0]),
            Err(KvError::KeyTooLarge { size: 5, limit: 4 })
        );
        assert_eq!(
            kv.set("k", vec![0; 7]),
            Err(KvError::ValueTooLarge { size: 7, limit: 6 })
        );
        assert_eq!(
            kv.get("12345"),
            Err(KvError::KeyTooLarge { size: 5, limit: 4 })
        );
        assert_eq!(
            kv.delete("12345"),
            Err(KvError::KeyTooLarge { size: 5, limit: 4 })
        );

        // key(1)+value(6)=7 fits; second entry 1+5=6 => total 13 > 12.
        kv.set("k", vec![0; 6]).unwrap();
        assert_eq!(
            kv.set("j", vec![0; 5]),
            Err(KvError::InstanceTooLarge {
                projected: 13,
                limit: 12
            })
        );
        assert_eq!(
            kv.get("j").unwrap(),
            None,
            "failed write must not mutate state"
        );
        assert_eq!(kv.effective_size(), 7);

        // Overwriting does not double count; deleting frees budget.
        kv.set("k", vec![0; 2]).unwrap();
        assert_eq!(kv.effective_size(), 3);
        kv.set("j", vec![0; 5]).unwrap();
        assert_eq!(kv.effective_size(), 9);
        kv.delete("k").unwrap();
        assert_eq!(kv.effective_size(), 6);
        kv.set("z", vec![0; 5]).unwrap();
        assert_eq!(kv.effective_size(), 12);
    }

    #[test]
    fn snapshot_loading_validates_limits() {
        let limits = KvLimits {
            max_key_bytes: 4,
            max_value_bytes: 4,
            max_instance_bytes: 8,
        };
        let mut too_large = BTreeMap::new();
        too_large.insert("12345".to_owned(), vec![0; 1]);
        assert_eq!(
            KvBuffer::new(too_large, limits).unwrap_err(),
            KvError::KeyTooLarge { size: 5, limit: 4 }
        );

        let mut too_much = BTreeMap::new();
        too_much.insert("abcd".to_owned(), vec![0; 4]);
        too_much.insert("efgh".to_owned(), vec![0; 4]);
        assert_eq!(
            KvBuffer::new(too_much, limits).unwrap_err(),
            KvError::InstanceTooLarge {
                projected: 16,
                limit: 8
            }
        );
    }

    #[test]
    fn delete_of_missing_or_staged_only_keys_is_minimal() {
        let mut kv = buffer();
        kv.delete("missing").unwrap();
        assert!(!kv.has_pending());

        kv.set("new", b"v".to_vec()).unwrap();
        let snapshot = kv.snapshot_checkpoint();
        kv.delete("new").unwrap();
        assert!(!kv.has_pending());
        assert_eq!(kv.get("new").unwrap(), None);
        // The cancelled put invalidates the earlier token.
        assert_eq!(
            kv.commit_checkpoint(&snapshot),
            Err(KvError::StaleCheckpoint)
        );
    }

    #[test]
    fn list_keys_paginates_without_duplicates() {
        let mut committed = BTreeMap::new();
        for key in ["a", "b", "c", "d", "e"] {
            committed.insert(key.to_owned(), vec![1]);
        }
        let mut kv = KvBuffer::from_snapshot(committed).unwrap();
        kv.delete("c").unwrap();
        kv.set("f", vec![2]).unwrap();

        let first = kv.list_keys(None, Some(2));
        assert_eq!(first.keys, ["a", "b"]);
        assert_eq!(first.cursor, Some(2));

        let second = kv.list_keys(first.cursor, Some(2));
        assert_eq!(second.keys, ["d", "e"]);
        assert_eq!(second.cursor, Some(4));

        let third = kv.list_keys(second.cursor, Some(2));
        assert_eq!(third.keys, ["f"]);
        assert_eq!(third.cursor, None);

        assert_eq!(kv.list_keys(None, Some(0)).keys, Vec::<String>::new());
    }
}
