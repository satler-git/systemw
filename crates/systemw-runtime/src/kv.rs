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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use systemw_domain::{KvDelta, KvMutation};
use thiserror::Error;

/// Default interval after which a resident `simple` handler that wrote to
/// `wasi:keyvalue` without calling `checkpoint()` is reported
/// (systemw.md §9: 「一定時間（例: 30 秒）」).
pub const DEFAULT_CHECKPOINT_WARN_AFTER: Duration = Duration::from_secs(30);

/// Default number of un-checkpointed `wasi:keyvalue` writes after which a
/// resident `simple` handler is reported (systemw.md §9: 「一定件数以上」).
pub const DEFAULT_CHECKPOINT_WARN_WRITES: u64 = 1000;

/// Thresholds for the host-side "forgotten `checkpoint()`" detector
/// (systemw.md §9). Either threshold may be disabled by setting it to zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvCheckpointPolicy {
    /// Report when this long passes after the last checkpoint while writes
    /// are still pending. `Duration::ZERO` disables the time threshold.
    pub warn_after: Duration,
    /// Report when this many writes accumulate since the last checkpoint.
    /// `0` disables the write-count threshold.
    pub warn_writes: u64,
}

impl Default for KvCheckpointPolicy {
    fn default() -> Self {
        Self {
            warn_after: DEFAULT_CHECKPOINT_WARN_AFTER,
            warn_writes: DEFAULT_CHECKPOINT_WARN_WRITES,
        }
    }
}

/// A crossed checkpoint-forgotten threshold, returned at most once per
/// un-checkpointed stretch by [`KvCheckpointHealth::take_overdue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvCheckpointOverdue {
    /// Writes observed since the last successful checkpoint.
    pub writes: u64,
    /// Microseconds elapsed since the last successful checkpoint.
    pub since_micros: i64,
}

/// Shared host-side counters behind the `simple` checkpoint-forgotten
/// detector. One instance is registered per resident `simple` handler; the
/// node inspects it from its periodic tick. This lives in `KvBuffer` rather
/// than in the node because only the host observes `wasi:keyvalue` writes.
#[derive(Debug)]
pub struct KvCheckpointHealth {
    policy: KvCheckpointPolicy,
    writes_since_checkpoint: AtomicU64,
    last_checkpoint_micros: AtomicI64,
    warned: AtomicBool,
}

impl KvCheckpointHealth {
    /// Creates a slot that is considered "just checkpointed" at `now_micros`.
    pub fn new(policy: KvCheckpointPolicy, now_micros: i64) -> Self {
        Self {
            policy,
            writes_since_checkpoint: AtomicU64::new(0),
            last_checkpoint_micros: AtomicI64::new(now_micros),
            warned: AtomicBool::new(false),
        }
    }

    /// Configured thresholds.
    pub fn policy(&self) -> KvCheckpointPolicy {
        self.policy
    }

    /// Starts a fresh un-checkpointed stretch (a new buffer/invocation).
    pub fn begin(&self, now_micros: i64) {
        self.writes_since_checkpoint.store(0, Ordering::Relaxed);
        self.last_checkpoint_micros
            .store(now_micros, Ordering::Relaxed);
        self.warned.store(false, Ordering::Relaxed);
    }

    /// Records one effective `wasi:keyvalue` write.
    pub fn record_write(&self) {
        self.writes_since_checkpoint.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a successful checkpoint (or a rollback that discarded the
    /// pending writes): nothing is left to lose, so both the counters and the
    /// once-per-stretch warning latch reset.
    pub fn record_checkpoint(&self, now_micros: i64) {
        self.writes_since_checkpoint.store(0, Ordering::Relaxed);
        self.last_checkpoint_micros
            .store(now_micros, Ordering::Relaxed);
        self.warned.store(false, Ordering::Relaxed);
    }

    /// Writes observed since the last checkpoint.
    pub fn writes_since_checkpoint(&self) -> u64 {
        self.writes_since_checkpoint.load(Ordering::Relaxed)
    }

    /// Returns `Some` at most once per un-checkpointed stretch when writes are
    /// pending and either configured threshold is crossed. A buffer with no
    /// pending writes is never reported, and the latch is reset by
    /// [`Self::record_checkpoint`] so an immediate post-checkpoint tick is
    /// silent.
    pub fn take_overdue(&self, now_micros: i64) -> Option<KvCheckpointOverdue> {
        let writes = self.writes_since_checkpoint.load(Ordering::Relaxed);
        if writes == 0 {
            return None;
        }
        let last = self.last_checkpoint_micros.load(Ordering::Relaxed);
        let since_micros = now_micros.saturating_sub(last).max(0);
        let count_overdue = self.policy.warn_writes > 0 && writes >= self.policy.warn_writes;
        let time_overdue = !self.policy.warn_after.is_zero()
            && since_micros >= duration_micros(self.policy.warn_after);
        if !count_overdue && !time_overdue {
            return None;
        }
        if self.warned.swap(true, Ordering::Relaxed) {
            return None;
        }
        Some(KvCheckpointOverdue {
            writes,
            since_micros,
        })
    }
}

/// Opaque handle for a process-wide [`KvCheckpointHealth`] slot.
///
/// The node cannot hold the slot itself on `KvLimits` (which must stay `Copy`
/// because `RunConfig` is shared by reference), so the health slot travels
/// from the node into the host as this small id and is resolved through a
/// process-wide registry. The node keeps the same id to inspect the slot from
/// its tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KvCheckpointHealthId(u64);

static KV_HEALTH_REGISTRY: OnceLock<Mutex<HashMap<u64, Arc<KvCheckpointHealth>>>> = OnceLock::new();
static NEXT_KV_HEALTH_ID: AtomicU64 = AtomicU64::new(1);

fn kv_health_registry() -> &'static Mutex<HashMap<u64, Arc<KvCheckpointHealth>>> {
    KV_HEALTH_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Registers a checkpoint-health slot and returns its handle.
pub fn register_checkpoint_health(policy: KvCheckpointPolicy) -> KvCheckpointHealthId {
    let id = NEXT_KV_HEALTH_ID.fetch_add(1, Ordering::Relaxed);
    let health = Arc::new(KvCheckpointHealth::new(policy, now_micros()));
    kv_health_registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(id, health);
    KvCheckpointHealthId(id)
}

/// Resolves a registered checkpoint-health slot.
pub fn checkpoint_health(id: KvCheckpointHealthId) -> Option<Arc<KvCheckpointHealth>> {
    kv_health_registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&id.0)
        .cloned()
}

/// Removes a checkpoint-health slot. Unknown ids are ignored.
pub fn unregister_checkpoint_health(id: KvCheckpointHealthId) {
    kv_health_registry()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&id.0);
}

/// Converts a wall-clock reading to Unix microseconds, failing closed
/// (`i64::MAX`) when the clock is unreadable.
fn now_micros_at(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(i64::MAX)
}

fn now_micros() -> i64 {
    now_micros_at(SystemTime::now())
}

fn duration_micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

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
    /// Optional checkpoint-forgotten detector slot (systemw.md §9). The node
    /// sets this for resident `simple` handlers; the host updates the counters
    /// as the guest writes and checkpoints.
    pub checkpoint_health: Option<KvCheckpointHealthId>,
}

impl Default for KvLimits {
    fn default() -> Self {
        Self {
            max_key_bytes: 1024,
            max_value_bytes: 1024 * 1024,
            max_instance_bytes: 64 * 1024 * 1024,
            checkpoint_health: None,
        }
    }
}

impl KvLimits {
    /// Returns a copy of these limits wired to the given health slot.
    pub fn with_checkpoint_health(mut self, health: KvCheckpointHealthId) -> Self {
        self.checkpoint_health = Some(health);
        self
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
    rollback_seq: u64,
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
    /// Resolved checkpoint-forgotten detector slot, if the node wired one.
    health: Option<Arc<KvCheckpointHealth>>,
    /// Incremented on every effective mutation/rollback/commit to invalidate
    /// outstanding checkpoint tokens.
    generation: u64,
    /// Incremented on every rollback so a checkpoint commit can tell a
    /// discarded staging from a concurrent delete of a staged-only key.
    rollback_seq: u64,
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
        let health = limits.checkpoint_health.and_then(checkpoint_health);
        if let Some(health) = &health {
            // A fresh buffer starts a fresh un-checkpointed stretch.
            health.begin(now_micros());
        }
        Ok(Self {
            committed,
            staged: BTreeMap::new(),
            limits,
            health,
            generation: 0,
            rollback_seq: 0,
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
        self.note_write();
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
        self.note_write();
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
            rollback_seq: self.rollback_seq,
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
        if let Some(health) = &self.health {
            health.record_checkpoint(now_micros());
        }
        Ok(checkpoint.delta.clone())
    }

    /// Commits the exact delta of `checkpoint` into the committed map while
    /// preserving mutations that arrived after the snapshot (including a
    /// rollback). Used by the host checkpoint path so the durable store and
    /// the in-memory committed state cannot diverge when guest tasks mutate
    /// KV while `persist()` is pending.
    pub fn commit_checkpoint_preserving_concurrent(
        &mut self,
        checkpoint: &KvCheckpoint,
    ) -> KvDelta {
        checkpoint.delta.apply_to(&mut self.committed);
        let rolled_back = checkpoint.rollback_seq != self.rollback_seq;
        if !rolled_back {
            for mutation in &checkpoint.delta.mutations {
                match mutation {
                    KvMutation::Put { key, value } => match self.staged.get(key) {
                        Some(Some(current)) if current == value => {
                            self.staged.remove(key);
                        }
                        None => {
                            // A staged-only put was deleted while persisting:
                            // keep the delete relative to the committed value.
                            self.staged.insert(key.clone(), None);
                        }
                        _ => {}
                    },
                    KvMutation::Delete { key } => {
                        if matches!(self.staged.get(key), Some(None)) {
                            self.staged.remove(key);
                        }
                    }
                }
            }
        }
        self.generation = self.generation.wrapping_add(1);
        if let Some(health) = &self.health {
            health.record_checkpoint(now_micros());
            for _ in 0..self.staged.len() {
                health.record_write();
            }
        }
        checkpoint.delta.clone()
    }

    /// Discards all pending mutations and invalidates outstanding tokens.
    pub fn rollback(&mut self) {
        self.staged.clear();
        self.generation = self.generation.wrapping_add(1);
        self.rollback_seq = self.rollback_seq.wrapping_add(1);
        if let Some(health) = &self.health {
            // Rolled-back writes are gone; they are no longer "forgotten".
            health.record_checkpoint(now_micros());
        }
    }

    fn note_write(&self) {
        if let Some(health) = &self.health {
            health.record_write();
        }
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
                ..KvLimits::default()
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
            ..KvLimits::default()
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

    fn health_slot(policy: KvCheckpointPolicy) -> (KvCheckpointHealthId, Arc<KvCheckpointHealth>) {
        let id = register_checkpoint_health(policy);
        let health = checkpoint_health(id).expect("registered slot");
        (id, health)
    }

    #[test]
    fn checkpoint_health_reports_only_pending_writes_and_only_once() {
        let (id, health) = health_slot(KvCheckpointPolicy {
            warn_after: Duration::from_secs(30),
            warn_writes: 0,
        });
        let mut kv = KvBuffer::new(
            BTreeMap::new(),
            KvLimits::default().with_checkpoint_health(id),
        )
        .unwrap();

        // A freshly created buffer has nothing pending, even long afterwards.
        assert_eq!(health.take_overdue(1_000_000_000_000), None);

        kv.set("a", b"1".to_vec()).unwrap();
        // Pending, but neither threshold crossed yet.
        assert_eq!(health.writes_since_checkpoint(), 1);
        assert_eq!(health.take_overdue(0), None);

        // Crossing the interval reports once, then stays quiet until the next
        // checkpoint even if ticks keep coming.
        let later = now_micros() + 31_000_000;
        let overdue = health.take_overdue(later).expect("interval threshold");
        assert_eq!(overdue.writes, 1);
        assert!(overdue.since_micros >= 31_000_000);
        assert_eq!(health.take_overdue(later + 60_000_000), None);

        // A checkpoint clears the pending writes and re-arms the detector.
        let token = kv.snapshot_checkpoint();
        kv.commit_checkpoint(&token).unwrap();
        assert_eq!(health.writes_since_checkpoint(), 0);
        assert_eq!(health.take_overdue(later + 120_000_000), None);

        unregister_checkpoint_health(id);
    }

    #[test]
    fn checkpoint_health_reports_on_the_write_count_threshold() {
        let (id, health) = health_slot(KvCheckpointPolicy {
            warn_after: Duration::ZERO,
            warn_writes: 2,
        });
        let mut kv = KvBuffer::new(
            BTreeMap::new(),
            KvLimits::default().with_checkpoint_health(id),
        )
        .unwrap();

        kv.set("a", b"1".to_vec()).unwrap();
        assert_eq!(health.take_overdue(now_micros()), None);
        kv.set("b", b"2".to_vec()).unwrap();
        let overdue = health.take_overdue(now_micros()).expect("count threshold");
        assert_eq!(overdue.writes, 2);
        // Rollback discards the pending writes, so nothing is forgotten.
        kv.rollback();
        assert_eq!(health.writes_since_checkpoint(), 0);
        assert_eq!(health.take_overdue(now_micros()), None);

        unregister_checkpoint_health(id);
    }

    #[test]
    fn an_unregistered_health_id_does_not_panic() {
        let id = register_checkpoint_health(KvCheckpointPolicy::default());
        unregister_checkpoint_health(id);
        assert!(checkpoint_health(id).is_none());
        // A buffer built with a stale id still works, just without counters.
        let mut kv = KvBuffer::new(
            BTreeMap::new(),
            KvLimits::default().with_checkpoint_health(id),
        )
        .unwrap();
        kv.set("a", b"1".to_vec()).unwrap();
        kv.rollback();
    }

    #[test]
    fn clock_failure_fails_closed() {
        let before_epoch = UNIX_EPOCH
            .checked_sub(Duration::from_secs(1))
            .expect("platform clock supports pre-epoch time");
        assert_eq!(now_micros_at(before_epoch), i64::MAX);
    }

    #[test]
    fn checkpoint_commit_preserves_concurrent_mutations_without_diverging() {
        let mut kv = buffer();
        kv.set("a", b"new".to_vec()).unwrap();
        kv.delete("b").unwrap();
        let checkpoint = kv.snapshot_checkpoint();

        // Another guest task mutates while persist() is pending.
        kv.set("a", b"newer".to_vec()).unwrap();
        kv.set("c", b"cee".to_vec()).unwrap();
        let delta = kv.commit_checkpoint_preserving_concurrent(&checkpoint);
        assert_eq!(&delta, checkpoint.delta());

        // Committed state equals exactly what the sink persisted.
        assert_eq!(kv.committed_snapshot().get("a").unwrap(), b"new");
        assert!(!kv.committed_snapshot().contains_key("b"));
        assert!(!kv.committed_snapshot().contains_key("c"));
        // The concurrent writes remain pending and visible.
        assert_eq!(kv.get("a").unwrap(), Some(b"newer".as_slice()));
        assert_eq!(kv.get("c").unwrap(), Some(b"cee".as_slice()));
        assert_eq!(kv.pending_len(), 2);
        let next = kv.snapshot_checkpoint();
        assert_eq!(next.delta().len(), 2);
    }

    #[test]
    fn checkpoint_commit_keeps_post_rollback_and_staged_delete_mutations() {
        // Rollback during persist: durable snapshot still commits, and a
        // post-rollback write stays pending.
        let mut kv = buffer();
        kv.set("a", b"new".to_vec()).unwrap();
        let checkpoint = kv.snapshot_checkpoint();
        kv.rollback();
        kv.set("c", b"cee".to_vec()).unwrap();
        kv.commit_checkpoint_preserving_concurrent(&checkpoint);
        assert_eq!(kv.committed_snapshot().get("a").unwrap(), b"new");
        assert_eq!(kv.get("a").unwrap(), Some(b"new".as_slice()));
        assert_eq!(kv.get("c").unwrap(), Some(b"cee".as_slice()));

        // Deleting a staged-only key during persist survives the commit.
        let mut kv = buffer();
        kv.set("d", b"v".to_vec()).unwrap();
        let checkpoint = kv.snapshot_checkpoint();
        kv.delete("d").unwrap();
        kv.commit_checkpoint_preserving_concurrent(&checkpoint);
        assert_eq!(kv.committed_snapshot().get("d").unwrap(), b"v");
        assert_eq!(kv.get("d").unwrap(), None);
        assert!(kv.has_pending());
    }
}
