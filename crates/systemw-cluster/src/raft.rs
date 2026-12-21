//! OpenRaft 0.10.2 adapter and SQLite-backed Raft log/state-machine stores.
//!
//! All OpenRaft types stay inside this module; the rest of the crate talks to
//! it through [`crate::ControlPlane`] and the cluster orchestrator.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use iroh::EndpointAddr;
use openraft::BasicNode;
use openraft::entry::RaftEntry;
use openraft::errors::{ClientWriteError, RPCError, RaftError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendError, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine, Snapshot, SnapshotMeta,
};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{Config, Raft};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use systemw_domain::{
    ActiveMembership, CommittedControl, ControlError, ControlState, Epoch, InstanceId, NodeId,
    UnixMicros,
};

use crate::ClusterError;
use crate::transport::{ALPN_CONTROL, RpcCallError, Transport};

/// Raft node id used inside OpenRaft (domain `NodeId` string form).
pub type RaftNodeId = String;

openraft::declare_raft_types!(
    pub TypeConfig:
        D = ControlCommand,
        R = ControlResponse,
        Node = BasicNode,
        NodeId = RaftNodeId,
);

/// A committed control-plane transition proposed through Raft.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ControlCommand {
    /// Initialises epoch-1 ownership if the instance is unknown.
    EnsureInitialOwner {
        /// Instance.
        instance: InstanceId,
        /// Owner node.
        owner: NodeId,
        /// Committed Active Membership used as the guard.
        active: ActiveMembership,
        /// Authoritative control-plane time at proposal.
        control_now: UnixMicros,
        /// Lease TTL in microseconds.
        lease_ttl_micros: u64,
    },
    /// Renews the current owner lease.
    RenewLease {
        /// Instance.
        instance: InstanceId,
        /// Owner node.
        owner: NodeId,
        /// Expected epoch.
        epoch: Epoch,
        /// Committed Active Membership.
        active: ActiveMembership,
        /// Linearizable observed committed view.
        observed: CommittedControl,
        /// Authoritative control-plane time at proposal.
        control_now: UnixMicros,
        /// Lease TTL.
        lease_ttl_micros: u64,
    },
    /// Starts a graceful handoff (`Running -> Draining`).
    BeginHandoff {
        /// Instance.
        instance: InstanceId,
        /// Current owner.
        from: NodeId,
        /// Target node.
        to: NodeId,
        /// Committed Active Membership.
        active: ActiveMembership,
        /// Linearizable observed committed view.
        observed: CommittedControl,
        /// Source local clock.
        local_now: UnixMicros,
    },
    /// Marks drain complete (`Draining -> Frozen`).
    FinishDrain {
        /// Instance.
        instance: InstanceId,
        /// Source node.
        from: NodeId,
    },
    /// Marks the target as staged (`Frozen -> Staged`).
    StageBundle {
        /// Instance.
        instance: InstanceId,
        /// Target node.
        to: NodeId,
    },
    /// Switches ownership (`owner = to`, `epoch + 1`).
    CommitHandoff {
        /// Instance.
        instance: InstanceId,
        /// Committed Active Membership.
        active: ActiveMembership,
        /// Pre-commit observed committed view.
        observed: CommittedControl,
        /// Authoritative control-plane time at proposal.
        control_now: UnixMicros,
        /// Lease TTL.
        lease_ttl_micros: u64,
    },
    /// Clears the handoff after the target observed the new epoch.
    Activate {
        /// Instance.
        instance: InstanceId,
        /// Target node.
        to: NodeId,
        /// Post-commit observed committed view.
        observed: CommittedControl,
        /// Target local clock.
        local_now: UnixMicros,
        /// Authoritative control-plane time at proposal.
        control_now: UnixMicros,
        /// Lease TTL.
        lease_ttl_micros: u64,
    },
    /// Aborts a pre-commit handoff.
    AbortHandoff {
        /// Instance.
        instance: InstanceId,
        /// Current owner's linearizable view.
        observed: CommittedControl,
    },
    /// Failure takeover after the lease and skew window elapsed.
    Takeover {
        /// Instance.
        instance: InstanceId,
        /// New owner.
        new_owner: NodeId,
        /// Committed Active Membership.
        active: ActiveMembership,
        /// Target's linearizable observed view.
        observed: CommittedControl,
        /// Target local clock (takeover guard).
        local_now: UnixMicros,
        /// Configured maximum clock skew.
        max_skew_micros: u64,
        /// Authoritative control-plane time at proposal.
        control_now: UnixMicros,
        /// Lease TTL.
        lease_ttl_micros: u64,
    },
    /// Records `node_id` as removed from the Active Membership in the
    /// replicated state machine.
    ///
    /// This is what makes the removal denial durable: [`crate::ClusterNode`]
    /// refuses a `Join` from a removed node by reading this committed set, so
    /// the refusal survives a leader change or a restart of every node.
    RemoveMember {
        /// Node that must not re-join without an explicit re-add.
        node_id: NodeId,
    },
    /// Clears a previous [`ControlCommand::RemoveMember`] for `node_id`.
    ///
    /// This is the committed form of an explicit operator re-add
    /// (`ClusterNode::add_member`), which is the only way a removed node may
    /// become eligible to `Join` again.
    ReinstateMember {
        /// Node that may join again.
        node_id: NodeId,
    },
    /// Operator-forced release of a `Committed` handoff whose target is lost.
    ///
    /// This is the recovery counterpart of [`ControlCommand::CommitHandoff`]:
    /// once the ownership switch committed, only the target can clear the
    /// handoff, so a lost target would otherwise leave the instance unable to
    /// start and unable to be removed from the Active set. The transition
    /// deliberately skips the lease/skew guard (the operator confirmed the
    /// target is gone) and relies on `epoch + 1` to fence a returning target.
    ///
    /// Declared last on purpose: `ControlCommand` is bincode-encoded into the
    /// persisted Raft log, and bincode tags variants by declaration order, so
    /// inserting a variant anywhere but the end would silently reinterpret
    /// existing log entries.
    ForceTakeover {
        /// Instance.
        instance: InstanceId,
        /// Node that becomes the owner.
        new_owner: NodeId,
        /// Committed Active Membership.
        active: ActiveMembership,
        /// Linearizable observed committed view.
        observed: CommittedControl,
        /// Authoritative control-plane time at proposal.
        control_now: UnixMicros,
        /// Lease TTL.
        lease_ttl_micros: u64,
    },
}

impl ControlCommand {
    /// Stamps the authoritative control-plane time on commands that compute a
    /// new lease deadline. Called only by the Raft leader at proposal time.
    pub fn stamp_control_now(&mut self, now: UnixMicros) {
        match self {
            ControlCommand::EnsureInitialOwner { control_now, .. }
            | ControlCommand::RenewLease { control_now, .. }
            | ControlCommand::CommitHandoff { control_now, .. }
            | ControlCommand::Activate { control_now, .. }
            | ControlCommand::Takeover { control_now, .. }
            | ControlCommand::ForceTakeover { control_now, .. } => *control_now = now,
            _ => {}
        }
    }

    /// Replaces the Active Membership snapshot with the leader's committed
    /// Raft voter set at proposal time.
    pub fn set_active(&mut self, membership: ActiveMembership) {
        match self {
            ControlCommand::EnsureInitialOwner { active, .. }
            | ControlCommand::RenewLease { active, .. }
            | ControlCommand::BeginHandoff { active, .. }
            | ControlCommand::CommitHandoff { active, .. }
            | ControlCommand::Takeover { active, .. }
            | ControlCommand::ForceTakeover { active, .. } => *active = membership,
            ControlCommand::FinishDrain { .. }
            | ControlCommand::StageBundle { .. }
            | ControlCommand::Activate { .. }
            | ControlCommand::AbortHandoff { .. }
            | ControlCommand::RemoveMember { .. }
            | ControlCommand::ReinstateMember { .. } => {}
        }
    }
}

impl std::fmt::Display for ControlCommand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ControlCommand::EnsureInitialOwner {
                instance, owner, ..
            } => {
                write!(f, "EnsureInitialOwner({instance}, {owner})")
            }
            ControlCommand::RenewLease {
                instance, owner, ..
            } => {
                write!(f, "RenewLease({instance}, {owner})")
            }
            ControlCommand::BeginHandoff {
                instance, from, to, ..
            } => {
                write!(f, "BeginHandoff({instance}, {from}->{to})")
            }
            ControlCommand::FinishDrain { instance, from } => {
                write!(f, "FinishDrain({instance}, {from})")
            }
            ControlCommand::StageBundle { instance, to } => {
                write!(f, "StageBundle({instance}, {to})")
            }
            ControlCommand::CommitHandoff { instance, .. } => {
                write!(f, "CommitHandoff({instance})")
            }
            ControlCommand::Activate { instance, to, .. } => {
                write!(f, "Activate({instance}, {to})")
            }
            ControlCommand::AbortHandoff { instance, .. } => {
                write!(f, "AbortHandoff({instance})")
            }
            ControlCommand::Takeover {
                instance,
                new_owner,
                ..
            } => write!(f, "Takeover({instance}, {new_owner})"),
            ControlCommand::ForceTakeover {
                instance,
                new_owner,
                ..
            } => write!(f, "ForceTakeover({instance}, {new_owner})"),
            ControlCommand::RemoveMember { node_id } => write!(f, "RemoveMember({node_id})"),
            ControlCommand::ReinstateMember { node_id } => {
                write!(f, "ReinstateMember({node_id})")
            }
        }
    }
}

/// Reply payload of a committed control command.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ControlReply {
    /// No payload.
    Unit,
    /// Resulting committed control state.
    Committed(CommittedControl),
    /// Full control state including handoff.
    State(Option<ControlState>),
}

/// Response carried by the Raft application data.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlResponse {
    /// Transition outcome.
    pub result: Result<ControlReply, String>,
}

impl std::fmt::Display for ControlResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.result {
            Ok(_) => write!(f, "ok"),
            Err(error) => write!(f, "err({error})"),
        }
    }
}

/// In-memory application state replicated by Raft.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AppState {
    instances: BTreeMap<InstanceId, ControlState>,
    /// Node ids explicitly removed from the Active Membership.
    ///
    /// `#[serde(default)]` keeps the field optional for self-describing
    /// formats. Bincode — which encodes the Raft snapshot — is positional and
    /// cannot signal a missing trailing field, so [`decode_app_state`] also
    /// falls back to [`LegacyAppState`] for snapshots written before this
    /// field existed.
    ///
    /// The set is deliberately never pruned: dropping an entry would let a
    /// removed node re-join, which is exactly the bug this set exists to
    /// prevent. Growth is bounded in practice because an entry can only be
    /// added by a committed Raft write (requiring a quorum) driven by the
    /// leader's explicit membership path; the Raft log/disk fills long before
    /// a set of small node-id strings becomes a memory concern.
    #[serde(default)]
    removed: BTreeSet<String>,
}

impl AppState {
    fn apply(&mut self, command: ControlCommand) -> Result<ControlReply, String> {
        match command {
            ControlCommand::EnsureInitialOwner {
                instance,
                owner,
                active,
                control_now,
                lease_ttl_micros,
            } => {
                if lease_ttl_micros == 0 {
                    return Err(ControlError::ZeroLeaseTtl.to_string());
                }
                if let Some(existing) = self.instances.get(&instance) {
                    return Ok(ControlReply::Committed(existing.committed().clone()));
                }
                if !active.contains(&owner) {
                    return Err(ControlError::NotActiveMember(owner).to_string());
                }
                let state = ControlState::new(owner, control_now.saturating_add(lease_ttl_micros));
                let committed = state.committed().clone();
                self.instances.insert(instance, state);
                Ok(ControlReply::Committed(committed))
            }
            ControlCommand::RenewLease {
                instance,
                owner,
                epoch,
                active,
                observed,
                control_now,
                lease_ttl_micros,
            } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                if state.committed().epoch != epoch {
                    return Err(ControlError::InvalidControlState(
                        "observed epoch does not match current epoch",
                    )
                    .to_string());
                }
                let committed = state
                    .renew_lease(&owner, &active, &observed, control_now, lease_ttl_micros)
                    .map_err(|error| error.to_string())?;
                Ok(ControlReply::Committed(committed))
            }
            ControlCommand::BeginHandoff {
                instance,
                from,
                to,
                active,
                observed,
                local_now,
            } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                state
                    .begin_handoff(&from, &to, &active, &observed, local_now)
                    .map_err(|error| error.to_string())?;
                Ok(ControlReply::Unit)
            }
            ControlCommand::FinishDrain { instance, from } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                state
                    .finish_drain(&from)
                    .map_err(|error| error.to_string())?;
                Ok(ControlReply::Unit)
            }
            ControlCommand::StageBundle { instance, to } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                state.stage_bundle(&to).map_err(|error| error.to_string())?;
                Ok(ControlReply::Unit)
            }
            ControlCommand::CommitHandoff {
                instance,
                active,
                observed,
                control_now,
                lease_ttl_micros,
            } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                let committed = state
                    .commit_handoff(&active, &observed, control_now, lease_ttl_micros)
                    .map_err(|error| error.to_string())?;
                Ok(ControlReply::Committed(committed))
            }
            ControlCommand::Activate {
                instance,
                to,
                observed,
                control_now,
                lease_ttl_micros,
                ..
            } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                let committed = state
                    .activate_with_lease(&to, &observed, control_now, lease_ttl_micros)
                    .map_err(|error| error.to_string())?;
                Ok(ControlReply::Committed(committed))
            }
            ControlCommand::AbortHandoff { instance, observed } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                state
                    .abort_before_commit(&observed)
                    .map_err(|error| error.to_string())?;
                Ok(ControlReply::Unit)
            }
            ControlCommand::Takeover {
                instance,
                new_owner,
                active,
                observed,
                local_now,
                max_skew_micros,
                control_now,
                lease_ttl_micros,
            } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                // A target's local clock may be ahead of the authoritative
                // control-plane clock by at most max_skew; reject claims that
                // would otherwise bypass the lease + 2*skew takeover guard.
                if local_now.get() > control_now.get().saturating_add(max_skew_micros) {
                    return Err(
                        "takeover local clock exceeds control-plane time + max skew".to_owned()
                    );
                }
                let clocks = systemw_domain::ClockObservation {
                    local_now,
                    control_now,
                    max_skew_micros,
                };
                let committed = state
                    .takeover(&new_owner, &active, &observed, clocks, lease_ttl_micros)
                    .map_err(|error| error.to_string())?;
                Ok(ControlReply::Committed(committed))
            }
            ControlCommand::ForceTakeover {
                instance,
                new_owner,
                active,
                observed,
                control_now,
                lease_ttl_micros,
            } => {
                let state = self
                    .instances
                    .get_mut(&instance)
                    .ok_or_else(|| format!("instance not found: {instance}"))?;
                let committed = state
                    .force_takeover(
                        &new_owner,
                        &active,
                        &observed,
                        control_now,
                        lease_ttl_micros,
                    )
                    .map_err(|error| error.to_string())?;
                Ok(ControlReply::Committed(committed))
            }
            ControlCommand::RemoveMember { node_id } => {
                // Idempotent: re-removing an already removed node is a no-op.
                self.removed.insert(node_id.as_str().to_owned());
                Ok(ControlReply::Unit)
            }
            ControlCommand::ReinstateMember { node_id } => {
                self.removed.remove(node_id.as_str());
                Ok(ControlReply::Unit)
            }
        }
    }
}

/// Shared SQLite handle for the Raft log and state machine.
#[derive(Clone)]
pub struct RaftDb {
    conn: Arc<Mutex<Connection>>,
}

impl RaftDb {
    /// Opens (or creates) the cluster Raft database.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ClusterError> {
        let conn = Connection::open(path)
            .map_err(|error| ClusterError::Unavailable(format!("open raft db: {error}")))?;
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(|error| ClusterError::Unavailable(format!("raft db busy_timeout: {error}")))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|error| ClusterError::Unavailable(format!("raft db WAL: {error}")))?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(|error| ClusterError::Unavailable(format!("raft db sync: {error}")))?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS raft_meta (key TEXT PRIMARY KEY, value BLOB NOT NULL);
             CREATE TABLE IF NOT EXISTS raft_log (idx INTEGER PRIMARY KEY, entry BLOB NOT NULL);
             CREATE TABLE IF NOT EXISTS raft_snapshot (id INTEGER PRIMARY KEY CHECK (id = 1), meta BLOB NOT NULL, data BLOB NOT NULL);",
        )
        .map_err(|error| ClusterError::Unavailable(format!("raft db schema: {error}")))?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn get_meta(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let conn = self.lock();
        conn.query_row(
            "SELECT value FROM raft_meta WHERE key = ?1",
            params![key],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()
        .map_err(io::Error::other)
    }

    fn set_meta(&self, key: &str, value: &[u8]) -> io::Result<()> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO raft_meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )
        .map_err(io::Error::other)?;
        Ok(())
    }
}

fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    bincode::serialize(value).map_err(io::Error::other)
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> io::Result<T> {
    bincode::deserialize(bytes).map_err(|error| {
        io::Error::other(format!(
            "decode {} ({} bytes): {error}",
            std::any::type_name::<T>(),
            bytes.len()
        ))
    })
}

/// The shape of [`AppState`] before the committed `removed` set was added.
///
/// Used only to read a Raft snapshot written by an older binary; it is never
/// written back.
#[derive(Deserialize)]
struct LegacyAppState {
    instances: BTreeMap<InstanceId, ControlState>,
}

/// Decodes an [`AppState`] snapshot, accepting the pre-`removed` layout.
///
/// `#[serde(default)]` on `removed` covers self-describing formats, but bincode
/// is positional: it hands the derived visitor exactly `fields.len()` elements
/// and an old snapshot simply runs out of bytes, which is an I/O error rather
/// than a "missing field". Retrying with the one-field legacy shape keeps an
/// existing `raft.sqlite3` readable across the upgrade.
fn decode_app_state(bytes: &[u8]) -> io::Result<AppState> {
    match bincode::deserialize::<AppState>(bytes) {
        Ok(state) => Ok(state),
        Err(error) => bincode::deserialize::<LegacyAppState>(bytes)
            .map(|legacy| AppState {
                instances: legacy.instances,
                removed: BTreeSet::new(),
            })
            .map_err(|_| io::Error::other(error)),
    }
}

/// SQLite-backed Raft log + vote storage.
#[derive(Clone)]
pub struct LogStore {
    db: RaftDb,
}

impl LogStore {
    /// Wraps a Raft database.
    pub fn new(db: RaftDb) -> Self {
        Self { db }
    }

    fn get_meta<T: for<'de> Deserialize<'de>>(&self, key: &str) -> io::Result<Option<T>> {
        match self.db.get_meta(key)? {
            Some(bytes) => Ok(Some(decode(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Reads a key whose stored value is itself an `Option<T>` (for example
    /// `committed` / `purged` log ids).
    fn get_meta_opt<T: for<'de> Deserialize<'de>>(&self, key: &str) -> io::Result<Option<T>> {
        match self.db.get_meta(key)? {
            Some(bytes) => decode(&bytes),
            None => Ok(None),
        }
    }

    fn set_meta<T: Serialize>(&self, key: &str, value: &T) -> io::Result<()> {
        self.db.set_meta(key, &encode(value)?)
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + std::fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<EntryOf<TypeConfig>>> {
        use std::ops::Bound;
        let start = match range.start_bound() {
            Bound::Included(index) => *index as i64,
            Bound::Excluded(index) => (*index as i64).saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(index) => (*index as i64).saturating_add(1),
            Bound::Excluded(index) => *index as i64,
            Bound::Unbounded => i64::MAX,
        };
        let conn = self.db.lock();
        let mut stmt = conn
            .prepare("SELECT entry FROM raft_log WHERE idx >= ?1 AND idx < ?2 ORDER BY idx")
            .map_err(io::Error::other)?;
        let rows = stmt
            .query_map(params![start, end], |row| row.get::<_, Vec<u8>>(0))
            .map_err(io::Error::other)?;
        let mut entries = Vec::new();
        for row in rows {
            let bytes = row.map_err(io::Error::other)?;
            entries.push(decode(&bytes)?);
        }
        Ok(entries)
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<TypeConfig>>> {
        self.get_meta("vote")
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = LogStore;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let last_purged: Option<LogIdOf<TypeConfig>> = self.get_meta_opt("purged")?;
        let last: Option<(i64, Vec<u8>)> = {
            let conn = self.db.lock();
            conn.query_row(
                "SELECT idx, entry FROM raft_log ORDER BY idx DESC LIMIT 1",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
            .optional()
            .map_err(io::Error::other)?
        };
        let last_log_id = match last {
            Some((_, bytes)) => {
                let entry: EntryOf<TypeConfig> = decode(&bytes)?;
                Some(entry.log_id)
            }
            None => last_purged.clone(),
        };
        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> io::Result<()> {
        self.set_meta("vote", vote)
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<TypeConfig>>) -> io::Result<()> {
        self.set_meta("committed", &committed)
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<TypeConfig>>> {
        self.get_meta_opt("committed")
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + Send,
        I::IntoIter: Send,
    {
        let result = (|| -> io::Result<()> {
            let mut conn = self.db.lock();
            let tx = conn.transaction().map_err(io::Error::other)?;
            for entry in entries {
                let index = i64::try_from(entry.log_id.index)
                    .map_err(|_| io::Error::other("log index overflow"))?;
                let bytes = encode(&entry)?;
                tx.execute(
                    "INSERT INTO raft_log (idx, entry) VALUES (?1, ?2)
                     ON CONFLICT(idx) DO UPDATE SET entry = excluded.entry",
                    params![index, bytes],
                )
                .map_err(io::Error::other)?;
            }
            tx.commit().map_err(io::Error::other)?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(error) => {
                let kind = error.kind();
                let message = error.to_string();
                callback.io_completed(Err(io::Error::new(kind, message.clone())));
                Err(io::Error::new(kind, message))
            }
        }
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<TypeConfig>>) -> io::Result<()> {
        let conn = self.db.lock();
        match last_log_id {
            Some(log_id) => {
                conn.execute(
                    "DELETE FROM raft_log WHERE idx > ?1",
                    params![log_id.index as i64],
                )
                .map_err(io::Error::other)?;
            }
            None => {
                conn.execute("DELETE FROM raft_log", [])
                    .map_err(io::Error::other)?;
            }
        }
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> io::Result<()> {
        // Keep both the log deletion and the purged marker in one transaction
        // without re-locking `self.db` (which would self-deadlock).
        let mut conn = self.db.lock();
        let tx = conn.transaction().map_err(io::Error::other)?;
        tx.execute(
            "DELETE FROM raft_log WHERE idx <= ?1",
            params![log_id.index as i64],
        )
        .map_err(io::Error::other)?;
        tx.execute(
            "INSERT INTO raft_meta (key, value) VALUES ('purged', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![encode(&Some(log_id))?],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        Ok(())
    }
}

/// Snapshot builder for the control state machine.
pub struct SnapshotBuilder {
    store: StateMachineStore,
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<TypeConfig, Vec<u8>>> {
        self.store.build_snapshot().await
    }
}

/// SQLite-backed state machine for control state.
#[derive(Clone)]
pub struct StateMachineStore {
    db: RaftDb,
    state: Arc<Mutex<AppState>>,
    applied: Arc<Mutex<Option<LogIdOf<TypeConfig>>>>,
    membership: Arc<Mutex<StoredMembershipOf<TypeConfig>>>,
}

impl StateMachineStore {
    /// Opens the state machine over an already-open Raft database.
    pub fn new(db: RaftDb) -> Result<Self, ClusterError> {
        let state: AppState = match db
            .get_meta("app_state")
            .map_err(|error| ClusterError::Unavailable(format!("read app state: {error}")))?
        {
            Some(bytes) => decode_app_state(&bytes)
                .map_err(|error| ClusterError::Unavailable(format!("decode app state: {error}")))?,
            None => AppState::default(),
        };
        let applied = match db
            .get_meta("applied")
            .map_err(|error| ClusterError::Unavailable(format!("read applied log: {error}")))?
        {
            Some(bytes) => bincode::deserialize(&bytes).map_err(|error| {
                ClusterError::Unavailable(format!("decode applied log: {error}"))
            })?,
            None => None,
        };
        let membership = match db
            .get_meta("membership")
            .map_err(|error| ClusterError::Unavailable(format!("read membership: {error}")))?
        {
            Some(bytes) => bincode::deserialize(&bytes).map_err(|error| {
                ClusterError::Unavailable(format!("decode membership: {error}"))
            })?,
            None => StoredMembershipOf::<TypeConfig>::default(),
        };
        Ok(Self {
            db,
            state: Arc::new(Mutex::new(state)),
            applied: Arc::new(Mutex::new(applied)),
            membership: Arc::new(Mutex::new(membership)),
        })
    }

    /// Reads the control state of an instance (caller ensures linearizability
    /// through Raft before calling).
    pub fn control_state(&self, instance: &InstanceId) -> Option<ControlState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .instances
            .get(instance)
            .cloned()
    }

    /// Returns all instances with committed control records.
    pub fn instances(&self) -> Vec<InstanceId> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .instances
            .keys()
            .cloned()
            .collect()
    }

    /// Whether `node_id` is in the committed removed set.
    ///
    /// The set is only published after the entry that changed it committed and
    /// was applied, so this reads committed state (callers that must not see a
    /// stale view still take a linearizable read first).
    pub fn is_removed(&self, node_id: &str) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .removed
            .contains(node_id)
    }

    async fn build_snapshot(&self) -> io::Result<SnapshotOf<TypeConfig, Vec<u8>>> {
        // Take a single consistent cut under the DB lock: apply/install also
        // acquire the DB lock first, so state, applied id and membership cannot
        // be observed mid-transition.
        let conn = self.db.lock();
        let mut state_guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut applied_guard = self.applied.lock().unwrap_or_else(|e| e.into_inner());
        let mut membership_guard = self.membership.lock().unwrap_or_else(|e| e.into_inner());
        let state_bytes = encode(&*state_guard)?;
        let meta = SnapshotMeta {
            last_log_id: applied_guard.clone(),
            last_membership: membership_guard.clone(),
        };
        let snapshot = Snapshot {
            meta: meta.clone(),
            snapshot: state_bytes.clone(),
        };
        conn.execute(
            "INSERT INTO raft_snapshot (id, meta, data) VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET meta = excluded.meta, data = excluded.data",
            params![encode(&meta)?, state_bytes],
        )
        .map_err(io::Error::other)?;
        let _ = (
            &mut *state_guard,
            &mut *applied_guard,
            &mut *membership_guard,
        );
        Ok(snapshot)
    }
}

impl RaftStateMachine<TypeConfig> for StateMachineStore {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = SnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>)> {
        let applied = self
            .applied
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let membership = self
            .membership
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Ok((applied, membership))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> io::Result<()>
    where
        Strm: futures_util::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + Send,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let log_id = entry.log_id.clone();
            let new_membership_payload = entry.get_membership();
            // Compute on a clone and persist state + applied + membership in
            // one SQLite transaction; only publish to memory after commit.
            let (new_state, response) = {
                let mut conn = self.db.lock();
                let tx = conn.transaction().map_err(io::Error::other)?;
                let mut state_guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                let mut new_state = state_guard.clone();
                let response = match &entry.payload {
                    openraft::EntryPayload::Normal(command) => ControlResponse {
                        result: new_state.apply(command.clone()),
                    },
                    openraft::EntryPayload::Membership(_) | openraft::EntryPayload::Blank => {
                        ControlResponse {
                            result: Ok(ControlReply::Unit),
                        }
                    }
                };
                let new_membership = if let Some(membership) = new_membership_payload {
                    StoredMembershipOf::<TypeConfig>::new(Some(log_id.clone()), membership)
                } else {
                    self.membership
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .clone()
                };
                let state_bytes = encode(&new_state)?;
                let applied_bytes = encode(&Some(log_id.clone()))?;
                let membership_bytes = encode(&new_membership)?;
                for (key, value) in [
                    ("app_state", state_bytes),
                    ("applied", applied_bytes),
                    ("membership", membership_bytes),
                ] {
                    tx.execute(
                        "INSERT INTO raft_meta (key, value) VALUES (?1, ?2)
                         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        params![key, value],
                    )
                    .map_err(io::Error::other)?;
                }
                tx.commit().map_err(io::Error::other)?;
                *state_guard = new_state.clone();
                *self.applied.lock().unwrap_or_else(|e| e.into_inner()) = Some(log_id.clone());
                *self.membership.lock().unwrap_or_else(|e| e.into_inner()) = new_membership;
                (new_state, response)
            };
            let _ = new_state;
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<TypeConfig, Vec<u8>>>> {
        let row: Option<(Vec<u8>, Vec<u8>)> = {
            let conn = self.db.lock();
            conn.query_row(
                "SELECT meta, data FROM raft_snapshot WHERE id = 1",
                [],
                |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
            .optional()
            .map_err(io::Error::other)?
        };
        match row {
            Some((meta_bytes, data)) => {
                let meta: SnapshotMetaOf<TypeConfig> = decode(&meta_bytes)?;
                Ok(Some(Snapshot {
                    meta,
                    snapshot: data,
                }))
            }
            None => Ok(None),
        }
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        SnapshotBuilder {
            store: self.clone(),
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> io::Result<()> {
        let new_state: AppState = decode_app_state(&snapshot)?;
        let mut conn = self.db.lock();
        let tx = conn.transaction().map_err(io::Error::other)?;
        let state_bytes = encode(&new_state)?;
        let applied_bytes = encode(&meta.last_log_id)?;
        let membership_bytes = encode(&meta.last_membership)?;
        let meta_bytes = encode(meta)?;
        for (key, value) in [
            ("app_state", state_bytes.clone()),
            ("applied", applied_bytes),
            ("membership", membership_bytes),
        ] {
            tx.execute(
                "INSERT INTO raft_meta (key, value) VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![key, value],
            )
            .map_err(io::Error::other)?;
        }
        tx.execute(
            "INSERT INTO raft_snapshot (id, meta, data) VALUES (1, ?1, ?2)
             ON CONFLICT(id) DO UPDATE SET meta = excluded.meta, data = excluded.data",
            params![meta_bytes, state_bytes],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = new_state;
        *self.applied.lock().unwrap_or_else(|e| e.into_inner()) = meta.last_log_id.clone();
        *self.membership.lock().unwrap_or_else(|e| e.into_inner()) = meta.last_membership.clone();
        Ok(())
    }
}

/// Network factory that sends Raft RPCs over the Iroh control ALPN.
pub struct RaftNetworkFactory {
    transport: Arc<Transport>,
}

impl RaftNetworkFactory {
    /// Creates a factory over the shared transport.
    pub fn new(transport: Arc<Transport>) -> Self {
        Self { transport }
    }
}

/// One Raft peer connection (stateless; opens a stream per RPC).
pub struct RaftNetwork {
    transport: Arc<Transport>,
    target: NodeId,
    /// Durable transport address for `target`, taken from the Raft
    /// `BasicNode`. Raft stores this with the voter set, so it survives a
    /// restart of a dynamically joined node even when the in-memory
    /// `PeerDirectory` was rebuilt from `--cluster-peer` alone.
    target_addr: Option<EndpointAddr>,
}

impl openraft::RaftNetworkFactory<TypeConfig> for RaftNetworkFactory {
    type Network = RaftNetwork;

    async fn new_client(&mut self, target: RaftNodeId, node: &BasicNode) -> Self::Network {
        RaftNetwork {
            transport: Arc::clone(&self.transport),
            // A Raft node id that is not a valid domain `NodeId` is a
            // protocol error, not something to paper over: silently mapping it
            // to a placeholder would make every RPC to that peer fail with a
            // confusing "unknown peer" instead of surfacing the corruption.
            target: NodeId::new(target.clone()).unwrap_or_else(|_| {
                tracing::error!(
                    raft_node_id = %target,
                    "raft node id is not a valid domain node id; RPCs to it will fail"
                );
                NodeId::new("raft-node-id-invalid").expect("static placeholder is a valid node id")
            }),
            target_addr: crate::transport::endpoint_addr_from_id(&node.addr).ok(),
        }
    }
}

impl RaftNetwork {
    async fn send<R: for<'de> Deserialize<'de>>(
        &self,
        request: RaftWireRpc,
    ) -> Result<R, RpcCallError> {
        self.transport
            .call_with_addr(
                &self.target,
                self.target_addr.clone(),
                ALPN_CONTROL,
                &crate::cluster::ControlRequest::Raft(request),
            )
            .await
    }
}

impl RaftNetworkV2<TypeConfig> for RaftNetwork {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, openraft::error::RPCError<TypeConfig>> {
        let request = RaftWireRpc::Append(rpc);
        let timeout = option.hard_ttl();
        let result = tokio::time::timeout(timeout, self.send::<WireAppendResult>(request)).await;
        match result {
            Ok(Ok(WireAppendResult { result })) => Ok(result.map_err(Into::into)),
            Ok(Err(error)) => Err(unreachable(error.message)),
            Err(_) => Err(unreachable("append_entries timed out".to_owned())),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, openraft::error::RPCError<TypeConfig>> {
        let request = RaftWireRpc::Vote(rpc);
        let timeout = option.hard_ttl();
        let result = tokio::time::timeout(timeout, self.send::<WireVoteResponse>(request)).await;
        match result {
            Ok(Ok(response)) => Ok(response.response),
            Ok(Err(error)) => Err(unreachable(error.message)),
            Err(_) => Err(unreachable("vote rpc timed out".to_owned())),
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, openraft::error::RPCError<TypeConfig>> {
        let request = RaftWireRpc::PreVote(rpc);
        let timeout = option.hard_ttl();
        let result = tokio::time::timeout(timeout, self.send::<WireVoteResponse>(request)).await;
        match result {
            Ok(Ok(response)) => Ok(response.response),
            Ok(Err(error)) => Err(unreachable(error.message)),
            Err(_) => Err(unreachable("vote rpc timed out".to_owned())),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Vec<u8>>,
        _cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, openraft::error::StreamingError<TypeConfig>> {
        let request = RaftWireRpc::InstallSnapshot(WireInstallSnapshot {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot,
        });
        let timeout = option.hard_ttl();
        let result =
            tokio::time::timeout(timeout, self.send::<WireSnapshotResponse>(request)).await;
        match result {
            Ok(Ok(response)) => Ok(response.response),
            Ok(Err(error)) => Err(openraft::error::StreamingError::Unreachable(
                Unreachable::new(&openraft::AnyError::error(error.message)),
            )),
            Err(_) => Err(openraft::error::StreamingError::Unreachable(
                Unreachable::new(&openraft::AnyError::error("snapshot rpc timed out")),
            )),
        }
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, openraft::error::RPCError<TypeConfig>> {
        let request = RaftWireRpc::TransferLeader(req);
        match self.send::<WireTransferLeaderResponse>(request).await {
            Ok(response) => Ok(response.response),
            Err(error) => Err(unreachable(error.message)),
        }
    }
}

fn unreachable(message: String) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(&openraft::AnyError::error(message)))
}

/// Wire envelope for Raft RPCs on the control ALPN.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftWireRpc {
    /// AppendEntries.
    Append(AppendEntriesRequest<TypeConfig>),
    /// RequestVote.
    Vote(VoteRequest<TypeConfig>),
    /// Pre-Vote.
    PreVote(VoteRequest<TypeConfig>),
    /// Install snapshot.
    InstallSnapshot(WireInstallSnapshot),
    /// Leadership transfer notification.
    TransferLeader(TransferLeaderRequest<TypeConfig>),
}

/// Serializable snapshot request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireInstallSnapshot {
    /// Leader vote.
    pub vote: VoteOf<TypeConfig>,
    /// Snapshot metadata.
    pub meta: SnapshotMetaOf<TypeConfig>,
    /// Serialized application state.
    pub data: Vec<u8>,
}

/// Serializable AppendEntries result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireAppendResult {
    /// Result without conflict hints.
    pub result: Result<Option<LogIdOf<TypeConfig>>, StreamAppendError<TypeConfig>>,
}

/// Serializable Vote response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireVoteResponse {
    /// Vote response.
    pub response: VoteResponse<TypeConfig>,
}

/// Serializable Snapshot response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireSnapshotResponse {
    /// Snapshot response.
    pub response: SnapshotResponse<TypeConfig>,
}

/// Serializable TransferLeader response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireTransferLeaderResponse {
    /// Transfer response.
    pub response: TransferLeaderResponse<TypeConfig>,
}

/// Application state machine wrapper re-exported for the cluster.
pub type RaftHandle = Raft<TypeConfig, StateMachineStore>;

/// Raft heartbeat and election timing, in milliseconds.
///
/// These were fixed constants, which leaves no way to trade faster failover
/// against spurious elections on a loaded host or a high-latency link. The
/// defaults are the values that were hardcoded before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftTiming {
    /// Interval between leader heartbeats.
    pub heartbeat_interval_ms: u64,
    /// Lower bound of the randomised election timeout.
    pub election_timeout_min_ms: u64,
    /// Upper bound of the randomised election timeout.
    pub election_timeout_max_ms: u64,
}

impl Default for RaftTiming {
    fn default() -> Self {
        Self {
            heartbeat_interval_ms: 100,
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
        }
    }
}

/// Helper for building the validated OpenRaft configuration.
pub fn raft_config(
    snapshot_logs: Option<u64>,
    timing: RaftTiming,
) -> Result<Arc<Config>, ClusterError> {
    let mut config = Config {
        cluster_name: "systemw".to_owned(),
        heartbeat_interval: timing.heartbeat_interval_ms,
        election_timeout_min: timing.election_timeout_min_ms,
        election_timeout_max: timing.election_timeout_max_ms,
        enable_tick: true,
        enable_heartbeat: true,
        enable_elect: true,
        enable_pre_vote: Some(true),
        ..Config::default()
    };
    if let Some(logs) = snapshot_logs {
        config.snapshot_policy = openraft::SnapshotPolicy::LogsSinceLast(logs);
    }
    config
        .validate()
        .map(Arc::new)
        .map_err(|error| ClusterError::InvalidState(format!("raft config: {error}")))
}

/// Builds a Raft node id string from a domain node id.
pub fn raft_id(node: &NodeId) -> RaftNodeId {
    node.as_str().to_owned()
}

/// Decodes a domain node id from a Raft node id.
pub fn node_from_raft(id: &str) -> Result<NodeId, ClusterError> {
    NodeId::new(id)
        .map_err(|error| ClusterError::InvalidState(format!("invalid node id `{id}`: {error}")))
}

/// Boxed result alias for the log-backed Raft client errors.
pub type ClientWriteResult = Result<
    openraft::raft::ClientWriteResponse<TypeConfig>,
    RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
>;

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::type_config::alias::MembershipOf;

    #[test]
    fn raft_timing_is_applied_to_the_validated_config() {
        // Defaults must reproduce the constants that were hardcoded before the
        // timing became configurable.
        let default = raft_config(None, RaftTiming::default()).unwrap();
        assert_eq!(default.heartbeat_interval, 100);
        assert_eq!(default.election_timeout_min, 300);
        assert_eq!(default.election_timeout_max, 600);

        let tuned = raft_config(
            None,
            RaftTiming {
                heartbeat_interval_ms: 250,
                election_timeout_min_ms: 1_500,
                election_timeout_max_ms: 3_000,
            },
        )
        .unwrap();
        assert_eq!(tuned.heartbeat_interval, 250);
        assert_eq!(tuned.election_timeout_min, 1_500);
        assert_eq!(tuned.election_timeout_max, 3_000);
    }

    #[test]
    fn vote_request_bincode_roundtrip() {
        let vote = VoteOf::<TypeConfig>::new_committed(1u64, "node-a".to_owned());
        let req = VoteRequest::<TypeConfig>::new(vote, None);
        let bytes = bincode::serialize(&req).unwrap();
        eprintln!("bytes: {bytes:?}");
        let back: VoteRequest<TypeConfig> = bincode::deserialize(&bytes).unwrap();
        assert_eq!(back.vote.leader_id().node_id, "node-a");

        use openraft::vote::RaftLeaderId;
        let leader = openraft::impls::leader_id_adv::LeaderId::new(0u64, "node-a".to_owned());
        let log_id = openraft::LogId::new(leader, 2);
        let req = VoteRequest::<TypeConfig>::new(
            VoteOf::<TypeConfig>::new(0u64, "node-a".to_owned()),
            Some(log_id),
        );
        let bytes = bincode::serialize(&req).unwrap();
        eprintln!("some bytes: {bytes:?}");
        let back: VoteRequest<TypeConfig> = bincode::deserialize(&bytes).unwrap();
        assert!(back.last_log_id.is_some());
    }

    #[test]
    fn raft_entry_bincode_roundtrip() {
        use openraft::vote::RaftLeaderId;
        let leader = openraft::impls::leader_id_adv::LeaderId::new(1u64, "node-a".to_owned());
        let log_id = openraft::LogId::new(leader, 1);
        let cmd = ControlCommand::EnsureInitialOwner {
            instance: InstanceId::parse("mote").unwrap(),
            owner: NodeId::new("node-a").unwrap(),
            active: ActiveMembership::new([NodeId::new("node-a").unwrap()]).unwrap(),
            control_now: UnixMicros::new(5),
            lease_ttl_micros: 10,
        };
        let entry = EntryOf::<TypeConfig>::new(log_id.clone(), openraft::EntryPayload::Normal(cmd));
        let bytes = bincode::serialize(&entry).unwrap();
        let back: EntryOf<TypeConfig> = bincode::deserialize(&bytes).unwrap();
        assert_eq!(back.log_id.index, 1);

        let membership = MembershipOf::<TypeConfig>::new_with_defaults(
            vec![std::collections::BTreeSet::from(["node-a".to_owned()])],
            ["node-a".to_owned()],
        );
        let entry =
            EntryOf::<TypeConfig>::new(log_id, openraft::EntryPayload::Membership(membership));
        let bytes = bincode::serialize(&entry).unwrap();
        let _: EntryOf<TypeConfig> = bincode::deserialize(&bytes).unwrap();
    }

    #[tokio::test]
    async fn log_store_purge_does_not_deadlock() {
        use openraft::vote::RaftLeaderId;
        let dir = tempfile::tempdir().unwrap();
        let db = RaftDb::open(dir.path().join("raft.sqlite3")).unwrap();
        let mut log = LogStore::new(db);
        let leader = openraft::impls::leader_id_adv::LeaderId::new(1u64, "node-a".to_owned());
        let log_id = openraft::LogId::new(leader, 1);
        let purged = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            RaftLogStorage::<TypeConfig>::purge(&mut log, log_id),
        )
        .await
        .expect("purge must not deadlock");
        purged.unwrap();
        let state = RaftLogStorage::<TypeConfig>::get_log_state(&mut log)
            .await
            .unwrap();
        assert_eq!(state.last_purged_log_id, state.last_log_id);
    }

    #[tokio::test]
    async fn state_machine_snapshot_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let db = RaftDb::open(dir.path().join("raft-a.sqlite3")).unwrap();
        let mut sm = StateMachineStore::new(db).unwrap();
        let mut builder = sm.get_snapshot_builder().await;
        let snapshot = builder.build_snapshot().await.unwrap();
        let current = sm.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(current.snapshot, snapshot.snapshot);

        let db2 = RaftDb::open(dir.path().join("raft-b.sqlite3")).unwrap();
        let mut fresh = StateMachineStore::new(db2).unwrap();
        fresh
            .install_snapshot(&snapshot.meta, snapshot.snapshot.clone())
            .await
            .unwrap();
        let (applied, membership) = fresh.applied_state().await.unwrap();
        assert_eq!(applied, snapshot.meta.last_log_id);
        assert_eq!(membership, snapshot.meta.last_membership);
        let restored = fresh.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(restored.snapshot, snapshot.snapshot);
    }

    #[test]
    fn control_command_bincode_roundtrip() {
        let cmd = ControlCommand::EnsureInitialOwner {
            instance: InstanceId::parse("mote").unwrap(),
            owner: NodeId::new("node-a").unwrap(),
            active: ActiveMembership::new([NodeId::new("node-a").unwrap()]).unwrap(),
            control_now: UnixMicros::new(5),
            lease_ttl_micros: 10,
        };
        let bytes = bincode::serialize(&cmd).unwrap();
        let _: ControlCommand = bincode::deserialize(&bytes).unwrap();

        // `ForceTakeover` is appended last so the bincode tag of every earlier
        // variant is unchanged; a `RemoveMember` entry persisted by an older
        // binary must still decode as `RemoveMember`.
        let removed = ControlCommand::RemoveMember {
            node_id: NodeId::new("node-a").unwrap(),
        };
        let bytes = bincode::serialize(&removed).unwrap();
        assert!(matches!(
            bincode::deserialize::<ControlCommand>(&bytes).unwrap(),
            ControlCommand::RemoveMember { .. }
        ));

        let force = ControlCommand::ForceTakeover {
            instance: InstanceId::parse("mote").unwrap(),
            new_owner: NodeId::new("node-b").unwrap(),
            active: ActiveMembership::new([NodeId::new("node-b").unwrap()]).unwrap(),
            observed: CommittedControl::initial(NodeId::new("node-a").unwrap(), UnixMicros::new(7)),
            control_now: UnixMicros::new(8),
            lease_ttl_micros: 9,
        };
        let bytes = bincode::serialize(&force).unwrap();
        match bincode::deserialize::<ControlCommand>(&bytes).unwrap() {
            ControlCommand::ForceTakeover {
                instance,
                new_owner,
                control_now,
                lease_ttl_micros,
                ..
            } => {
                assert_eq!(instance, InstanceId::parse("mote").unwrap());
                assert_eq!(new_owner, NodeId::new("node-b").unwrap());
                assert_eq!(control_now, UnixMicros::new(8));
                assert_eq!(lease_ttl_micros, 9);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn a_pre_removed_set_snapshot_still_decodes() {
        // Exactly the bytes an older binary wrote: an `AppState` with only the
        // `instances` field. The upgrade must read it back rather than refuse
        // to start on an existing `raft.sqlite3`.
        // A one-field struct encodes exactly like its field in bincode, so an
        // empty `instances` map is byte-for-byte the old `AppState`.
        let bytes = bincode::serialize(&BTreeMap::<InstanceId, ControlState>::new()).unwrap();
        // `#[serde(default)]` alone is not enough for bincode: the derived
        // visitor treats the missing trailing field as an I/O error.
        assert!(bincode::deserialize::<AppState>(&bytes).is_err());
        let decoded = decode_app_state(&bytes).unwrap();
        assert!(decoded.instances.is_empty());
        assert!(decoded.removed.is_empty());
    }

    #[test]
    fn removed_members_survive_a_state_machine_roundtrip() {
        let mut state = AppState::default();
        let removed = NodeId::new("node-b").unwrap();
        state
            .apply(ControlCommand::RemoveMember {
                node_id: removed.clone(),
            })
            .unwrap();
        // Re-removing is idempotent.
        state
            .apply(ControlCommand::RemoveMember {
                node_id: removed.clone(),
            })
            .unwrap();
        let bytes = encode(&state).unwrap();
        let restored = decode_app_state(&bytes).unwrap();
        assert!(restored.removed.contains(removed.as_str()));
        // An explicit re-add is the only way back out.
        let mut restored = restored;
        restored
            .apply(ControlCommand::ReinstateMember {
                node_id: removed.clone(),
            })
            .unwrap();
        assert!(!restored.removed.contains(removed.as_str()));
    }
}
