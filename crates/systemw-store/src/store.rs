//! SQLite connection, migrations, and repositories.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use rand::RngCore;
use rand::rngs::OsRng;
use rusqlite::{Connection, OptionalExtension, params};
use systemw_domain::{
    AlarmUpdate, AppId, CommittedControl, ConsistencyPolicy, Epoch, InstanceId, KvDelta,
    KvMutation, NodeId, UnixMicros,
};

use crate::migrations::MIGRATIONS;

/// Latest schema version understood by this build.
pub const LATEST_SCHEMA_VERSION: u32 = MIGRATIONS.len() as u32;

/// Settings key holding the durable node id (`node.id`).
pub const NODE_ID_SETTING_KEY: &str = "node.id";

/// Settings key holding the durable node type (`node.type`).
pub const NODE_TYPE_SETTING_KEY: &str = "node.type";

/// Store-level errors.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// SQLite failure.
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// The database was created by a newer binary.
    #[error("database schema version {found} is newer than supported version {supported}")]
    SchemaTooNew {
        /// Version found in the database.
        found: u32,
        /// Version supported by this build.
        supported: u32,
    },
    /// A checkpoint carried an epoch older than the committed one.
    #[error("stale epoch {given} for instance {instance_id}: committed epoch is {current}")]
    StaleEpoch {
        /// Instance being updated.
        instance_id: String,
        /// Epoch already committed in the store.
        current: u64,
        /// Epoch supplied by the stale writer.
        given: u64,
    },
    /// A checkpoint carried an epoch newer than the committed control state.
    #[error(
        "epoch {given} for instance {instance_id} is not committed (committed control epoch is {committed})"
    )]
    EpochNotCommitted {
        /// Instance being updated.
        instance_id: String,
        /// Committed control-plane epoch.
        committed: u64,
        /// Epoch supplied by the caller.
        given: u64,
    },
    /// A checkpoint tried to move `kv_seq` backwards or not advance it.
    #[error("kv_seq regression for instance {instance_id}: committed {current}, given {given}")]
    SequenceRegression {
        /// Instance being updated.
        instance_id: String,
        /// Current committed sequence.
        current: u64,
        /// Sequence supplied by the checkpoint.
        given: u64,
    },
    /// Owner changed without advancing the epoch.
    #[error("owner change for instance {instance_id} without an epoch bump: {current} -> {given}")]
    OwnerChangedWithoutEpoch {
        /// Instance being updated.
        instance_id: String,
        /// Current committed owner.
        current: String,
        /// Attempted new owner.
        given: String,
    },
    /// Stored data or an argument could not be represented.
    #[error("invalid store data: {0}")]
    InvalidData(String),
    /// A capability baseline was saved without a matching approval row.
    #[error(
        "capability baseline for instance {instance_id} with fingerprint {fingerprint} has no approval record"
    )]
    MissingCapabilityApproval {
        /// Instance whose baseline was rejected.
        instance_id: String,
        /// Capability fingerprint that lacks an approval.
        fingerprint: String,
    },
}

/// Committed KV sequence / epoch metadata for an instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvMeta {
    /// Last committed checkpoint sequence.
    pub kv_seq: u64,
    /// Epoch under which the committed cut was produced.
    pub epoch: Epoch,
}

/// Persisted App revision metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppRevisionRecord {
    /// App identifier.
    pub app_id: AppId,
    /// Content-addressed revision identifier (e.g. `sha256:...`).
    pub revision_id: String,
    /// Raw `systemw-app.toml` used to build the revision.
    pub manifest_toml: String,
    /// Relative path of the `.wasm` artifact.
    pub wasm_path: String,
    /// Digest of the `.wasm` artifact.
    pub wasm_digest: String,
    /// Optional digest of static assets.
    pub assets_digest: Option<String>,
    /// Creation timestamp in Unix microseconds.
    pub created_at_micros: i64,
}

/// Persisted Instance definition metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceRecord {
    /// Instance identifier.
    pub instance_id: InstanceId,
    /// Referenced App identifier.
    pub app_id: AppId,
    /// Pinned App revision, or `None` to follow the latest revision.
    pub app_revision_id: Option<String>,
    /// Raw `instance.toml`.
    pub manifest_toml: String,
    /// Effective consistency policy.
    pub consistency: ConsistencyPolicy,
    /// Application timestamp in Unix microseconds.
    pub applied_at_micros: i64,
}

/// Baseline effective capability JSON for approval diffs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceCapabilitiesRecord {
    /// Instance identifier.
    pub instance_id: InstanceId,
    /// Fingerprint of the effective set.
    pub fingerprint: String,
    /// Canonical JSON of the effective capability set (opaque to the store).
    pub capabilities_json: String,
    /// Update timestamp in Unix microseconds.
    pub updated_at_micros: i64,
}

/// One persisted instance log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredLog {
    /// Timestamp in Unix microseconds.
    pub timestamp_micros: i64,
    /// Severity label.
    pub level: String,
    /// Log message.
    pub message: String,
}

/// Persisted owner approval for one instance's effective capability set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityApprovalRecord {
    /// Instance the approval belongs to.
    pub instance_id: InstanceId,
    /// Referenced App identifier.
    pub app_id: AppId,
    /// Pinned App revision, or `None` for latest-following.
    pub app_revision_id: Option<String>,
    /// Digest of the approved effective capability requirements.
    pub capability_fingerprint: String,
    /// Owner identity that granted the approval.
    pub approved_by: String,
    /// Approval timestamp in Unix microseconds.
    pub approved_at_micros: i64,
}

/// SQLite-backed local store.
pub struct Store {
    conn: Connection,
    master_key: [u8; 32],
}

fn u64_to_i64(value: u64, what: &str) -> Result<i64, StoreError> {
    i64::try_from(value)
        .map_err(|_| StoreError::InvalidData(format!("{what} value {value} exceeds i64")))
}

fn i64_to_u64(value: i64, what: &str) -> Result<u64, StoreError> {
    u64::try_from(value)
        .map_err(|_| StoreError::InvalidData(format!("{what} value {value} is negative")))
}

fn parse_epoch(value: i64) -> Result<Epoch, StoreError> {
    let raw = i64_to_u64(value, "epoch")?;
    Epoch::new(raw).map_err(|err| StoreError::InvalidData(format!("invalid stored epoch: {err}")))
}

fn parse_node_id(value: String, what: &str) -> Result<NodeId, StoreError> {
    NodeId::new(value).map_err(|err| StoreError::InvalidData(format!("{what}: {err}")))
}

impl Store {
    /// Opens (or creates) the store at `path`, applies pragmas, and migrates.
    ///
    /// A node-local 256-bit Secret Store master key is loaded from (or
    /// created as) `<db>.key` with mode `0600` beside the database.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        let conn = Connection::open(path)?;
        let master_key = load_or_create_master_key(path)?;
        Self::from_connection(conn, master_key)
    }

    /// Opens an in-memory store with an ephemeral random master key.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        let mut master_key = [0u8; 32];
        OsRng.fill_bytes(&mut master_key);
        Self::from_connection(conn, master_key)
    }

    /// Opens a store with an explicit master key (tests/key-provider hooks).
    pub fn open_with_key(path: impl AsRef<Path>, master_key: [u8; 32]) -> Result<Self, StoreError> {
        let conn = Connection::open(path)?;
        Self::from_connection(conn, master_key)
    }

    fn from_connection(conn: Connection, master_key: [u8; 32]) -> Result<Self, StoreError> {
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        // WAL improves concurrency with a separate read-only inspection path;
        // in-memory databases simply report "memory".
        conn.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))?;
        // WAL defaults to `synchronous = NORMAL`, which can lose the most
        // recent commits on power loss. This database is the authoritative
        // local cut for KV, alarms, and control records, so a committed
        // checkpoint must survive a crash. The Raft log database makes the
        // same choice (see `systemw-cluster`'s `RaftDb::open`).
        conn.pragma_update(None, "synchronous", "FULL")?;
        let mut store = Self { conn, master_key };
        store.migrate()?;
        Ok(store)
    }

    fn migrate(&mut self) -> Result<(), StoreError> {
        let version: u32 = self
            .conn
            .pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version > LATEST_SCHEMA_VERSION {
            return Err(StoreError::SchemaTooNew {
                found: version,
                supported: LATEST_SCHEMA_VERSION,
            });
        }
        if version == LATEST_SCHEMA_VERSION {
            return Ok(());
        }
        for (index, sql) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            let tx = self.conn.transaction()?;
            tx.execute_batch(sql)?;
            tx.pragma_update(None, "user_version", (index + 1) as u32)?;
            tx.commit()?;
        }
        Ok(())
    }

    /// Current schema version.
    pub fn schema_version(&self) -> Result<u32, StoreError> {
        Ok(self
            .conn
            .pragma_query_value(None, "user_version", |row| row.get(0))?)
    }

    /// Whether the connection is in SQLite's `synchronous = FULL` mode.
    ///
    /// This is the durability contract for committed checkpoints: with the WAL
    /// default (`NORMAL`) the most recent commit can be lost on power failure.
    /// Exposed so the daemon can surface the mode and tests can pin it.
    pub fn is_fully_synchronous(&self) -> Result<bool, StoreError> {
        let mode: i64 = self
            .conn
            .pragma_query_value(None, "synchronous", |row| row.get(0))?;
        // 2 = FULL, 3 = EXTRA. Both fsync on commit.
        Ok(mode >= 2)
    }

    /// Sets a generic node-local setting.
    pub fn set_setting(&self, key: &str, value: &str) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    /// Reads a generic node-local setting.
    pub fn get_setting(&self, key: &str) -> Result<Option<String>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Initializes or verifies the durable node identity in one transaction.
    ///
    /// `node.id` and `node.type` must be written together: if only one of them
    /// were persisted (a crash between two `set_setting` calls) the next boot
    /// would accept a *different* node type, silently invalidating every
    /// `node_types` placement decision made so far.
    ///
    /// Returns the stored `(node_id, node_type)` after the call.
    pub fn init_node_identity(
        &self,
        node_id: &str,
        node_type: &str,
    ) -> Result<(String, String), StoreError> {
        let tx = self.conn.unchecked_transaction()?;
        let stored_id = tx
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![NODE_ID_SETTING_KEY],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        let stored_type = tx
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                params![NODE_TYPE_SETTING_KEY],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        match (stored_id, stored_type) {
            (Some(stored_id), Some(stored_type)) => {
                tx.commit()?;
                Ok((stored_id, stored_type))
            }
            // Exactly one of the two is present: a previous boot crashed
            // mid-initialization. Refuse to guess which half is authoritative.
            (Some(stored_id), None) => {
                drop(tx);
                Err(StoreError::InvalidData(format!(
                    "node identity is incomplete: node id `{stored_id}` is stored but the node type is missing"
                )))
            }
            (None, Some(stored_type)) => {
                drop(tx);
                Err(StoreError::InvalidData(format!(
                    "node identity is incomplete: node type `{stored_type}` is stored but the node id is missing"
                )))
            }
            (None, None) => {
                tx.execute(
                    "INSERT INTO settings (key, value) VALUES (?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![NODE_ID_SETTING_KEY, node_id],
                )?;
                tx.execute(
                    "INSERT INTO settings (key, value) VALUES (?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![NODE_TYPE_SETTING_KEY, node_type],
                )?;
                tx.commit()?;
                Ok((node_id.to_owned(), node_type.to_owned()))
            }
        }
    }

    /// Inserts an App revision and makes it the App's latest revision.
    ///
    /// App revisions are immutable content-addressed records: re-publishing the
    /// exact same revision is idempotent, while an attempt to replace the
    /// manifest or artifact digest under an existing revision ID is rejected.
    pub fn upsert_app_revision(&mut self, record: &AppRevisionRecord) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let existing = tx
            .query_row(
                "SELECT manifest_toml, wasm_path, wasm_digest, assets_digest
                 FROM app_revisions WHERE app_id = ?1 AND revision_id = ?2",
                params![record.app_id.as_str(), record.revision_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                },
            )
            .optional()?;
        if let Some((manifest_toml, wasm_path, wasm_digest, assets_digest)) = existing {
            if manifest_toml != record.manifest_toml
                || wasm_path != record.wasm_path
                || wasm_digest != record.wasm_digest
                || assets_digest != record.assets_digest
            {
                return Err(StoreError::InvalidData(format!(
                    "App `{}` revision `{}` already exists with different content",
                    record.app_id, record.revision_id
                )));
            }
            tx.execute(
                "UPDATE apps SET latest_revision_id = ?2, updated_at = ?3 WHERE app_id = ?1",
                params![
                    record.app_id.as_str(),
                    record.revision_id,
                    record.created_at_micros
                ],
            )?;
            tx.commit()?;
            return Ok(());
        }
        tx.execute(
            "INSERT INTO apps (app_id, latest_revision_id, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(app_id) DO UPDATE SET
                 latest_revision_id = excluded.latest_revision_id,
                 updated_at = excluded.updated_at",
            params![
                record.app_id.as_str(),
                record.revision_id,
                record.created_at_micros
            ],
        )?;
        tx.execute(
            "INSERT INTO app_revisions (
                 app_id, revision_id, manifest_toml, wasm_path, wasm_digest,
                 assets_digest, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                record.app_id.as_str(),
                record.revision_id,
                record.manifest_toml,
                record.wasm_path,
                record.wasm_digest,
                record.assets_digest,
                record.created_at_micros
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Loads the latest revision of an App.
    pub fn load_latest_app_revision(
        &self,
        app_id: &AppId,
    ) -> Result<Option<AppRevisionRecord>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT r.app_id, r.revision_id, r.manifest_toml, r.wasm_path,
                        r.wasm_digest, r.assets_digest, r.created_at
                 FROM apps a
                 JOIN app_revisions r
                   ON r.app_id = a.app_id AND r.revision_id = a.latest_revision_id
                 WHERE a.app_id = ?1",
                params![app_id.as_str()],
                row_to_app_revision,
            )
            .optional()?)
    }

    /// Loads a specific App revision.
    pub fn load_app_revision(
        &self,
        app_id: &AppId,
        revision_id: &str,
    ) -> Result<Option<AppRevisionRecord>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT app_id, revision_id, manifest_toml, wasm_path,
                        wasm_digest, assets_digest, created_at
                 FROM app_revisions
                 WHERE app_id = ?1 AND revision_id = ?2",
                params![app_id.as_str(), revision_id],
                row_to_app_revision,
            )
            .optional()?)
    }

    /// Inserts or replaces an Instance definition.
    pub fn upsert_instance(&self, record: &InstanceRecord) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO instances (
                 instance_id, app_id, app_revision_id, manifest_toml,
                 consistency, applied_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(instance_id) DO UPDATE SET
                 app_id = excluded.app_id,
                 app_revision_id = excluded.app_revision_id,
                 manifest_toml = excluded.manifest_toml,
                 consistency = excluded.consistency,
                 applied_at = excluded.applied_at",
            params![
                record.instance_id.as_str(),
                record.app_id.as_str(),
                record.app_revision_id,
                record.manifest_toml,
                record.consistency.as_str(),
                record.applied_at_micros
            ],
        )?;
        Ok(())
    }

    /// Loads an Instance definition.
    pub fn load_instance(
        &self,
        instance_id: &InstanceId,
    ) -> Result<Option<InstanceRecord>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT instance_id, app_id, app_revision_id, manifest_toml,
                        consistency, applied_at
                 FROM instances WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i64>(5)?,
                    ))
                },
            )
            .optional()?;
        let Some((
            instance_id_text,
            app_id_text,
            app_revision_id,
            manifest_toml,
            consistency_text,
            applied_at_micros,
        )) = row
        else {
            return Ok(None);
        };
        let instance_id = InstanceId::parse(instance_id_text)
            .map_err(|e| StoreError::InvalidData(e.to_string()))?;
        let app_id =
            AppId::parse(app_id_text).map_err(|e| StoreError::InvalidData(e.to_string()))?;
        let consistency = ConsistencyPolicy::parse(&consistency_text).ok_or_else(|| {
            StoreError::InvalidData(format!("unknown consistency `{consistency_text}`"))
        })?;
        Ok(Some(InstanceRecord {
            instance_id,
            app_id,
            app_revision_id,
            manifest_toml,
            consistency,
            applied_at_micros,
        }))
    }

    /// Records/updates an owner approval for an effective capability set.
    pub fn record_capability_approval(
        &self,
        record: &CapabilityApprovalRecord,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO capability_approvals (
                 instance_id, app_id, app_revision_id, capability_fingerprint,
                 approved_by, approved_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(instance_id, capability_fingerprint) DO UPDATE SET
                 app_id = excluded.app_id,
                 app_revision_id = excluded.app_revision_id,
                 approved_by = excluded.approved_by,
                 approved_at = excluded.approved_at",
            params![
                record.instance_id.as_str(),
                record.app_id.as_str(),
                record.app_revision_id,
                record.capability_fingerprint,
                record.approved_by,
                record.approved_at_micros
            ],
        )?;
        Ok(())
    }

    /// Records an implicit (no-new-capabilities) approval only when the
    /// fingerprint has none yet.
    ///
    /// A routine re-apply that adds no capability must not erase the original
    /// human approver for an already-approved fingerprint.
    pub fn ensure_capability_approval(
        &self,
        record: &CapabilityApprovalRecord,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO capability_approvals (
                 instance_id, app_id, app_revision_id, capability_fingerprint,
                 approved_by, approved_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(instance_id, capability_fingerprint) DO NOTHING",
            params![
                record.instance_id.as_str(),
                record.app_id.as_str(),
                record.app_revision_id,
                record.capability_fingerprint,
                record.approved_by,
                record.approved_at_micros
            ],
        )?;
        Ok(())
    }

    /// Loads all recorded approvals for an instance (newest first).
    pub fn load_capability_approvals(
        &self,
        instance_id: &InstanceId,
    ) -> Result<Vec<CapabilityApprovalRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT instance_id, app_id, app_revision_id, capability_fingerprint,
                    approved_by, approved_at
             FROM capability_approvals
             WHERE instance_id = ?1
             ORDER BY approved_at DESC, capability_fingerprint",
        )?;
        let rows = stmt.query_map(params![instance_id.as_str()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })?;
        let mut records = Vec::new();
        for row in rows {
            let (
                instance_id_text,
                app_id_text,
                app_revision_id,
                capability_fingerprint,
                approved_by,
                approved_at_micros,
            ) = row?;
            records.push(CapabilityApprovalRecord {
                instance_id: InstanceId::parse(instance_id_text)
                    .map_err(|e| StoreError::InvalidData(e.to_string()))?,
                app_id: AppId::parse(app_id_text)
                    .map_err(|e| StoreError::InvalidData(e.to_string()))?,
                app_revision_id,
                capability_fingerprint,
                approved_by,
                approved_at_micros,
            });
        }
        Ok(records)
    }

    /// Persists the committed control-plane state (`raft_control`).
    ///
    /// Epoch must never decrease. An owner change requires an epoch increase;
    /// lease renewal for the same owner may keep the epoch.
    pub fn commit_control(
        &mut self,
        instance_id: &InstanceId,
        control: &CommittedControl,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let existing = tx
            .query_row(
                "SELECT owner, epoch FROM raft_control WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        if let Some((current_owner, current_epoch)) = existing {
            let current_epoch = parse_epoch(current_epoch)?;
            if control.epoch.get() < current_epoch.get() {
                return Err(StoreError::StaleEpoch {
                    instance_id: instance_id.to_string(),
                    current: current_epoch.get(),
                    given: control.epoch.get(),
                });
            }
            if control.epoch == current_epoch && control.owner.as_str() != current_owner {
                return Err(StoreError::OwnerChangedWithoutEpoch {
                    instance_id: instance_id.to_string(),
                    current: current_owner,
                    given: control.owner.to_string(),
                });
            }
        }
        tx.execute(
            "INSERT INTO raft_control (instance_id, owner, epoch, lease_until)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(instance_id) DO UPDATE SET
                 owner = excluded.owner,
                 epoch = excluded.epoch,
                 lease_until = excluded.lease_until",
            params![
                instance_id.as_str(),
                control.owner.as_str(),
                u64_to_i64(control.epoch.get(), "epoch")?,
                u64_to_i64(control.lease_until.get(), "lease_until")?
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Loads committed control-plane state (`raft_control`).
    pub fn load_control(
        &self,
        instance_id: &InstanceId,
    ) -> Result<Option<CommittedControl>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT owner, epoch, lease_until FROM raft_control WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;
        match row {
            None => Ok(None),
            Some((owner, epoch, lease_until)) => Ok(Some(CommittedControl {
                owner: parse_node_id(owner, "raft_control.owner")?,
                epoch: parse_epoch(epoch)?,
                lease_until: UnixMicros::new(i64_to_u64(lease_until, "lease_until")?),
            })),
        }
    }

    /// Loads the committed KV map of an instance.
    pub fn load_kv(
        &self,
        instance_id: &InstanceId,
    ) -> Result<BTreeMap<String, Vec<u8>>, StoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT key, value FROM kv WHERE instance_id = ?1 ORDER BY key")?;
        let rows = stmt.query_map(params![instance_id.as_str()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;
        let mut map = BTreeMap::new();
        for row in rows {
            let (key, value) = row?;
            map.insert(key, value);
        }
        Ok(map)
    }

    /// Loads committed `(kv_seq, epoch)` metadata for an instance.
    pub fn load_kv_meta(&self, instance_id: &InstanceId) -> Result<Option<KvMeta>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT kv_seq, epoch FROM kv_meta WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        match row {
            None => Ok(None),
            Some((kv_seq, epoch)) => Ok(Some(KvMeta {
                kv_seq: i64_to_u64(kv_seq, "kv_seq")?,
                epoch: parse_epoch(epoch)?,
            })),
        }
    }

    /// Loads the committed dynamic alarm reservation (`alarms`).
    pub fn load_alarm(&self, instance_id: &InstanceId) -> Result<Option<UnixMicros>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT alarm_at FROM alarms WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()?;
        match row {
            None | Some(None) => Ok(None),
            Some(Some(value)) => Ok(Some(UnixMicros::new(i64_to_u64(value, "alarm_at")?))),
        }
    }

    /// Applies one checkpoint atomically: KV delta, alarm update (if any), and
    /// `(kv_seq, epoch)` metadata in a single short transaction.
    ///
    /// Fencing:
    /// - if `raft_control` exists for the instance, `epoch` must equal its
    ///   committed control epoch (older => `StaleEpoch`, newer =>
    ///   `EpochNotCommitted`);
    /// - `kv_seq` must strictly advance and never regress in epoch;
    /// - any error rolls back KV, alarm, and metadata together.
    pub fn apply_checkpoint(
        &mut self,
        instance_id: &InstanceId,
        epoch: Epoch,
        new_kv_seq: u64,
        delta: &KvDelta,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), StoreError> {
        if new_kv_seq == 0 {
            return Err(StoreError::InvalidData(
                "kv_seq must be greater than zero".to_owned(),
            ));
        }
        let new_kv_seq_i64 = u64_to_i64(new_kv_seq, "kv_seq")?;
        let epoch_i64 = u64_to_i64(epoch.get(), "epoch")?;
        let tx = self.conn.transaction()?;

        // Control-plane fencing first: once a committed owner/epoch record
        // exists, state updates must come from exactly that epoch.
        let control_epoch = tx
            .query_row(
                "SELECT epoch FROM raft_control WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        if let Some(control_epoch) = control_epoch {
            let control_epoch = parse_epoch(control_epoch)?;
            if epoch.get() < control_epoch.get() {
                return Err(StoreError::StaleEpoch {
                    instance_id: instance_id.to_string(),
                    current: control_epoch.get(),
                    given: epoch.get(),
                });
            }
            if epoch.get() > control_epoch.get() {
                return Err(StoreError::EpochNotCommitted {
                    instance_id: instance_id.to_string(),
                    committed: control_epoch.get(),
                    given: epoch.get(),
                });
            }
        }

        let current = tx
            .query_row(
                "SELECT kv_seq, epoch FROM kv_meta WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        if let Some((current_seq, current_epoch)) = current {
            let current_epoch = parse_epoch(current_epoch)?;
            let current_seq = i64_to_u64(current_seq, "kv_seq")?;
            if epoch.get() < current_epoch.get() {
                return Err(StoreError::StaleEpoch {
                    instance_id: instance_id.to_string(),
                    current: current_epoch.get(),
                    given: epoch.get(),
                });
            }
            if new_kv_seq <= current_seq {
                return Err(StoreError::SequenceRegression {
                    instance_id: instance_id.to_string(),
                    current: current_seq,
                    given: new_kv_seq,
                });
            }
        }

        {
            let mut put = tx.prepare(
                "INSERT INTO kv (instance_id, key, value) VALUES (?1, ?2, ?3)
                 ON CONFLICT(instance_id, key) DO UPDATE SET value = excluded.value",
            )?;
            let mut delete = tx.prepare("DELETE FROM kv WHERE instance_id = ?1 AND key = ?2")?;
            for mutation in &delta.mutations {
                match mutation {
                    KvMutation::Put { key, value } => {
                        put.execute(params![instance_id.as_str(), key, value])?;
                    }
                    KvMutation::Delete { key } => {
                        delete.execute(params![instance_id.as_str(), key])?;
                    }
                }
            }
        }

        match alarm {
            Some(AlarmUpdate::Set(at)) => {
                tx.execute(
                    "INSERT INTO alarms (instance_id, alarm_at) VALUES (?1, ?2)
                     ON CONFLICT(instance_id) DO UPDATE SET alarm_at = excluded.alarm_at",
                    params![instance_id.as_str(), u64_to_i64(at.get(), "alarm_at")?],
                )?;
            }
            Some(AlarmUpdate::Clear) => {
                tx.execute(
                    "DELETE FROM alarms WHERE instance_id = ?1",
                    params![instance_id.as_str()],
                )?;
            }
            None => {}
        }

        tx.execute(
            "INSERT INTO kv_meta (instance_id, kv_seq, epoch) VALUES (?1, ?2, ?3)
             ON CONFLICT(instance_id) DO UPDATE SET
                 kv_seq = excluded.kv_seq, epoch = excluded.epoch",
            params![instance_id.as_str(), new_kv_seq_i64, epoch_i64],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Installs a full State Bundle cut transferred during graceful handoff.
    ///
    /// The target must already have the new committed control record in
    /// `raft_control` (epoch `committed_epoch`). The cut was produced under
    /// `bundle_epoch` (normally `committed_epoch - 1`) and atomically replaces
    /// the instance KV map, `kv_seq`, and alarm reservation.
    pub fn install_state_bundle(
        &mut self,
        instance_id: &InstanceId,
        committed_epoch: Epoch,
        bundle_epoch: Epoch,
        kv_seq: u64,
        kv: &BTreeMap<String, Vec<u8>>,
        alarm: Option<UnixMicros>,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let control_epoch = tx
            .query_row(
                "SELECT epoch FROM raft_control WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        let control_epoch = control_epoch.map(parse_epoch).transpose()?.ok_or_else(|| {
            StoreError::InvalidData(format!(
                "no committed control record for instance {instance_id}"
            ))
        })?;
        if control_epoch != committed_epoch {
            return Err(StoreError::StaleEpoch {
                instance_id: instance_id.to_string(),
                current: control_epoch.get(),
                given: committed_epoch.get(),
            });
        }
        if bundle_epoch.get() > committed_epoch.get() {
            return Err(StoreError::EpochNotCommitted {
                instance_id: instance_id.to_string(),
                committed: control_epoch.get(),
                given: bundle_epoch.get(),
            });
        }
        tx.execute(
            "DELETE FROM kv WHERE instance_id = ?1",
            params![instance_id.as_str()],
        )?;
        {
            let mut put =
                tx.prepare("INSERT INTO kv (instance_id, key, value) VALUES (?1, ?2, ?3)")?;
            for (key, value) in kv {
                put.execute(params![instance_id.as_str(), key, value])?;
            }
        }
        if kv_seq == 0 {
            tx.execute(
                "DELETE FROM kv_meta WHERE instance_id = ?1",
                params![instance_id.as_str()],
            )?;
        } else {
            tx.execute(
                "INSERT INTO kv_meta (instance_id, kv_seq, epoch) VALUES (?1, ?2, ?3)
                 ON CONFLICT(instance_id) DO UPDATE SET
                     kv_seq = excluded.kv_seq, epoch = excluded.epoch",
                params![
                    instance_id.as_str(),
                    u64_to_i64(kv_seq, "kv_seq")?,
                    u64_to_i64(bundle_epoch.get(), "epoch")?
                ],
            )?;
        }
        match alarm {
            Some(at) => tx.execute(
                "INSERT INTO alarms (instance_id, alarm_at) VALUES (?1, ?2)
                 ON CONFLICT(instance_id) DO UPDATE SET alarm_at = excluded.alarm_at",
                params![instance_id.as_str(), u64_to_i64(at.get(), "alarm_at")?],
            )?,
            None => tx.execute(
                "DELETE FROM alarms WHERE instance_id = ?1",
                params![instance_id.as_str()],
            )?,
        };
        tx.commit()?;
        Ok(())
    }

    /// Applies a checkpoint delta replicated by the current owner (strict
    /// replication). Replica state is fenced by `(epoch, kv_seq)` but does not
    /// require a local `raft_control` row: the replica is not the owner until
    /// activation/takeover commits ownership in the control plane.
    pub fn apply_replica_checkpoint(
        &mut self,
        instance_id: &InstanceId,
        epoch: Epoch,
        new_kv_seq: u64,
        delta: &KvDelta,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), StoreError> {
        if new_kv_seq == 0 {
            return Err(StoreError::InvalidData(
                "kv_seq must be greater than zero".to_owned(),
            ));
        }
        let tx = self.conn.transaction()?;
        let current = tx
            .query_row(
                "SELECT kv_seq, epoch FROM kv_meta WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        if let Some((current_seq, current_epoch)) = current {
            let current_epoch = parse_epoch(current_epoch)?;
            let current_seq = i64_to_u64(current_seq, "kv_seq")?;
            if epoch.get() < current_epoch.get() {
                return Err(StoreError::StaleEpoch {
                    instance_id: instance_id.to_string(),
                    current: current_epoch.get(),
                    given: epoch.get(),
                });
            }
            if epoch == current_epoch && new_kv_seq == current_seq {
                return Ok(());
            }
            if epoch == current_epoch && new_kv_seq < current_seq {
                return Err(StoreError::SequenceRegression {
                    instance_id: instance_id.to_string(),
                    current: current_seq,
                    given: new_kv_seq,
                });
            }
        }
        {
            let mut put = tx.prepare(
                "INSERT INTO kv (instance_id, key, value) VALUES (?1, ?2, ?3)
                 ON CONFLICT(instance_id, key) DO UPDATE SET value = excluded.value",
            )?;
            let mut delete = tx.prepare("DELETE FROM kv WHERE instance_id = ?1 AND key = ?2")?;
            for mutation in &delta.mutations {
                match mutation {
                    KvMutation::Put { key, value } => {
                        put.execute(params![instance_id.as_str(), key, value])?;
                    }
                    KvMutation::Delete { key } => {
                        delete.execute(params![instance_id.as_str(), key])?;
                    }
                }
            }
        }
        match alarm {
            Some(AlarmUpdate::Set(at)) => {
                tx.execute(
                    "INSERT INTO alarms (instance_id, alarm_at) VALUES (?1, ?2)
                     ON CONFLICT(instance_id) DO UPDATE SET alarm_at = excluded.alarm_at",
                    params![instance_id.as_str(), u64_to_i64(at.get(), "alarm_at")?],
                )?;
            }
            Some(AlarmUpdate::Clear) => {
                tx.execute(
                    "DELETE FROM alarms WHERE instance_id = ?1",
                    params![instance_id.as_str()],
                )?;
            }
            None => {}
        }
        tx.execute(
            "INSERT INTO kv_meta (instance_id, kv_seq, epoch) VALUES (?1, ?2, ?3)
             ON CONFLICT(instance_id) DO UPDATE SET
                 kv_seq = excluded.kv_seq, epoch = excluded.epoch",
            params![
                instance_id.as_str(),
                u64_to_i64(new_kv_seq, "kv_seq")?,
                u64_to_i64(epoch.get(), "epoch")?
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Replaces replica state with a full snapshot from the current owner.
    ///
    /// Used by periodic asynchronous replication (bounded-lease / optimistic)
    /// and strict resynchronization after missed deltas. Fenced by
    /// `(epoch, kv_seq)` monotonicity.
    pub fn install_replica_snapshot(
        &mut self,
        instance_id: &InstanceId,
        epoch: Epoch,
        kv_seq: u64,
        kv: &BTreeMap<String, Vec<u8>>,
        alarm: Option<UnixMicros>,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let current = tx
            .query_row(
                "SELECT kv_seq, epoch FROM kv_meta WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        if let Some((current_seq, current_epoch)) = current {
            let current_epoch = parse_epoch(current_epoch)?;
            let current_seq = i64_to_u64(current_seq, "kv_seq")?;
            if epoch.get() < current_epoch.get() {
                return Err(StoreError::StaleEpoch {
                    instance_id: instance_id.to_string(),
                    current: current_epoch.get(),
                    given: epoch.get(),
                });
            }
            if epoch == current_epoch && kv_seq < current_seq {
                return Err(StoreError::SequenceRegression {
                    instance_id: instance_id.to_string(),
                    current: current_seq,
                    given: kv_seq,
                });
            }
        }
        tx.execute(
            "DELETE FROM kv WHERE instance_id = ?1",
            params![instance_id.as_str()],
        )?;
        {
            let mut put =
                tx.prepare("INSERT INTO kv (instance_id, key, value) VALUES (?1, ?2, ?3)")?;
            for (key, value) in kv {
                put.execute(params![instance_id.as_str(), key, value])?;
            }
        }
        if kv_seq == 0 {
            tx.execute(
                "DELETE FROM kv_meta WHERE instance_id = ?1",
                params![instance_id.as_str()],
            )?;
        } else {
            tx.execute(
                "INSERT INTO kv_meta (instance_id, kv_seq, epoch) VALUES (?1, ?2, ?3)
                 ON CONFLICT(instance_id) DO UPDATE SET
                     kv_seq = excluded.kv_seq, epoch = excluded.epoch",
                params![
                    instance_id.as_str(),
                    u64_to_i64(kv_seq, "kv_seq")?,
                    u64_to_i64(epoch.get(), "epoch")?
                ],
            )?;
        }
        match alarm {
            Some(at) => tx.execute(
                "INSERT INTO alarms (instance_id, alarm_at) VALUES (?1, ?2)
                 ON CONFLICT(instance_id) DO UPDATE SET alarm_at = excluded.alarm_at",
                params![instance_id.as_str(), u64_to_i64(at.get(), "alarm_at")?],
            )?,
            None => tx.execute(
                "DELETE FROM alarms WHERE instance_id = ?1",
                params![instance_id.as_str()],
            )?,
        };
        tx.commit()?;
        Ok(())
    }

    /// Convenience wrapper for a KV-only checkpoint (no alarm update).
    pub fn apply_kv_checkpoint(
        &mut self,
        instance_id: &InstanceId,
        epoch: Epoch,
        new_kv_seq: u64,
        delta: &KvDelta,
    ) -> Result<(), StoreError> {
        self.apply_checkpoint(instance_id, epoch, new_kv_seq, delta, None)
    }

    /// Lists all instances ordered by identifier.
    pub fn list_instances(&self) -> Result<Vec<InstanceRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT instance_id, app_id, app_revision_id, manifest_toml,
                    consistency, applied_at
             FROM instances ORDER BY instance_id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })?;
        let mut instances = Vec::new();
        for row in rows {
            let (
                instance_id_text,
                app_id_text,
                app_revision_id,
                manifest_toml,
                consistency_text,
                applied_at_micros,
            ) = row?;
            instances.push(InstanceRecord {
                instance_id: InstanceId::parse(instance_id_text)
                    .map_err(|e| StoreError::InvalidData(e.to_string()))?,
                app_id: AppId::parse(app_id_text)
                    .map_err(|e| StoreError::InvalidData(e.to_string()))?,
                app_revision_id,
                manifest_toml,
                consistency: ConsistencyPolicy::parse(&consistency_text).ok_or_else(|| {
                    StoreError::InvalidData(format!("unknown consistency `{consistency_text}`"))
                })?,
                applied_at_micros,
            });
        }
        Ok(instances)
    }

    /// Deletes an instance definition (KV/logs/approvals are retained unless
    /// explicitly removed by their own APIs).
    /// Removes an instance and all of its node-local data in one transaction.
    ///
    /// Deleting only the `instances` row left the KV, alarms, logs, capability
    /// approvals and baseline behind, so re-applying the same id resurrected
    /// the previous run's state and approvals.
    ///
    /// `raft_control` is deliberately kept: committed ownership is owned by the
    /// Raft state machine, and a node that forgot it locally could accept a
    /// stale epoch. A clustered node must remove the instance from the control
    /// plane through the cluster API, not by deleting local rows.
    ///
    /// Returns whether an instance row was present.
    pub fn delete_instance(&mut self, instance_id: &InstanceId) -> Result<bool, StoreError> {
        let id = instance_id.as_str();
        let tx = self.conn.transaction()?;
        for table in [
            "kv",
            "kv_meta",
            "alarms",
            "logs",
            "capability_approvals",
            "instance_capabilities",
        ] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE instance_id = ?1"),
                params![id],
            )?;
        }
        tx.execute(
            "DELETE FROM settings WHERE key = ?1",
            params![format!("instance.stopped.{id}")],
        )?;
        let removed = tx.execute("DELETE FROM instances WHERE instance_id = ?1", params![id])? > 0;
        tx.commit()?;
        Ok(removed)
    }

    /// Stores the baseline effective capability set **without** checking that an
    /// approval row backs it.
    ///
    /// Production paths must not use this: the invariant "a baseline has an
    /// approval row" is what stops an unapproved capability set from being
    /// executed. Write baselines through [`Self::apply_instance_atomic`],
    /// [`Self::prepare_instance_atomic`], or
    /// [`Self::save_instance_capabilities_checked`] instead. This exists for
    /// test setup that needs a bare baseline.
    pub fn save_instance_capabilities_unchecked(
        &self,
        record: &InstanceCapabilitiesRecord,
    ) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO instance_capabilities (
                 instance_id, fingerprint, capabilities_json, updated_at
             ) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(instance_id) DO UPDATE SET
                 fingerprint = excluded.fingerprint,
                 capabilities_json = excluded.capabilities_json,
                 updated_at = excluded.updated_at",
            params![
                record.instance_id.as_str(),
                record.fingerprint,
                record.capabilities_json,
                record.updated_at_micros
            ],
        )?;
        Ok(())
    }

    /// Stores the baseline effective capability set used for future approval
    /// diffs, requiring that the same fingerprint already has an approval row.
    ///
    /// The runtime re-checks the baseline against live capabilities, so a
    /// baseline that exists without an approval would let execution continue
    /// after the approval record was lost. Callers must record the approval
    /// (explicit owner approval, or the implicit no-new-capabilities marker)
    /// before calling this. The check and the write run in one transaction.
    pub fn save_instance_capabilities_checked(
        &mut self,
        record: &InstanceCapabilitiesRecord,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        let approved = tx
            .query_row(
                "SELECT 1 FROM capability_approvals
                 WHERE instance_id = ?1 AND capability_fingerprint = ?2",
                params![record.instance_id.as_str(), record.fingerprint],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if !approved {
            return Err(StoreError::MissingCapabilityApproval {
                instance_id: record.instance_id.to_string(),
                fingerprint: record.fingerprint.clone(),
            });
        }
        tx.execute(
            "INSERT INTO instance_capabilities (
                 instance_id, fingerprint, capabilities_json, updated_at
             ) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(instance_id) DO UPDATE SET
                 fingerprint = excluded.fingerprint,
                 capabilities_json = excluded.capabilities_json,
                 updated_at = excluded.updated_at",
            params![
                record.instance_id.as_str(),
                record.fingerprint,
                record.capabilities_json,
                record.updated_at_micros
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Applies one `instance.toml` in a single transaction.
    ///
    /// The instance row, its committed control state, the approval row backing
    /// the capability baseline, the baseline itself, and the stopped flag must
    /// land together. Writing them through separate transactions leaves a
    /// window where a crash produces an instance whose baseline has no approval
    /// row to check at execution time, or a baseline that still belongs to the
    /// previous revision.
    ///
    /// `keep_existing_approval` selects the implicit-approval rule: a re-apply
    /// that adds no capability must not erase the original human approver for
    /// an already-approved fingerprint.
    ///
    /// The baseline is still checked against the approval row inside this
    /// transaction. The insert above makes that check pass for the row this
    /// call writes, but it still catches a caller whose `baseline.fingerprint`
    /// and `approval.capability_fingerprint` disagree.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_instance_atomic(
        &mut self,
        record: &InstanceRecord,
        control: &CommittedControl,
        approval: &CapabilityApprovalRecord,
        keep_existing_approval: bool,
        baseline: &InstanceCapabilitiesRecord,
        stopped_setting_key: &str,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO instances (
                 instance_id, app_id, app_revision_id, manifest_toml,
                 consistency, applied_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(instance_id) DO UPDATE SET
                 app_id = excluded.app_id,
                 app_revision_id = excluded.app_revision_id,
                 manifest_toml = excluded.manifest_toml,
                 consistency = excluded.consistency,
                 applied_at = excluded.applied_at",
            params![
                record.instance_id.as_str(),
                record.app_id.as_str(),
                record.app_revision_id,
                record.manifest_toml,
                record.consistency.as_str(),
                record.applied_at_micros
            ],
        )?;
        // Same monotonicity guards as `commit_control`: a re-apply must not
        // roll the committed owner or epoch back.
        let existing = tx
            .query_row(
                "SELECT owner, epoch FROM raft_control WHERE instance_id = ?1",
                params![record.instance_id.as_str()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        if let Some((current_owner, current_epoch)) = existing {
            let current_epoch = parse_epoch(current_epoch)?;
            if control.epoch.get() < current_epoch.get() {
                return Err(StoreError::StaleEpoch {
                    instance_id: record.instance_id.to_string(),
                    current: current_epoch.get(),
                    given: control.epoch.get(),
                });
            }
            if control.epoch == current_epoch && control.owner.as_str() != current_owner {
                return Err(StoreError::OwnerChangedWithoutEpoch {
                    instance_id: record.instance_id.to_string(),
                    current: current_owner,
                    given: control.owner.to_string(),
                });
            }
        }
        tx.execute(
            "INSERT INTO raft_control (instance_id, owner, epoch, lease_until)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(instance_id) DO UPDATE SET
                 owner = excluded.owner,
                 epoch = excluded.epoch,
                 lease_until = excluded.lease_until",
            params![
                record.instance_id.as_str(),
                control.owner.as_str(),
                u64_to_i64(control.epoch.get(), "epoch")?,
                u64_to_i64(control.lease_until.get(), "lease_until")?
            ],
        )?;
        if keep_existing_approval {
            tx.execute(
                "INSERT INTO capability_approvals (
                     instance_id, app_id, app_revision_id, capability_fingerprint,
                     approved_by, approved_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(instance_id, capability_fingerprint) DO NOTHING",
                params![
                    approval.instance_id.as_str(),
                    approval.app_id.as_str(),
                    approval.app_revision_id,
                    approval.capability_fingerprint,
                    approval.approved_by,
                    approval.approved_at_micros
                ],
            )?;
        } else {
            tx.execute(
                "INSERT INTO capability_approvals (
                     instance_id, app_id, app_revision_id, capability_fingerprint,
                     approved_by, approved_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(instance_id, capability_fingerprint) DO UPDATE SET
                     app_id = excluded.app_id,
                     app_revision_id = excluded.app_revision_id,
                     approved_by = excluded.approved_by,
                     approved_at = excluded.approved_at",
                params![
                    approval.instance_id.as_str(),
                    approval.app_id.as_str(),
                    approval.app_revision_id,
                    approval.capability_fingerprint,
                    approval.approved_by,
                    approval.approved_at_micros
                ],
            )?;
        }
        let approved = tx
            .query_row(
                "SELECT 1 FROM capability_approvals
                 WHERE instance_id = ?1 AND capability_fingerprint = ?2",
                params![baseline.instance_id.as_str(), baseline.fingerprint],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if !approved {
            return Err(StoreError::MissingCapabilityApproval {
                instance_id: baseline.instance_id.to_string(),
                fingerprint: baseline.fingerprint.clone(),
            });
        }
        tx.execute(
            "INSERT INTO instance_capabilities (
                 instance_id, fingerprint, capabilities_json, updated_at
             ) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(instance_id) DO UPDATE SET
                 fingerprint = excluded.fingerprint,
                 capabilities_json = excluded.capabilities_json,
                 updated_at = excluded.updated_at",
            params![
                baseline.instance_id.as_str(),
                baseline.fingerprint,
                baseline.capabilities_json,
                baseline.updated_at_micros
            ],
        )?;
        tx.execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![stopped_setting_key, "0"],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Stages an instance on a handoff target in a single transaction.
    ///
    /// Same reasoning as [`Self::apply_instance_atomic`]: the instance row, the
    /// capability baseline, the approvals carried by the handoff package, and
    /// the stopped flag must land together. A crash between them would leave a
    /// target holding a baseline whose approvals never arrived, which the
    /// activation path would then have to reject.
    ///
    /// The baseline is written unchecked here, matching the previous behaviour:
    /// the approvals travel with the package and are recorded in the same
    /// transaction, so the invariant "baseline has an approval row" holds by
    /// construction.
    pub fn prepare_instance_atomic(
        &mut self,
        record: &InstanceRecord,
        baseline: &InstanceCapabilitiesRecord,
        approvals: &[CapabilityApprovalRecord],
        stopped_setting_key: &str,
    ) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO instances (
                 instance_id, app_id, app_revision_id, manifest_toml,
                 consistency, applied_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(instance_id) DO UPDATE SET
                 app_id = excluded.app_id,
                 app_revision_id = excluded.app_revision_id,
                 manifest_toml = excluded.manifest_toml,
                 consistency = excluded.consistency,
                 applied_at = excluded.applied_at",
            params![
                record.instance_id.as_str(),
                record.app_id.as_str(),
                record.app_revision_id,
                record.manifest_toml,
                record.consistency.as_str(),
                record.applied_at_micros
            ],
        )?;
        tx.execute(
            "INSERT INTO instance_capabilities (
                 instance_id, fingerprint, capabilities_json, updated_at
             ) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(instance_id) DO UPDATE SET
                 fingerprint = excluded.fingerprint,
                 capabilities_json = excluded.capabilities_json,
                 updated_at = excluded.updated_at",
            params![
                baseline.instance_id.as_str(),
                baseline.fingerprint,
                baseline.capabilities_json,
                baseline.updated_at_micros
            ],
        )?;
        for approval in approvals {
            tx.execute(
                "INSERT INTO capability_approvals (
                     instance_id, app_id, app_revision_id, capability_fingerprint,
                     approved_by, approved_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(instance_id, capability_fingerprint) DO UPDATE SET
                     app_id = excluded.app_id,
                     app_revision_id = excluded.app_revision_id,
                     approved_by = excluded.approved_by,
                     approved_at = excluded.approved_at",
                params![
                    approval.instance_id.as_str(),
                    approval.app_id.as_str(),
                    approval.app_revision_id,
                    approval.capability_fingerprint,
                    approval.approved_by,
                    approval.approved_at_micros
                ],
            )?;
        }
        tx.execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![stopped_setting_key, "1"],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Loads the baseline effective capability set for an instance.
    pub fn load_instance_capabilities(
        &self,
        instance_id: &InstanceId,
    ) -> Result<Option<InstanceCapabilitiesRecord>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT fingerprint, capabilities_json, updated_at
                 FROM instance_capabilities WHERE instance_id = ?1",
                params![instance_id.as_str()],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;
        Ok(
            row.map(|(fingerprint, capabilities_json, updated_at_micros)| {
                InstanceCapabilitiesRecord {
                    instance_id: instance_id.clone(),
                    fingerprint,
                    capabilities_json,
                    updated_at_micros,
                }
            }),
        )
    }

    /// Appends log entries for an instance.
    pub fn append_logs(
        &self,
        instance_id: &InstanceId,
        entries: &[StoredLog],
    ) -> Result<(), StoreError> {
        if entries.is_empty() {
            return Ok(());
        }
        let tx = self.conn.unchecked_transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO logs (instance_id, timestamp_micros, level, message)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for entry in entries {
                stmt.execute(params![
                    instance_id.as_str(),
                    entry.timestamp_micros,
                    entry.level,
                    entry.message
                ])?;
            }
        }
        // Bounded retention: keep the newest 5000 log rows per instance.
        tx.execute(
            "DELETE FROM logs
             WHERE instance_id = ?1 AND id NOT IN (
                 SELECT id FROM logs WHERE instance_id = ?1 ORDER BY id DESC LIMIT 5000
             )",
            params![instance_id.as_str()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Loads the most recent `tail` log entries in chronological order.
    pub fn load_logs(
        &self,
        instance_id: &InstanceId,
        tail: usize,
    ) -> Result<Vec<StoredLog>, StoreError> {
        if tail == 0 {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(
            "SELECT timestamp_micros, level, message FROM (
                 SELECT id, timestamp_micros, level, message FROM logs
                 WHERE instance_id = ?1 ORDER BY id DESC LIMIT ?2
             ) ORDER BY id ASC",
        )?;
        let rows = stmt.query_map(params![instance_id.as_str(), tail as i64], |row| {
            Ok(StoredLog {
                timestamp_micros: row.get(0)?,
                level: row.get(1)?,
                message: row.get(2)?,
            })
        })?;
        let mut entries = Vec::new();
        for row in rows {
            entries.push(row?);
        }
        Ok(entries)
    }

    /// Encrypts and stores (or rotates) a node-local Secret. Values with
    /// CR/LF/NUL bytes are rejected because they would be unsafe in injected
    /// HTTP headers.
    pub fn secret_set(&self, name: &str, value: &[u8]) -> Result<(), StoreError> {
        validate_secret_name(name)?;
        if value.len() > 64 * 1024 {
            return Err(StoreError::InvalidData(
                "secret value exceeds 64 KiB".to_owned(),
            ));
        }
        if value.iter().any(|b| matches!(b, b'\r' | b'\n' | 0)) {
            return Err(StoreError::InvalidData(
                "secret value must not contain CR, LF, or NUL".to_owned(),
            ));
        }
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&self.master_key));
        let mut nonce_bytes = [0u8; 12];
        OsRng.fill_bytes(&mut nonce_bytes);
        let ciphertext = cipher
            .encrypt(Nonce::from_slice(&nonce_bytes), value)
            .map_err(|_| StoreError::InvalidData("secret encryption failed".to_owned()))?;
        let now = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_micros())
                .unwrap_or(0),
        )
        .unwrap_or(i64::MAX);
        self.conn.execute(
            "INSERT INTO secrets (name, ciphertext, nonce, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(name) DO UPDATE SET
                 ciphertext = excluded.ciphertext,
                 nonce = excluded.nonce,
                 updated_at = excluded.updated_at",
            params![name, ciphertext, nonce_bytes.as_slice(), now],
        )?;
        Ok(())
    }

    /// Loads and decrypts a node-local Secret, if present.
    pub fn secret_get(&self, name: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let row = self
            .conn
            .query_row(
                "SELECT ciphertext, nonce FROM secrets WHERE name = ?1",
                params![name],
                |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
            .optional()?;
        let Some((ciphertext, nonce)) = row else {
            return Ok(None);
        };
        if nonce.len() != 12 {
            return Err(StoreError::InvalidData(
                "stored secret nonce length is invalid".to_owned(),
            ));
        }
        let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&self.master_key));
        let plaintext = cipher
            .decrypt(Nonce::from_slice(&nonce), ciphertext.as_slice())
            .map_err(|_| StoreError::InvalidData("secret decryption failed".to_owned()))?;
        Ok(Some(plaintext))
    }

    /// Lists node-local Secret names (never values).
    pub fn secret_list(&self) -> Result<Vec<String>, StoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT name FROM secrets ORDER BY name")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut names = Vec::new();
        for row in rows {
            names.push(row?);
        }
        Ok(names)
    }

    /// Removes a node-local Secret. Returns true when it existed.
    pub fn secret_remove(&self, name: &str) -> Result<bool, StoreError> {
        Ok(self
            .conn
            .execute("DELETE FROM secrets WHERE name = ?1", params![name])?
            > 0)
    }
}

fn validate_secret_name(name: &str) -> Result<(), StoreError> {
    if name.is_empty() || name.len() > 128 {
        return Err(StoreError::InvalidData(
            "secret name must be 1..=128 characters".to_owned(),
        ));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(StoreError::InvalidData(
            "secret name may only contain ASCII letters, digits, '_', '-', and '.'".to_owned(),
        ));
    }
    Ok(())
}

fn master_key_path(db_path: &Path) -> PathBuf {
    let mut name = db_path
        .file_name()
        .map(|n| n.to_os_string())
        .unwrap_or_default();
    name.push(".key");
    db_path.with_file_name(name)
}

#[cfg(unix)]
fn load_or_create_master_key(db_path: &Path) -> Result<[u8; 32], StoreError> {
    use std::io::Write;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
    let path = master_key_path(db_path);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(StoreError::InvalidData(format!(
                    "secret key path `{}` is not a regular file",
                    path.display()
                )));
            }
            let mode = meta.permissions().mode() & 0o777;
            let owner = meta.uid();
            let euid = unsafe { libc::geteuid() };
            if mode != 0o600 || owner != euid {
                return Err(StoreError::InvalidData(format!(
                    "secret key file `{}` must be owned by the current user with mode 0600 (found uid {owner}, mode {mode:o})",
                    path.display()
                )));
            }
            let bytes = std::fs::read(&path)
                .map_err(|e| StoreError::InvalidData(format!("failed to read secret key: {e}")))?;
            if bytes.len() != 32 {
                return Err(StoreError::InvalidData(
                    "secret key file must contain exactly 32 bytes".to_owned(),
                ));
            }
            let mut key = [0u8; 32];
            key.copy_from_slice(&bytes);
            Ok(key)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let mut key = [0u8; 32];
            OsRng.fill_bytes(&mut key);
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true).mode(0o600);
            match options.open(&path) {
                Ok(mut file) => {
                    file.write_all(&key).map_err(|e| {
                        StoreError::InvalidData(format!("failed to write secret key: {e}"))
                    })?;
                    file.sync_all().map_err(|e| {
                        StoreError::InvalidData(format!("failed to sync secret key: {e}"))
                    })?;
                    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
                    if let Some(parent) = path.parent()
                        && let Ok(dir) = std::fs::File::open(parent)
                    {
                        let _ = dir.sync_all();
                    }
                    Ok(key)
                }
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    load_or_create_master_key(db_path)
                }
                Err(err) => Err(StoreError::InvalidData(format!(
                    "failed to create secret key: {err}"
                ))),
            }
        }
        Err(err) => Err(StoreError::InvalidData(format!(
            "failed to stat secret key: {err}"
        ))),
    }
}

#[cfg(not(unix))]
fn load_or_create_master_key(_db_path: &Path) -> Result<[u8; 32], StoreError> {
    Err(StoreError::InvalidData(
        "persistent Secret Store key protection is not implemented on this platform".to_owned(),
    ))
}

fn row_to_app_revision(row: &rusqlite::Row<'_>) -> rusqlite::Result<AppRevisionRecord> {
    let app_id_text: String = row.get(0)?;
    let app_id = AppId::parse(app_id_text).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(AppRevisionRecord {
        app_id,
        revision_id: row.get(1)?,
        manifest_toml: row.get(2)?,
        wasm_path: row.get(3)?,
        wasm_digest: row.get(4)?,
        assets_digest: row.get(5)?,
        created_at_micros: row.get(6)?,
    })
}
