//! SQLite connection, migrations, and repositories.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};
use systemw_domain::{
    AlarmUpdate, AppId, CommittedControl, ConsistencyPolicy, Epoch, InstanceId, KvDelta,
    KvMutation, NodeId, UnixMicros,
};

use crate::migrations::MIGRATIONS;

/// Latest schema version understood by this build.
pub const LATEST_SCHEMA_VERSION: u32 = MIGRATIONS.len() as u32;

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
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let conn = Connection::open(path)?;
        Self::from_connection(conn)
    }

    /// Opens an in-memory store (tests and `systemw dev`).
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        Self::from_connection(conn)
    }

    fn from_connection(conn: Connection) -> Result<Self, StoreError> {
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        // WAL improves concurrency with a separate read-only inspection path;
        // in-memory databases simply report "memory".
        conn.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(()))?;
        let mut store = Self { conn };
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

    /// Inserts or updates an App revision and makes it the App's latest revision.
    pub fn upsert_app_revision(&mut self, record: &AppRevisionRecord) -> Result<(), StoreError> {
        let tx = self.conn.transaction()?;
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
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(app_id, revision_id) DO UPDATE SET
                 manifest_toml = excluded.manifest_toml,
                 wasm_path = excluded.wasm_path,
                 wasm_digest = excluded.wasm_digest,
                 assets_digest = excluded.assets_digest,
                 created_at = excluded.created_at",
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
