//! Embedded SQLite schema migrations.
//!
//! Version numbers are managed through `PRAGMA user_version`. Each migration
//! runs in its own transaction. Never edit a released migration; append a new
//! entry instead.

/// Ordered migrations. Index `i` upgrades schema version `i` to `i + 1`.
pub const MIGRATIONS: &[&str] = &[
    r#"
CREATE TABLE apps (
    app_id             TEXT PRIMARY KEY NOT NULL,
    latest_revision_id TEXT NOT NULL,
    updated_at         INTEGER NOT NULL
);

CREATE TABLE app_revisions (
    app_id         TEXT NOT NULL,
    revision_id    TEXT NOT NULL,
    manifest_toml  TEXT NOT NULL,
    wasm_path      TEXT NOT NULL,
    wasm_digest    TEXT NOT NULL,
    assets_digest  TEXT,
    created_at     INTEGER NOT NULL,
    PRIMARY KEY (app_id, revision_id),
    FOREIGN KEY (app_id) REFERENCES apps(app_id) ON DELETE CASCADE
);

CREATE TABLE instances (
    instance_id     TEXT PRIMARY KEY NOT NULL,
    app_id          TEXT NOT NULL,
    app_revision_id TEXT,
    manifest_toml   TEXT NOT NULL,
    consistency     TEXT NOT NULL,
    approvals_json  TEXT,
    applied_at      INTEGER NOT NULL,
    FOREIGN KEY (app_id) REFERENCES apps(app_id)
);

CREATE TABLE kv_meta (
    instance_id TEXT PRIMARY KEY NOT NULL,
    kv_seq      INTEGER NOT NULL,
    epoch       INTEGER NOT NULL
);

CREATE TABLE kv (
    instance_id TEXT NOT NULL,
    key         TEXT NOT NULL,
    value       BLOB NOT NULL,
    PRIMARY KEY (instance_id, key)
);

CREATE TABLE alarms (
    instance_id TEXT PRIMARY KEY NOT NULL,
    alarm_at    INTEGER
);

CREATE TABLE raft_control (
    instance_id TEXT PRIMARY KEY NOT NULL,
    owner       TEXT NOT NULL,
    epoch       INTEGER NOT NULL,
    lease_until INTEGER NOT NULL
);

-- Node-local Secret Store. Ciphertext is encrypted with a node-local key and
-- is never synchronized across nodes nor included in State Bundles.
CREATE TABLE secrets (
    name       TEXT PRIMARY KEY NOT NULL,
    ciphertext BLOB NOT NULL,
    nonce      BLOB NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE settings (
    key   TEXT PRIMARY KEY NOT NULL,
    value TEXT NOT NULL
);
"#,
    r#"
-- v2: normalized capability approval records replace the opaque
-- instances.approvals_json column. Approvals stay traceable to the exact
-- effective capability fingerprint and approver.
CREATE TABLE capability_approvals (
    instance_id            TEXT NOT NULL,
    app_id                 TEXT NOT NULL,
    app_revision_id        TEXT,
    capability_fingerprint TEXT NOT NULL,
    approved_by            TEXT NOT NULL,
    approved_at            INTEGER NOT NULL,
    PRIMARY KEY (instance_id, capability_fingerprint)
);

ALTER TABLE instances DROP COLUMN approvals_json;
"#,
    r#"
-- v3: baseline effective capability set per instance (used for approval
-- diffs) and bounded instance log storage.
CREATE TABLE instance_capabilities (
    instance_id       TEXT PRIMARY KEY NOT NULL,
    fingerprint       TEXT NOT NULL,
    capabilities_json TEXT NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE TABLE logs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    instance_id      TEXT NOT NULL,
    timestamp_micros INTEGER NOT NULL,
    level            TEXT NOT NULL,
    message          TEXT NOT NULL
);

CREATE INDEX logs_by_instance ON logs(instance_id, id);
"#,
];
