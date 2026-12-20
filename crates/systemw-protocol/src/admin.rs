//! Local management API contract over a Unix domain socket (systemw.md §3.6,
//! §5.6).
//!
//! ## Framing and versioning
//!
//! Every control message is one UTF-8 JSON object terminated by `\n` (max
//! [`MAX_ADMIN_FRAME_BYTES`]). Both requests and responses are wrapped in an
//! envelope carrying `admin_version` ([`ADMIN_PROTOCOL_VERSION`]); a peer with
//! a different version is rejected instead of misinterpreting fields.
//!
//! ## Secret intake path
//!
//! Secret values never appear in TOML, JSON requests, JSON responses, or logs.
//! `SecretSet` carries only the secret name and `value_len`; immediately after
//! its JSON line the client writes exactly `value_len` raw bytes on the same
//! connection. The server reads them into the node-local encrypted Secret
//! Store and replies with a JSON envelope. `value_len` is capped by
//! [`MAX_SECRET_BYTES`]. `SecretList` returns names only.
//!
//! ## Artifacts
//!
//! `app build` runs the build command and WIT/metadata validation in the CLI
//! process. `PublishApp` therefore carries artifact references (digest + blob
//! id in the node's local content-addressed store) rather than asking the
//! daemon to execute build commands. Artifact bytes are uploaded through
//! `PutBlob`, followed by exactly `size_bytes` raw bytes on the same
//! connection (the same raw-payload framing as `SecretSet`).

use std::path::PathBuf;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use systemw_domain::{AppId, ConsistencyPolicy, InstanceId, NodeId, TriggerName};

use crate::capability::ApprovalDiff;
use crate::digest::{BlobId, ContentDigest};

/// Management API protocol version reported in envelopes and status replies.
pub const ADMIN_PROTOCOL_VERSION: u32 = 3;

/// Maximum accepted JSON line frame on the local control socket.
pub const MAX_ADMIN_FRAME_BYTES: usize = 8 * 1024 * 1024;

/// Maximum raw secret payload accepted after a `secret-set` request line.
pub const MAX_SECRET_BYTES: usize = 64 * 1024;

/// Maximum raw artifact payload accepted after a `put-blob` request line.
pub const MAX_ARTIFACT_BYTES: u64 = 256 * 1024 * 1024;

/// Default control socket relative to `$XDG_RUNTIME_DIR`.
pub const CONTROL_SOCKET_RELATIVE: &str = "systemw/control.sock";

/// Returns `$XDG_RUNTIME_DIR/systemw/control.sock` when `XDG_RUNTIME_DIR` is
/// set and non-empty.
pub fn default_control_socket() -> Option<PathBuf> {
    std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|value| !value.is_empty())
        .map(|dir| PathBuf::from(dir).join(CONTROL_SOCKET_RELATIVE))
}

/// Resolves the control socket path shared by `systemwd` and the CLI:
/// explicit flag, then `$SYSTEMW_CONTROL_SOCKET`, then the XDG default.
pub fn resolve_control_socket(explicit: Option<PathBuf>) -> Option<PathBuf> {
    explicit
        .or_else(|| {
            std::env::var_os("SYSTEMW_CONTROL_SOCKET")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        })
        .or_else(default_control_socket)
}

/// Structured error returned by the management API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminError {
    /// Stable machine-readable error code.
    pub code: String,
    /// Human-readable description.
    pub message: String,
}

impl AdminError {
    /// Creates an error value.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }

    /// Operation exists in the schema but is not implemented yet.
    pub fn not_implemented(operation: &str) -> Self {
        Self::new(
            "not_implemented",
            format!("`{operation}` is not implemented in this scaffold yet"),
        )
    }

    /// Request could not be decoded or failed validation.
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new("bad_request", message)
    }

    /// Request carried an unsupported protocol version.
    pub fn unsupported_version(found: u32, supported: u32) -> Self {
        Self::new(
            "unsupported_version",
            format!("unsupported admin protocol version {found} (supported: {supported})"),
        )
    }

    /// Unexpected server-side failure.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new("internal", message)
    }
}

/// Envelope for a management API request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminRequestEnvelope {
    /// Sender's management API protocol version.
    pub admin_version: u32,
    /// The request itself.
    #[serde(flatten)]
    pub request: AdminRequest,
}

impl AdminRequestEnvelope {
    /// Wraps a request with this build's protocol version.
    pub fn new(request: AdminRequest) -> Self {
        Self {
            admin_version: ADMIN_PROTOCOL_VERSION,
            request,
        }
    }
}

/// Envelope for a management API response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminResponseEnvelope {
    /// Server's management API protocol version.
    pub admin_version: u32,
    /// The response itself.
    #[serde(flatten)]
    pub response: AdminResponse,
}

impl AdminResponseEnvelope {
    /// Wraps a response with this build's protocol version.
    pub fn new(response: AdminResponse) -> Self {
        Self {
            admin_version: ADMIN_PROTOCOL_VERSION,
            response,
        }
    }
}

/// Reference to a built App artifact staged in the node's content-addressed
/// blob store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    /// Canonical `sha256:<hex>` content digest of the artifact.
    pub digest: ContentDigest,
    /// Opaque locator in the node's blob store (local CAS or `iroh-blobs`).
    pub blob: BlobId,
    /// Artifact size in bytes.
    pub size_bytes: u64,
}

/// Owner approval record for a specific effective capability set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityApproval {
    /// Digest of the candidate instance's effective capability requirements
    /// (the same value returned by `PlanInstance`).
    pub fingerprint: ContentDigest,
    /// Owner identity that granted approval (recorded for audit).
    pub approved_by: String,
    /// Approval timestamp in Unix microseconds.
    pub approved_at_micros: i64,
}

/// Known peer entry in a cluster status response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterPeerInfo {
    /// Domain node id.
    pub node_id: NodeId,
    /// Iroh endpoint id string.
    pub endpoint_id: String,
    /// Direct addresses advertised for the peer.
    pub direct_addrs: Vec<String>,
    /// Whether the peer is in the committed Active Membership.
    pub active: bool,
    /// Whether this peer entry is the queried node itself.
    pub is_self: bool,
}

/// Read-only cluster status exposed through the management API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterStatusInfo {
    /// Queried node.
    pub node_id: NodeId,
    /// Queried node's Iroh endpoint id.
    pub endpoint_id: String,
    /// Raft role (`leader`, `follower`, `candidate`, `learner`, `shutdown`).
    pub role: String,
    /// Current Raft leader, if known.
    pub leader: Option<NodeId>,
    /// Committed Active Membership.
    pub active_members: Vec<NodeId>,
    /// Known peers and their addresses/membership state.
    pub peers: Vec<ClusterPeerInfo>,
}

/// Management API request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "kebab-case")]
pub enum AdminRequest {
    /// Liveness / protocol version check.
    Ping,
    /// Node identity, version, and registered extensions.
    NodeStatus,
    /// List running instances (empty in the scaffold).
    InstancePs,
    /// Dry-run an `instance.toml` and display the Capability diff/fingerprint.
    PlanInstance {
        /// Raw `instance.toml` contents.
        toml: String,
    },
    /// Apply an `instance.toml` document.
    ApplyInstance {
        /// Raw `instance.toml` contents.
        toml: String,
        /// Approval for added capabilities, required when the plan says so.
        approval: Option<CapabilityApproval>,
    },
    /// Publish a built and validated App revision from `systemw-app.toml`.
    PublishApp {
        /// Raw `systemw-app.toml` contents.
        manifest_toml: String,
        /// Content digest identifying this built revision.
        revision_id: ContentDigest,
        /// Built `.wasm` component reference.
        wasm: ArtifactRef,
        /// Optional static assets bundle reference.
        assets: Option<ArtifactRef>,
    },
    /// Manually invoke a named oneshot trigger.
    RunTrigger {
        /// Target instance.
        instance: InstanceId,
        /// Named oneshot endpoint.
        trigger: TriggerName,
    },
    /// Request graceful handoff of an instance.
    HandoffInstance {
        /// Target instance.
        instance: InstanceId,
        /// Target node; `None` asks the scheduler to pick an eligible node.
        target: Option<NodeId>,
    },
    /// Stop an instance.
    StopInstance {
        /// Target instance.
        instance: InstanceId,
    },
    /// Fetch recent log entries (bounded, non-following).
    InstanceLogs {
        /// Target instance.
        instance: InstanceId,
        /// Maximum number of trailing entries to return.
        tail: Option<u32>,
    },
    /// List keys in an instance's committed KV store (paged).
    KvListKeys {
        /// Target instance.
        instance: InstanceId,
        /// Opaque continuation cursor.
        cursor: Option<u64>,
        /// Page size.
        limit: Option<u32>,
    },
    /// Read one committed KV value.
    KvGet {
        /// Target instance.
        instance: InstanceId,
        /// Key to read.
        key: String,
    },
    /// Upload artifact bytes into the node-local content-addressed blob
    /// store. Exactly `size_bytes` raw bytes follow the JSON line (see module
    /// docs); the daemon verifies the SHA-256 digest before acknowledging.
    PutBlob {
        /// Expected `sha256:<hex>` digest of the following bytes.
        digest: ContentDigest,
        /// Number of raw bytes that immediately follow the JSON line.
        size_bytes: u64,
    },
    /// Register or rotate a node-local secret. Raw value bytes follow the
    /// JSON line (see module docs); this request carries only the length.
    SecretSet {
        /// Secret name.
        name: String,
        /// Number of raw bytes that immediately follow the JSON line.
        value_len: u32,
    },
    /// List node-local secret names (never values).
    SecretList,
    /// Remove a node-local secret.
    SecretRemove {
        /// Secret name.
        name: String,
    },
    /// Query node-local Harmion extension health and pending connection.
    HarmionStatus,
    /// Import a local Harmion connection and begin owner-approval connect flow.
    HarmionConnectStart {
        /// Harmion `connection.json` contents.
        connection_json: String,
        /// Optional OAuth root certificate in PEM form.
        oauth_root_pem: Option<String>,
        /// Loopback HTTP redirect URI for the connection offer.
        redirect_uri: String,
        /// Start a new request even when an unexpired pending request exists.
        force_new: bool,
    },
    /// Poll the pending Harmion connection request.
    HarmionConnectPoll,
    /// Complete an approved Harmion connection and store tokens encrypted.
    HarmionConnectComplete,
    /// Show cluster role, leader, Active Membership and known peers.
    ClusterStatus,
    /// Hand off owned instances and leave the Active Membership.
    ClusterLeave,
}

/// Summary of an instance for `ps` style listings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceSummary {
    /// Instance identifier.
    pub instance_id: InstanceId,
    /// Referenced App identifier.
    pub app_id: AppId,
    /// Effective consistency policy.
    pub consistency: ConsistencyPolicy,
}

/// Dry-run plan for applying an instance manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstancePlan {
    /// Instance identifier.
    pub instance_id: InstanceId,
    /// Referenced App identifier.
    pub app_id: AppId,
    /// Pinned App revision, or `None` for latest.
    pub app_revision_id: Option<ContentDigest>,
    /// Effective consistency policy.
    pub consistency: ConsistencyPolicy,
    /// Capability difference against the currently approved effective set.
    pub capability_diff: ApprovalDiff,
    /// Whether applying needs owner approval for added capabilities.
    pub requires_approval: bool,
    /// Digest of the candidate effective capability set. Must be echoed in
    /// [`CapabilityApproval::fingerprint`].
    pub capability_fingerprint: ContentDigest,
}

/// One log entry returned by `InstanceLogs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// Timestamp in Unix microseconds.
    pub timestamp_micros: i64,
    /// Severity label (e.g. `info`, `warn`, `error`).
    pub level: String,
    /// Log message.
    pub message: String,
}

/// Node-level status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    /// Daemon version string.
    pub version: String,
    /// Node identifier.
    pub node_id: NodeId,
    /// Management API protocol version.
    pub protocol_version: u32,
    /// Enabled Extension identifiers.
    pub extensions: Vec<String>,
    /// Health of registered extensions.
    #[serde(default)]
    pub extension_health: Vec<ExtensionHealthStatus>,
}

/// Machine-readable health of one registered extension.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionHealthStatus {
    /// Extension identifier.
    pub extension: String,
    /// `ready`, `degraded`, or `unavailable`.
    pub status: String,
    /// Stable health code (`ok`, `reauth_required`, ...).
    pub code: String,
    /// Human-readable detail (never contains secrets).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Safe summary of a pending Harmion connect request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct HarmionPendingSummary {
    /// Harmion connection ID.
    pub connection_id: String,
    /// Loopback redirect URI used by the offer.
    pub redirect_uri: String,
    /// Connection expiry in Unix microseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_micros: Option<i64>,
    /// Optional verification URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_url: Option<String>,
}

/// Harmion extension status reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarmionStatus {
    /// Whether `ext-harmion` is registered on this daemon.
    pub registered: bool,
    /// Health code (`ok`, `reauth_required`, ...).
    pub health_code: String,
    /// Health message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health_message: Option<String>,
    /// Pending connection, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<HarmionPendingSummary>,
}

/// Result of starting a Harmion connection request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarmionConnectStarted {
    /// Harmion connection ID.
    pub connection_id: String,
    /// Loopback redirect URI.
    pub redirect_uri: String,
    /// Expiry in Unix microseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_micros: Option<i64>,
    /// Optional verification URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_url: Option<String>,
}

/// Result of polling a Harmion connection request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarmionConnectPoll {
    /// `pending`, `approved`, `denied`, `completed`, or `expired`.
    pub status: String,
    /// Expiry in Unix microseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_micros: Option<i64>,
}

/// Result of completing a Harmion connection request (no token values).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarmionConnectComplete {
    /// Completed connection ID.
    pub connection_id: String,
    /// OAuth client ID (not a secret).
    pub client_id: String,
    /// Granted scope string.
    pub scope: String,
    /// Health code after completion.
    pub health_code: String,
}

/// Management API response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "kebab-case")]
pub enum AdminResponse {
    /// Reply to `Ping`.
    Pong {
        /// Protocol version of the daemon.
        protocol_version: u32,
    },
    /// Reply to `NodeStatus`.
    NodeStatus {
        /// Current node status.
        status: NodeStatus,
    },
    /// Reply to `InstancePs`.
    InstanceList {
        /// Instances known to the node.
        instances: Vec<InstanceSummary>,
    },
    /// Reply to `PlanInstance`.
    InstancePlan {
        /// Computed plan.
        plan: InstancePlan,
    },
    /// Reply to `InstanceLogs`.
    LogEntries {
        /// Log entries, newest last.
        entries: Vec<LogEntry>,
    },
    /// Reply to `KvListKeys`.
    KvKeys {
        /// Keys in the page.
        keys: Vec<String>,
        /// Opaque continuation cursor.
        cursor: Option<u64>,
    },
    /// Reply to `KvGet`.
    KvValue {
        /// Requested key.
        key: String,
        /// Raw value bytes, or `None` when absent.
        value: Option<Vec<u8>>,
    },
    /// Reply to `SecretList`.
    SecretNames {
        /// Secret names only; never values.
        names: Vec<String>,
    },
    /// Reply to `HarmionStatus`.
    HarmionStatus {
        /// Harmion extension status.
        status: HarmionStatus,
    },
    /// Reply to `HarmionConnectStart`.
    HarmionConnectStarted {
        /// Started connection summary.
        started: HarmionConnectStarted,
    },
    /// Reply to `HarmionConnectPoll`.
    HarmionConnectPolled {
        /// Polled connection status.
        poll: HarmionConnectPoll,
    },
    /// Reply to `ClusterStatus`.
    ClusterStatus {
        /// Cluster status snapshot.
        status: ClusterStatusInfo,
    },
    /// Reply to `HarmionConnectComplete`.
    HarmionConnected {
        /// Completion summary.
        complete: HarmionConnectComplete,
    },
    /// Successful mutating request.
    Ack {
        /// Human-readable outcome.
        message: String,
    },
    /// Request failed.
    Error {
        /// Structured error.
        error: AdminError,
    },
}

/// Error decoding an envelope or checking its protocol version.
#[derive(Debug, thiserror::Error)]
pub enum AdminFrameError {
    /// Invalid JSON / schema.
    #[error("invalid admin frame JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// Version mismatch.
    #[error("unsupported admin protocol version {found} (supported: {supported})")]
    UnsupportedVersion {
        /// Version found on the wire.
        found: u32,
        /// Version supported by this build.
        supported: u32,
    },
}

fn check_version(version: u32) -> Result<(), AdminFrameError> {
    if version == ADMIN_PROTOCOL_VERSION {
        Ok(())
    } else {
        Err(AdminFrameError::UnsupportedVersion {
            found: version,
            supported: ADMIN_PROTOCOL_VERSION,
        })
    }
}

/// Encodes a value as a single newline-terminated JSON frame.
pub fn encode_line<T: Serialize>(value: &T) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = serde_json::to_vec(value)?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Decodes a single JSON frame (a trailing `\n` / `\r\n` is ignored).
pub fn decode_line<T: DeserializeOwned>(line: &[u8]) -> Result<T, serde_json::Error> {
    let mut bytes = line;
    if let Some(stripped) = bytes.strip_suffix(b"\n") {
        bytes = stripped;
    }
    if let Some(stripped) = bytes.strip_suffix(b"\r") {
        bytes = stripped;
    }
    serde_json::from_slice(bytes)
}

/// Encodes a request envelope with this build's protocol version.
pub fn encode_request_frame(request: &AdminRequest) -> Result<Vec<u8>, serde_json::Error> {
    encode_line(&AdminRequestEnvelope::new(request.clone()))
}

/// Decodes and version-checks a request frame.
pub fn decode_request_frame(line: &[u8]) -> Result<AdminRequest, AdminFrameError> {
    let envelope: AdminRequestEnvelope = decode_line(line)?;
    check_version(envelope.admin_version)?;
    Ok(envelope.request)
}

/// Encodes a response envelope with this build's protocol version.
pub fn encode_response_frame(response: &AdminResponse) -> Result<Vec<u8>, serde_json::Error> {
    encode_line(&AdminResponseEnvelope::new(response.clone()))
}

/// Decodes and version-checks a response frame.
pub fn decode_response_frame(line: &[u8]) -> Result<AdminResponse, AdminFrameError> {
    let envelope: AdminResponseEnvelope = decode_line(line)?;
    check_version(envelope.admin_version)?;
    Ok(envelope.response)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(hex: char) -> ContentDigest {
        ContentDigest::parse(format!("sha256:{}", hex.to_string().repeat(64))).unwrap()
    }

    #[test]
    fn request_envelopes_roundtrip_and_carry_version() {
        let frame = encode_request_frame(&AdminRequest::Ping).unwrap();
        let text = String::from_utf8(frame.clone()).unwrap();
        assert!(text.contains("\"admin_version\":3"));
        assert!(text.contains("\"method\":\"ping\""));
        assert_eq!(decode_request_frame(&frame).unwrap(), AdminRequest::Ping);

        let run = AdminRequest::RunTrigger {
            instance: InstanceId::parse("mote-summarizer").unwrap(),
            trigger: TriggerName::parse("reseed").unwrap(),
        };
        let frame = encode_request_frame(&run).unwrap();
        assert_eq!(decode_request_frame(&frame).unwrap(), run);
    }

    #[test]
    fn unsupported_protocol_versions_are_rejected() {
        let line = br#"{"admin_version":1,"method":"ping"}"#;
        assert!(matches!(
            decode_request_frame(line),
            Err(AdminFrameError::UnsupportedVersion {
                found: 1,
                supported: ADMIN_PROTOCOL_VERSION
            })
        ));
        let line = br#"{"admin_version":1,"result":"pong","protocol_version":1}"#;
        assert!(matches!(
            decode_response_frame(line),
            Err(AdminFrameError::UnsupportedVersion { found: 1, .. })
        ));
        let frame = encode_response_frame(&AdminResponse::Pong {
            protocol_version: ADMIN_PROTOCOL_VERSION,
        })
        .unwrap();
        assert!(
            String::from_utf8(frame.clone())
                .unwrap()
                .contains("\"admin_version\":3")
        );
        assert_eq!(
            decode_response_frame(&frame).unwrap(),
            AdminResponse::Pong {
                protocol_version: ADMIN_PROTOCOL_VERSION
            }
        );
    }

    #[test]
    fn publish_app_carries_artifact_references_not_build_commands() {
        let wasm = ArtifactRef {
            digest: digest('a'),
            blob: BlobId::parse("sha256:abc123").unwrap(),
            size_bytes: 4096,
        };
        let request = AdminRequest::PublishApp {
            manifest_toml: "[app]\n".to_owned(),
            revision_id: digest('b'),
            wasm: wasm.clone(),
            assets: None,
        };
        let frame = encode_request_frame(&request).unwrap();
        let text = String::from_utf8(frame).unwrap();
        assert!(!text.contains("build"));
        assert!(text.contains("sha256:aaa"));
        assert_eq!(decode_request_frame(text.as_bytes()).unwrap(), request);
    }

    #[test]
    fn put_blob_carries_digest_and_size_not_bytes() {
        let digest = digest('e');
        let request = AdminRequest::PutBlob {
            digest: digest.clone(),
            size_bytes: 4096,
        };
        let frame = encode_request_frame(&request).unwrap();
        let text = String::from_utf8(frame.clone()).unwrap();
        assert!(text.contains("\"method\":\"put-blob\""));
        assert!(text.contains(&digest.to_string()));
        assert_eq!(decode_request_frame(&frame).unwrap(), request);
        assert!(ADMIN_PROTOCOL_VERSION == 3);
    }

    #[test]
    fn secret_set_request_never_carries_secret_value() {
        let request = AdminRequest::SecretSet {
            name: "OPENAI_API_KEY".to_owned(),
            value_len: 32,
        };
        let frame = encode_request_frame(&request).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(value["method"], "secret-set");
        assert_eq!(value["name"], "OPENAI_API_KEY");
        assert_eq!(value["value_len"], 32);
        assert!(value.get("value").is_none());
        assert!(value.get("secret").is_none());
        assert_eq!(decode_request_frame(&frame).unwrap(), request);
    }

    #[test]
    fn approval_and_plan_shapes_roundtrip() {
        let plan = InstancePlan {
            instance_id: InstanceId::parse("mote-to-anki").unwrap(),
            app_id: AppId::parse("llm-router").unwrap(),
            app_revision_id: Some(digest('c')),
            consistency: ConsistencyPolicy::BoundedLease,
            capability_diff: ApprovalDiff::default(),
            requires_approval: false,
            capability_fingerprint: digest('d'),
        };
        let response = AdminResponse::InstancePlan { plan: plan.clone() };
        let frame = encode_response_frame(&response).unwrap();
        assert_eq!(decode_response_frame(&frame).unwrap(), response);

        let request = AdminRequest::ApplyInstance {
            toml: "[instance]\n".to_owned(),
            approval: Some(CapabilityApproval {
                fingerprint: digest('d'),
                approved_by: "owner".to_owned(),
                approved_at_micros: 123,
            }),
        };
        let frame = encode_request_frame(&request).unwrap();
        assert_eq!(decode_request_frame(&frame).unwrap(), request);
    }

    #[test]
    fn responses_roundtrip() {
        let status = AdminResponse::NodeStatus {
            status: NodeStatus {
                version: "0.1.0".to_owned(),
                node_id: NodeId::new("node-a").unwrap(),
                protocol_version: ADMIN_PROTOCOL_VERSION,
                extensions: vec![],
                extension_health: vec![],
            },
        };
        let frame = encode_response_frame(&status).unwrap();
        assert_eq!(decode_response_frame(&frame).unwrap(), status);

        let value = AdminResponse::KvValue {
            key: "k".to_owned(),
            value: Some(vec![1, 2, 3]),
        };
        let frame = encode_response_frame(&value).unwrap();
        assert_eq!(decode_response_frame(&frame).unwrap(), value);
    }
}
