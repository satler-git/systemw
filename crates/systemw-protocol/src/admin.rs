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
//!
//! ## Extension operations
//!
//! Extension-specific operations are not part of this schema. The core carries
//! them opaquely in [`AdminRequest::ExtensionCall`] /
//! [`AdminResponse::ExtensionResult`]: an Extension id, an operation name, and
//! an optional JSON payload that the Extension itself defines and interprets.
//! Adding an Extension therefore never changes this contract.

use std::path::PathBuf;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use systemw_domain::{AppId, ConsistencyPolicy, Epoch, InstanceId, NodeId, TriggerName};

use crate::capability::ApprovalDiff;
use crate::digest::{BlobId, ContentDigest};

/// Management API protocol version reported in envelopes and status replies.
pub const ADMIN_PROTOCOL_VERSION: u32 = 4;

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

    /// Creates an error from a machine-readable code supplied by the producer
    /// (for example an Extension's stable health code), never parsed out of
    /// `message`.
    ///
    /// The code is normalized to the `lower_snake_case` shape the CLI relies
    /// on; an empty or malformed code falls back to `internal` so the
    /// machine-readable field is always a usable identifier.
    pub fn from_stable_code(code: impl Into<String>, message: impl Into<String>) -> Self {
        let code = code.into();
        let code = normalize_error_code(&code);
        Self::new(code, message)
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

/// Normalizes a producer-supplied error code to the stable `[a-z0-9_]`
/// identifier shape, falling back to `internal` when it is unusable.
fn normalize_error_code(code: &str) -> String {
    let code = code.trim();
    if !code.is_empty()
        && code
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')
    {
        code.to_owned()
    } else {
        "internal".to_owned()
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
    /// List the instances known to this node.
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
    /// Remove an instance and its node-local state (KV, alarms, logs,
    /// approvals, baseline).
    ///
    /// The instance must be stopped first, so a live guest is never deleted
    /// out from under its own rows. Committed ownership is left alone: that
    /// belongs to the Raft state machine, not to the node's store.
    RemoveInstance {
        /// Target instance.
        instance: InstanceId,
    },
    /// Force-release a `Committed` handoff whose target is lost.
    ///
    /// Unlike `StopInstance` this changes ownership: it clears a handoff that
    /// committed but whose target can no longer activate, returning ownership
    /// to a live node (the handoff source by default) at a new epoch.
    ForceReleaseInstance {
        /// Target instance.
        instance: InstanceId,
        /// New owner; `None` prefers the handoff source.
        target: Option<NodeId>,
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
    /// Show cluster role, leader, Active Membership and known peers.
    ClusterStatus,
    /// Hand off owned instances and leave the Active Membership.
    ClusterLeave,
    /// Invoke an extension-specific management operation.
    ///
    /// The core treats `op` and `payload` as opaque: each Extension defines its
    /// own operation names and JSON payload shapes and answers through
    /// [`AdminResponse::ExtensionResult`]. `extension` names the target
    /// Extension id (`[ext.<id>]`); `None` asks the daemon to try every
    /// registered Extension in registration order.
    ExtensionCall {
        /// Target Extension id, or `None` to try every registered Extension.
        extension: Option<String>,
        /// Extension-defined operation name.
        op: String,
        /// Optional Extension-defined JSON payload.
        payload: Option<String>,
    },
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
    /// Reply to `ClusterStatus`.
    ClusterStatus {
        /// Cluster status snapshot.
        status: ClusterStatusInfo,
    },
    /// Reply to `ForceReleaseInstance`.
    InstanceReleased {
        /// Instance that was released.
        instance: InstanceId,
        /// Node that now owns the instance.
        owner: NodeId,
        /// New fencing epoch.
        epoch: Epoch,
    },
    /// Reply to `ExtensionCall`.
    ExtensionResult {
        /// Extension that handled the operation.
        extension: String,
        /// Extension-defined JSON payload.
        payload: Option<String>,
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
        assert!(text.contains("\"admin_version\":4"));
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
                .contains("\"admin_version\":4")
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
        assert!(ADMIN_PROTOCOL_VERSION == 4);
    }

    #[test]
    fn extension_calls_carry_opaque_op_and_payload() {
        let request = AdminRequest::ExtensionCall {
            extension: Some("example".to_owned()),
            op: "connect-start".to_owned(),
            payload: Some(r#"{"redirect_uri":"http://127.0.0.1:1/callback"}"#.to_owned()),
        };
        let frame = encode_request_frame(&request).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(value["method"], "extension-call");
        assert_eq!(value["extension"], "example");
        assert_eq!(value["op"], "connect-start");
        assert_eq!(decode_request_frame(&frame).unwrap(), request);

        // An unspecified target lets the daemon try every registered
        // Extension; the core never interprets `op` or `payload`.
        let request = AdminRequest::ExtensionCall {
            extension: None,
            op: "status".to_owned(),
            payload: None,
        };
        let frame = encode_request_frame(&request).unwrap();
        assert_eq!(decode_request_frame(&frame).unwrap(), request);

        let response = AdminResponse::ExtensionResult {
            extension: "example".to_owned(),
            payload: Some("{}".to_owned()),
        };
        let frame = encode_response_frame(&response).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(value["result"], "extension-result");
        assert_eq!(decode_response_frame(&frame).unwrap(), response);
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

    #[test]
    fn stable_codes_are_taken_from_the_argument_and_never_from_the_message() {
        let error = AdminError::from_stable_code("reauth_required", "token: refresh failed");
        assert_eq!(error.code, "reauth_required");
        assert_eq!(error.message, "token: refresh failed");

        // A malformed code falls back instead of leaking message text or
        // producing an unusable identifier.
        let error = AdminError::from_stable_code("Not A Code", "detail");
        assert_eq!(error.code, "internal");
        let error = AdminError::from_stable_code("  ", "detail");
        assert_eq!(error.code, "internal");
    }
}
