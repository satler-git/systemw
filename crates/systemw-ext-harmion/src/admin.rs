//! Harmion's own management-API operation names and DTOs.
//!
//! The core management API (`systemw-protocol`) is extension-neutral: it only
//! carries an opaque operation name plus a JSON payload
//! (`AdminRequest::ExtensionCall` / `AdminResponse::ExtensionResult`). Harmion's
//! operation names and DTOs therefore live here and cross that boundary as JSON
//! text, so adding or changing an extension operation never edits the core
//! contract or the daemon.
//!
//! No DTO in this module carries secret values or tokens.

use serde::{Deserialize, Serialize};

use crate::manager::ManagerError;

/// Operation: report extension health and any pending connection.
pub const OP_STATUS: &str = "status";
/// Operation: import a local connection and begin the owner-approval flow.
pub const OP_CONNECT_START: &str = "connect-start";
/// Operation: poll the pending connection request.
pub const OP_CONNECT_POLL: &str = "connect-poll";
/// Operation: complete an approved connection and store tokens encrypted.
pub const OP_CONNECT_COMPLETE: &str = "connect-complete";

/// Maps a manager failure to the stable management-API error code the CLI and
/// operators rely on.
pub fn manager_error_code(err: &ManagerError) -> &'static str {
    match err {
        ManagerError::NotConnected
        | ManagerError::ReauthRequired(_)
        | ManagerError::ConnectionMismatch => "reauth_required",
        ManagerError::Api { status: 401, .. } => "reauth_required",
        ManagerError::Api { status: 403, .. } => "forbidden",
        ManagerError::Api { .. } => "harmion_api_error",
        ManagerError::Transport(_) => "harmion_unreachable",
        ManagerError::Timeout => "harmion_timeout",
        ManagerError::InvalidRequest(_) => "invalid_request",
        ManagerError::InvalidResponse => "harmion_invalid_response",
        ManagerError::Storage(_) => "storage_error",
    }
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

/// Reply to [`OP_STATUS`].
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

/// Reply to [`OP_CONNECT_START`].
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

/// Reply to [`OP_CONNECT_POLL`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarmionConnectPoll {
    /// `pending`, `approved`, `denied`, `completed`, or `expired`.
    pub status: String,
    /// Expiry in Unix microseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_micros: Option<i64>,
}

/// Reply to [`OP_CONNECT_COMPLETE`] (no token values).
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

/// Payload of [`OP_CONNECT_START`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarmionConnectStartRequest {
    /// Harmion `connection.json` contents.
    pub connection_json: String,
    /// Optional OAuth root certificate in PEM form.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_root_pem: Option<String>,
    /// Loopback HTTP redirect URI for the connection offer.
    pub redirect_uri: String,
    /// Start a new request even when an unexpired pending request exists.
    #[serde(default)]
    pub force_new: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_payload_never_carries_secret_values() {
        let status = HarmionStatus {
            registered: true,
            health_code: "ok".to_owned(),
            health_message: None,
            pending: Some(HarmionPendingSummary {
                connection_id: "c1".to_owned(),
                redirect_uri: "http://127.0.0.1:1/callback".to_owned(),
                expires_at_micros: Some(42),
                verification_url: None,
            }),
        };
        let json = serde_json::to_string(&status).unwrap();
        // Optional absent fields stay absent so the CLI output shape is stable.
        assert!(!json.contains("health_message"));
        assert!(!json.contains("verification_url"));
        assert!(json.contains("\"health_code\":\"ok\""));
        assert_eq!(
            serde_json::from_str::<HarmionStatus>(&json).unwrap(),
            status
        );
    }

    #[test]
    fn connect_start_request_roundtrips() {
        let request = HarmionConnectStartRequest {
            connection_json: "{\"endpoint\":\"x\"}".to_owned(),
            oauth_root_pem: Some("-----BEGIN CERTIFICATE-----".to_owned()),
            redirect_uri: "http://127.0.0.1:1/callback".to_owned(),
            force_new: true,
        };
        let json = serde_json::to_string(&request).unwrap();
        assert_eq!(
            serde_json::from_str::<HarmionConnectStartRequest>(&json).unwrap(),
            request
        );
    }

    #[test]
    fn manager_errors_map_to_stable_codes() {
        assert_eq!(
            manager_error_code(&ManagerError::Transport("boom".to_owned())),
            "harmion_unreachable"
        );
        assert_eq!(
            manager_error_code(&ManagerError::Api {
                status: 401,
                code: None
            }),
            "reauth_required"
        );
        assert_eq!(
            manager_error_code(&ManagerError::Api {
                status: 403,
                code: None
            }),
            "forbidden"
        );
        assert_eq!(
            manager_error_code(&ManagerError::Timeout),
            "harmion_timeout"
        );
    }
}
