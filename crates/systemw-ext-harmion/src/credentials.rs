//! Node-local Harmion connection, OAuth credential, and pending-connection
//! records. Every record is stored through the node's encrypted Secret Store;
//! Debug output never reveals tokens, request secrets, or PKCE verifiers.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use harmion_client::protocol::{self, ConnectionInfo};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Reserved Secret Store name for the node-local Harmion connection.
pub const SECRET_CONNECTION: &str = "ext.harmion.connection";
/// Reserved Secret Store name for the rotated OAuth tokens.
pub const SECRET_TOKENS: &str = "ext.harmion.oauth.tokens";
/// Reserved Secret Store name for the in-progress connection request.
pub const SECRET_PENDING: &str = "ext.harmion.oauth.pending";

/// Maximum serialized OAuth root certificate size.
pub const MAX_OAUTH_ROOT_BYTES: usize = 64 * 1024;

/// Encrypted node-local storage abstraction used by the credential manager.
pub trait CredentialStore: Send + Sync {
    /// Reads a raw value by reserved name.
    fn get(&self, name: &str) -> Result<Option<Vec<u8>>, String>;
    /// Atomically replaces a value.
    fn set(&self, name: &str, value: &[u8]) -> Result<(), String>;
    /// Deletes a value if present.
    fn remove(&self, name: &str) -> Result<(), String>;
}

/// In-memory store used by unit tests.
#[derive(Clone, Default)]
pub struct MemoryCredentialStore {
    values: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
}

impl MemoryCredentialStore {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of stored records (test helper).
    pub fn len(&self) -> usize {
        self.values
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// True when the store holds no records.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl CredentialStore for MemoryCredentialStore {
    fn get(&self, name: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(self
            .values
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(name)
            .cloned())
    }

    fn set(&self, name: &str, value: &[u8]) -> Result<(), String> {
        self.values
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(name.to_owned(), value.to_vec());
        Ok(())
    }

    fn remove(&self, name: &str) -> Result<(), String> {
        self.values
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(name);
        Ok(())
    }
}

/// Persisted connection identity and optional OAuth root CA.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredConnection {
    /// Harmion App API connection info with pinned TLS leaf.
    pub connection: ConnectionInfo,
    /// Hex-encoded DER of the OAuth origin's root CA, when configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_root_der_hex: Option<String>,
    /// Fingerprint binding credentials to cluster, node, and TLS certificate.
    pub fingerprint: String,
}

impl StoredConnection {
    /// Validates the connection and optional root CA and computes the fingerprint.
    pub fn new(
        connection: ConnectionInfo,
        oauth_root_der: Option<Vec<u8>>,
    ) -> Result<Self, String> {
        // Reuse the client's endpoint/certificate validation without keeping
        // the throwaway client.
        harmion_client::Client::new(connection.clone(), [0u8; 32])
            .map_err(|_| "invalid Harmion connection info".to_owned())?;
        if connection.version != 1 {
            return Err("unsupported Harmion connection version".to_owned());
        }
        if let Some(root) = &oauth_root_der
            && (root.is_empty() || root.len() > MAX_OAUTH_ROOT_BYTES)
        {
            return Err("invalid OAuth root certificate length".to_owned());
        }
        let fingerprint = connection_fingerprint(&connection)?;
        Ok(Self {
            connection,
            oauth_root_der_hex: oauth_root_der.map(|root| protocol::hex(&root)),
            fingerprint,
        })
    }

    /// Decodes the optional OAuth root DER.
    pub fn oauth_root_der(&self) -> Result<Option<Vec<u8>>, String> {
        self.oauth_root_der_hex
            .as_deref()
            .map(|hex| {
                protocol::unhex_bytes(hex, MAX_OAUTH_ROOT_BYTES)
                    .map_err(|_| "invalid stored OAuth root certificate".to_owned())
            })
            .transpose()
    }
}

/// Computes the stable connection fingerprint from cluster, node, and pinned
/// App API certificate bytes.
pub fn connection_fingerprint(connection: &ConnectionInfo) -> Result<String, String> {
    let cluster = protocol::unhex::<32>(&connection.cluster_id)
        .map_err(|_| "invalid cluster id in Harmion connection info".to_owned())?;
    let node = protocol::unhex::<32>(&connection.node_id)
        .map_err(|_| "invalid node id in Harmion connection info".to_owned())?;
    let certificate = protocol::unhex_bytes(&connection.certificate, 64 * 1024)
        .map_err(|_| "invalid certificate in Harmion connection info".to_owned())?;
    let mut hasher = Sha256::new();
    hasher.update(b"systemw/harmion-connection/v1\0");
    hasher.update(cluster);
    hasher.update(node);
    hasher.update(&certificate);
    Ok(protocol::hex(&hasher.finalize()))
}

/// Persisted OAuth credential set. Never logged or returned to guests.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredCredentials {
    /// Fingerprint of the connection this credential is bound to.
    pub connection_fingerprint: String,
    /// OAuth client ID (32-byte hex).
    pub client_id: String,
    /// Current access token (32-byte hex). Max lifetime 10 minutes.
    pub access_token: String,
    /// Current rotated refresh token (32-byte hex).
    pub refresh_token: String,
    /// Access-token expiry as local Unix microseconds.
    pub expires_at_micros: i64,
    /// Granted scope string.
    #[serde(default)]
    pub scope: String,
    /// When the refresh-token family was first issued (local Unix microseconds).
    pub authorized_at_micros: i64,
    /// Family hard expiry (local Unix microseconds, normally +30 days).
    #[serde(default)]
    pub family_expires_at_micros: Option<i64>,
}

impl std::fmt::Debug for StoredCredentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StoredCredentials")
            .field("connection_fingerprint", &self.connection_fingerprint)
            .field("client_id", &self.client_id)
            .field("access_token", &"[redacted]")
            .field("refresh_token", &"[redacted]")
            .field("expires_at_micros", &self.expires_at_micros)
            .field("scope", &self.scope)
            .field("authorized_at_micros", &self.authorized_at_micros)
            .field("family_expires_at_micros", &self.family_expires_at_micros)
            .finish()
    }
}

impl StoredCredentials {
    /// Validates token and client-id encodings.
    pub fn validate(&self) -> Result<(), String> {
        if protocol::unhex::<32>(&self.client_id).is_err()
            || protocol::unhex::<32>(&self.access_token).is_err()
            || protocol::unhex::<32>(&self.refresh_token).is_err()
            || self.connection_fingerprint.len() != 64
        {
            return Err("stored Harmion credential has an invalid encoding".to_owned());
        }
        Ok(())
    }
}

/// Persisted in-progress connection request.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingConnection {
    /// Fingerprint of the connection used to start this request.
    pub connection_fingerprint: String,
    /// Harmion connection ID (32-byte hex).
    pub connection_id: String,
    /// One-time request secret (32-byte hex).
    pub request_secret: String,
    /// PKCE code verifier (base64url, 43 characters).
    pub code_verifier: String,
    /// Loopback redirect URI supplied in the offer.
    pub redirect_uri: String,
    /// OAuth state parameter.
    pub state: String,
    /// Connection expiry as Unix microseconds when provided by Harmion.
    pub expires_at_micros: Option<i64>,
    /// Optional owner verification URL returned by Harmion.
    pub verification_url: Option<String>,
    /// Local creation time in Unix microseconds.
    pub started_at_micros: i64,
}

impl std::fmt::Debug for PendingConnection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingConnection")
            .field("connection_fingerprint", &self.connection_fingerprint)
            .field("connection_id", &self.connection_id)
            .field("request_secret", &"[redacted]")
            .field("code_verifier", &"[redacted]")
            .field("redirect_uri", &self.redirect_uri)
            .field("state", &self.state)
            .field("expires_at_micros", &self.expires_at_micros)
            .field("verification_url", &self.verification_url)
            .field("started_at_micros", &self.started_at_micros)
            .finish()
    }
}

/// Public (non-secret) summary of a pending connection, safe for CLI output.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingSummary {
    /// Harmion connection ID.
    pub connection_id: String,
    /// Loopback redirect URI used by the offer.
    pub redirect_uri: String,
    /// Connection expiry in Unix microseconds, if known.
    pub expires_at_micros: Option<i64>,
    /// Optional browser verification URL.
    pub verification_url: Option<String>,
}

impl PendingConnection {
    /// Strips secrets before returning a summary to the CLI.
    pub fn summary(&self) -> PendingSummary {
        PendingSummary {
            connection_id: self.connection_id.clone(),
            redirect_uri: self.redirect_uri.clone(),
            expires_at_micros: self.expires_at_micros,
            verification_url: self.verification_url.clone(),
        }
    }
}

/// Parses an OAuth root certificate supplied as PEM or raw DER.
pub fn parse_oauth_root(input: &[u8]) -> Result<Vec<u8>, String> {
    if input.is_empty() {
        return Err("OAuth root certificate is empty".to_owned());
    }
    let text = std::str::from_utf8(input).ok();
    let is_pem = text.is_some_and(|text| text.contains("-----BEGIN CERTIFICATE-----"));
    let der = if is_pem {
        let text = text.expect("checked above");
        let start = text
            .find("-----BEGIN CERTIFICATE-----")
            .ok_or_else(|| "missing PEM certificate header".to_owned())?;
        let after_header = &text[start + "-----BEGIN CERTIFICATE-----".len()..];
        let end = after_header
            .find("-----END CERTIFICATE-----")
            .ok_or_else(|| "missing PEM certificate footer".to_owned())?;
        let body: String = after_header[..end]
            .chars()
            .filter(|character| !character.is_ascii_whitespace())
            .collect();
        base64::engine::general_purpose::STANDARD
            .decode(body.as_bytes())
            .map_err(|_| "invalid PEM certificate base64".to_owned())?
    } else {
        input.to_vec()
    };
    if der.is_empty() || der.len() > MAX_OAUTH_ROOT_BYTES {
        return Err(format!(
            "OAuth root certificate must be 1..={MAX_OAUTH_ROOT_BYTES} DER bytes"
        ));
    }
    Ok(der)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn connection() -> ConnectionInfo {
        ConnectionInfo {
            version: 1,
            cluster_id: "11".repeat(32),
            node_id: "22".repeat(32),
            certificate: "33".repeat(32),
            endpoint: "127.0.0.1:4443".to_owned(),
            oauth_origin: Some("https://127.0.0.1:8788".to_owned()),
        }
    }

    #[test]
    fn credentials_debug_output_redacts_tokens() {
        let credentials = StoredCredentials {
            connection_fingerprint: "aa".repeat(32),
            client_id: "bb".repeat(32),
            access_token: "cc".repeat(32),
            refresh_token: "dd".repeat(32),
            expires_at_micros: 1,
            scope: "read:all write:all".to_owned(),
            authorized_at_micros: 0,
            family_expires_at_micros: None,
        };
        let debug = format!("{credentials:?}");
        assert!(!debug.contains(&"cc".repeat(32)));
        assert!(!debug.contains(&"dd".repeat(32)));
        credentials.validate().unwrap();

        let pending = PendingConnection {
            connection_fingerprint: "aa".repeat(32),
            connection_id: "ee".repeat(32),
            request_secret: "ff".repeat(32),
            code_verifier: "verifier-secret".to_owned(),
            redirect_uri: "http://127.0.0.1:1234/callback".to_owned(),
            state: "state".to_owned(),
            expires_at_micros: Some(2),
            verification_url: None,
            started_at_micros: 1,
        };
        let debug = format!("{pending:?}");
        assert!(!debug.contains(&"ff".repeat(32)));
        assert!(!debug.contains("verifier-secret"));
    }

    #[test]
    fn fingerprint_binds_cluster_node_and_certificate() {
        let base = connection();
        let fingerprint = connection_fingerprint(&base).unwrap();
        let mut other = base.clone();
        other.node_id = "44".repeat(32);
        assert_ne!(connection_fingerprint(&other).unwrap(), fingerprint);
        let mut other = base.clone();
        other.endpoint = "127.0.0.1:9999".to_owned();
        assert_eq!(connection_fingerprint(&other).unwrap(), fingerprint);
    }

    #[test]
    fn oauth_root_accepts_pem_and_der_only() {
        let pem = b"-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n";
        assert_eq!(parse_oauth_root(pem).unwrap(), vec![1, 2, 3]);
        assert_eq!(parse_oauth_root(&[1, 2, 3]).unwrap(), vec![1, 2, 3]);
        assert!(parse_oauth_root(b"").is_err());
        assert!(
            parse_oauth_root(b"-----BEGIN CERTIFICATE-----\n!bad\n-----END CERTIFICATE-----")
                .is_err()
        );
    }
}
