//! Node-local Harmion credential manager and connect-flow operations.
//!
//! A single manager per node serializes token refresh, persists rotated
//! tokens before returning them to callers, and updates cached health with
//! machine-readable reason codes. It never logs or returns raw token values.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use harmion_client::protocol::connect::{
    ConnectionCompleteRequest, ConnectionOffer, ConnectionStatusRequest, validate_redirect,
};
use harmion_client::protocol::{FilterSpec, GrantSpec, TokenFormat};
use harmion_client::{Client, Error as HarmionError, OAuthTokenClient};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::credentials::{
    CredentialStore, PendingConnection, PendingSummary, SECRET_CONNECTION, SECRET_PENDING,
    SECRET_TOKENS, StoredConnection, StoredCredentials, connection_fingerprint, parse_oauth_root,
};
use crate::health::{
    HEALTH_CONNECTION_MISMATCH, HEALTH_CREDENTIAL_STORAGE, HEALTH_GRANT_MISSING,
    HEALTH_GRANT_NARROWED, HEALTH_REAUTH_REQUIRED, HEALTH_TOKEN_INVALID, HEALTH_UNREACHABLE,
    SharedHealth,
};

/// Access tokens are refreshed proactively this far before expiry.
const REFRESH_AHEAD_MICROS: i64 = 30 * 1_000_000;
/// Harmion refresh-token families are capped at 30 days from first issuance.
const FAMILY_TTL_MICROS: i64 = 30 * 24 * 60 * 60 * 1_000_000;
/// Maximum accepted access-token lifetime reported by a node.
///
/// `docs/harmion-ext-contract.md` §「access token は最長 10 分」 and
/// `docs/harmion-oauth-token-lifecycle.md` (`ACCESS_TTL_SECONDS = 10 * 60`)
/// define the contract ceiling. An `expires_in` above this is outside the
/// documented behaviour, so it is rejected as `InvalidResponse` rather than
/// trusted: accepting up to 3600s would skip refresh for almost an hour and
/// surface as a sustained 401 stream.
///
/// The same bound is applied to the `expires_in` returned by the proactive
/// refresh path before the rotated tokens are stored.
const MAX_ACCESS_TTL_SECONDS: i64 = 10 * 60;
/// Delay before retrying a refresh whose response may have been lost.
const REFRESH_RETRY_DELAY: Duration = Duration::from_millis(250);
/// Maximum length of a CLI-facing verification URL.
const MAX_VERIFICATION_URL_BYTES: usize = 2048;

/// Manager operation error. Response bodies and token values are never kept.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ManagerError {
    /// No Harmion connection or credential is configured.
    #[error("no Harmion connection or OAuth credential is configured")]
    NotConnected,
    /// Owner reauthorization is required.
    #[error("Harmion reauthorization is required: {0}")]
    ReauthRequired(String),
    /// Stored credential is bound to a different connection.
    #[error("Harmion connection no longer matches the stored credential")]
    ConnectionMismatch,
    /// Harmion returned a structured API error.
    #[error("Harmion API error (status {status}, code {code:?})")]
    Api {
        /// HTTP status code.
        status: u16,
        /// Machine-readable Harmion code, when present.
        code: Option<String>,
    },
    /// Transport failure reaching the local Harmion node.
    #[error("Harmion is unreachable: {0}")]
    Transport(String),
    /// The local Harmion node did not answer in time.
    #[error("Harmion request timed out")]
    Timeout,
    /// Request could not be encoded or was invalid.
    #[error("invalid Harmion request: {0}")]
    InvalidRequest(String),
    /// Harmion returned an unexpected response shape.
    #[error("invalid Harmion response")]
    InvalidResponse,
    /// Node-local encrypted storage failed.
    #[error("Harmion credential storage failed: {0}")]
    Storage(String),
}

impl ManagerError {
    /// True when the error means a new authorization flow is required.
    pub fn requires_reauthorization(&self) -> bool {
        matches!(
            self,
            Self::NotConnected | Self::ReauthRequired(_) | Self::ConnectionMismatch
        )
    }
}

/// Safe result of starting a connect request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectStart {
    /// Harmion connection ID.
    pub connection_id: String,
    /// Loopback redirect URI used by the offer.
    pub redirect_uri: String,
    /// Expiry in Unix microseconds.
    pub expires_at_micros: Option<i64>,
    /// Optional verification URL for the owner.
    pub verification_url: Option<String>,
}

impl From<PendingSummary> for ConnectStart {
    fn from(summary: PendingSummary) -> Self {
        Self {
            connection_id: summary.connection_id,
            redirect_uri: summary.redirect_uri,
            expires_at_micros: summary.expires_at_micros,
            verification_url: summary.verification_url,
        }
    }
}

/// Result of polling a pending connection request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectPoll {
    /// Harmion connection status (`pending`, `approved`, `denied`,
    /// `completed`, `expired`).
    pub status: String,
    /// Connection expiry in Unix microseconds, when reported.
    pub expires_at_micros: Option<i64>,
}

/// Safe result of completing a connect request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectComplete {
    /// Harmion connection ID that completed.
    pub connection_id: String,
    /// OAuth client ID (not a secret).
    pub client_id: String,
    /// Granted scope string.
    pub scope: String,
    /// Local health immediately after completion.
    pub health_code: String,
}

/// One manager per node, shared by extension hooks and background probes.
#[derive(Clone)]
pub struct HarmionManager {
    store: Arc<dyn CredentialStore>,
    health: SharedHealth,
    state_lock: Arc<tokio::sync::Mutex<()>>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
}

impl HarmionManager {
    /// Creates a manager backed by the node's encrypted Secret Store.
    pub fn new(store: Arc<dyn CredentialStore>) -> Self {
        Self::with_clock(store, Arc::new(current_micros))
    }

    /// Creates a manager with an injected clock (tests).
    pub fn with_clock(
        store: Arc<dyn CredentialStore>,
        clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> Self {
        Self {
            store,
            health: SharedHealth::new(),
            state_lock: Arc::new(tokio::sync::Mutex::new(())),
            clock,
        }
    }

    /// Shared health handle.
    pub fn health(&self) -> SharedHealth {
        self.health.clone()
    }

    fn now(&self) -> i64 {
        (self.clock)()
    }

    /// Imports or replaces the node-local Harmion connection info and OAuth
    /// root. A different connection identity discards stored credentials.
    pub fn import_connection(
        &self,
        connection: harmion_client::protocol::ConnectionInfo,
        oauth_root_der: Option<Vec<u8>>,
    ) -> Result<StoredConnection, ManagerError> {
        let existing = self.load_connection().ok().flatten();
        let fingerprint =
            connection_fingerprint(&connection).map_err(ManagerError::InvalidRequest)?;
        let same_connection = existing
            .as_ref()
            .is_some_and(|stored| stored.fingerprint == fingerprint);
        let root = match oauth_root_der {
            Some(root) => Some(root),
            None if same_connection => existing
                .as_ref()
                .map(StoredConnection::oauth_root_der)
                .transpose()
                .map_err(ManagerError::InvalidRequest)?
                .flatten(),
            None => None,
        };
        let stored =
            StoredConnection::new(connection, root).map_err(ManagerError::InvalidRequest)?;

        if let Some(previous) = &existing
            && previous.fingerprint != stored.fingerprint
        {
            self.store
                .remove(SECRET_TOKENS)
                .map_err(ManagerError::Storage)?;
            self.store
                .remove(SECRET_PENDING)
                .map_err(ManagerError::Storage)?;
            self.health.unavailable(
                HEALTH_CONNECTION_MISMATCH,
                "Harmion connection identity changed; reauthorization is required",
            );
        }

        let bytes = serde_json::to_vec(&stored).map_err(|_| ManagerError::InvalidResponse)?;
        self.store
            .set(SECRET_CONNECTION, &bytes)
            .map_err(ManagerError::Storage)?;
        Ok(stored)
    }

    /// Starts or resumes a connect request. Existing non-expired pending
    /// request is returned unless `force_new` is set.
    ///
    /// JSON/PEM entry point used by the daemon admin API without exposing
    /// `harmion-client` types to the core crates.
    pub async fn connect_start_from_json(
        &self,
        connection_json: &str,
        oauth_root_pem: Option<&str>,
        redirect_uri: String,
        force_new: bool,
    ) -> Result<ConnectStart, ManagerError> {
        let connection: harmion_client::protocol::ConnectionInfo =
            serde_json::from_str(connection_json).map_err(|_| {
                ManagerError::InvalidRequest("invalid Harmion connection JSON".to_owned())
            })?;
        let oauth_root_der = oauth_root_pem
            .map(|pem| {
                parse_oauth_root(pem.as_bytes()).map_err(|err| {
                    ManagerError::InvalidRequest(format!("invalid OAuth root PEM: {err}"))
                })
            })
            .transpose()?;
        self.connect_start(connection, oauth_root_der, redirect_uri, force_new)
            .await
    }

    pub async fn connect_start(
        &self,
        connection: harmion_client::protocol::ConnectionInfo,
        oauth_root_der: Option<Vec<u8>>,
        redirect_uri: String,
        force_new: bool,
    ) -> Result<ConnectStart, ManagerError> {
        validate_redirect(&redirect_uri).map_err(|_| {
            ManagerError::InvalidRequest("redirect URI must be a loopback HTTP URI".to_owned())
        })?;
        let _guard = self.state_lock.lock().await;
        let existing = self.load_connection()?;
        let fingerprint =
            connection_fingerprint(&connection).map_err(ManagerError::InvalidRequest)?;
        let same_connection = existing
            .as_ref()
            .is_some_and(|stored| stored.fingerprint == fingerprint);
        let mut switch_pending = false;
        let mut stored = if existing.is_none() || same_connection {
            self.import_connection(connection.clone(), oauth_root_der.clone())?
        } else {
            // Do not discard the previous connection's credential until the
            // new Harmion node has accepted the connection offer.
            switch_pending = true;
            StoredConnection::new(connection.clone(), oauth_root_der.clone())
                .map_err(ManagerError::InvalidRequest)?
        };
        let now = self.now();
        if !switch_pending
            && !force_new
            && let Some(pending) = self.load_pending()?
            && pending.connection_fingerprint == stored.fingerprint
            && pending
                .expires_at_micros
                .is_none_or(|expires| expires > now)
        {
            return Ok(pending.summary().into());
        }

        let code_verifier =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(random_bytes()?);
        let code_challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(Sha256::digest(code_verifier.as_bytes()));
        let state = harmion_client::protocol::hex(&random_bytes()?);
        let offer = ConnectionOffer {
            version: 1,
            name: "systemw".to_owned(),
            redirect_uri: redirect_uri.clone(),
            web_origin: None,
            client_id: None,
            challenge: code_challenge,
            state: state.clone(),
            grants: GrantSpec {
                read: Some(FilterSpec::All),
                write: Some(FilterSpec::All),
                call: false,
                provide: false,
                provide_names: Vec::new(),
                manage_apps: false,
                manage_nodes: false,
            },
            provider: None,
            providers: Vec::new(),
            provider_replace: false,
        };
        let anonymous = Client::anonymous(stored.connection.clone())
            .map_err(|_| ManagerError::InvalidResponse)?;
        let response = match anonymous.connect_start(&offer).await {
            Ok(response) => response,
            Err(error) => {
                self.note_connect_error(&error);
                return Err(map_harmion_error(error));
            }
        };
        let connection_id = hex32_field(&response, "connection_id")?;
        let request_secret = hex32_field(&response, "request_secret")?;
        let expires_at_micros = match response.get("expires_at") {
            Some(serde_json::Value::String(text)) => {
                text.parse::<i64>().ok().filter(|value| *value > 0)
            }
            Some(serde_json::Value::Number(number)) => number.as_i64().filter(|value| *value > 0),
            _ => None,
        };
        let verification_url = match response.get("verification_url") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(url))
                if !url.is_empty()
                    && url.len() <= MAX_VERIFICATION_URL_BYTES
                    && !url.chars().any(char::is_control) =>
            {
                Some(url.clone())
            }
            _ => return Err(ManagerError::InvalidResponse),
        };

        if switch_pending {
            stored = self.import_connection(connection, oauth_root_der)?;
        }
        let pending = PendingConnection {
            connection_fingerprint: stored.fingerprint.clone(),
            connection_id,
            request_secret,
            code_verifier,
            redirect_uri,
            state,
            expires_at_micros,
            verification_url,
            started_at_micros: now,
        };
        let bytes = serde_json::to_vec(&pending).map_err(|_| ManagerError::InvalidResponse)?;
        self.store
            .set(SECRET_PENDING, &bytes)
            .map_err(ManagerError::Storage)?;
        Ok(pending.summary().into())
    }

    /// Returns the pending connection summary, if any and not locally expired.
    pub async fn pending(&self) -> Result<Option<PendingSummary>, ManagerError> {
        let _guard = self.state_lock.lock().await;
        let Some(pending) = self.load_pending()? else {
            return Ok(None);
        };
        if pending
            .expires_at_micros
            .is_some_and(|expires| expires <= self.now())
        {
            let _ = self.store.remove(SECRET_PENDING);
            return Ok(None);
        }
        Ok(Some(pending.summary()))
    }

    /// Polls the status of the pending connect request.
    pub async fn connect_poll(&self) -> Result<ConnectPoll, ManagerError> {
        let _guard = self.state_lock.lock().await;
        let stored = self.require_connection()?;
        let pending = self.require_pending(&stored)?;
        let anonymous = Client::anonymous(stored.connection.clone())
            .map_err(|_| ManagerError::InvalidResponse)?;
        let request = ConnectionStatusRequest {
            connection_id: pending.connection_id.clone(),
            request_secret: pending.request_secret.clone(),
        };
        let response = match anonymous.connect_status(&request).await {
            Ok(response) => response,
            Err(error) => {
                self.note_connect_error(&error);
                return Err(map_harmion_error(error));
            }
        };
        let status = response
            .get("status")
            .and_then(serde_json::Value::as_str)
            .ok_or(ManagerError::InvalidResponse)?
            .to_owned();
        let expires_at_micros = response
            .get("expires_at")
            .and_then(serde_json::Value::as_str)
            .and_then(|text| text.parse::<i64>().ok())
            .or(pending.expires_at_micros);
        match status.as_str() {
            "pending" | "approved" => {}
            "denied" | "expired" => {
                let _ = self.store.remove(SECRET_PENDING);
                if status == "expired" {
                    self.health.unavailable(
                        HEALTH_REAUTH_REQUIRED,
                        "Harmion connection request ended without stored credentials",
                    );
                }
            }
            // Keep the pending request so `connect_complete` can retrieve
            // the completed grant from Harmion's completion cache if the
            // previous complete response or credential write was lost.
            "completed" => {}
            _ => return Err(ManagerError::InvalidResponse),
        }
        Ok(ConnectPoll {
            status,
            expires_at_micros,
        })
    }

    /// Completes an approved connect request, atomically persisting the
    /// rotated token pair before returning. The access/refresh tokens are
    /// never returned from this function.
    pub async fn connect_complete(&self) -> Result<ConnectComplete, ManagerError> {
        let guard = self.state_lock.lock().await;
        let stored = self.require_connection()?;
        let pending = self.require_pending(&stored)?;
        let anonymous = Client::anonymous(stored.connection.clone())
            .map_err(|_| ManagerError::InvalidResponse)?;
        let request = ConnectionCompleteRequest {
            connection_id: pending.connection_id.clone(),
            request_secret: pending.request_secret.clone(),
            code_verifier: pending.code_verifier.clone(),
        };
        let response = match anonymous.connect_complete(&request).await {
            Ok(response) => response,
            Err(error) => {
                self.note_connect_error(&error);
                if error.is_status(404) || error.is_status(410) {
                    let _ = self.store.remove(SECRET_PENDING);
                }
                return Err(map_harmion_error(error));
            }
        };
        if response
            .get("token_type")
            .and_then(serde_json::Value::as_str)
            != Some("Bearer")
        {
            return Err(ManagerError::InvalidResponse);
        }
        let client_id = hex32_field(&response, "client_id")?;
        let access_token = hex32_field(&response, "access_token")?;
        let refresh_token = hex32_field(&response, "refresh_token")?;
        let expires_in = response
            .get("expires_in")
            .and_then(serde_json::Value::as_i64)
            .ok_or(ManagerError::InvalidResponse)?;
        let expires_in = validate_access_ttl_seconds(expires_in)?;
        let scope = response
            .get("scope")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let now = self.now();
        let credentials = StoredCredentials {
            connection_fingerprint: stored.fingerprint.clone(),
            client_id,
            access_token,
            refresh_token,
            expires_at_micros: now.saturating_add(expires_in.saturating_mul(1_000_000)),
            scope: scope.clone(),
            authorized_at_micros: now,
            family_expires_at_micros: Some(now.saturating_add(FAMILY_TTL_MICROS)),
        };
        let bytes = serde_json::to_vec(&credentials).map_err(|_| ManagerError::InvalidResponse)?;
        if let Err(error) = self.store.set(SECRET_TOKENS, &bytes) {
            self.health.unavailable(
                HEALTH_CREDENTIAL_STORAGE,
                "completed Harmion credential could not be stored; retry connect complete",
            );
            return Err(ManagerError::Storage(error));
        }
        self.store
            .remove(SECRET_PENDING)
            .map_err(ManagerError::Storage)?;
        let client_id = credentials.client_id.clone();
        drop(guard);
        self.refresh_health().await;
        Ok(ConnectComplete {
            connection_id: pending.connection_id,
            client_id,
            scope,
            health_code: self.health.code(),
        })
    }

    /// Probes Harmion using the current credential and updates health.
    pub async fn refresh_health(&self) {
        let _guard = self.state_lock.lock().await;
        if let Err(error) = self.probe_health_locked(true).await {
            self.note_health_error(&error);
        }
    }

    /// Side-effect-free provisioning check: verifies local credentials and
    /// the current grant using the existing access token, without refreshing
    /// or rotating OAuth tokens or otherwise mutating remote state.
    pub async fn verify_provisioning(&self) {
        let _guard = self.state_lock.lock().await;
        if let Err(error) = self.probe_health_locked(false).await {
            self.note_health_error(&error);
        }
    }

    async fn probe_health_locked(&self, allow_refresh: bool) -> Result<(), ManagerError> {
        let (client, access_token) = if allow_refresh {
            self.ensure_client_locked().await?
        } else {
            self.ensure_client_without_refresh_locked().await?
        };
        let grants = match client.permissions().await {
            Ok(grants) => grants,
            Err(error) if allow_refresh && error.is_status(401) => {
                self.refresh_if_needed_locked(Some(&access_token)).await?;
                let (client, _) = self.ensure_client_locked().await?;
                client
                    .permissions()
                    .await
                    .map_err(|error| self.classify_api_failure(&error))?
            }
            Err(error) => return Err(self.classify_api_failure(&error)),
        };
        match (&grants.read, &grants.write) {
            (Some(FilterSpec::All), Some(FilterSpec::All)) => self.health.ready(),
            (Some(FilterSpec::Kinds { .. }), _) | (_, Some(FilterSpec::Kinds { .. })) => {
                self.health.unavailable(
                    HEALTH_GRANT_NARROWED,
                    "Harmion app grant is narrower than read:all / write:all",
                )
            }
            _ => self.health.unavailable(
                HEALTH_GRANT_MISSING,
                "Harmion app grant is missing read:all or write:all",
            ),
        }
        Ok(())
    }

    /// Runs one authenticated call without refreshing or persisting tokens.
    /// Used by side-effect-free provisioning / handoff hooks.
    pub async fn run_read_only<T, F, Fut>(&self, mut call: F) -> Result<T, ManagerError>
    where
        F: FnMut(Client) -> Fut,
        Fut: Future<Output = Result<T, HarmionError>>,
    {
        let client = {
            let _guard = self.state_lock.lock().await;
            self.ensure_client_without_refresh_locked().await?.0
        };
        call(client)
            .await
            .map_err(|error| map_harmion_error_ref(&error))
    }

    /// Runs one authenticated API call. On a 401 it performs the single
    /// serialized refresh and retries once with the rotated token.
    pub async fn run<T, F, Fut>(&self, mut call: F) -> Result<T, ManagerError>
    where
        F: FnMut(Client) -> Fut,
        Fut: Future<Output = Result<T, HarmionError>>,
    {
        let (client, access_token) = self.ensure_client().await?;
        match call(client).await {
            Ok(value) => {
                self.note_success();
                Ok(value)
            }
            Err(error) if error.is_status(401) => {
                self.refresh_if_needed(Some(&access_token)).await?;
                let (client, _) = self.ensure_client().await?;
                match call(client).await {
                    Ok(value) => {
                        self.note_success();
                        Ok(value)
                    }
                    Err(error) => Err(self.classify_api_failure(&error)),
                }
            }
            Err(error) => Err(self.classify_api_failure(&error)),
        }
    }

    fn read_client_credentials(
        &self,
    ) -> Result<(StoredConnection, StoredCredentials), ManagerError> {
        let connection = self.require_connection()?;
        let credentials = self.require_credentials(&connection)?.ok_or_else(|| {
            self.health.unavailable(
                HEALTH_REAUTH_REQUIRED,
                "no stored Harmion OAuth credential; run the connect flow",
            );
            ManagerError::NotConnected
        })?;
        let now = self.now();
        if credentials
            .family_expires_at_micros
            .is_some_and(|expires| now >= expires)
        {
            self.health.unavailable(
                HEALTH_REAUTH_REQUIRED,
                "Harmion refresh-token family reached its 30-day limit",
            );
            return Err(ManagerError::ReauthRequired(
                "refresh-token family reached its 30-day limit".to_owned(),
            ));
        }
        Ok((connection, credentials))
    }

    fn build_client(
        &self,
        connection: StoredConnection,
        credentials: StoredCredentials,
    ) -> Result<(Client, String), ManagerError> {
        let token_bytes = harmion_client::protocol::unhex::<32>(&credentials.access_token)
            .map_err(|_| ManagerError::InvalidResponse)?;
        let client = Client::new(connection.connection.clone(), token_bytes)
            .map_err(|_| ManagerError::InvalidResponse)?
            .with_token_format(TokenFormat::V2);
        Ok((client, credentials.access_token))
    }

    async fn ensure_client(&self) -> Result<(Client, String), ManagerError> {
        let (connection, credentials) = self.read_client_credentials()?;
        let now = self.now();
        if now.saturating_add(REFRESH_AHEAD_MICROS) >= credentials.expires_at_micros {
            self.refresh_if_needed(Some(&credentials.access_token))
                .await?;
            let (connection, credentials) = self.read_client_credentials()?;
            return self.build_client(connection, credentials);
        }
        self.build_client(connection, credentials)
    }

    async fn ensure_client_locked(&self) -> Result<(Client, String), ManagerError> {
        let (connection, credentials) = self.read_client_credentials()?;
        let now = self.now();
        if now.saturating_add(REFRESH_AHEAD_MICROS) >= credentials.expires_at_micros {
            self.refresh_if_needed_locked(Some(&credentials.access_token))
                .await?;
            let (connection, credentials) = self.read_client_credentials()?;
            return self.build_client(connection, credentials);
        }
        self.build_client(connection, credentials)
    }

    async fn ensure_client_without_refresh_locked(&self) -> Result<(Client, String), ManagerError> {
        let (connection, credentials) = self.read_client_credentials()?;
        if self.now() >= credentials.expires_at_micros {
            return Err(ManagerError::ReauthRequired(
                "access token expired; wait for the health refresh before reusing it".to_owned(),
            ));
        }
        self.build_client(connection, credentials)
    }

    /// Serialized refresh. `force_token` is the access token whose 401 (or
    /// clock expiry) triggered the refresh; if another caller already rotated
    /// past it, no second refresh is performed.
    async fn refresh_if_needed(&self, force_token: Option<&str>) -> Result<(), ManagerError> {
        let _guard = self.state_lock.lock().await;
        self.refresh_if_needed_locked(force_token).await
    }

    async fn refresh_if_needed_locked(
        &self,
        force_token: Option<&str>,
    ) -> Result<(), ManagerError> {
        let connection = self.require_connection()?;
        let Some(credentials) = self.require_credentials(&connection)? else {
            return Err(ManagerError::NotConnected);
        };
        let now = self.now();
        if let Some(force_token) = force_token
            && credentials.access_token != force_token
        {
            return Ok(());
        }
        if credentials
            .family_expires_at_micros
            .is_some_and(|expires| now >= expires)
        {
            self.health.unavailable(
                HEALTH_REAUTH_REQUIRED,
                "Harmion refresh-token family reached its 30-day limit",
            );
            return Err(ManagerError::ReauthRequired(
                "refresh-token family reached its 30-day limit".to_owned(),
            ));
        }
        if force_token.is_none()
            && now.saturating_add(REFRESH_AHEAD_MICROS) < credentials.expires_at_micros
        {
            return Ok(());
        }
        let Some(origin) = connection.connection.oauth_origin.as_deref() else {
            self.health.unavailable(
                HEALTH_REAUTH_REQUIRED,
                "Harmion OAuth origin is not configured; reauthorization is required",
            );
            return Err(ManagerError::ReauthRequired(
                "OAuth origin is not configured".to_owned(),
            ));
        };
        let root = connection
            .oauth_root_der()
            .map_err(ManagerError::InvalidRequest)?
            .ok_or_else(|| {
                self.health.unavailable(
                    HEALTH_REAUTH_REQUIRED,
                    "Harmion OAuth root certificate is not configured; reauthorization is required",
                );
                ManagerError::ReauthRequired("OAuth root certificate is not configured".to_owned())
            })?;
        let oauth = OAuthTokenClient::new(origin, &root).map_err(|_| {
            self.health.unavailable(
                HEALTH_REAUTH_REQUIRED,
                "Harmion OAuth origin/root configuration is invalid; reauthorization is required",
            );
            ManagerError::ReauthRequired("invalid OAuth origin/root configuration".to_owned())
        })?;
        let mut attempt = 0u8;
        let tokens = loop {
            match oauth
                .refresh(&credentials.client_id, &credentials.refresh_token)
                .await
            {
                Ok(tokens) => break tokens,
                Err(HarmionError::OAuth(code)) if is_permanent_oauth_error(&code) => {
                    self.health.unavailable(
                        HEALTH_REAUTH_REQUIRED,
                        format!(
                            "Harmion token refresh failed ({code}); reauthorization is required"
                        ),
                    );
                    return Err(ManagerError::ReauthRequired(format!(
                        "token refresh failed ({code})"
                    )));
                }
                Err(HarmionError::OAuth(code)) if code == "invalid_request" => {
                    self.health.unavailable(
                        HEALTH_UNREACHABLE,
                        format!("Harmion token endpoint rejected the refresh request ({code})"),
                    );
                    return Err(ManagerError::InvalidRequest(format!(
                        "OAuth refresh rejected ({code})"
                    )));
                }
                Err(HarmionError::OAuth(code)) => {
                    if attempt == 0 {
                        attempt = 1;
                        tokio::time::sleep(REFRESH_RETRY_DELAY).await;
                        continue;
                    }
                    self.health.unavailable(
                        HEALTH_UNREACHABLE,
                        format!("Harmion token endpoint temporarily rejected refresh ({code})"),
                    );
                    return Err(ManagerError::Api {
                        status: 503,
                        code: Some(code),
                    });
                }
                Err(error) if attempt == 0 && is_uncertain_refresh_error(&error) => {
                    attempt = 1;
                    tokio::time::sleep(REFRESH_RETRY_DELAY).await;
                }
                Err(error) => {
                    self.health
                        .unavailable(HEALTH_UNREACHABLE, "Harmion token endpoint is unreachable");
                    return Err(map_refresh_transport_error(error));
                }
            }
        };
        let expires_in = validate_access_ttl_seconds(tokens.expires_in)?;
        let now = self.now();
        let refreshed = StoredCredentials {
            connection_fingerprint: credentials.connection_fingerprint.clone(),
            client_id: credentials.client_id.clone(),
            access_token: tokens.access_token,
            refresh_token: tokens.refresh_token,
            expires_at_micros: now.saturating_add(expires_in.saturating_mul(1_000_000)),
            scope: tokens.scope,
            authorized_at_micros: credentials.authorized_at_micros,
            family_expires_at_micros: credentials.family_expires_at_micros,
        };
        refreshed
            .validate()
            .map_err(|_| ManagerError::InvalidResponse)?;
        let bytes = serde_json::to_vec(&refreshed).map_err(|_| ManagerError::InvalidResponse)?;
        self.store
            .set(SECRET_TOKENS, &bytes)
            .map_err(ManagerError::Storage)?;
        let current = self.health.code();
        if matches!(
            current.as_str(),
            HEALTH_REAUTH_REQUIRED | HEALTH_TOKEN_INVALID | HEALTH_UNREACHABLE
        ) {
            self.health.ready();
        }
        Ok(())
    }

    fn classify_api_failure(&self, error: &HarmionError) -> ManagerError {
        let mapped = map_harmion_error_ref(error);
        self.note_health_error(&mapped);
        mapped
    }

    fn note_health_error(&self, error: &ManagerError) {
        match error {
            ManagerError::NotConnected
            | ManagerError::ReauthRequired(_)
            | ManagerError::ConnectionMismatch => {
                if matches!(error, ManagerError::ConnectionMismatch) {
                    self.health.unavailable(
                        HEALTH_CONNECTION_MISMATCH,
                        "Harmion connection does not match stored credential",
                    );
                } else {
                    self.health.unavailable(
                        HEALTH_REAUTH_REQUIRED,
                        "Harmion authorization is missing or expired; reauthorization is required",
                    );
                }
            }
            ManagerError::Transport(_) | ManagerError::Timeout => {
                self.health
                    .unavailable(HEALTH_UNREACHABLE, "Harmion is unreachable on this node");
            }
            ManagerError::Api { status, .. } if *status == 401 => {
                self.health.unavailable(
                    HEALTH_TOKEN_INVALID,
                    "Harmion rejected the access token after refresh",
                );
            }
            ManagerError::Api { status, .. } if *status == 403 => {
                self.health.unavailable(
                    HEALTH_GRANT_MISSING,
                    "Harmion refused the operation with the current app grant",
                );
            }
            ManagerError::Api { status, .. } if *status >= 500 => {
                self.health
                    .unavailable(HEALTH_UNREACHABLE, "Harmion returned a server error");
            }
            ManagerError::Api { .. }
            | ManagerError::InvalidRequest(_)
            | ManagerError::InvalidResponse => {
                self.mark_reachable();
            }
            ManagerError::Storage(_) => {
                self.health.unavailable(
                    HEALTH_CREDENTIAL_STORAGE,
                    "Harmion credential storage operation failed",
                );
            }
        }
    }

    fn note_connect_error(&self, error: &HarmionError) {
        let mapped = map_harmion_error_ref(error);
        if matches!(mapped, ManagerError::Transport(_) | ManagerError::Timeout)
            || matches!(mapped, ManagerError::Api { status, .. } if status >= 500)
        {
            self.note_health_error(&mapped);
        }
    }

    fn note_success(&self) {
        self.mark_reachable();
    }

    fn mark_reachable(&self) {
        if matches!(
            self.health.code().as_str(),
            HEALTH_REAUTH_REQUIRED
                | HEALTH_TOKEN_INVALID
                | HEALTH_UNREACHABLE
                | HEALTH_CREDENTIAL_STORAGE
        ) {
            self.health.ready();
        }
    }

    fn require_connection(&self) -> Result<StoredConnection, ManagerError> {
        self.load_connection()?.ok_or_else(|| {
            self.health.unavailable(
                HEALTH_REAUTH_REQUIRED,
                "no Harmion connection is configured on this node",
            );
            ManagerError::NotConnected
        })
    }

    fn require_credentials(
        &self,
        connection: &StoredConnection,
    ) -> Result<Option<StoredCredentials>, ManagerError> {
        let Some(credentials) = self.load_credentials()? else {
            return Ok(None);
        };
        if credentials.connection_fingerprint != connection.fingerprint {
            self.store
                .remove(SECRET_TOKENS)
                .map_err(ManagerError::Storage)?;
            self.store
                .remove(SECRET_PENDING)
                .map_err(ManagerError::Storage)?;
            self.health.unavailable(
                HEALTH_CONNECTION_MISMATCH,
                "stored Harmion credential belongs to a different connection; reauthorization is required",
            );
            return Err(ManagerError::ConnectionMismatch);
        }
        Ok(Some(credentials))
    }

    fn require_pending(
        &self,
        connection: &StoredConnection,
    ) -> Result<PendingConnection, ManagerError> {
        let pending = self.load_pending()?.ok_or_else(|| {
            ManagerError::InvalidRequest("no pending Harmion connection request".to_owned())
        })?;
        if pending.connection_fingerprint != connection.fingerprint {
            let _ = self.store.remove(SECRET_PENDING);
            return Err(ManagerError::InvalidRequest(
                "pending Harmion connection belongs to a different connection".to_owned(),
            ));
        }
        if pending
            .expires_at_micros
            .is_some_and(|expires| expires <= self.now())
        {
            let _ = self.store.remove(SECRET_PENDING);
            return Err(ManagerError::ReauthRequired(
                "pending Harmion connection request expired".to_owned(),
            ));
        }
        Ok(pending)
    }

    fn load_connection(&self) -> Result<Option<StoredConnection>, ManagerError> {
        let bytes = self
            .store
            .get(SECRET_CONNECTION)
            .map_err(ManagerError::Storage)?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| ManagerError::Storage("stored Harmion connection is corrupt".to_owned()))
    }

    fn load_credentials(&self) -> Result<Option<StoredCredentials>, ManagerError> {
        let bytes = self
            .store
            .get(SECRET_TOKENS)
            .map_err(ManagerError::Storage)?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        match serde_json::from_slice::<StoredCredentials>(&bytes) {
            Ok(credentials) if credentials.validate().is_ok() => Ok(Some(credentials)),
            _ => {
                let _ = self.store.remove(SECRET_TOKENS);
                self.health.unavailable(
                    HEALTH_REAUTH_REQUIRED,
                    "stored Harmion credential was invalid and has been discarded",
                );
                Ok(None)
            }
        }
    }

    fn load_pending(&self) -> Result<Option<PendingConnection>, ManagerError> {
        let bytes = self
            .store
            .get(SECRET_PENDING)
            .map_err(ManagerError::Storage)?;
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        match serde_json::from_slice(&bytes) {
            Ok(pending) => Ok(Some(pending)),
            Err(_) => {
                let _ = self.store.remove(SECRET_PENDING);
                Ok(None)
            }
        }
    }
}

fn current_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn random_bytes() -> Result<[u8; 32], ManagerError> {
    harmion_client::random_id().map_err(|_| ManagerError::InvalidRequest("no entropy".to_owned()))
}

fn hex32_field(value: &serde_json::Value, field: &str) -> Result<String, ManagerError> {
    let text = value
        .get(field)
        .and_then(serde_json::Value::as_str)
        .ok_or(ManagerError::InvalidResponse)?;
    harmion_client::protocol::unhex::<32>(text).map_err(|_| ManagerError::InvalidResponse)?;
    Ok(text.to_owned())
}

/// Enforces the documented access-token lifetime ceiling on every
/// `expires_in` value before it is converted into a stored expiry.
fn validate_access_ttl_seconds(seconds: i64) -> Result<i64, ManagerError> {
    if (1..=MAX_ACCESS_TTL_SECONDS).contains(&seconds) {
        Ok(seconds)
    } else {
        Err(ManagerError::InvalidResponse)
    }
}

fn is_uncertain_refresh_error(error: &HarmionError) -> bool {
    matches!(
        error,
        HarmionError::Io(_)
            | HarmionError::Transport
            | HarmionError::Timeout
            | HarmionError::InvalidResponse
    )
}

/// OAuth errors that require the owner to authorize again. Temporary
/// capacity/server errors are retried and must not poison health as
/// `reauth_required`.
fn is_permanent_oauth_error(code: &str) -> bool {
    matches!(
        code,
        "invalid_grant"
            | "invalid_client"
            | "unauthorized_client"
            | "access_denied"
            | "invalid_scope"
            | "unsupported_grant_type"
    )
}

fn map_refresh_transport_error(error: HarmionError) -> ManagerError {
    match error {
        HarmionError::Timeout => ManagerError::Timeout,
        HarmionError::Io(_) | HarmionError::Transport => {
            ManagerError::Transport("OAuth token endpoint connection failed".to_owned())
        }
        HarmionError::InvalidResponse => ManagerError::InvalidResponse,
        _ => ManagerError::InvalidResponse,
    }
}

/// Maps Harmion client failures into stable manager errors without retaining
/// response bodies or credential material.
pub fn map_harmion_error(error: HarmionError) -> ManagerError {
    map_harmion_error_ref(&error)
}

/// Borrowing form used when an error cannot be cloned.
pub fn map_harmion_error_ref(error: &HarmionError) -> ManagerError {
    match error {
        HarmionError::Api(api) => ManagerError::Api {
            status: api.status,
            code: api.code.as_ref().map(|code| code.as_str().to_owned()),
        },
        HarmionError::Timeout => ManagerError::Timeout,
        HarmionError::Io(_) | HarmionError::Transport => {
            ManagerError::Transport("connection failed".to_owned())
        }
        HarmionError::InvalidRequest => {
            ManagerError::InvalidRequest("request encoding failed".to_owned())
        }
        HarmionError::InvalidResponse
        | HarmionError::InvalidDiscovery
        | HarmionError::ProviderAttachRejected { .. } => ManagerError::InvalidResponse,
        HarmionError::OAuth(code) => ManagerError::ReauthRequired(format!("OAuth error ({code})")),
        HarmionError::Signer(_) => {
            ManagerError::InvalidRequest("owner signer is unavailable".to_owned())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::{MemoryCredentialStore, parse_oauth_root};
    use harmion_client::protocol::ConnectionInfo;
    use std::sync::atomic::{AtomicI64, Ordering};

    const TEST_CERT_HEX: &str = "3082018330820129a003020102021422ba38c6e196544bbc611e08572fd9ac44cb355d300a06082a8648ce3d04030230173115301306035504030c0c6861726d696f6e2e74657374301e170d3236313231393136343632315a170d3336313231363136343632315a30173115301306035504030c0c6861726d696f6e2e746573743059301306072a8648ce3d020106082a8648ce3d03010703420004baa9fcd969f979ffd13baba26ea480b53818f88ccd2de13fa22ed992329a518883be1472cacf91b86e8fac1b1deb91456f13996d9d774a89332da226f009cfe5a3533051301d0603551d0e04160414016fd120e71bac7bdbbf8c108e622054bee06f75301f0603551d23041830168014016fd120e71bac7bdbbf8c108e622054bee06f75300f0603551d130101ff040530030101ff300a06082a8648ce3d0403020348003045022100f9bc37f1874104ad768f4dd722b9e2c33210d60f630b0cb813784471830419e40220230a33f6a5b9f3e39ab583c898853fc389c922c6867d611b4a4917bc998e132c";

    fn connection() -> ConnectionInfo {
        ConnectionInfo {
            version: 1,
            cluster_id: "11".repeat(32),
            node_id: "22".repeat(32),
            certificate: TEST_CERT_HEX.to_owned(),
            endpoint: "127.0.0.1:4443".to_owned(),
            oauth_origin: Some("https://127.0.0.1:8788".to_owned()),
        }
    }

    fn manager(store: Arc<MemoryCredentialStore>, now: Arc<AtomicI64>) -> HarmionManager {
        HarmionManager::with_clock(store, Arc::new(move || now.load(Ordering::SeqCst)))
    }

    #[test]
    fn credential_storage_errors_mark_health_unavailable_and_recover() {
        let store = Arc::new(MemoryCredentialStore::new());
        let now = Arc::new(AtomicI64::new(1_000_000));
        let manager = manager(store, now);
        manager.note_health_error(&ManagerError::Storage("disk unavailable".to_owned()));
        assert_eq!(manager.health().code(), HEALTH_CREDENTIAL_STORAGE);
        manager.note_success();
        assert_eq!(manager.health().code(), crate::health::HEALTH_OK);
    }

    #[test]
    fn importing_a_different_connection_discards_credentials() {
        let store = Arc::new(MemoryCredentialStore::new());
        let now = Arc::new(AtomicI64::new(1_000_000));
        let manager = manager(store.clone(), Arc::clone(&now));
        let stored = manager.import_connection(connection(), None).unwrap();

        let credentials = StoredCredentials {
            connection_fingerprint: stored.fingerprint.clone(),
            client_id: "aa".repeat(32),
            access_token: "bb".repeat(32),
            refresh_token: "cc".repeat(32),
            expires_at_micros: i64::MAX,
            scope: "read:all write:all".to_owned(),
            authorized_at_micros: 0,
            family_expires_at_micros: None,
        };
        store
            .set(SECRET_TOKENS, &serde_json::to_vec(&credentials).unwrap())
            .unwrap();
        store.set(SECRET_PENDING, b"pending").unwrap();

        // Same identity + updated OAuth root keeps the credential.
        let root =
            parse_oauth_root(b"-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----")
                .unwrap();
        manager.health().ready();
        let same = manager
            .import_connection(connection(), Some(root.clone()))
            .unwrap();
        assert_eq!(same.fingerprint, stored.fingerprint);
        assert!(store.get(SECRET_TOKENS).unwrap().is_some());
        assert!(manager.health().get().is_ready());

        // Different node identity discards both tokens and pending request.
        let mut changed = connection();
        changed.node_id = "44".repeat(32);
        let changed = manager.import_connection(changed, Some(root)).unwrap();
        assert_ne!(changed.fingerprint, stored.fingerprint);
        assert!(store.get(SECRET_TOKENS).unwrap().is_none());
        assert!(store.get(SECRET_PENDING).unwrap().is_none());
        assert_eq!(manager.health().code(), HEALTH_CONNECTION_MISMATCH);
    }

    #[test]
    fn corrupt_credentials_are_discarded_and_marked_reauth() {
        let store = Arc::new(MemoryCredentialStore::new());
        let now = Arc::new(AtomicI64::new(1_000_000));
        let manager = manager(store.clone(), Arc::clone(&now));
        let stored = manager.import_connection(connection(), None).unwrap();
        store.set(SECRET_TOKENS, b"not json").unwrap();
        assert!(manager.require_credentials(&stored).unwrap().is_none());
        assert!(store.get(SECRET_TOKENS).unwrap().is_none());
        assert_eq!(manager.health().code(), HEALTH_REAUTH_REQUIRED);
    }

    #[tokio::test]
    async fn pending_connection_is_sanitized_and_fingerprint_checked() {
        let store = Arc::new(MemoryCredentialStore::new());
        let now = Arc::new(AtomicI64::new(1_000_000));
        let manager = manager(store.clone(), Arc::clone(&now));
        let stored = manager.import_connection(connection(), None).unwrap();
        let pending = PendingConnection {
            connection_fingerprint: stored.fingerprint.clone(),
            connection_id: "aa".repeat(32),
            request_secret: "bb".repeat(32),
            code_verifier: "secret-verifier".to_owned(),
            redirect_uri: "http://127.0.0.1:12345/callback".to_owned(),
            state: "state".to_owned(),
            expires_at_micros: Some(2_000_000),
            verification_url: Some("https://127.0.0.1:8788/connect#x".to_owned()),
            started_at_micros: 1_000_000,
        };
        store
            .set(SECRET_PENDING, &serde_json::to_vec(&pending).unwrap())
            .unwrap();
        let summary = manager.pending().await.unwrap().unwrap();
        assert_eq!(summary.connection_id, "aa".repeat(32));
        assert!(summary.verification_url.is_some());
        let json = serde_json::to_string(&summary).unwrap();
        assert!(!json.contains(&"bb".repeat(32)));
        assert!(!json.contains("secret-verifier"));

        // Expiry removes the pending request locally.
        now.store(2_000_000, Ordering::SeqCst);
        assert!(manager.pending().await.unwrap().is_none());
        assert!(store.get(SECRET_PENDING).unwrap().is_none());
    }

    #[test]
    fn error_mapping_keeps_codes_without_response_bodies() {
        let error = harmion_client::Error::Api(harmion_client::ApiError {
            status: 410,
            code: Some(harmion_client::ApiErrorCode::TokenExpired),
            index: None,
            body: b"secret body token".to_vec(),
        });
        let mapped = map_harmion_error(error);
        assert_eq!(
            mapped,
            ManagerError::Api {
                status: 410,
                code: Some("token_expired".to_owned()),
            }
        );
        assert!(!format!("{mapped:?}").contains("secret body"));
    }

    #[tokio::test]
    async fn failed_connection_switch_keeps_existing_connection_and_credential() {
        let store = Arc::new(MemoryCredentialStore::new());
        let now = Arc::new(AtomicI64::new(1_000_000));
        let manager = manager(store.clone(), Arc::clone(&now));
        let original = connection();
        let stored = manager.import_connection(original.clone(), None).unwrap();
        let credentials = StoredCredentials {
            connection_fingerprint: stored.fingerprint.clone(),
            client_id: "aa".repeat(32),
            access_token: "bb".repeat(32),
            refresh_token: "cc".repeat(32),
            expires_at_micros: i64::MAX,
            scope: "read:all write:all".to_owned(),
            authorized_at_micros: 1_000_000,
            family_expires_at_micros: Some(i64::MAX),
        };
        store
            .set(SECRET_TOKENS, &serde_json::to_vec(&credentials).unwrap())
            .unwrap();

        let mut changed = original;
        changed.node_id = "44".repeat(32);
        changed.endpoint = "127.0.0.1:1".to_owned();
        let result = manager
            .connect_start(
                changed,
                None,
                "http://127.0.0.1:12345/callback".to_owned(),
                false,
            )
            .await;
        assert!(result.is_err(), "unreachable target unexpectedly connected");
        assert_eq!(
            manager.load_connection().unwrap().unwrap().fingerprint,
            stored.fingerprint
        );
        assert!(store.get(SECRET_TOKENS).unwrap().is_some());
    }

    #[test]
    fn access_token_ttl_is_bounded_for_connect_and_refresh() {
        assert_eq!(validate_access_ttl_seconds(1), Ok(1));
        assert_eq!(validate_access_ttl_seconds(MAX_ACCESS_TTL_SECONDS), Ok(600));
        for invalid in [0, -1, MAX_ACCESS_TTL_SECONDS + 1, 3600, i64::MAX] {
            assert_eq!(
                validate_access_ttl_seconds(invalid),
                Err(ManagerError::InvalidResponse),
                "expires_in {invalid} must be rejected"
            );
        }
    }
}
