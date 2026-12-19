//! Node-local `ext-harmion` health state and stable reason codes
//! (docs/harmion-ext-contract.md §6).

use std::sync::{Arc, RwLock};

use systemw_runtime::{HealthReason, HealthStatus};

/// Health code when the extension is ready.
pub const HEALTH_OK: &str = "ok";
/// Credential missing, expired, or the refresh family was revoked.
pub const HEALTH_REAUTH_REQUIRED: &str = "reauth_required";
/// Harmion rejected an access token after a refresh attempt.
pub const HEALTH_TOKEN_INVALID: &str = "token_invalid";
/// The app grant is missing required read/write scopes.
pub const HEALTH_GRANT_MISSING: &str = "grant_missing";
/// The grant exists but is narrower than `read:all` / `write:all`.
pub const HEALTH_GRANT_NARROWED: &str = "grant_narrowed";
/// Local Harmion could not be reached or returned a transport failure.
pub const HEALTH_UNREACHABLE: &str = "harmion_unreachable";
/// Persisted connection identity no longer matches the stored credential.
pub const HEALTH_CONNECTION_MISMATCH: &str = "connection_mismatch";
/// Node-local credential storage failed during a health check.
pub const HEALTH_CREDENTIAL_STORAGE: &str = "credential_storage_error";

/// Cloneable, thread-safe cached health handle shared by the extension and
/// its per-instance providers.
#[derive(Clone)]
pub struct SharedHealth {
    inner: Arc<RwLock<HealthStatus>>,
}

impl SharedHealth {
    /// Creates a handle initialized to `reauth_required` until a connection
    /// and credential are configured.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HealthStatus::unavailable(
                HEALTH_REAUTH_REQUIRED,
                "no Harmion connection or OAuth credential is configured on this node",
            ))),
        }
    }

    /// Current cached health.
    pub fn get(&self) -> HealthStatus {
        self.inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Replaces the cached health.
    pub fn set(&self, status: HealthStatus) {
        *self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = status;
    }

    /// Marks the extension ready.
    pub fn ready(&self) {
        self.set(HealthStatus::Ready);
    }

    /// Marks the extension unavailable with a stable code.
    pub fn unavailable(&self, code: &str, message: impl Into<String>) {
        self.set(HealthStatus::Unavailable(HealthReason::new(
            code,
            message.into(),
        )));
    }

    /// Marks the extension degraded with a stable code.
    pub fn degraded(&self, code: &str, message: impl Into<String>) {
        self.set(HealthStatus::Degraded(HealthReason::new(
            code,
            message.into(),
        )));
    }

    /// Stable reason code, or `ok` when ready.
    pub fn code(&self) -> String {
        match self.get() {
            HealthStatus::Ready => HEALTH_OK.to_owned(),
            other => other
                .reason()
                .map(|reason| reason.code.clone())
                .unwrap_or_else(|| HEALTH_OK.to_owned()),
        }
    }
}

impl Default for SharedHealth {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_is_initially_reauth_required_and_updates() {
        let health = SharedHealth::new();
        assert_eq!(health.code(), HEALTH_REAUTH_REQUIRED);
        assert!(!health.get().is_ready());
        health.ready();
        assert_eq!(health.code(), HEALTH_OK);
        assert!(health.get().is_ready());
        health.unavailable(HEALTH_UNREACHABLE, "connection refused");
        assert_eq!(health.code(), HEALTH_UNREACHABLE);
        assert_eq!(health.get().reason().unwrap().message, "connection refused");
    }
}
