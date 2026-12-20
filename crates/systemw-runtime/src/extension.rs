//! Generic Extension hooks (systemw.md §5.5).
//!
//! The core defines five generic extension points and never depends on a
//! concrete external system:
//!
//! 1. Capability Provider — [`Extension::register_capabilities`] receives a
//!    runtime-owned [`CapabilityRegistry`] (extensions never see Wasmtime
//!    `Linker` types).
//! 2. Trigger Source — [`Extension::trigger_sources`] creates
//!    [`TriggerSource`] handles for an instance.
//! 3. Placement / Health Check — [`Extension::health`].
//! 4. Handoff Hook — [`Extension::on_freeze`] / [`Extension::on_before_resume`]
//!    (asynchronous; `on_before_resume` may wait for external sync such as
//!    Harmion `frontier-wait` and must be side-effect free).
//! 5. Provisioning Hook — [`Extension::check_provisioned`] (asynchronous;
//!    checks node-local grants/credentials without exposing Secret values).
//!
//! Hooks receive an [`ExtensionContext`] carrying the instance, extension id,
//! opaque `[ext.<id>]` TOML configuration, and consistency policy.
//!
//! Extension crates depend one-way on `systemw-runtime` / `systemw-node`;
//! core crates never depend on an extension crate.

use async_trait::async_trait;
use systemw_domain::{ConsistencyPolicy, ExtId, InstanceId};

use crate::content::{ContentProvider, SubscribeEvent};

/// Raw, core-opaque TOML body of `[ext.<id>]` for one instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionConfig(String);

impl ExtensionConfig {
    /// Wraps raw TOML text.
    pub fn new(raw_toml: impl Into<String>) -> Self {
        Self(raw_toml.into())
    }

    /// Raw TOML text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Everything the core supplies to an Extension hook for one instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionContext {
    /// Instance being prepared, executed, or handed off.
    pub instance_id: InstanceId,
    /// Extension identifier (`[ext.<id>]`).
    pub extension_id: ExtId,
    /// Opaque `[ext.<id>]` table content, if configured.
    pub config: Option<ExtensionConfig>,
    /// Effective consistency policy of the instance.
    pub consistency: ConsistencyPolicy,
}

impl ExtensionContext {
    /// Creates a hook context.
    pub fn new(
        instance_id: InstanceId,
        extension_id: ExtId,
        config: Option<ExtensionConfig>,
        consistency: ConsistencyPolicy,
    ) -> Self {
        Self {
            instance_id,
            extension_id,
            config,
            consistency,
        }
    }
}

/// Machine-readable extension health reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthReason {
    /// Stable code (for example `reauth_required`, `token_invalid`,
    /// `grant_missing`, `harmion_unreachable`, `connection_mismatch`).
    pub code: String,
    /// Human-readable detail that never contains secrets or tokens.
    pub message: String,
}

impl HealthReason {
    /// Creates a health reason.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Result of a placement/health probe for an Extension on a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthStatus {
    /// Extension is ready to serve instances.
    Ready,
    /// Extension is reachable but degraded; placement should avoid it if possible.
    Degraded(HealthReason),
    /// Extension cannot serve instances on this node.
    Unavailable(HealthReason),
}

impl HealthStatus {
    /// True only for [`HealthStatus::Ready`].
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready)
    }

    /// Machine-readable reason when not ready.
    pub fn reason(&self) -> Option<&HealthReason> {
        match self {
            Self::Ready => None,
            Self::Degraded(reason) | Self::Unavailable(reason) => Some(reason),
        }
    }

    /// Creates an unavailable status from a stable code and message.
    pub fn unavailable(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Unavailable(HealthReason::new(code, message))
    }

    /// Creates a degraded status from a stable code and message.
    pub fn degraded(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Degraded(HealthReason::new(code, message))
    }
}

/// Error from an Extension hook.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("extension error: {0}")]
pub struct ExtensionError(pub String);

impl ExtensionError {
    /// Creates an extension error with a message.
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

/// Error from an Extension's generic management-API hook.
///
/// `code` is a stable machine-readable identifier (`lower_snake_case`, for
/// example `reauth_required`) that the daemon forwards to the operator as the
/// management-API error code; `message` is the human-readable detail. Neither
/// field may contain secret values or tokens.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct ExtensionAdminError {
    /// Stable machine-readable code.
    pub code: String,
    /// Human-readable detail (never contains secrets or tokens).
    pub message: String,
}

impl ExtensionAdminError {
    /// Creates an admin error from a stable code and a message.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Runtime-owned registration surface for Extension WIT capability imports
/// (hook 1).
///
/// Extensions register through this abstraction and never reference Wasmtime
/// `Linker` types.
pub trait CapabilityRegistry: Send {
    /// Registers the provider backing `harmion:content/content@0.1.0`.
    fn register_content_provider(&mut self, _provider: std::sync::Arc<dyn ContentProvider>) {}
}

/// External trigger event delivered by an extension trigger source (hook 2).
///
/// There is deliberately no generic "named trigger" variant. An
/// extension-defined trigger has no WIT contract to dispatch to yet, so such a
/// variant could only be dropped by the host — which silently loses events an
/// extension author believed they had emitted. A named variant should be added
/// together with its `wit/` interface and a host entry point that runs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerEvent {
    /// Host-managed Harmion Subscribe event for
    /// `harmion:subscribe/trigger@0.1.0`.
    Subscribe(SubscribeEvent),
}

/// Extension-provided trigger source for one instance (hook 2).
#[async_trait]
pub trait TriggerSource: Send + Sync {
    /// Diagnostic name used in logs.
    fn name(&self) -> &str;

    /// Waits for the next external event. `None` closes the source (for
    /// example during drain or shutdown).
    async fn next_event(&mut self) -> Option<TriggerEvent>;

    /// Called after the node finished handling the event returned by the
    /// last [`Self::next_event`] call. Sources that advance a durable cursor
    /// or queue must only commit it when `success` is true. Returning
    /// `success = false` means the host failed or trapped while handling the
    /// event, so the source should keep or retry it rather than lose it.
    async fn acknowledge(&mut self, _success: bool) {}
}

/// Runtime-neutral extension hooks.
///
/// Implementations must be `Send + Sync` and must never panic on expected
/// remote failures. `on_freeze` and `on_before_resume` are asynchronous so
/// handoff hooks may perform local/control-plane waits without blocking a
/// Tokio worker; `on_before_resume` must not mutate remote state.
#[async_trait]
pub trait Extension: Send + Sync {
    /// Stable extension identifier (matches `[ext.<id>]` in `instance.toml`).
    fn id(&self) -> &ExtId;

    /// WIT interfaces this extension can provide as host imports when the
    /// extension is enabled for an instance.
    fn wit_imports(&self) -> Vec<String> {
        Vec::new()
    }

    /// WIT interfaces this extension can consume as guest exports when the
    /// extension is enabled for an instance.
    fn wit_exports(&self) -> Vec<String> {
        Vec::new()
    }

    /// Validates the opaque `[ext.<id>]` table for one instance. Called while
    /// resolving an instance manifest, before capability calculation.
    fn validate_config(&self, _ctx: &ExtensionContext) -> Result<(), ExtensionError> {
        Ok(())
    }

    /// Cross-checks the validated config against the component's WIT imports
    /// and exports. Called by the node after WIT metadata extraction.
    fn validate_instance_contract(
        &self,
        _ctx: &ExtensionContext,
        _component_imports: &[String],
        _component_exports: &[String],
    ) -> Result<(), ExtensionError> {
        Ok(())
    }

    /// Hook 1: register WIT capability imports for an instance through the
    /// runtime-owned registry.
    fn register_capabilities(
        &self,
        _ctx: &ExtensionContext,
        _registry: &mut dyn CapabilityRegistry,
    ) -> Result<(), ExtensionError> {
        Ok(())
    }

    /// Hook 2: create trigger sources for an instance.
    fn trigger_sources(
        &self,
        _ctx: &ExtensionContext,
    ) -> Result<Vec<Box<dyn TriggerSource>>, ExtensionError> {
        Ok(Vec::new())
    }

    /// Hook 3: placement / health check on this node.
    fn health(&self) -> HealthStatus {
        HealthStatus::Ready
    }

    /// Refreshes cached health (for example by probing the external system).
    /// The daemon calls this periodically; the default keeps cached state.
    async fn refresh_health(&self) {}

    /// Hook 5: node provisioning check performed during handoff `Prepare` and
    /// node join. Must not mutate remote state or expose Secret values.
    async fn check_provisioned(&self, _ctx: &ExtensionContext) -> Result<(), ExtensionError> {
        Ok(())
    }

    /// Hook 4 (source side): serialize extension state into
    /// `StateBundle.ext_state`.
    async fn on_freeze(&self, _ctx: &ExtensionContext) -> Result<Option<Vec<u8>>, ExtensionError> {
        Ok(None)
    }

    /// Hook 4 (target side): validate/restore extension state before resume.
    /// Must be side-effect free.
    async fn on_before_resume(
        &self,
        _ctx: &ExtensionContext,
        _state: Option<&[u8]>,
    ) -> Result<(), ExtensionError> {
        Ok(())
    }

    /// Handles one extension-specific management-API operation.
    ///
    /// `op` and `payload_json` come from `AdminRequest::ExtensionCall`. Returning
    /// `None` means "this extension does not know `op`" and lets the daemon try
    /// other extensions or report an unknown operation. `Some(Ok(json))` is a
    /// success whose JSON payload the daemon returns unchanged; `Some(Err(_))`
    /// is a handled failure whose stable code and message are shown to the
    /// operator.
    ///
    /// JSON crosses this boundary as text (`&str` / `String`) so
    /// `systemw-runtime` keeps its zero `serde_json` dependency: each Extension
    /// serializes and deserializes its own DTOs.
    async fn handle_admin(
        &self,
        _op: &str,
        _payload_json: Option<&str>,
    ) -> Option<Result<String, ExtensionAdminError>> {
        None
    }
}
