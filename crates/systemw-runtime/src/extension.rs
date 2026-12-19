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

/// Result of a placement/health probe for an Extension on a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthStatus {
    /// Extension is ready to serve instances.
    Ready,
    /// Extension is reachable but degraded; placement should avoid it if possible.
    Degraded(String),
    /// Extension cannot serve instances on this node.
    Unavailable(String),
}

impl HealthStatus {
    /// True only for [`HealthStatus::Ready`].
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready)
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

/// Runtime-owned registration surface for Extension WIT capability imports
/// (hook 1).
///
/// Extensions register through this abstraction and never reference Wasmtime
/// `Linker` types. The typed registration methods are added by the runtime's
/// WIT host-binding module in Step 2; the trait is intentionally opaque until
/// `harmion:*` host interfaces are bound.
pub trait CapabilityRegistry: Send {}

/// External trigger event delivered by an extension trigger source (hook 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerEvent {
    /// Trigger endpoint name passed to the component's Extension export.
    pub trigger: String,
}

/// Extension-provided trigger source for one instance (hook 2).
#[async_trait]
pub trait TriggerSource: Send + Sync {
    /// Diagnostic name used in logs.
    fn name(&self) -> &str;

    /// Waits for the next external event. `None` closes the source (for
    /// example during drain or shutdown).
    async fn next_event(&mut self) -> Option<TriggerEvent>;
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
}
