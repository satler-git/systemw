//! TOML manifest schemas for Apps (`systemw-app.toml`) and Instances (`instance.toml`).
//!
//! WIT exports/imports are the source of truth for component capabilities;
//! manifests only carry operational policy that WIT cannot express
//! (systemw.md §3.2). Cross-checking `.wasm` WIT metadata against manifests is
//! part of `app build` / `publish` and will be added with the runtime's WIT
//! metadata inspector.

pub mod app;
pub mod instance;

use std::path::{Component, Path};

/// Current schema version of `systemw-app.toml` and `instance.toml`.
pub const MANIFEST_SCHEMA_VERSION: u32 = 1;

pub use app::{
    AppCapabilities, AppManifest, AppSection, BuildSection, ConfigSection, SecretHeaderSpec,
    parse_app_manifest, validate_app_manifest,
};
pub use instance::{
    AlarmTrigger, HttpTrigger, Ingress, InstanceCapabilities, InstanceManifest, InstanceSection,
    OneshotTrigger, ScheduledTrigger, SimpleTrigger, TriggersSection, parse_instance_manifest,
    validate_instance_against_app, validate_instance_manifest,
};

pub(crate) fn validate_schema_version(version: Option<u32>) -> Result<(), ValidationError> {
    if let Some(version) = version
        && version != MANIFEST_SCHEMA_VERSION
    {
        return Err(ValidationError::new(
            "schema_version",
            format!(
                "unsupported manifest schema version {version} (supported: {MANIFEST_SCHEMA_VERSION})"
            ),
        ));
    }
    Ok(())
}

/// Error returned while parsing or validating a manifest.
#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    /// TOML syntax or serde schema error (including invalid typed IDs).
    #[error("failed to parse TOML manifest: {0}")]
    Parse(#[from] toml::de::Error),
    /// Semantic validation error.
    #[error(transparent)]
    Validation(#[from] ValidationError),
}

/// Field-level manifest validation error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{field}: {message}")]
pub struct ValidationError {
    /// Dotted field path, e.g. `capabilities.http_outgoing[0]`.
    pub field: String,
    /// Human-readable reason.
    pub message: String,
}

impl ValidationError {
    /// Creates a validation error for a field.
    pub fn new(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            message: message.into(),
        }
    }
}

/// Validates that a manifest path is relative, non-empty, and has no `..`.
pub fn validate_relative_path(field: &str, path: &Path) -> Result<(), ValidationError> {
    if path.as_os_str().is_empty() {
        return Err(ValidationError::new(field, "path must not be empty"));
    }
    if path.is_absolute() {
        return Err(ValidationError::new(
            field,
            "path must be relative to the manifest file",
        ));
    }
    for component in path.components() {
        match component {
            Component::Normal(_) | Component::CurDir => {}
            Component::ParentDir => {
                return Err(ValidationError::new(field, "path must not contain `..`"));
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(ValidationError::new(
                    field,
                    "path must be relative to the manifest file",
                ));
            }
        }
    }
    Ok(())
}

/// Validates a config key or secret slot name: printable ASCII without
/// whitespace, at most 128 bytes.
pub(crate) fn validate_identifier(
    field: impl Into<String>,
    value: &str,
    what: &str,
) -> Result<(), ValidationError> {
    let field = field.into();
    if value.is_empty() {
        return Err(ValidationError::new(
            field,
            format!("{what} must not be empty"),
        ));
    }
    if value.len() > 128 {
        return Err(ValidationError::new(
            field,
            format!("{what} must be at most 128 bytes"),
        ));
    }
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(ValidationError::new(
            field,
            format!("{what} may only contain ASCII letters, digits, '_', '-', and '.'"),
        ));
    }
    Ok(())
}

/// Validates an opaque secret reference value stored in `[secrets]`.
pub(crate) fn validate_secret_reference(
    field: impl Into<String>,
    value: &str,
) -> Result<(), ValidationError> {
    let field = field.into();
    if value.is_empty() {
        return Err(ValidationError::new(
            field,
            "secret reference must not be empty",
        ));
    }
    if value.len() > 128 {
        return Err(ValidationError::new(
            field,
            "secret reference must be at most 128 bytes",
        ));
    }
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(ValidationError::new(
            field,
            "secret reference may only contain ASCII letters, digits, '_', '-', and '.'",
        ));
    }
    if value.starts_with("ext.") {
        return Err(ValidationError::new(
            field,
            "secret reference uses the reserved extension namespace `ext.*`",
        ));
    }
    Ok(())
}
