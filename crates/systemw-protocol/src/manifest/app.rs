//! `systemw-app.toml` schema and validation (systemw.md §3.3).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use systemw_domain::AppId;

use crate::manifest::{
    ManifestError, ValidationError, validate_identifier, validate_relative_path,
    validate_schema_version,
};
use crate::pattern::{HttpScheme, HttpUrlPattern, validate_hostname};

/// Parsed `systemw-app.toml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppManifest {
    /// Optional manifest schema version (defaults to 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<u32>,
    /// `[app]` identity and artifact paths.
    pub app: AppSection,
    /// Optional `[build]` command.
    #[serde(default)]
    pub build: Option<BuildSection>,
    /// Optional `[config]` required-key declaration.
    #[serde(default)]
    pub config: ConfigSection,
    /// Capabilities requested by the App.
    #[serde(default)]
    pub capabilities: AppCapabilities,
}

/// `[app]` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppSection {
    /// App identifier.
    pub id: AppId,
    /// Path to the component `.wasm` relative to the manifest.
    pub wasm: PathBuf,
    /// Optional path to static assets relative to the manifest.
    #[serde(default)]
    pub assets: Option<PathBuf>,
}

/// `[build]` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildSection {
    /// Shell command executed by `systemw app build`.
    pub command: String,
}

/// `[config]` table.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigSection {
    /// Config keys every Instance of this App must provide.
    #[serde(default)]
    pub required: Vec<String>,
}

/// `[capabilities]` table.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppCapabilities {
    /// Outgoing HTTP allowlist patterns.
    #[serde(default)]
    pub http_outgoing: Vec<String>,
    /// Secret slots the Instance must map in `[secrets]`.
    #[serde(default)]
    pub secrets: Vec<String>,
    /// Host-injected secret headers.
    #[serde(default)]
    pub secret_headers: Vec<SecretHeaderSpec>,
}

/// `[[capabilities.secret_headers]]` entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretHeaderSpec {
    /// Secret slot name from `capabilities.secrets`.
    pub secret: String,
    /// HTTP header name to inject.
    pub header: String,
    /// Header value template; must contain `{secret}` exactly once.
    pub template: String,
    /// Destination hosts eligible for injection (HTTPS only at runtime).
    #[serde(default)]
    pub hosts: Vec<String>,
}

/// Parses and validates a `systemw-app.toml` document.
pub fn parse_app_manifest(input: &str) -> Result<AppManifest, ManifestError> {
    let manifest: AppManifest = toml::from_str(input)?;
    validate_app_manifest(&manifest)?;
    Ok(manifest)
}

/// Validates a parsed App manifest.
pub fn validate_app_manifest(manifest: &AppManifest) -> Result<(), ValidationError> {
    validate_schema_version(manifest.schema_version)?;
    validate_relative_path("app.wasm", &manifest.app.wasm)?;
    if let Some(assets) = &manifest.app.assets {
        validate_relative_path("app.assets", assets)?;
    }
    if let Some(build) = &manifest.build
        && build.command.trim().is_empty()
    {
        return Err(ValidationError::new(
            "build.command",
            "build command must not be empty",
        ));
    }

    let mut required_seen = BTreeSet::new();
    for (i, key) in manifest.config.required.iter().enumerate() {
        validate_identifier(format!("config.required[{i}]"), key, "config key")?;
        if !required_seen.insert(key.as_str()) {
            return Err(ValidationError::new(
                format!("config.required[{i}]"),
                format!("duplicate required config key `{key}`"),
            ));
        }
    }

    let mut secret_slots = BTreeSet::new();
    for (i, slot) in manifest.capabilities.secrets.iter().enumerate() {
        validate_identifier(format!("capabilities.secrets[{i}]"), slot, "secret slot")?;
        if !secret_slots.insert(slot.clone()) {
            return Err(ValidationError::new(
                format!("capabilities.secrets[{i}]"),
                format!("duplicate secret slot `{slot}`"),
            ));
        }
    }

    let mut parsed_patterns = Vec::with_capacity(manifest.capabilities.http_outgoing.len());
    for (i, raw) in manifest.capabilities.http_outgoing.iter().enumerate() {
        let parsed = HttpUrlPattern::parse(raw).map_err(|e| {
            ValidationError::new(format!("capabilities.http_outgoing[{i}]"), e.to_string())
        })?;
        parsed_patterns.push(parsed);
    }

    // (lowercase header, host) must be unique across all secret header rules.
    let mut injected_hosts: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (i, spec) in manifest.capabilities.secret_headers.iter().enumerate() {
        let field = format!("capabilities.secret_headers[{i}]");
        if !secret_slots.contains(&spec.secret) {
            return Err(ValidationError::new(
                format!("{field}.secret"),
                format!(
                    "secret slot `{}` is not declared in capabilities.secrets",
                    spec.secret
                ),
            ));
        }
        if !is_http_token(&spec.header) {
            return Err(ValidationError::new(
                format!("{field}.header"),
                "header name must be a valid RFC 7230 token",
            ));
        }
        if is_reserved_header(&spec.header) {
            return Err(ValidationError::new(
                format!("{field}.header"),
                format!(
                    "header `{}` is reserved and cannot be injected by a secret template",
                    spec.header
                ),
            ));
        }
        if spec.template.bytes().any(|b| b.is_ascii_control()) {
            return Err(ValidationError::new(
                format!("{field}.template"),
                "template must not contain CR, LF, NUL, or other control characters",
            ));
        }
        match spec.template.matches("{secret}").count() {
            0 => {
                return Err(ValidationError::new(
                    format!("{field}.template"),
                    "template must contain `{secret}`",
                ));
            }
            1 => {}
            _ => {
                return Err(ValidationError::new(
                    format!("{field}.template"),
                    "template must contain `{secret}` exactly once",
                ));
            }
        }
        if spec.hosts.is_empty() {
            return Err(ValidationError::new(
                format!("{field}.hosts"),
                "at least one host is required",
            ));
        }
        let header_key = spec.header.to_ascii_lowercase();
        let mut seen_hosts = BTreeSet::new();
        for (j, host) in spec.hosts.iter().enumerate() {
            validate_hostname(host)
                .map_err(|reason| ValidationError::new(format!("{field}.hosts[{j}]"), reason))?;
            if !seen_hosts.insert(host.as_str()) {
                return Err(ValidationError::new(
                    format!("{field}.hosts[{j}]"),
                    format!("duplicate host `{host}` in one secret header rule"),
                ));
            }
            let covered = parsed_patterns
                .iter()
                .any(|pattern| pattern.scheme() == HttpScheme::Https && pattern.host() == host);
            if !covered {
                return Err(ValidationError::new(
                    format!("{field}.hosts[{j}]"),
                    format!(
                        "host `{host}` is not covered by an https capabilities.http_outgoing pattern"
                    ),
                ));
            }
            if !injected_hosts
                .entry(header_key.clone())
                .or_default()
                .insert(host.clone())
            {
                return Err(ValidationError::new(
                    format!("{field}.hosts[{j}]"),
                    format!(
                        "header `{}` is already injected for host `{host}` by another secret_headers entry",
                        spec.header
                    ),
                ));
            }
        }
    }

    Ok(())
}

/// Headers that must not be supplied by a guest secret template (framing,
/// routing, hop-by-hop, and proxy authentication headers).
fn is_reserved_header(value: &str) -> bool {
    matches!(
        value.to_ascii_lowercase().as_str(),
        "host"
            | "content-length"
            | "transfer-encoding"
            | "connection"
            | "upgrade"
            | "trailer"
            | "te"
            | "keep-alive"
            | "expect"
            | "proxy-authorization"
            | "proxy-authenticate"
            | "proxy-connection"
    )
}

/// RFC 7230 `tchar`.
fn is_http_token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}
