//! `instance.toml` schema and validation (systemw.md §3.4).

use std::collections::{BTreeMap, BTreeSet};

use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use systemw_domain::{AppId, ConsistencyPolicy, ExtId, InstanceId, NodeType, TriggerName};

use crate::digest::ContentDigest;
use crate::manifest::{
    ManifestError, ValidationError, validate_identifier, validate_schema_version,
    validate_secret_reference,
};
use crate::pattern::HttpUrlPattern;

use super::app::{AppManifest, validate_app_manifest};

/// Parsed `instance.toml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceManifest {
    /// Optional manifest schema version (defaults to 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<u32>,
    /// `[instance]` identity and policy.
    pub instance: InstanceSection,
    /// `[config]` flat string values.
    #[serde(default)]
    pub config: BTreeMap<String, String>,
    /// `[secrets]` slot-to-node-local-secret mapping.
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
    /// Optional capability narrowing.
    #[serde(default)]
    pub capabilities: InstanceCapabilities,
    /// Trigger configuration.
    #[serde(default)]
    pub triggers: TriggersSection,
    /// Opaque per-Extension configuration (`[ext.<id>]`).
    #[serde(default)]
    pub ext: BTreeMap<String, toml::Table>,
}

/// `[instance]` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceSection {
    /// Instance identifier.
    pub id: InstanceId,
    /// Referenced App identifier.
    pub app: AppId,
    /// Optional pinned App revision; omitted means follow latest.
    #[serde(default)]
    pub app_revision: Option<String>,
    /// Consistency policy (defaults to `bounded-lease`).
    #[serde(default)]
    pub consistency: ConsistencyPolicy,
}

/// `[capabilities]` table. Only narrowing is allowed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceCapabilities {
    /// Override of App `http_outgoing`; `Some([])` denies all outgoing HTTP.
    /// Omitted (`None`) inherits the App value.
    #[serde(default)]
    pub http_outgoing: Option<Vec<String>>,
}

/// Trigger configuration tables.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggersSection {
    /// `[triggers.http]`
    #[serde(default)]
    pub http: Option<HttpTrigger>,
    /// `[triggers.scheduled.<name>]`
    #[serde(default)]
    pub scheduled: BTreeMap<String, ScheduledTrigger>,
    /// `[triggers.oneshot.<name>]`
    #[serde(default)]
    pub oneshot: BTreeMap<String, OneshotTrigger>,
    /// `[triggers.simple]`
    #[serde(default)]
    pub simple: Option<SimpleTrigger>,
    /// `[triggers.alarm]`
    #[serde(default)]
    pub alarm: Option<AlarmTrigger>,
}

fn default_true() -> bool {
    true
}

/// HTTP ingress exposure.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Ingress {
    /// Not exposed on the local Surface.
    #[default]
    None,
    /// Exposed on `127.0.0.1:<port>` with `<instance>.localhost` host checks.
    Local,
}

/// `[triggers.http]`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpTrigger {
    /// Whether the trigger is active.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Surface exposure (defaults to not exposed).
    #[serde(default)]
    pub ingress: Ingress,
    /// Allowed node types; omitted means all types, empty means none.
    #[serde(default)]
    pub node_types: Option<Vec<NodeType>>,
}

/// `[triggers.scheduled.<name>]`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledTrigger {
    /// Whether this named endpoint is active.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Five-field cron expression.
    pub cron: String,
    /// IANA timezone name; defaults to UTC.
    #[serde(default)]
    pub timezone: Option<String>,
    /// Allowed node types; omitted means all types, empty means none.
    #[serde(default)]
    pub node_types: Option<Vec<NodeType>>,
}

/// `[triggers.oneshot.<name>]`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OneshotTrigger {
    /// Whether this named endpoint is active.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Allowed node types; omitted means all types, empty means none.
    #[serde(default)]
    pub node_types: Option<Vec<NodeType>>,
}

/// `[triggers.simple]`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimpleTrigger {
    /// Whether the resident loop is active.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Allowed node types; omitted means all types, empty means none.
    #[serde(default)]
    pub node_types: Option<Vec<NodeType>>,
}

/// `[triggers.alarm]`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlarmTrigger {
    /// Whether the dynamic alarm endpoint is active.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Allowed node types; omitted means all types, empty means none.
    #[serde(default)]
    pub node_types: Option<Vec<NodeType>>,
}

/// Parses and validates an `instance.toml` document (self-consistency only;
/// cross-checking against the referenced App requires [`validate_instance_against_app`]).
pub fn parse_instance_manifest(input: &str) -> Result<InstanceManifest, ManifestError> {
    let manifest: InstanceManifest = toml::from_str(input)?;
    validate_instance_manifest(&manifest)?;
    Ok(manifest)
}

/// Validates an Instance manifest independently of its App definition.
pub fn validate_instance_manifest(manifest: &InstanceManifest) -> Result<(), ValidationError> {
    validate_schema_version(manifest.schema_version)?;
    if let Some(revision) = &manifest.instance.app_revision {
        ContentDigest::parse(revision)
            .map_err(|e| ValidationError::new("instance.app_revision", e.to_string()))?;
    }

    for key in manifest.config.keys() {
        validate_identifier(format!("config.{key}"), key, "config key")?;
    }
    for (slot, secret_ref) in &manifest.secrets {
        validate_identifier(format!("secrets.{slot}"), slot, "secret slot")?;
        validate_secret_reference(format!("secrets.{slot}"), secret_ref)?;
    }

    if let Some(patterns) = &manifest.capabilities.http_outgoing {
        for (i, raw) in patterns.iter().enumerate() {
            HttpUrlPattern::parse(raw).map_err(|e| {
                ValidationError::new(format!("capabilities.http_outgoing[{i}]"), e.to_string())
            })?;
        }
    }

    for name in manifest.triggers.scheduled.keys() {
        TriggerName::parse(name.as_str()).map_err(|e| {
            ValidationError::new(
                format!("triggers.scheduled.{name}"),
                format!("invalid trigger name: {e}"),
            )
        })?;
    }
    for name in manifest.triggers.oneshot.keys() {
        TriggerName::parse(name.as_str()).map_err(|e| {
            ValidationError::new(
                format!("triggers.oneshot.{name}"),
                format!("invalid trigger name: {e}"),
            )
        })?;
    }
    for (name, trigger) in &manifest.triggers.scheduled {
        validate_cron(&format!("triggers.scheduled.{name}.cron"), &trigger.cron)?;
        if let Some(timezone) = &trigger.timezone {
            validate_timezone(&format!("triggers.scheduled.{name}.timezone"), timezone)?;
        }
    }

    let triggers = &manifest.triggers;
    if triggers.simple.is_some()
        && (triggers.http.is_some()
            || !triggers.scheduled.is_empty()
            || !triggers.oneshot.is_empty()
            || triggers.alarm.is_some())
    {
        return Err(ValidationError::new(
            "triggers.simple",
            "simple cannot be combined with any other trigger configuration",
        ));
    }

    for name in manifest.ext.keys() {
        ExtId::parse(name.as_str()).map_err(|e| {
            ValidationError::new(format!("ext.{name}"), format!("invalid extension id: {e}"))
        })?;
    }

    Ok(())
}

/// Cross-validates an Instance manifest against its App manifest.
///
/// Enforces required config keys, exact Secret slot mapping, and that any
/// `http_outgoing` override is a subset of the App's allowlist.
pub fn validate_instance_against_app(
    instance: &InstanceManifest,
    app: &AppManifest,
) -> Result<(), ValidationError> {
    validate_instance_manifest(instance)?;
    validate_app_manifest(app)?;

    if instance.instance.app != app.app.id {
        return Err(ValidationError::new(
            "instance.app",
            format!(
                "instance references app `{}` but was checked against app `{}`",
                instance.instance.app, app.app.id
            ),
        ));
    }

    for (i, required) in app.config.required.iter().enumerate() {
        if !instance.config.contains_key(required) {
            return Err(ValidationError::new(
                format!("config.{required}"),
                format!("missing required config key `{required}` (app.config.required[{i}])"),
            ));
        }
    }

    let app_slots: BTreeSet<&str> = app
        .capabilities
        .secrets
        .iter()
        .map(String::as_str)
        .collect();
    for slot in &app_slots {
        if !instance.secrets.contains_key(*slot) {
            return Err(ValidationError::new(
                format!("secrets.{slot}"),
                format!("missing mapping for secret slot `{slot}`"),
            ));
        }
    }
    for slot in instance.secrets.keys() {
        if !app_slots.contains(slot.as_str()) {
            return Err(ValidationError::new(
                format!("secrets.{slot}"),
                format!("unknown secret slot `{slot}`"),
            ));
        }
    }

    if let Some(overrides) = &instance.capabilities.http_outgoing {
        let app_patterns = app
            .capabilities
            .http_outgoing
            .iter()
            .map(|raw| HttpUrlPattern::parse(raw))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| ValidationError::new("app.capabilities.http_outgoing", e.to_string()))?;
        for (i, raw) in overrides.iter().enumerate() {
            let candidate = HttpUrlPattern::parse(raw).map_err(|e| {
                ValidationError::new(format!("capabilities.http_outgoing[{i}]"), e.to_string())
            })?;
            if !app_patterns
                .iter()
                .any(|allowed| candidate.narrower_or_equal(allowed))
            {
                return Err(ValidationError::new(
                    format!("capabilities.http_outgoing[{i}]"),
                    format!("pattern `{raw}` is not within the App's http_outgoing allowlist"),
                ));
            }
        }
    }

    Ok(())
}

fn validate_cron(field: &str, expr: &str) -> Result<(), ValidationError> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(ValidationError::new(
            field,
            format!(
                "cron expression must have exactly 5 whitespace-separated fields (found {})",
                fields.len()
            ),
        ));
    }
    let kinds = [
        CronField::Minute,
        CronField::Hour,
        CronField::DayOfMonth,
        CronField::Month,
        CronField::DayOfWeek,
    ];
    for (index, (part, kind)) in fields.iter().zip(kinds).enumerate() {
        let position = index + 1;
        if part.is_empty() {
            return Err(ValidationError::new(
                field,
                format!("cron field {position} is empty"),
            ));
        }
        for item in part.split(',') {
            validate_cron_item(field, item, position, kind)?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum CronField {
    Minute,
    Hour,
    DayOfMonth,
    Month,
    DayOfWeek,
}

impl CronField {
    fn range(self) -> (u32, u32) {
        match self {
            Self::Minute => (0, 59),
            Self::Hour => (0, 23),
            Self::DayOfMonth => (1, 31),
            Self::Month => (1, 12),
            Self::DayOfWeek => (0, 7),
        }
    }
}

const MONTH_NAMES: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
const DOW_NAMES: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

fn parse_cron_value(
    field: &str,
    position: usize,
    kind: CronField,
    token: &str,
) -> Result<u32, ValidationError> {
    let (min, max) = kind.range();
    if let Ok(value) = token.parse::<u32>() {
        if value < min || value > max {
            return Err(ValidationError::new(
                field,
                format!("cron field {position} value {value} is outside {min}-{max}"),
            ));
        }
        return Ok(value);
    }
    let upper = token.to_ascii_uppercase();
    match kind {
        CronField::Month => {
            if let Some(index) = MONTH_NAMES.iter().position(|name| *name == upper) {
                return Ok(index as u32 + 1);
            }
        }
        CronField::DayOfWeek => {
            if let Some(index) = DOW_NAMES.iter().position(|name| *name == upper) {
                return Ok(index as u32);
            }
        }
        _ => {}
    }
    Err(ValidationError::new(
        field,
        format!("cron field {position} has an invalid value `{token}`"),
    ))
}

fn validate_cron_item(
    field: &str,
    item: &str,
    position: usize,
    kind: CronField,
) -> Result<(), ValidationError> {
    if item.is_empty() {
        return Err(ValidationError::new(
            field,
            format!("cron field {position} contains an empty list item"),
        ));
    }
    let (base, step) = match item.split_once('/') {
        Some((base, step)) => {
            if step.contains('/') || step.is_empty() {
                return Err(ValidationError::new(
                    field,
                    format!("cron field {position} has an invalid step `{step}`"),
                ));
            }
            let step_value = step.parse::<u32>().map_err(|_| {
                ValidationError::new(
                    field,
                    format!("cron field {position} has an invalid step `{step}`"),
                )
            })?;
            let (_, max) = kind.range();
            if step_value == 0 || step_value > max {
                return Err(ValidationError::new(
                    field,
                    format!("cron field {position} step must be between 1 and {max}"),
                ));
            }
            (base, Some(step_value))
        }
        None => (item, None),
    };
    if base.is_empty() {
        return Err(ValidationError::new(
            field,
            format!("cron field {position} is missing a base value"),
        ));
    }
    if base == "*" {
        return Ok(());
    }
    if let Some((start_text, end_text)) = base.split_once('-') {
        if end_text.contains('-') {
            return Err(ValidationError::new(
                field,
                format!("cron field {position} has an invalid range `{base}`"),
            ));
        }
        let start = parse_cron_value(field, position, kind, start_text)?;
        let end = parse_cron_value(field, position, kind, end_text)?;
        if start > end {
            return Err(ValidationError::new(
                field,
                format!("cron field {position} range `{base}` starts after it ends"),
            ));
        }
        return Ok(());
    }
    parse_cron_value(field, position, kind, base)?;
    // A step on a single value (`5/15`) is valid cron syntax.
    let _ = step;
    Ok(())
}

fn validate_timezone(field: &str, timezone: &str) -> Result<(), ValidationError> {
    if timezone.is_empty() || timezone.len() > 64 {
        return Err(ValidationError::new(
            field,
            "timezone must be a non-empty IANA name up to 64 characters",
        ));
    }
    timezone.parse::<Tz>().map_err(|_| {
        ValidationError::new(
            field,
            format!("`{timezone}` is not a valid IANA timezone name"),
        )
    })?;
    Ok(())
}
