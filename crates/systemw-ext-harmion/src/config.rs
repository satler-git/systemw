//! Validation of the opaque `[ext.harmion]` instance configuration
//! (docs/harmion-ext-contract.md §4.1).

use std::collections::BTreeSet;

use harmion_client::protocol::query::Condition;
use serde::Deserialize;
use systemw_runtime::{ExtensionConfig, ExtensionError};

use crate::condition::decode_condition_json;

/// WIT interface provided as a host import to Harmion-enabled instances.
pub const CONTENT_INTERFACE: &str = "harmion:content/content@0.1.0";
/// WIT trigger interface exported by guest components using subscribe.
pub const SUBSCRIBE_TRIGGER_INTERFACE: &str = "harmion:subscribe/trigger@0.1.0";

/// WIT interfaces declared by this Extension, as `(imports, exports)`.
///
/// This is the single source of truth for what the bundled Harmion Extension
/// allows: [`crate::extension::HarmionExtension::wit_imports`] /
/// `wit_exports` and the CLI's `app build` / `app publish` validation policy
/// both read it, so the two can no longer drift apart.
pub fn declared_wit() -> (Vec<String>, Vec<String>) {
    (
        vec![CONTENT_INTERFACE.to_owned()],
        vec![SUBSCRIBE_TRIGGER_INTERFACE.to_owned()],
    )
}

/// Maximum number of entries in one filter list.
const MAX_FILTER_ITEMS: usize = 256;
/// Maximum UTF-8 byte length of one filter entry.
const MAX_FILTER_ENTRY_BYTES: usize = 1024;
/// Maximum size of `subscribe.condition_json` in bytes.
const MAX_CONDITION_JSON_BYTES: usize = 1024 * 1024;

/// Parsed `[ext.harmion]` configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarmionConfig {
    /// Allowed read kinds (`None` means all kinds).
    #[serde(default)]
    pub read_kinds: Option<Vec<String>>,
    /// Allowed write kinds (`None` means all kinds).
    #[serde(default)]
    pub write_kinds: Option<Vec<String>>,
    /// Attribute namespaces visible in returned views (`None` means all).
    #[serde(default)]
    pub read_namespaces: Option<Vec<String>>,
    /// Attribute namespaces writable by commands (`None` means all).
    #[serde(default)]
    pub write_namespaces: Option<Vec<String>>,
    /// Optional host-managed subscription trigger configuration.
    #[serde(default)]
    pub subscribe: Option<SubscribeConfig>,
}

/// Parsed `[ext.harmion.subscribe]` configuration.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscribeConfig {
    /// Query condition as UTF-8 JSON (docs/harmion-ext-contract.md §3.6).
    pub condition_json: String,
}

impl HarmionConfig {
    /// Parses and validates the raw `[ext.harmion]` table body.
    pub fn parse(raw: &str) -> Result<Self, ExtensionError> {
        let config: Self = if raw.trim().is_empty() {
            Self::default()
        } else {
            toml::from_str(raw).map_err(|err| {
                ExtensionError::new(format!("invalid `[ext.harmion]` configuration: {err}"))
            })?
        };
        config.validate()?;
        Ok(config)
    }

    /// Parses from an [`ExtensionConfig`].
    pub fn from_extension_config(config: Option<&ExtensionConfig>) -> Result<Self, ExtensionError> {
        Self::parse(config.map(ExtensionConfig::as_str).unwrap_or(""))
    }

    /// Validates filter entries and the subscription condition.
    pub fn validate(&self) -> Result<(), ExtensionError> {
        for (name, values) in [
            ("read_kinds", &self.read_kinds),
            ("write_kinds", &self.write_kinds),
            ("read_namespaces", &self.read_namespaces),
            ("write_namespaces", &self.write_namespaces),
        ] {
            if let Some(values) = values {
                if values.len() > MAX_FILTER_ITEMS {
                    return Err(ExtensionError::new(format!(
                        "`{name}` has {} entries (maximum {MAX_FILTER_ITEMS})",
                        values.len()
                    )));
                }
                for value in values {
                    if value.is_empty() || value.len() > MAX_FILTER_ENTRY_BYTES {
                        return Err(ExtensionError::new(format!(
                            "`{name}` entries must be 1..={MAX_FILTER_ENTRY_BYTES} UTF-8 bytes"
                        )));
                    }
                    if value.chars().any(char::is_control) {
                        return Err(ExtensionError::new(format!(
                            "`{name}` entries must not contain control characters"
                        )));
                    }
                }
            }
        }
        if let Some(subscribe) = &self.subscribe {
            if subscribe.condition_json.len() > MAX_CONDITION_JSON_BYTES {
                return Err(ExtensionError::new(format!(
                    "`subscribe.condition_json` exceeds {MAX_CONDITION_JSON_BYTES} bytes"
                )));
            }
            let condition = decode_condition_json(&subscribe.condition_json).map_err(|err| {
                ExtensionError::new(format!("invalid `subscribe.condition_json`: {err}"))
            })?;
            if !self.allows_condition(&condition) {
                return Err(ExtensionError::new(
                    "`subscribe.condition_json` references kinds or attribute namespaces outside the read filters",
                ));
            }
        }
        Ok(())
    }

    /// True when the content kind set is allowed for reads.
    pub fn allows_read_kinds(&self, kinds: &BTreeSet<String>) -> bool {
        allows_filter(self.read_kinds.as_deref(), kinds)
    }

    /// True when the content kind set is allowed for writes.
    pub fn allows_write_kinds(&self, kinds: &BTreeSet<String>) -> bool {
        allows_filter(self.write_kinds.as_deref(), kinds)
    }

    /// True when an attribute namespace may be read.
    pub fn allows_read_namespace(&self, namespace: &str) -> bool {
        allows_filter(
            self.read_namespaces.as_deref(),
            &std::iter::once(namespace.to_owned()).collect(),
        )
    }

    /// True when an attribute namespace may be written.
    pub fn allows_write_namespace(&self, namespace: &str) -> bool {
        self.write_namespaces.is_none()
            || self
                .write_namespaces
                .as_ref()
                .is_some_and(|allowed| allowed.iter().any(|entry| entry == namespace))
    }

    /// True when every kind and attribute-namespace reference in `condition`
    /// is covered by this instance's read filters. Used for guest
    /// query/search conditions and for the host-managed subscribe condition.
    pub fn allows_condition(&self, condition: &Condition) -> bool {
        match condition {
            Condition::And(items) | Condition::Or(items) => {
                items.iter().all(|item| self.allows_condition(item))
            }
            Condition::Not(item) => self.allows_condition(item),
            Condition::Kind(name) => self.allows_read_kinds(&BTreeSet::from([name.clone()])),
            Condition::Attribute { key, .. } => self.allows_read_namespace(&key.namespace),
            Condition::LastEditedAt { .. } | Condition::Conflicted => true,
        }
    }
}

fn allows_filter(filter: Option<&[String]>, values: &BTreeSet<String>) -> bool {
    match filter {
        None => true,
        Some(allowed) => !allowed.is_empty() && values.iter().all(|value| allowed.contains(value)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_empty_and_full_config() {
        assert_eq!(HarmionConfig::parse("").unwrap(), HarmionConfig::default());
        let raw = r#"
read_kinds = ["mote"]
write_kinds = ["srs"]
read_namespaces = ["mote"]
write_namespaces = ["srs"]

[subscribe]
condition_json = '{"type":"kind","name":"mote"}'
"#;
        let config = HarmionConfig::parse(raw).unwrap();
        assert_eq!(
            config.read_kinds.as_deref(),
            Some(["mote".to_owned()].as_slice())
        );
        assert_eq!(
            config.subscribe.as_ref().unwrap().condition_json,
            r#"{"type":"kind","name":"mote"}"#
        );
        let kinds = BTreeSet::from(["mote".to_owned()]);
        assert!(config.allows_read_kinds(&kinds));
        assert!(!config.allows_write_kinds(&kinds));
        assert!(config.allows_read_namespace("mote"));
        assert!(!config.allows_read_namespace("srs"));
        assert!(config.allows_write_namespace("srs"));
        assert!(!config.allows_write_namespace("mote"));
    }

    #[test]
    fn empty_lists_deny_everything_in_that_direction() {
        let config = HarmionConfig::parse("read_kinds = []\nwrite_namespaces = []\n").unwrap();
        assert!(!config.allows_read_kinds(&BTreeSet::new()));
        assert!(!config.allows_read_kinds(&BTreeSet::from(["mote".to_owned()])));
        assert!(!config.allows_write_namespace("mote"));
        assert!(config.allows_read_namespace("mote"));
    }

    #[test]
    fn rejects_unknown_keys_and_invalid_conditions() {
        assert!(HarmionConfig::parse("bogus = true").is_err());
        assert!(HarmionConfig::parse("read_kinds = [\"\"]").is_err());
        assert!(HarmionConfig::parse("subscribe = { }").is_err());
        assert!(
            HarmionConfig::parse("[subscribe]\ncondition_json = '{\"type\":\"nope\"}'").is_err()
        );
    }

    #[test]
    fn subscribe_condition_must_stay_within_read_filters() {
        let hidden_kind = r#"
read_kinds = ["mote"]
[subscribe]
condition_json = '{"type":"kind","name":"srs"}'
"#;
        assert!(HarmionConfig::parse(hidden_kind).is_err());
        let hidden_namespace = r#"
read_namespaces = ["public"]
[subscribe]
condition_json = '{"type":"attribute","namespace":"secret","key":"token","predicate":{"type":"exists"}}'
"#;
        assert!(HarmionConfig::parse(hidden_namespace).is_err());
        let allowed = r#"
read_kinds = ["mote"]
read_namespaces = ["public"]
[subscribe]
condition_json = '{"type":"and","items":[{"type":"kind","name":"mote"},{"type":"attribute","namespace":"public","key":"tag","predicate":{"type":"exists"}}]}'
"#;
        assert!(HarmionConfig::parse(allowed).is_ok());
    }
}
