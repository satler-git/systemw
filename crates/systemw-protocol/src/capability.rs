//! Effective capability requirements and approval diffs (systemw.md §3.5).
//!
//! This is the approval-grade model. It canonicalizes URL patterns, includes
//! Secret header injection rules, optional WIT imports (excluding baseline
//! WASI std interfaces), active trigger endpoints, and opaque `[ext.<id>]`
//! configuration. Adding or broadening any capability requires owner
//! approval; removals and narrowing do not. The fingerprint is a SHA-256 over
//! a deterministic canonical encoding and is what [`CapabilityApproval`]
//! records.
//!
//! [`CapabilityApproval`]: crate::admin::CapabilityApproval

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use systemw_domain::ExtId;

use crate::digest::ContentDigest;
use crate::manifest::{
    AppManifest, Ingress, InstanceManifest, ValidationError, validate_instance_against_app,
};
use crate::pattern::{HttpScheme, HttpUrlPattern};
use crate::wit::{WitContract, WitInterfaceRef};

/// Canonical Secret header injection requirement.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SecretHeaderCapability {
    /// Secret slot referenced by the rule.
    pub secret: String,
    /// Lowercased HTTP header name.
    pub header: String,
    /// Header value template containing `{secret}` once.
    pub template: String,
    /// Sorted destinations where injection is active.
    pub hosts: BTreeSet<String>,
}

/// One approval-relevant capability entry, used for human-readable diffs and
/// durable audit.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum CapabilityEntry {
    /// Outgoing HTTP allowlist pattern.
    HttpOutgoing {
        /// Canonical pattern text.
        pattern: String,
    },
    /// Secret slot required from the Instance.
    Secret {
        /// Secret slot name.
        slot: String,
    },
    /// Node-local Secret binding for an App Secret slot.
    SecretBinding {
        /// Secret slot name.
        slot: String,
        /// Node-local Secret reference bound to the slot.
        reference: String,
    },
    /// Host-injected Secret header rule.
    SecretHeader {
        /// Secret slot name.
        secret: String,
        /// Lowercased header name.
        header: String,
        /// Header value template.
        template: String,
        /// Sorted destination hosts.
        hosts: Vec<String>,
    },
    /// Non-baseline WIT import (keyvalue/config/http/systemw/extension).
    WitImport {
        /// Fully qualified WIT interface reference.
        interface: String,
    },
    /// Active trigger endpoint exposed by this Instance.
    Trigger {
        /// Endpoint identifier (e.g. `http:ingress=local`, `scheduled:poll`).
        endpoint: String,
    },
    /// Enabled Extension and its canonical opaque TOML configuration.
    Extension {
        /// Extension identifier.
        id: String,
        /// Canonical TOML body of `[ext.<id>]`.
        config_toml: String,
    },
}

/// Capability difference from a previously approved set to a candidate set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalDiff {
    /// Capabilities requested by the candidate that were not granted before.
    pub added: Vec<CapabilityEntry>,
    /// Capabilities that are no longer requested or have been narrowed.
    pub removed: Vec<CapabilityEntry>,
}

impl ApprovalDiff {
    /// True when new or broadened capabilities require owner approval.
    pub fn requires_approval(&self) -> bool {
        !self.added.is_empty()
    }

    /// True when nothing was added, removed, or broadened.
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }
}

/// Canonical effective capabilities of an Instance under an App revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct EffectiveCapabilities {
    /// Effective outgoing HTTP allowlist (Instance override or App value).
    pub http_outgoing: BTreeSet<HttpUrlPattern>,
    /// Secret slots required by the App.
    pub secrets: BTreeSet<String>,
    /// Node-local Secret references bound to each app Secret slot.
    #[serde(default)]
    pub secret_references: BTreeMap<String, String>,
    /// Secret header rules active under the effective HTTP allowlist.
    pub secret_headers: BTreeSet<SecretHeaderCapability>,
    /// Non-baseline WIT imports declared by the component (if metadata was
    /// supplied).
    pub wit_imports: BTreeSet<WitInterfaceRef>,
    /// Active trigger endpoints.
    pub triggers: BTreeSet<String>,
    /// Enabled Extensions with canonical TOML configuration.
    pub extensions: BTreeMap<ExtId, String>,
}

impl EffectiveCapabilities {
    /// Builds the effective capability set from an Instance manifest, its App
    /// manifest, and optionally the component's WIT import metadata.
    pub fn from_manifests(
        instance: &InstanceManifest,
        app: &AppManifest,
        wit: Option<&WitContract>,
    ) -> Result<Self, ValidationError> {
        validate_instance_against_app(instance, app)?;

        let pattern_source = instance
            .capabilities
            .http_outgoing
            .as_deref()
            .unwrap_or(&app.capabilities.http_outgoing);
        let mut http_outgoing = BTreeSet::new();
        for raw in pattern_source {
            let parsed = HttpUrlPattern::parse(raw)
                .map_err(|e| ValidationError::new("capabilities.http_outgoing", e.to_string()))?;
            http_outgoing.insert(parsed);
        }

        let secrets: BTreeSet<String> = app.capabilities.secrets.iter().cloned().collect();
        let secret_references: BTreeMap<String, String> = instance.secrets.clone();

        let mut secret_headers = BTreeSet::new();
        for spec in &app.capabilities.secret_headers {
            // Injection is only effective where the narrowed HTTP allowlist
            // still covers the destination host over HTTPS.
            let hosts: BTreeSet<String> = spec
                .hosts
                .iter()
                .filter(|host| {
                    http_outgoing.iter().any(|pattern| {
                        pattern.scheme() == HttpScheme::Https && pattern.host() == host.as_str()
                    })
                })
                .cloned()
                .collect();
            if !hosts.is_empty() {
                secret_headers.insert(SecretHeaderCapability {
                    secret: spec.secret.clone(),
                    header: spec.header.to_ascii_lowercase(),
                    template: spec.template.clone(),
                    hosts,
                });
            }
        }

        let wit_imports = wit
            .map(|contract| {
                contract
                    .imports
                    .iter()
                    .filter(|interface| !is_baseline_wasi_import(interface))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();

        let triggers = active_trigger_endpoints(instance);

        let mut extensions = BTreeMap::new();
        for (name, table) in &instance.ext {
            let id = ExtId::parse(name.as_str()).map_err(|e| {
                ValidationError::new(format!("ext.{name}"), format!("invalid extension id: {e}"))
            })?;
            let canonical = toml::to_string(table).map_err(|e| {
                ValidationError::new(
                    format!("ext.{name}"),
                    format!("failed to canonicalize extension config: {e}"),
                )
            })?;
            extensions.insert(id, canonical);
        }

        Ok(Self {
            http_outgoing,
            secrets,
            secret_references,
            secret_headers,
            wit_imports,
            triggers,
            extensions,
        })
    }

    /// Deterministic SHA-256 fingerprint of this capability set.
    pub fn fingerprint(&self) -> ContentDigest {
        let mut hasher = Sha256::new();
        hash_section(
            &mut hasher,
            b"format",
            &["systemw-capabilities-v1".to_owned()],
        );

        let patterns: Vec<String> = self.http_outgoing.iter().map(ToString::to_string).collect();
        hash_section(&mut hasher, b"http_outgoing", &patterns);

        let secrets: Vec<String> = self.secrets.iter().cloned().collect();
        hash_section(&mut hasher, b"secrets", &secrets);

        let secret_references: Vec<String> = self
            .secret_references
            .iter()
            .map(|(slot, reference)| format!("{slot}={reference}"))
            .collect();
        hash_section(&mut hasher, b"secret_references", &secret_references);

        hash_section(&mut hasher, b"secret_headers_count", &[]);
        hasher.update((self.secret_headers.len() as u64).to_be_bytes());
        for header in &self.secret_headers {
            hash_string(&mut hasher, &header.secret);
            hash_string(&mut hasher, &header.header);
            hash_string(&mut hasher, &header.template);
            hasher.update((header.hosts.len() as u64).to_be_bytes());
            for host in &header.hosts {
                hash_string(&mut hasher, host);
            }
        }

        let imports: Vec<String> = self.wit_imports.iter().map(ToString::to_string).collect();
        hash_section(&mut hasher, b"wit_imports", &imports);

        let triggers: Vec<String> = self.triggers.iter().cloned().collect();
        hash_section(&mut hasher, b"triggers", &triggers);

        hash_section(&mut hasher, b"extensions_count", &[]);
        hasher.update((self.extensions.len() as u64).to_be_bytes());
        for (id, config) in &self.extensions {
            hash_string(&mut hasher, id.as_str());
            hash_string(&mut hasher, config);
        }

        let digest = hasher.finalize();
        let mut hex = String::with_capacity(digest.len() * 2);
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for byte in digest {
            hex.push(HEX[(byte >> 4) as usize] as char);
            hex.push(HEX[(byte & 0x0f) as usize] as char);
        }
        ContentDigest::parse(format!("sha256:{hex}")).expect("sha256 hex is a canonical digest")
    }

    /// Diffs `self` (candidate) against `previous` (approved).
    ///
    /// - Patterns already covered by a previously allowed pattern are not added.
    /// - Secret header host narrowing/expansion is compared by host subset for
    ///   identical `(secret, header, template)` rules.
    /// - WIT imports, active trigger endpoints, and Extension configurations
    ///   are compared exactly (Extension config changes are conservatively
    ///   treated as new capability).
    pub fn diff_against(&self, previous: &Self) -> ApprovalDiff {
        let mut added = BTreeSet::new();
        let mut removed = BTreeSet::new();

        for pattern in &self.http_outgoing {
            if !previous
                .http_outgoing
                .iter()
                .any(|allowed| pattern.narrower_or_equal(allowed))
            {
                added.insert(CapabilityEntry::HttpOutgoing {
                    pattern: pattern.to_string(),
                });
            }
        }
        for allowed in &previous.http_outgoing {
            if !self
                .http_outgoing
                .iter()
                .any(|pattern| allowed.narrower_or_equal(pattern))
            {
                removed.insert(CapabilityEntry::HttpOutgoing {
                    pattern: allowed.to_string(),
                });
            }
        }

        for slot in self.secrets.difference(&previous.secrets) {
            added.insert(CapabilityEntry::Secret { slot: slot.clone() });
        }
        for slot in previous.secrets.difference(&self.secrets) {
            removed.insert(CapabilityEntry::Secret { slot: slot.clone() });
        }
        for (slot, reference) in &self.secret_references {
            if previous.secret_references.get(slot) != Some(reference) {
                added.insert(CapabilityEntry::SecretBinding {
                    slot: slot.clone(),
                    reference: reference.clone(),
                });
            }
        }
        for (slot, reference) in &previous.secret_references {
            if self.secret_references.get(slot) != Some(reference) {
                removed.insert(CapabilityEntry::SecretBinding {
                    slot: slot.clone(),
                    reference: reference.clone(),
                });
            }
        }

        for header in &self.secret_headers {
            let covered = previous.secret_headers.iter().any(|old| {
                old.secret == header.secret
                    && old.header == header.header
                    && old.template == header.template
                    && header.hosts.is_subset(&old.hosts)
            });
            if !covered {
                added.insert(secret_header_entry(header));
            }
        }
        for header in &previous.secret_headers {
            let covered = self.secret_headers.iter().any(|new| {
                new.secret == header.secret
                    && new.header == header.header
                    && new.template == header.template
                    && header.hosts.is_subset(&new.hosts)
            });
            if !covered {
                removed.insert(secret_header_entry(header));
            }
        }

        for interface in self.wit_imports.difference(&previous.wit_imports) {
            added.insert(CapabilityEntry::WitImport {
                interface: interface.to_string(),
            });
        }
        for interface in previous.wit_imports.difference(&self.wit_imports) {
            removed.insert(CapabilityEntry::WitImport {
                interface: interface.to_string(),
            });
        }

        for endpoint in self.triggers.difference(&previous.triggers) {
            added.insert(CapabilityEntry::Trigger {
                endpoint: endpoint.clone(),
            });
        }
        for endpoint in previous.triggers.difference(&self.triggers) {
            removed.insert(CapabilityEntry::Trigger {
                endpoint: endpoint.clone(),
            });
        }

        for (id, config) in &self.extensions {
            if previous.extensions.get(id) != Some(config) {
                added.insert(CapabilityEntry::Extension {
                    id: id.to_string(),
                    config_toml: config.clone(),
                });
            }
        }
        for (id, config) in &previous.extensions {
            if self.extensions.get(id) != Some(config) {
                removed.insert(CapabilityEntry::Extension {
                    id: id.to_string(),
                    config_toml: config.clone(),
                });
            }
        }

        ApprovalDiff {
            added: added.into_iter().collect(),
            removed: removed.into_iter().collect(),
        }
    }
}

fn secret_header_entry(header: &SecretHeaderCapability) -> CapabilityEntry {
    CapabilityEntry::SecretHeader {
        secret: header.secret.clone(),
        header: header.header.clone(),
        template: header.template.clone(),
        hosts: header.hosts.iter().cloned().collect(),
    }
}

fn is_baseline_wasi_import(interface: &WitInterfaceRef) -> bool {
    interface.namespace() == "wasi"
        && matches!(interface.package(), "clocks" | "random" | "cli" | "logging")
}

fn active_trigger_endpoints(instance: &InstanceManifest) -> BTreeSet<String> {
    let triggers = &instance.triggers;
    let mut endpoints = BTreeSet::new();
    if let Some(http) = &triggers.http
        && http.enabled
    {
        endpoints.insert("http".to_owned());
        if http.ingress == Ingress::Local {
            endpoints.insert("http:ingress=local".to_owned());
        }
    }
    for (name, trigger) in &triggers.scheduled {
        if trigger.enabled {
            endpoints.insert(format!("scheduled:{name}"));
        }
    }
    for (name, trigger) in &triggers.oneshot {
        if trigger.enabled {
            endpoints.insert(format!("oneshot:{name}"));
        }
    }
    if triggers
        .simple
        .as_ref()
        .is_some_and(|trigger| trigger.enabled)
    {
        endpoints.insert("simple".to_owned());
    }
    if triggers
        .alarm
        .as_ref()
        .is_some_and(|trigger| trigger.enabled)
    {
        endpoints.insert("alarm".to_owned());
    }
    endpoints
}

fn hash_string(hasher: &mut Sha256, value: &str) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

fn hash_section(hasher: &mut Sha256, label: &[u8], values: &[String]) {
    hasher.update((label.len() as u64).to_be_bytes());
    hasher.update(label);
    hasher.update((values.len() as u64).to_be_bytes());
    for value in values {
        hash_string(hasher, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{parse_app_manifest, parse_instance_manifest};

    const APP: &str = r#"
[app]
id = "llm-router"
wasm = "dist/router.wasm"

[config]
required = ["prompt_name"]

[capabilities]
http_outgoing = ["https://api.openai.com/*"]
secrets = ["OPENAI_API_KEY"]

[[capabilities.secret_headers]]
secret = "OPENAI_API_KEY"
header = "Authorization"
template = "Bearer {secret}"
hosts = ["api.openai.com"]
"#;

    const INSTANCE: &str = r#"
[instance]
id = "mote-to-anki"
app = "llm-router"

[config]
prompt_name = "p"

[secrets]
OPENAI_API_KEY = "personal"

[capabilities]
http_outgoing = ["https://api.openai.com/v1/*"]

[triggers.scheduled.poll]
cron = "*/5 * * * *"

[ext.harmion]
read_kinds = ["mote"]
"#;

    fn effective(instance_toml: &str, wit: Option<&WitContract>) -> EffectiveCapabilities {
        let app = parse_app_manifest(APP).unwrap();
        let instance = parse_instance_manifest(instance_toml).unwrap();
        EffectiveCapabilities::from_manifests(&instance, &app, wit).unwrap()
    }

    #[test]
    fn fingerprint_is_deterministic_and_changes_with_capabilities() {
        let a = effective(INSTANCE, None);
        let b = effective(INSTANCE, None);
        assert_eq!(a, b);
        assert_eq!(a.fingerprint(), b.fingerprint());
        assert_eq!(a.fingerprint().algorithm(), "sha256");

        let narrower = INSTANCE.replace(
            "https://api.openai.com/v1/*",
            "https://api.openai.com/v1/chat/*",
        );
        let changed = effective(&narrower, None);
        assert_ne!(a.fingerprint(), changed.fingerprint());
    }

    #[test]
    fn narrowing_patterns_hosts_or_triggers_needs_no_approval() {
        let app = parse_app_manifest(APP).unwrap();
        let base_instance = parse_instance_manifest(INSTANCE).unwrap();
        let base = EffectiveCapabilities::from_manifests(&base_instance, &app, None).unwrap();

        // Pattern narrowing.
        let narrower = INSTANCE.replace(
            "https://api.openai.com/v1/*",
            "https://api.openai.com/v1/chat/*",
        );
        let diff = effective(&narrower, None).diff_against(&base);
        assert!(!diff.requires_approval(), "{diff:?}");
        assert!(
            diff.removed
                .iter()
                .any(|e| matches!(e, CapabilityEntry::HttpOutgoing { .. }))
        );

        // Secret header host narrowing (Instance cannot narrow app hosts in
        // TOML, so construct the reduced capability set directly).
        let mut reduced = base.clone();
        let mut header = reduced.secret_headers.iter().next().unwrap().clone();
        header.hosts = ["api.openai.com".to_owned()].into_iter().collect();
        reduced.secret_headers.clear();
        reduced.secret_headers.insert(header.clone());
        let mut broad_previous = base.clone();
        broad_previous.secret_headers.clear();
        let mut broad = header;
        broad.hosts.insert("api2.openai.com".to_owned());
        broad_previous.secret_headers.insert(broad);
        let diff = reduced.diff_against(&broad_previous);
        assert!(!diff.requires_approval(), "{diff:?}");

        // Narrowing to a smaller pattern set and removing an extension.
        let no_ext = INSTANCE.replace("[ext.harmion]\nread_kinds = [\"mote\"]\n", "");
        let diff = effective(&no_ext, None).diff_against(&base);
        assert!(!diff.requires_approval(), "{diff:?}");
        assert!(
            diff.removed
                .iter()
                .any(|e| matches!(e, CapabilityEntry::Extension { .. }))
        );
    }

    #[test]
    fn adding_or_broadening_capabilities_requires_approval() {
        let app = parse_app_manifest(APP).unwrap();
        let base_instance = parse_instance_manifest(INSTANCE).unwrap();
        let base = EffectiveCapabilities::from_manifests(&base_instance, &app, None).unwrap();

        // Broadening the path pattern.
        let broader = INSTANCE.replace("https://api.openai.com/v1/*", "https://api.openai.com/*");
        let diff = effective(&broader, None).diff_against(&base);
        assert!(diff.requires_approval());
        assert!(!diff.added.is_empty());

        // Adding an extension permission or changing its configuration.
        let changed_ext = INSTANCE.replace("read_kinds = [\"mote\"]", "read_kinds = [\"srs\"]");
        let diff = effective(&changed_ext, None).diff_against(&base);
        assert!(diff.requires_approval());
        assert!(
            diff.added
                .iter()
                .any(|e| matches!(e, CapabilityEntry::Extension { .. }))
        );

        // Enabling a new trigger endpoint.
        let enabled = format!("{INSTANCE}\n[triggers.http]\ningress = \"local\"\n");
        let diff = effective(&enabled, None).diff_against(&base);
        assert!(diff.requires_approval());
        assert!(diff.added.iter().any(|e| matches!(
            e,
            CapabilityEntry::Trigger { endpoint } if endpoint == "http:ingress=local"
        )));

        // Adding a non-baseline WIT import (e.g. keyvalue or extension).
        let wit = WitContract {
            imports: vec![
                WitInterfaceRef::parse("wasi:keyvalue/store@0.2.0-draft").unwrap(),
                WitInterfaceRef::parse("wasi:clocks/types@0.3.0").unwrap(),
            ],
            exports: vec![],
        };
        let diff = effective(INSTANCE, Some(&wit)).diff_against(&base);
        assert!(diff.requires_approval());
        assert!(diff.added.iter().any(|e| matches!(
            e,
            CapabilityEntry::WitImport { interface } if interface.contains("keyvalue")
        )));
        assert!(!diff.added.iter().any(|e| matches!(
            e,
            CapabilityEntry::WitImport { interface } if interface.contains("clocks")
        )));

        // Changing the node-local Secret bound to an approved slot requires
        // fresh approval: the approval UI and fingerprint include the binding.
        let rebound = INSTANCE.replace(
            "OPENAI_API_KEY = \"personal\"",
            "OPENAI_API_KEY = \"other-node-secret\"",
        );
        let diff = effective(&rebound, None).diff_against(&base);
        assert!(diff.requires_approval(), "{diff:?}");
        assert!(diff.added.iter().any(|entry| matches!(
            entry,
            CapabilityEntry::SecretBinding { slot, reference }
                if slot == "OPENAI_API_KEY" && reference == "other-node-secret"
        )));

        // Extension-reserved Secret names cannot be bound to an app slot.
        let reserved = INSTANCE.replace(
            "OPENAI_API_KEY = \"personal\"",
            "OPENAI_API_KEY = \"ext.harmion.oauth.tokens\"",
        );
        assert!(parse_instance_manifest(&reserved).is_err());
    }

    #[test]
    fn expanding_secret_header_hosts_requires_approval() {
        let app = parse_app_manifest(APP).unwrap();
        let instance = parse_instance_manifest(INSTANCE).unwrap();
        let base = EffectiveCapabilities::from_manifests(&instance, &app, None).unwrap();
        let wider_app = APP
            .replace(
                "http_outgoing = [\"https://api.openai.com/*\"]",
                "http_outgoing = [\"https://api.openai.com/*\", \"https://api2.openai.com/*\"]",
            )
            .replace(
                "hosts = [\"api.openai.com\"]",
                "hosts = [\"api.openai.com\", \"api2.openai.com\"]",
            );
        let wider_app = parse_app_manifest(&wider_app).unwrap();
        // Instance override does not include api2; use the App default instead.
        let instance_without_override = INSTANCE.replace(
            "[capabilities]\nhttp_outgoing = [\"https://api.openai.com/v1/*\"]\n",
            "",
        );
        let instance_without_override =
            parse_instance_manifest(&instance_without_override).unwrap();
        let wider =
            EffectiveCapabilities::from_manifests(&instance_without_override, &wider_app, None)
                .unwrap();
        let diff = wider.diff_against(&base);
        assert!(diff.requires_approval(), "{diff:?}");
        assert!(
            diff.added
                .iter()
                .any(|entry| matches!(entry, CapabilityEntry::SecretHeader { .. }))
        );
    }
}
