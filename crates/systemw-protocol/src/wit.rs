//! WIT metadata contract and capability allowlist (systemw.md §4.8, §5.1).
//!
//! `systemw-app.toml` never lists WIT imports/exports: the component's own WIT
//! metadata is the source of truth. This module defines the representation of
//! that metadata and the deny-by-default allowlist checked at `app build` and
//! `app publish` time.
//!
//! The metadata extractor from an actual `.wasm` component lands with the
//! runtime/WIT tooling (Step 2); this module is the shared contract it must
//! produce and the policy every host phase enforces.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Error parsing a fully qualified WIT interface reference.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid WIT interface reference `{value}`: {reason}")]
pub struct WitParseError {
    /// Original text.
    pub value: String,
    /// Reason.
    pub reason: &'static str,
}

fn parse_err(value: &str, reason: &'static str) -> WitParseError {
    WitParseError {
        value: value.to_owned(),
        reason,
    }
}

fn is_ident(part: &str) -> bool {
    let bytes = part.as_bytes();
    !bytes.is_empty()
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

fn is_version(part: &str) -> bool {
    let bytes = part.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'+' | b'-'))
}

/// Fully qualified WIT interface reference: `namespace:package/interface[@version]`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WitInterfaceRef {
    namespace: String,
    package: String,
    interface: String,
    version: Option<String>,
}

impl WitInterfaceRef {
    /// Parses `namespace:package/interface[@version]` (e.g.
    /// `wasi:keyvalue/store@0.2.0-draft`, `wasi:logging/logging`).
    pub fn parse(value: &str) -> Result<Self, WitParseError> {
        let (path, version) = match value.split_once('@') {
            Some((path, version)) => {
                if version.contains('@') || !is_version(version) {
                    return Err(parse_err(value, "invalid version segment"));
                }
                (path, Some(version.to_owned()))
            }
            None => (value, None),
        };
        let (package_spec, interface) = path
            .split_once('/')
            .ok_or_else(|| parse_err(value, "expected `namespace:package/interface`"))?;
        let (namespace, package) = package_spec
            .split_once(':')
            .ok_or_else(|| parse_err(value, "expected `namespace:package/interface`"))?;
        if !is_ident(namespace) || !is_ident(package) || !is_ident(interface) {
            return Err(parse_err(
                value,
                "namespace, package, and interface must match `[a-z][a-z0-9-]*`",
            ));
        }
        Ok(Self {
            namespace: namespace.to_owned(),
            package: package.to_owned(),
            interface: interface.to_owned(),
            version,
        })
    }

    /// WIT namespace (e.g. `wasi`, `systemw`, extension namespace).
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// WIT package name (e.g. `keyvalue`, `trigger`).
    pub fn package(&self) -> &str {
        &self.package
    }

    /// Interface name (e.g. `store`, `scheduled`).
    pub fn interface(&self) -> &str {
        &self.interface
    }

    /// Optional version string.
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// True when namespace/package/interface match and the version is
    /// semver-compatible with `major.minor.x` (same major and minor).
    fn matches_semver_family(&self, major: u64, minor: u64) -> bool {
        let Some(version) = self.version.as_deref() else {
            return false;
        };
        if version.contains(['-', '+']) {
            // Pre-release/build suffixes never match the `0.3.x` families.
            return false;
        }
        let mut parts = version.split('.');
        let (Some(ma), Some(mi), Some(pa), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return false;
        };
        pa.bytes().all(|b| b.is_ascii_digit())
            && ma.parse::<u64>().ok() == Some(major)
            && mi.parse::<u64>().ok() == Some(minor)
    }

    fn is(&self, namespace: &str, package: &str, interface: &str) -> bool {
        self.namespace == namespace && self.package == package && self.interface == interface
    }

    fn is_exact(&self, namespace: &str, package: &str, interface: &str, version: &str) -> bool {
        self.is(namespace, package, interface) && self.version.as_deref() == Some(version)
    }
}

impl fmt::Display for WitInterfaceRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}/{}", self.namespace, self.package, self.interface)?;
        if let Some(version) = &self.version {
            write!(f, "@{version}")?;
        }
        Ok(())
    }
}

impl FromStr for WitInterfaceRef {
    type Err = WitParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for WitInterfaceRef {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for WitInterfaceRef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(serde::de::Error::custom)
    }
}

/// Import/export metadata extracted from a component `.wasm`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct WitContract {
    /// Imported interfaces (the host must provide these).
    #[serde(default)]
    pub imports: Vec<WitInterfaceRef>,
    /// Exported interfaces (triggers and handlers the host may invoke).
    #[serde(default)]
    pub exports: Vec<WitInterfaceRef>,
}

/// Instance-specific allowances layered on top of the static standard set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WitPolicy {
    /// Whether `http_outgoing` is non-empty (allows `wasi:http/types` and
    /// `wasi:http/client` imports).
    pub http_outgoing_enabled: bool,
    /// Whether the optional `clocks-timezone` feature is enabled (allows
    /// `wasi:clocks/timezone` imports).
    pub clocks_timezone_enabled: bool,
    /// Extension WIT interfaces allowed as imports for this instance.
    pub allowed_extension_imports: BTreeSet<WitInterfaceRef>,
    /// Extension WIT interfaces allowed as exports (trigger types) for this
    /// instance.
    pub allowed_extension_exports: BTreeSet<WitInterfaceRef>,
}

/// Violation of the component WIT allowlist.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WitPolicyError {
    /// Import is not in the allowed set.
    #[error("disallowed WIT import `{0}`")]
    DisallowedImport(WitInterfaceRef),
    /// Export is not in the allowed set.
    #[error("disallowed WIT export `{0}`")]
    DisallowedExport(WitInterfaceRef),
    /// `wasi:http/*` imported without an outgoing allowlist.
    #[error("`wasi:http` imports require a non-empty http_outgoing allowlist")]
    HttpImportWithoutAllowlist,
    /// `wasi:http/handler` exported without HTTP trigger config (checked in
    /// app build) or `simple` combined with another trigger export.
    #[error("`systemw:trigger/simple` cannot be combined with any other trigger export")]
    SimpleCombinedWithOtherTrigger,
}

/// Standard `wasi:cli` interfaces that Rust `std` / WASI 0.3 guests may
/// import. The host supplies them with empty environment/args, no terminal,
/// null stdin, and stdout/stderr captured to logs. `wasi:cli/run` is never
/// allowed (neither import nor export).
const ALLOWED_CLI_INTERFACES: &[&str] = &[
    "environment",
    "exit",
    "types",
    "stdin",
    "stdout",
    "stderr",
    "terminal-input",
    "terminal-output",
    "terminal-stdin",
    "terminal-stdout",
    "terminal-stderr",
];

/// WIT namespace of the standard `systemw:trigger/*` export interfaces.
pub const TRIGGER_NAMESPACE: &str = "systemw";
/// WIT package of the standard `systemw:trigger/*` export interfaces.
pub const TRIGGER_PACKAGE: &str = "trigger";
/// Exact WIT version of every standard `systemw:trigger/*` export.
pub const TRIGGER_VERSION: &str = "0.1.0";
/// Interface name of the `systemw:trigger/scheduled` export.
pub const TRIGGER_SCHEDULED_INTERFACE: &str = "scheduled";
/// Interface name of the `systemw:trigger/oneshot` export.
pub const TRIGGER_ONESHOT_INTERFACE: &str = "oneshot";
/// Interface name of the `systemw:trigger/simple` export.
pub const TRIGGER_SIMPLE_INTERFACE: &str = "simple";
/// Interface name of the `systemw:trigger/alarm` export.
pub const TRIGGER_ALARM_INTERFACE: &str = "alarm";

/// Interface names of the standard `systemw:trigger/*` exports.
///
/// Single source for the exact-version allowlist in
/// [`is_allowed_standard_export`] and for the version-ignoring routing in
/// `systemw_node::TriggerKind::wit_export`, so the WIT names are maintained
/// once.
pub const STANDARD_TRIGGER_EXPORTS: &[&str] = &[
    TRIGGER_SCHEDULED_INTERFACE,
    TRIGGER_ONESHOT_INTERFACE,
    TRIGGER_SIMPLE_INTERFACE,
    TRIGGER_ALARM_INTERFACE,
];

fn is_allowed_standard_import(interface: &WitInterfaceRef, policy: &WitPolicy) -> bool {
    if interface.is_exact("systemw", "state", "state", "0.1.0")
        || interface.is_exact("systemw", "alarm", "alarm", "0.1.0")
        || interface.is_exact("wasi", "keyvalue", "store", "0.2.0-draft")
        || interface.is_exact("wasi", "config", "store", "0.2.0-rc.1")
    {
        return true;
    }
    // wasi:logging is an unversioned proposal interface.
    if interface.is("wasi", "logging", "logging") && interface.version().is_none() {
        return true;
    }
    if interface.namespace() == "wasi"
        && matches!(interface.package(), "clocks" | "random" | "cli")
        && interface.matches_semver_family(0, 3)
    {
        match interface.package() {
            "clocks" => {
                return match interface.interface() {
                    "types" | "monotonic-clock" | "system-clock" => true,
                    "timezone" => policy.clocks_timezone_enabled,
                    _ => false,
                };
            }
            "random" => return interface.interface() == "random",
            "cli" => return ALLOWED_CLI_INTERFACES.contains(&interface.interface()),
            _ => {}
        }
    }
    if interface.namespace() == "wasi"
        && interface.package() == "http"
        && matches!(interface.interface(), "types" | "client")
    {
        return policy.http_outgoing_enabled && interface.matches_semver_family(0, 3);
    }
    false
}

fn is_allowed_standard_export(interface: &WitInterfaceRef) -> bool {
    STANDARD_TRIGGER_EXPORTS
        .iter()
        .any(|name| interface.is_exact(TRIGGER_NAMESPACE, TRIGGER_PACKAGE, name, TRIGGER_VERSION))
        || (interface.is("wasi", "http", "handler") && interface.matches_semver_family(0, 3))
}

/// Validates component WIT metadata against the deny-by-default allowlist.
///
/// - Unknown/disallowed imports and exports are rejected.
/// - `wasi:filesystem/*`, `wasi:sockets/*`, and `wasi:cli/run` are rejected in
///   both directions.
/// - `wasi:http/client` requires a non-empty outgoing allowlist.
/// - `wasi:http/types` requires a non-empty outgoing allowlist unless the
///   component exports `wasi:http/handler` (the handler's exported resource
///   types intrinsically import `types`; without `client` the guest still
///   cannot send outgoing requests).
/// - `wasi:clocks/*`, `wasi:random/*`, `wasi:cli/*`, and `wasi:http/*`
///   accept any semver-compatible `0.3.x` version (Wasmtime 51 host WIT is
///   `0.3.0`; guest bindings may be `0.3.x`).
/// - `systemw:trigger/simple` cannot be exported alongside any other export
///   (another trigger or extension export).
pub fn validate_component_wit(
    contract: &WitContract,
    policy: &WitPolicy,
) -> Result<(), WitPolicyError> {
    let exports_http_handler = contract.exports.iter().any(|interface| {
        interface.namespace() == "wasi"
            && interface.package() == "http"
            && interface.interface() == "handler"
            && interface.matches_semver_family(0, 3)
    });
    let imports_http_client = contract.imports.iter().any(|interface| {
        interface.namespace() == "wasi"
            && interface.package() == "http"
            && interface.interface() == "client"
    });
    let imports_http_types = contract.imports.iter().any(|interface| {
        interface.namespace() == "wasi"
            && interface.package() == "http"
            && interface.interface() == "types"
    });
    if !policy.http_outgoing_enabled
        && (imports_http_client || (imports_http_types && !exports_http_handler))
    {
        // Report the engine-level reason before the per-interface allowlist.
        return Err(WitPolicyError::HttpImportWithoutAllowlist);
    }

    for interface in &contract.imports {
        let allowed = is_allowed_standard_import(interface, policy)
            || (exports_http_handler
                && interface.namespace() == "wasi"
                && interface.package() == "http"
                && interface.interface() == "types"
                && interface.matches_semver_family(0, 3))
            || policy.allowed_extension_imports.contains(interface);
        if !allowed {
            return Err(WitPolicyError::DisallowedImport(interface.clone()));
        }
    }

    let mut has_simple = false;
    for interface in &contract.exports {
        if interface.is_exact(
            TRIGGER_NAMESPACE,
            TRIGGER_PACKAGE,
            TRIGGER_SIMPLE_INTERFACE,
            TRIGGER_VERSION,
        ) {
            has_simple = true;
        }
        let allowed = is_allowed_standard_export(interface)
            || policy.allowed_extension_exports.contains(interface);
        if !allowed {
            return Err(WitPolicyError::DisallowedExport(interface.clone()));
        }
    }
    if has_simple && contract.exports.len() > 1 {
        return Err(WitPolicyError::SimpleCombinedWithOtherTrigger);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iface(text: &str) -> WitInterfaceRef {
        WitInterfaceRef::parse(text).unwrap()
    }

    fn contract(imports: &[&str], exports: &[&str]) -> WitContract {
        WitContract {
            imports: imports.iter().map(|s| iface(s)).collect(),
            exports: exports.iter().map(|s| iface(s)).collect(),
        }
    }

    #[test]
    fn parses_and_formats_interface_refs() {
        let versioned = iface("wasi:keyvalue/store@0.2.0-draft");
        assert_eq!(versioned.namespace(), "wasi");
        assert_eq!(versioned.package(), "keyvalue");
        assert_eq!(versioned.interface(), "store");
        assert_eq!(versioned.version(), Some("0.2.0-draft"));
        assert_eq!(versioned.to_string(), "wasi:keyvalue/store@0.2.0-draft");

        let unversioned = iface("wasi:logging/logging");
        assert_eq!(unversioned.version(), None);
        assert_eq!(
            serde_json::from_str::<WitInterfaceRef>("\"wasi:logging/logging\"").unwrap(),
            unversioned
        );
        for bad in [
            "",
            "wasi",
            "wasi:/store",
            "wasi:keyvalue",
            "wasi:keyvalue/store@",
            "Wasi:Keyvalue/store",
            "wasi:keyvalue/store@1.0.0@2",
        ] {
            assert!(WitInterfaceRef::parse(bad).is_err(), "accepted `{bad}`");
        }
    }

    #[test]
    fn core_and_standard_interfaces_are_allowed() {
        let ok = contract(
            &[
                "systemw:state/state@0.1.0",
                "systemw:alarm/alarm@0.1.0",
                "wasi:keyvalue/store@0.2.0-draft",
                "wasi:config/store@0.2.0-rc.1",
                "wasi:logging/logging",
                "wasi:clocks/types@0.3.2",
                "wasi:clocks/monotonic-clock@0.3.0",
                "wasi:clocks/system-clock@0.3.1",
                "wasi:random/random@0.3.4",
                "wasi:cli/environment@0.3.0",
                "wasi:cli/exit@0.3.2",
                "wasi:cli/types@0.3.0",
                "wasi:cli/stdin@0.3.0",
                "wasi:cli/stdout@0.3.0",
                "wasi:cli/stderr@0.3.0",
                "wasi:cli/terminal-input@0.3.0",
                "wasi:cli/terminal-output@0.3.0",
                "wasi:cli/terminal-stdin@0.3.0",
                "wasi:cli/terminal-stdout@0.3.0",
                "wasi:cli/terminal-stderr@0.3.0",
            ],
            &[
                "wasi:http/handler@0.3.0",
                "systemw:trigger/scheduled@0.1.0",
                "systemw:trigger/oneshot@0.1.0",
                "systemw:trigger/alarm@0.1.0",
            ],
        );
        validate_component_wit(&ok, &WitPolicy::default()).unwrap();
    }

    #[test]
    fn filesystem_sockets_cli_run_and_unknown_versions_are_rejected() {
        let policy = WitPolicy::default();
        for bad in [
            "wasi:filesystem/types@0.3.0",
            "wasi:sockets/tcp@0.3.0",
            "wasi:cli/run@0.3.0",
            "wasi:clocks/timezone@0.3.0",
            "wasi:random/insecure@0.3.0",
            "wasi:random/insecure-seed@0.3.0",
            "wasi:http/client@0.3.0",
            "wasi:http/types@0.3.0",
            "wasi:clocks/types@0.4.0",
            "wasi:keyvalue/atomics@0.2.0-draft",
            "wasi:keyvalue/batch@0.2.0-draft",
            "wasi:keyvalue/watch@0.2.0-draft",
            "systemw:state/state@0.2.0",
            "unknown:thing/iface@1.0.0",
        ] {
            let c = contract(&[bad], &[]);
            assert!(
                validate_component_wit(&c, &policy).is_err(),
                "`{bad}` import should be rejected"
            );
        }
        for bad in [
            "wasi:cli/run@0.3.0",
            "wasi:filesystem/types@0.3.0",
            "unknown:thing/trigger@1.0.0",
            "wasi:http/handler@0.4.0",
            "systemw:trigger/scheduled@0.1.1",
        ] {
            let c = contract(&[], &[bad]);
            assert!(
                validate_component_wit(&c, &policy).is_err(),
                "`{bad}` export should be rejected"
            );
        }
    }

    #[test]
    fn http_imports_are_gated_by_outgoing_allowlist() {
        let c = contract(&["wasi:http/types@0.3.0", "wasi:http/client@0.3.0"], &[]);
        assert_eq!(
            validate_component_wit(&c, &WitPolicy::default()),
            Err(WitPolicyError::HttpImportWithoutAllowlist)
        );
        let policy = WitPolicy {
            http_outgoing_enabled: true,
            ..WitPolicy::default()
        };
        validate_component_wit(&c, &policy).unwrap();
    }

    #[test]
    fn incoming_handler_may_import_types_without_outgoing_allowlist() {
        let c = contract(&["wasi:http/types@0.3.0"], &["wasi:http/handler@0.3.0"]);
        validate_component_wit(&c, &WitPolicy::default()).unwrap();

        // Importing client still requires an outgoing allowlist.
        let with_client = contract(
            &["wasi:http/types@0.3.0", "wasi:http/client@0.3.0"],
            &["wasi:http/handler@0.3.0"],
        );
        assert_eq!(
            validate_component_wit(&with_client, &WitPolicy::default()),
            Err(WitPolicyError::HttpImportWithoutAllowlist)
        );
    }

    #[test]
    fn clocks_timezone_requires_the_optional_feature() {
        let c = contract(&["wasi:clocks/timezone@0.3.0"], &[]);
        assert!(validate_component_wit(&c, &WitPolicy::default()).is_err());
        let policy = WitPolicy {
            clocks_timezone_enabled: true,
            ..WitPolicy::default()
        };
        validate_component_wit(&c, &policy).unwrap();
    }

    #[test]
    fn simple_cannot_combine_with_any_other_trigger_export() {
        let simple = contract(&[], &["systemw:trigger/simple@0.1.0"]);
        validate_component_wit(&simple, &WitPolicy::default()).unwrap();
        let combined = contract(
            &[],
            &["systemw:trigger/simple@0.1.0", "wasi:http/handler@0.3.0"],
        );
        assert_eq!(
            validate_component_wit(&combined, &WitPolicy::default()),
            Err(WitPolicyError::SimpleCombinedWithOtherTrigger)
        );
    }

    #[test]
    fn extension_interfaces_are_deny_by_default() {
        let harmion = iface("harmion:content/query@0.1.0");
        let c = WitContract {
            imports: vec![harmion.clone()],
            exports: vec![],
        };
        assert_eq!(
            validate_component_wit(&c, &WitPolicy::default()),
            Err(WitPolicyError::DisallowedImport(harmion.clone()))
        );
        let policy = WitPolicy {
            allowed_extension_imports: [harmion].into_iter().collect(),
            ..WitPolicy::default()
        };
        validate_component_wit(&c, &policy).unwrap();
    }

    #[test]
    fn standard_trigger_exports_are_the_versioned_systemw_trigger_set() {
        assert_eq!(STANDARD_TRIGGER_EXPORTS.len(), 4);
        for name in STANDARD_TRIGGER_EXPORTS {
            let interface = iface(&format!(
                "{TRIGGER_NAMESPACE}:{TRIGGER_PACKAGE}/{name}@{TRIGGER_VERSION}"
            ));
            assert!(
                is_allowed_standard_export(&interface),
                "`{interface}` should be allowed"
            );
        }
        assert!(!is_allowed_standard_export(&iface(
            "systemw:trigger/scheduled@0.2.0"
        )));
    }
}
