//! Trigger descriptors: the single source of truth for trigger kinds
//! (systemw.md §4.3, §4.5).
//!
//! Before this module became the descriptor table, every trigger decision was
//! a hand-written branch on the string literals `"http"`, `"scheduled"`,
//! `"oneshot"`, `"simple"`, and `"alarm"` in three places
//! (`validate_trigger_exports`, `instance_placeable_on_node`, and
//! `runtime_manager::tick`). Adding a trigger kind meant editing all three,
//! and a typo was only detected at runtime.
//!
//! Now the decisions live here and nowhere else:
//!
//! - [`TriggerKind::wit_export`] maps a kind to the WIT interface a component
//!   must export (`systemw:trigger/*`, `wasi:http/handler`).
//! - [`TriggerKind::is_configured`] / [`TriggerKind::is_enabled_on`] derive
//!   manifest enablement and node-type placement.
//! - [`configured_triggers`] enumerates the enabled descriptors of an
//!   instance, and [`TriggerKind::ALL`] drives every scan.

use std::fmt;

use systemw_domain::{ExtId, NodeType, TriggerName};
use systemw_protocol::manifest::InstanceManifest;
use systemw_protocol::wit::{
    TRIGGER_ALARM_INTERFACE, TRIGGER_NAMESPACE, TRIGGER_ONESHOT_INTERFACE, TRIGGER_PACKAGE,
    TRIGGER_SCHEDULED_INTERFACE, TRIGGER_SIMPLE_INTERFACE, WitContract, WitInterfaceRef,
};

/// Fully qualified WIT export a trigger kind routes to.
///
/// Matching is namespace/package/interface equality and deliberately ignores
/// the version: the version allowlist is enforced once, by
/// `validate_component_wit`, before any trigger export check runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WitExportName {
    namespace: &'static str,
    package: &'static str,
    interface: &'static str,
}

impl WitExportName {
    /// Builds an export name from its three WIT segments.
    pub const fn new(
        namespace: &'static str,
        package: &'static str,
        interface: &'static str,
    ) -> Self {
        Self {
            namespace,
            package,
            interface,
        }
    }

    /// WIT namespace (e.g. `wasi`, `systemw`).
    pub const fn namespace(&self) -> &'static str {
        self.namespace
    }

    /// WIT package name (e.g. `http`, `trigger`).
    pub const fn package(&self) -> &'static str {
        self.package
    }

    /// WIT interface name (e.g. `handler`, `scheduled`).
    pub const fn interface(&self) -> &'static str {
        self.interface
    }

    /// True when `candidate` names this interface, regardless of version.
    pub fn matches(&self, candidate: &WitInterfaceRef) -> bool {
        candidate.namespace() == self.namespace
            && candidate.package() == self.package
            && candidate.interface() == self.interface
    }
}

impl fmt::Display for WitExportName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}/{}", self.namespace, self.package, self.interface)
    }
}

/// Kinds of trigger that can invoke an instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TriggerKind {
    /// `wasi:http/handler`: request-driven, idle exit.
    Http,
    /// `systemw:trigger/scheduled`: cron-driven periodic execution.
    Scheduled,
    /// `systemw:trigger/oneshot`: manual / single-shot execution.
    Oneshot,
    /// `systemw:trigger/simple`: resident loop with cooperative drain.
    Simple,
    /// `systemw:trigger/alarm`: dynamic state-dependent alarm.
    Alarm,
    /// Extension-defined trigger source (e.g. Harmion Subscribe).
    ///
    /// Deliberately **not** part of [`TriggerKind::ALL`] and never produced by
    /// [`configured_triggers`]: `[ext.<id>]` is opaque TOML, so neither the
    /// required WIT export nor node-type placement can be derived here without
    /// duplicating policy. That policy is owned by the Extension and consulted
    /// where the instance is resolved and its sources are started:
    /// `Extension::wit_exports()` feeds `validate_component_wit`'s
    /// `allowed_extension_exports`, `Extension::validate_instance_contract()`
    /// runs in `Node::resolve_instance` (service.rs), and
    /// `Extension::trigger_sources()` runs in
    /// `Node::reconcile_extension_triggers_inner` (extension_runtime.rs).
    /// Extension triggers therefore keep their existing lifecycle and are
    /// intentionally excluded from the manifest descriptor table.
    Extension(ExtId),
}

impl TriggerKind {
    /// Every manifest-declarable trigger kind, in manifest-table order.
    ///
    /// [`TriggerKind::Extension`] is excluded; see its variant documentation.
    pub const ALL: &'static [TriggerKind] = &[
        TriggerKind::Http,
        TriggerKind::Scheduled,
        TriggerKind::Oneshot,
        TriggerKind::Simple,
        TriggerKind::Alarm,
    ];

    /// WIT interface a component must export to receive this trigger.
    ///
    /// `None` for [`TriggerKind::Extension`], whose export set is owned by the
    /// registered Extension rather than by this table.
    pub fn wit_export(&self) -> Option<WitExportName> {
        match self {
            Self::Http => Some(WitExportName::new("wasi", "http", "handler")),
            Self::Scheduled => Some(WitExportName::new(
                TRIGGER_NAMESPACE,
                TRIGGER_PACKAGE,
                TRIGGER_SCHEDULED_INTERFACE,
            )),
            Self::Oneshot => Some(WitExportName::new(
                TRIGGER_NAMESPACE,
                TRIGGER_PACKAGE,
                TRIGGER_ONESHOT_INTERFACE,
            )),
            Self::Simple => Some(WitExportName::new(
                TRIGGER_NAMESPACE,
                TRIGGER_PACKAGE,
                TRIGGER_SIMPLE_INTERFACE,
            )),
            Self::Alarm => Some(WitExportName::new(
                TRIGGER_NAMESPACE,
                TRIGGER_PACKAGE,
                TRIGGER_ALARM_INTERFACE,
            )),
            Self::Extension(_) => None,
        }
    }

    /// True when the component exports the WIT interface this kind routes to.
    pub fn is_exported_by(&self, contract: &WitContract) -> bool {
        let Some(export) = self.wit_export() else {
            return false;
        };
        contract
            .exports
            .iter()
            .any(|interface| export.matches(interface))
    }

    /// True when `instance.toml` configures this kind at all, even if every
    /// endpoint of it is disabled.
    ///
    /// Placement treats a configured-but-disabled trigger as still binding the
    /// instance to that trigger's `node_types`, so this is distinct from
    /// [`Self::is_enabled_on`].
    pub fn is_configured(&self, instance: &InstanceManifest) -> bool {
        !self.endpoints(instance).is_empty()
    }

    /// True when at least one endpoint of this kind is enabled and allows
    /// `node_type`.
    pub fn is_enabled_on(&self, instance: &InstanceManifest, node_type: NodeType) -> bool {
        self.endpoints(instance).iter().any(|endpoint| {
            endpoint.config.enabled() && node_type_allowed(node_type, endpoint.config.node_types())
        })
    }

    /// Human-readable name of the manifest table this kind is configured by.
    /// Used verbatim in validation errors.
    pub fn manifest_label(&self) -> &'static str {
        match self {
            Self::Http => "`[triggers.http]`",
            Self::Scheduled => "scheduled triggers",
            Self::Oneshot => "oneshot triggers",
            Self::Simple => "`[triggers.simple]`",
            Self::Alarm => "`[triggers.alarm]`",
            Self::Extension(_) => "an extension trigger",
        }
    }

    /// True for the resident loop, which stays alive and owns its lifecycle.
    pub fn is_resident(&self) -> bool {
        matches!(self, Self::Simple)
    }

    /// The manifest endpoints that configure this kind (enabled or not).
    fn endpoints<'a>(&self, instance: &'a InstanceManifest) -> Vec<EndpointRef<'a>> {
        let triggers = &instance.triggers;
        match self {
            Self::Http => triggers
                .http
                .as_ref()
                .map(|config| vec![EndpointRef::unnamed(config)])
                .unwrap_or_default(),
            Self::Scheduled => triggers
                .scheduled
                .iter()
                .map(|(name, config)| EndpointRef::named(name, config))
                .collect(),
            Self::Oneshot => triggers
                .oneshot
                .iter()
                .map(|(name, config)| EndpointRef::named(name, config))
                .collect(),
            Self::Simple => triggers
                .simple
                .as_ref()
                .map(|config| vec![EndpointRef::unnamed(config)])
                .unwrap_or_default(),
            Self::Alarm => triggers
                .alarm
                .as_ref()
                .map(|config| vec![EndpointRef::unnamed(config)])
                .unwrap_or_default(),
            // Extension configuration is opaque TOML and is not part of this
            // table; see the `Extension` variant documentation.
            Self::Extension(_) => Vec::new(),
        }
    }
}

/// One configured endpoint of a trigger kind.
#[derive(Debug, Clone, PartialEq)]
pub struct ConfiguredTrigger {
    /// Trigger kind.
    pub kind: TriggerKind,
    /// Named endpoint for `scheduled` / `oneshot`; `None` for the singleton
    /// `http` / `simple` / `alarm` tables.
    pub name: Option<TriggerName>,
    /// Node types this endpoint permits; `None` means all, `Some([])` none.
    pub node_types: Option<Vec<NodeType>>,
}

impl ConfiguredTrigger {
    /// True when this endpoint may run on `node_type`.
    pub fn allows_node(&self, node_type: NodeType) -> bool {
        node_type_allowed(node_type, &self.node_types)
    }
}

/// The enabled triggers an instance configures, in [`TriggerKind::ALL`] order.
///
/// Disabled endpoints are excluded. Use [`TriggerKind::is_configured`] to ask
/// whether a kind is configured at all (placement must, so a fully disabled
/// instance keeps its node-type binding).
pub fn configured_triggers(instance: &InstanceManifest) -> Vec<ConfiguredTrigger> {
    let mut configured = Vec::new();
    for kind in TriggerKind::ALL {
        for endpoint in kind.endpoints(instance) {
            if !endpoint.config.enabled() {
                continue;
            }
            configured.push(ConfiguredTrigger {
                kind: kind.clone(),
                // The manifest validator guarantees trigger names parse; a
                // failure here cannot drop the endpoint, only its label.
                name: endpoint.name.and_then(|name| TriggerName::parse(name).ok()),
                node_types: endpoint.config.node_types().clone(),
            });
        }
    }
    configured
}

/// Whether `node_type` satisfies a trigger's `node_types` restriction.
///
/// `None` means all node types; `Some([])` means none.
pub(crate) fn node_type_allowed(node_type: NodeType, allowed: &Option<Vec<NodeType>>) -> bool {
    match allowed {
        None => true,
        Some(list) => list.contains(&node_type),
    }
}

/// Fields every `[triggers.*]` table shares, so the descriptor table can walk
/// them without a match arm per trigger kind.
trait TriggerConfig {
    fn enabled(&self) -> bool;
    fn node_types(&self) -> &Option<Vec<NodeType>>;
}

macro_rules! impl_trigger_config {
    ($($type:ty),+ $(,)?) => {
        $(
            impl TriggerConfig for $type {
                fn enabled(&self) -> bool {
                    self.enabled
                }

                fn node_types(&self) -> &Option<Vec<NodeType>> {
                    &self.node_types
                }
            }
        )+
    };
}

impl_trigger_config!(
    systemw_protocol::manifest::HttpTrigger,
    systemw_protocol::manifest::ScheduledTrigger,
    systemw_protocol::manifest::OneshotTrigger,
    systemw_protocol::manifest::SimpleTrigger,
    systemw_protocol::manifest::AlarmTrigger,
);

/// A borrowed endpoint: its optional name plus its shared config fields.
struct EndpointRef<'a> {
    name: Option<&'a str>,
    config: &'a dyn TriggerConfig,
}

impl<'a> EndpointRef<'a> {
    fn named<C: TriggerConfig>(name: &'a str, config: &'a C) -> Self {
        Self {
            name: Some(name),
            config,
        }
    }

    fn unnamed<C: TriggerConfig>(config: &'a C) -> Self {
        Self {
            name: None,
            config,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use systemw_protocol::manifest::parse_instance_manifest;

    fn manifest(input: &str) -> InstanceManifest {
        parse_instance_manifest(input).expect("test manifest is valid")
    }

    fn kinds(instance: &InstanceManifest) -> Vec<TriggerKind> {
        configured_triggers(instance)
            .into_iter()
            .map(|trigger| trigger.kind)
            .collect()
    }

    #[test]
    fn wit_export_names_are_stable() {
        let expected = [
            (TriggerKind::Http, "wasi:http/handler"),
            (TriggerKind::Scheduled, "systemw:trigger/scheduled"),
            (TriggerKind::Oneshot, "systemw:trigger/oneshot"),
            (TriggerKind::Simple, "systemw:trigger/simple"),
            (TriggerKind::Alarm, "systemw:trigger/alarm"),
        ];
        assert_eq!(TriggerKind::ALL.len(), expected.len());
        for (kind, name) in expected {
            assert_eq!(kind.wit_export().expect("manifest kind").to_string(), name);
        }
        assert!(
            TriggerKind::Extension(ExtId::parse("harmion").unwrap())
                .wit_export()
                .is_none()
        );
    }

    #[test]
    fn export_matching_ignores_the_version() {
        let contract = WitContract {
            imports: Vec::new(),
            exports: vec![
                WitInterfaceRef::parse("wasi:http/handler@0.3.1").unwrap(),
                WitInterfaceRef::parse("systemw:trigger/scheduled@0.1.0").unwrap(),
            ],
        };
        assert!(TriggerKind::Http.is_exported_by(&contract));
        assert!(TriggerKind::Scheduled.is_exported_by(&contract));
        assert!(!TriggerKind::Oneshot.is_exported_by(&contract));
        assert!(!TriggerKind::Alarm.is_exported_by(&contract));
        assert!(!TriggerKind::Simple.is_exported_by(&contract));
        assert!(
            !TriggerKind::Extension(ExtId::parse("harmion").unwrap()).is_exported_by(&contract)
        );
    }

    #[test]
    fn configured_triggers_reports_each_kind_and_name() {
        let instance = manifest(
            r#"
[instance]
id = "demo"
app = "demo"

[triggers.http]

[triggers.scheduled.nightly]
cron = "0 3 * * *"

[triggers.oneshot.manual]

[triggers.alarm]
"#,
        );
        assert_eq!(
            kinds(&instance),
            vec![
                TriggerKind::Http,
                TriggerKind::Scheduled,
                TriggerKind::Oneshot,
                TriggerKind::Alarm,
            ]
        );
        let scheduled = configured_triggers(&instance)
            .into_iter()
            .find(|trigger| trigger.kind == TriggerKind::Scheduled)
            .expect("scheduled descriptor");
        assert_eq!(
            scheduled.name.as_ref().map(TriggerName::as_str),
            Some("nightly")
        );
        let http = configured_triggers(&instance)
            .into_iter()
            .find(|trigger| trigger.kind == TriggerKind::Http)
            .expect("http descriptor");
        assert_eq!(http.name, None);
    }

    #[test]
    fn configured_triggers_reports_simple() {
        let instance = manifest(
            r#"
[instance]
id = "demo"
app = "demo"

[triggers.simple]
"#,
        );
        assert_eq!(kinds(&instance), vec![TriggerKind::Simple]);
    }

    #[test]
    fn disabled_triggers_are_excluded_but_still_configured() {
        let instance = manifest(
            r#"
[instance]
id = "demo"
app = "demo"

[triggers.http]
enabled = false

[triggers.scheduled.nightly]
cron = "0 3 * * *"
enabled = false

[triggers.oneshot.manual]

[triggers.alarm]
enabled = false
"#,
        );
        assert_eq!(kinds(&instance), vec![TriggerKind::Oneshot]);
        // Placement still sees the disabled kinds as configured.
        assert!(TriggerKind::Http.is_configured(&instance));
        assert!(!TriggerKind::Http.is_enabled_on(&instance, NodeType::Linux));
        assert!(TriggerKind::Scheduled.is_configured(&instance));
        assert!(!TriggerKind::Scheduled.is_enabled_on(&instance, NodeType::Linux));
        assert!(TriggerKind::Alarm.is_configured(&instance));
        assert!(!TriggerKind::Alarm.is_enabled_on(&instance, NodeType::Linux));
        assert!(!TriggerKind::Simple.is_configured(&instance));
    }

    #[test]
    fn node_types_restrict_descriptors_and_placement() {
        let instance = manifest(
            r#"
[instance]
id = "demo"
app = "demo"

[triggers.oneshot.manual]
node_types = ["android"]

[triggers.alarm]
node_types = []
"#,
        );
        let configured = configured_triggers(&instance);
        let oneshot = configured
            .iter()
            .find(|trigger| trigger.kind == TriggerKind::Oneshot)
            .expect("oneshot descriptor");
        assert!(oneshot.allows_node(NodeType::Android));
        assert!(!oneshot.allows_node(NodeType::Linux));
        let alarm = configured
            .iter()
            .find(|trigger| trigger.kind == TriggerKind::Alarm)
            .expect("alarm descriptor");
        // An empty list means "no node type".
        assert!(!alarm.allows_node(NodeType::Android));
        assert!(!alarm.allows_node(NodeType::Linux));

        assert!(TriggerKind::Oneshot.is_enabled_on(&instance, NodeType::Android));
        assert!(!TriggerKind::Oneshot.is_enabled_on(&instance, NodeType::Linux));
        assert!(!TriggerKind::Alarm.is_enabled_on(&instance, NodeType::Android));
        // Omitted `node_types` means all types.
        assert!(TriggerKind::Oneshot.is_configured(&instance));
    }

    #[test]
    fn all_kinds_are_unrestricted_without_node_types() {
        let instance = manifest(
            r#"
[instance]
id = "demo"
app = "demo"

[triggers.http]

[triggers.scheduled.nightly]
cron = "0 3 * * *"

[triggers.oneshot.manual]

[triggers.alarm]
"#,
        );
        for kind in TriggerKind::ALL {
            if *kind == TriggerKind::Simple {
                // `simple` cannot be combined with the other triggers above.
                assert!(!kind.is_configured(&instance), "{kind:?}");
                continue;
            }
            assert!(kind.is_enabled_on(&instance, NodeType::Linux), "{kind:?}");
            assert!(kind.is_enabled_on(&instance, NodeType::Android), "{kind:?}");
        }

        let simple = manifest(
            r#"
[instance]
id = "demo"
app = "demo"

[triggers.simple]
"#,
        );
        assert!(TriggerKind::Simple.is_enabled_on(&simple, NodeType::Linux));
        assert!(TriggerKind::Simple.is_enabled_on(&simple, NodeType::Android));
    }

    #[test]
    fn only_simple_is_resident() {
        for kind in TriggerKind::ALL {
            assert_eq!(kind.is_resident(), *kind == TriggerKind::Simple, "{kind:?}");
        }
    }

    #[test]
    fn manifest_labels_are_stable() {
        let labels = [
            (TriggerKind::Http, "`[triggers.http]`"),
            (TriggerKind::Scheduled, "scheduled triggers"),
            (TriggerKind::Oneshot, "oneshot triggers"),
            (TriggerKind::Simple, "`[triggers.simple]`"),
            (TriggerKind::Alarm, "`[triggers.alarm]`"),
        ];
        for (kind, label) in labels {
            assert_eq!(kind.manifest_label(), label);
        }
    }
}
