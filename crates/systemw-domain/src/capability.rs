//! Capability requirements and their delta between revisions (systemw.md §3.5).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

/// Capabilities requested by an App revision or effective for an Instance.
///
/// The scaffold keeps patterns and secret slot names as sets. Semantic narrowing
/// of URL patterns is validated in `systemw-protocol` and re-checked at runtime;
/// this type only expresses the additive/removal diff used for approval.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityRequirements {
    /// Outgoing HTTP allowlist patterns (`https://host/path` with trailing `*`).
    #[serde(default)]
    pub http_outgoing: BTreeSet<String>,
    /// Secret slot names that must be mapped by every Instance.
    #[serde(default)]
    pub secrets: BTreeSet<String>,
}

impl CapabilityRequirements {
    /// True when no capability is requested.
    pub fn is_empty(&self) -> bool {
        self.http_outgoing.is_empty() && self.secrets.is_empty()
    }

    /// Items present in `self` but not in `previous`.
    pub fn added_over(&self, previous: &Self) -> Self {
        Self {
            http_outgoing: self
                .http_outgoing
                .difference(&previous.http_outgoing)
                .cloned()
                .collect(),
            secrets: self
                .secrets
                .difference(&previous.secrets)
                .cloned()
                .collect(),
        }
    }

    /// Capability delta when moving from `previous` to `self`.
    pub fn diff_from(&self, previous: &Self) -> CapabilityDiff {
        CapabilityDiff {
            added: self.added_over(previous),
            removed: previous.added_over(self),
        }
    }
}

/// Difference between two capability requirement sets.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityDiff {
    /// Capabilities that would newly be granted.
    pub added: CapabilityRequirements,
    /// Capabilities that would be removed.
    pub removed: CapabilityRequirements,
}

impl CapabilityDiff {
    /// New owner approval is required if and only if capabilities increase.
    /// Removing capabilities never requires re-approval (systemw.md §3.5).
    pub fn requires_approval(&self) -> bool {
        !self.added.is_empty()
    }

    /// True when both added and removed sets are empty.
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(http: &[&str], secrets: &[&str]) -> CapabilityRequirements {
        CapabilityRequirements {
            http_outgoing: http.iter().map(|s| (*s).to_owned()).collect(),
            secrets: secrets.iter().map(|s| (*s).to_owned()).collect(),
        }
    }

    #[test]
    fn identical_requirements_need_no_approval() {
        let a = req(&["https://api.example/*"], &["API_KEY"]);
        let diff = a.diff_from(&a);
        assert!(diff.is_empty());
        assert!(!diff.requires_approval());
    }

    #[test]
    fn removing_capabilities_does_not_require_approval() {
        let old = req(
            &["https://api.example/*", "https://other.example/*"],
            &["A"],
        );
        let new = req(&["https://api.example/*"], &["A"]);
        let diff = new.diff_from(&old);
        assert!(!diff.requires_approval());
        assert_eq!(diff.removed, req(&["https://other.example/*"], &[]));
        assert!(diff.added.is_empty());
    }

    #[test]
    fn adding_a_secret_or_pattern_requires_approval() {
        let old = req(&["https://api.example/*"], &["A"]);
        let new = req(&["https://api.example/*"], &["A", "B"]);
        let diff = new.diff_from(&old);
        assert!(diff.requires_approval());
        assert_eq!(diff.added.secrets, ["B".to_owned()].into());

        let old = req(&[], &[]);
        let new = req(&["https://api.example/*"], &[]);
        assert!(new.diff_from(&old).requires_approval());
    }
}
