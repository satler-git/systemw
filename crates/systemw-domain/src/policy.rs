//! Consistency policy for an instance (systemw.md §7.3).

use serde::{Deserialize, Serialize};

/// How an instance's lease acquisition and KV replication behave.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ConsistencyPolicy {
    /// Must have a majority acknowledgement from the committed Active set.
    /// An isolated node stops executing.
    Strict,
    /// Graceful handoff while connected; after a partition, ownership can move
    /// only once the lease expired plus clock skew margin. The last few
    /// seconds of KV may be lost.
    #[default]
    BoundedLease,
    /// May start from local latest KV even when isolated.
    Optimistic,
}

impl ConsistencyPolicy {
    /// Whether lease acquisition requires a control-plane quorum.
    pub fn requires_quorum_for_lease(self) -> bool {
        matches!(self, Self::Strict)
    }

    /// Whether a checkpoint is committed only after synchronous replication.
    pub fn requires_sync_replication(self) -> bool {
        matches!(self, Self::Strict)
    }

    /// Whether a node may start executing while isolated from the cluster.
    pub fn allows_isolated_start(self) -> bool {
        matches!(self, Self::Optimistic)
    }

    /// TOML/CLI spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::BoundedLease => "bounded-lease",
            Self::Optimistic => "optimistic",
        }
    }

    /// Parses the TOML/CLI spelling.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "strict" => Some(Self::Strict),
            "bounded-lease" => Some(Self::BoundedLease),
            "optimistic" => Some(Self::Optimistic),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_properties_match_the_design() {
        assert!(ConsistencyPolicy::Strict.requires_quorum_for_lease());
        assert!(ConsistencyPolicy::Strict.requires_sync_replication());
        assert!(!ConsistencyPolicy::Strict.allows_isolated_start());

        assert!(!ConsistencyPolicy::BoundedLease.requires_quorum_for_lease());
        assert!(!ConsistencyPolicy::BoundedLease.requires_sync_replication());
        assert!(!ConsistencyPolicy::BoundedLease.allows_isolated_start());

        assert!(!ConsistencyPolicy::Optimistic.requires_quorum_for_lease());
        assert!(ConsistencyPolicy::Optimistic.allows_isolated_start());
        assert_eq!(
            ConsistencyPolicy::default(),
            ConsistencyPolicy::BoundedLease
        );
    }
}
