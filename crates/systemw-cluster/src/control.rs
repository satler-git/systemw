//! Control-plane access trait and the Phase 1 stand-alone implementation.

use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;
use systemw_domain::{CommittedControl, Epoch, InstanceId, NodeId, UnixMicros};

/// Error from a control-plane operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClusterError {
    /// The control plane cannot currently be reached or has no quorum.
    #[error("cluster control plane unavailable: {0}")]
    Unavailable(String),
    /// No committed control state exists for the instance.
    #[error("instance not found: {0}")]
    NotFound(InstanceId),
    /// The acting node is not the committed owner.
    #[error("node {actual} is not the owner {expected}")]
    NotOwner {
        /// Committed owner.
        expected: NodeId,
        /// Acting node.
        actual: NodeId,
    },
    /// The caller operated on a stale epoch.
    #[error("epoch mismatch: expected {expected:?}, actual {actual:?}")]
    EpochMismatch {
        /// Committed epoch.
        expected: Epoch,
        /// Epoch supplied by the caller.
        actual: Epoch,
    },
    /// Lease TTL must be positive.
    #[error("lease TTL must be greater than zero")]
    ZeroLeaseTtl,
    /// The requested transition is invalid in the current state.
    #[error("invalid control-plane state: {0}")]
    InvalidState(String),
    /// Not implemented yet in this phase.
    #[error("not implemented in this build: {0}")]
    Unimplemented(&'static str),
}

/// Committed control-plane operations needed by the node service.
///
/// Phase 3 extends this trait with graceful-handoff commit, failure takeover,
/// and Active Membership changes (each requiring a Raft quorum). Implementations
/// must be linearizable for [`ControlPlane::read_control`].
#[async_trait]
pub trait ControlPlane: Send + Sync {
    /// Linearizable read of the committed control state, if any.
    async fn read_control(
        &self,
        instance_id: &InstanceId,
    ) -> Result<Option<CommittedControl>, ClusterError>;

    /// Creates the initial epoch-1 ownership entry for an instance.
    ///
    /// In a multi-node cluster this is committed through Raft; in the
    /// stand-alone implementation it is local and idempotent.
    async fn ensure_initial_owner(
        &self,
        instance_id: &InstanceId,
        owner: &NodeId,
        now: UnixMicros,
    ) -> Result<CommittedControl, ClusterError>;

    /// Extends the current owner's lease without changing owner or epoch.
    async fn renew_lease(
        &self,
        instance_id: &InstanceId,
        owner: &NodeId,
        epoch: Epoch,
        now: UnixMicros,
    ) -> Result<CommittedControl, ClusterError>;
}

/// In-memory single-node control plane for Phase 1.
///
/// All state is owned by this node: epoch 1, no partitioning, no handoff. It
/// must not be used when multiple nodes can execute the same instance.
pub struct StandaloneControlPlane {
    node_id: NodeId,
    lease_ttl_micros: u64,
    states: Mutex<BTreeMap<InstanceId, CommittedControl>>,
}

impl StandaloneControlPlane {
    /// Creates a stand-alone control plane owned by `node_id`.
    pub fn new(node_id: NodeId, lease_ttl_micros: u64) -> Self {
        Self {
            node_id,
            lease_ttl_micros,
            states: Mutex::new(BTreeMap::new()),
        }
    }
}

#[async_trait]
impl ControlPlane for StandaloneControlPlane {
    async fn read_control(
        &self,
        instance_id: &InstanceId,
    ) -> Result<Option<CommittedControl>, ClusterError> {
        let states = self
            .states
            .lock()
            .map_err(|_| ClusterError::Unavailable("control-plane lock poisoned".to_owned()))?;
        Ok(states.get(instance_id).cloned())
    }

    async fn ensure_initial_owner(
        &self,
        instance_id: &InstanceId,
        owner: &NodeId,
        now: UnixMicros,
    ) -> Result<CommittedControl, ClusterError> {
        if self.lease_ttl_micros == 0 {
            return Err(ClusterError::ZeroLeaseTtl);
        }
        if *owner != self.node_id {
            return Err(ClusterError::NotOwner {
                expected: self.node_id.clone(),
                actual: owner.clone(),
            });
        }
        let mut states = self
            .states
            .lock()
            .map_err(|_| ClusterError::Unavailable("control-plane lock poisoned".to_owned()))?;
        if let Some(existing) = states.get(instance_id) {
            return Ok(existing.clone());
        }
        let committed =
            CommittedControl::initial(owner.clone(), now.saturating_add(self.lease_ttl_micros));
        states.insert(instance_id.clone(), committed.clone());
        Ok(committed)
    }

    async fn renew_lease(
        &self,
        instance_id: &InstanceId,
        owner: &NodeId,
        epoch: Epoch,
        now: UnixMicros,
    ) -> Result<CommittedControl, ClusterError> {
        if self.lease_ttl_micros == 0 {
            return Err(ClusterError::ZeroLeaseTtl);
        }
        let mut states = self
            .states
            .lock()
            .map_err(|_| ClusterError::Unavailable("control-plane lock poisoned".to_owned()))?;
        let Some(committed) = states.get_mut(instance_id) else {
            return Err(ClusterError::NotFound(instance_id.clone()));
        };
        if committed.owner != *owner {
            return Err(ClusterError::NotOwner {
                expected: committed.owner.clone(),
                actual: owner.clone(),
            });
        }
        if committed.epoch != epoch {
            return Err(ClusterError::EpochMismatch {
                expected: committed.epoch,
                actual: epoch,
            });
        }
        committed.lease_until = now.saturating_add(self.lease_ttl_micros);
        Ok(committed.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str) -> NodeId {
        NodeId::new(name).unwrap()
    }

    #[tokio::test]
    async fn standalone_owner_lifecycle() {
        let owner = node("node-a");
        let control = StandaloneControlPlane::new(owner.clone(), 100);
        let instance = InstanceId::parse("mote-to-anki").unwrap();

        assert_eq!(control.read_control(&instance).await.unwrap(), None);
        let initial = control
            .ensure_initial_owner(&instance, &owner, UnixMicros::new(10))
            .await
            .unwrap();
        assert_eq!(initial.owner, owner);
        assert_eq!(initial.epoch, Epoch::INITIAL);
        assert_eq!(initial.lease_until, UnixMicros::new(110));

        // Idempotent.
        assert_eq!(
            control
                .ensure_initial_owner(&instance, &owner, UnixMicros::new(20))
                .await
                .unwrap(),
            initial
        );

        let renewed = control
            .renew_lease(&instance, &owner, Epoch::INITIAL, UnixMicros::new(50))
            .await
            .unwrap();
        assert_eq!(renewed.lease_until, UnixMicros::new(150));
        assert_eq!(
            control.read_control(&instance).await.unwrap().unwrap(),
            renewed
        );
    }

    #[tokio::test]
    async fn standalone_rejects_wrong_owner_epoch_and_zero_ttl() {
        let owner = node("node-a");
        let other = node("node-b");
        let instance = InstanceId::parse("mote-to-anki").unwrap();

        let zero = StandaloneControlPlane::new(owner.clone(), 0);
        assert_eq!(
            zero.ensure_initial_owner(&instance, &owner, UnixMicros::ZERO)
                .await,
            Err(ClusterError::ZeroLeaseTtl)
        );

        let control = StandaloneControlPlane::new(owner.clone(), 100);
        assert!(matches!(
            control
                .ensure_initial_owner(&instance, &other, UnixMicros::ZERO)
                .await,
            Err(ClusterError::NotOwner { .. })
        ));
        control
            .ensure_initial_owner(&instance, &owner, UnixMicros::new(10))
            .await
            .unwrap();

        assert!(matches!(
            control
                .renew_lease(&instance, &other, Epoch::INITIAL, UnixMicros::new(20))
                .await,
            Err(ClusterError::NotOwner { .. })
        ));
        assert!(matches!(
            control
                .renew_lease(
                    &instance,
                    &owner,
                    Epoch::new(2).unwrap(),
                    UnixMicros::new(20),
                )
                .await,
            Err(ClusterError::EpochMismatch { .. })
        ));

        let missing = InstanceId::parse("missing-instance").unwrap();
        assert!(matches!(
            control
                .renew_lease(&missing, &owner, Epoch::INITIAL, UnixMicros::new(20))
                .await,
            Err(ClusterError::NotFound(_))
        ));
    }
}
