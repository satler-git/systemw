//! Pure ownership, lease, epoch, and Graceful Handoff state machine.
//!
//! This mirrors the safety-relevant transitions of
//! [`formal/systemw_control.tla`]. OpenRaft, Iroh, and wall-clock timers are
//! deliberately outside this module: the cluster layer supplies committed
//! transitions and linearizable reads, while this module enforces the guards
//! that keep at most one node executable.
//!
//! # Clock contract
//!
//! `lease_until` is an absolute deadline in **control-plane time** (UTC
//! microseconds from the authoritative control plane). Every node compares it
//! against its **own local clock**:
//!
//! - an owner may execute only while `local_now < lease_until` (self-fencing
//!   happens at the deadline; strictly before is valid);
//! - another node may commit a takeover only once its own clock satisfies
//!   `local_now >= lease_until + 2 * max_skew_micros`.
//!
//! Let each local clock differ from control-plane time by at most `S`
//! (`|local - control| <= S`). Then old execution is possible only while
//! `control < lease_until + S` (slow clock by `S`), while an eligible takeover
//! is possible only while `control >= lease_until + S` (fast clock by `S`).
//! The two intervals do not overlap, and the strict/inclusive boundary closes
//! the gap.
//!
//! Transitions that produce a new `lease_until` ([`ControlState::renew_lease`],
//! [`ControlState::commit_handoff`], [`ControlState::takeover`]) take a
//! separate `control_now` that MUST come from the authoritative control plane
//! (for example a Raft-applied commit timestamp), never from the node's local
//! clock.
//!
//! # Linearizable-read contract
//!
//! Node-local transitions take an `observed: &CommittedControl` parameter.
//! The caller MUST obtain it from a linearizable control-plane read (the
//! cluster layer supplies this; Phase 1's stand-alone plane is trivially
//! linearizable). Passed views that do not match the committed state are
//! rejected with [`ControlError::StaleControlView`].

use std::collections::BTreeSet;

use serde::{Deserialize, Deserializer, Serialize};

use crate::id::NodeId;

/// Monotonically increasing ownership fencing token (always `>= 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Default)]
#[serde(transparent)]
pub struct Epoch(u64);

impl Epoch {
    /// Epoch of a newly initialized instance.
    pub const INITIAL: Self = Self(1);

    /// Wraps a raw epoch value, rejecting zero.
    pub fn new(value: u64) -> Result<Self, ControlError> {
        if value == 0 {
            return Err(ControlError::InvalidEpoch);
        }
        Ok(Self(value))
    }

    /// Raw epoch value.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the next epoch, or an error on `u64::MAX`.
    pub fn next(self) -> Result<Self, ControlError> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or(ControlError::EpochOverflow)
    }
}

impl<'de> Deserialize<'de> for Epoch {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = u64::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

impl TryFrom<u64> for Epoch {
    type Error = ControlError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// Microseconds since the Unix epoch (UTC).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
#[serde(transparent)]
pub struct UnixMicros(u64);

impl UnixMicros {
    /// Unix epoch.
    pub const ZERO: Self = Self(0);

    /// Wraps raw microseconds since the Unix epoch.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Raw microsecond value.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Adds a duration, saturating at `u64::MAX`.
    pub const fn saturating_add(self, micros: u64) -> Self {
        Self(self.0.saturating_add(micros))
    }
}

impl From<u64> for UnixMicros {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<UnixMicros> for u64 {
    fn from(value: UnixMicros) -> Self {
        value.0
    }
}

/// Clock inputs for a failure takeover.
///
/// `local_now` is the target node's own clock (used for the takeover guard);
/// `control_now` is the authoritative control-plane time used to compute the
/// new lease deadline. Keeping them separate prevents a node-local clock
/// from silently extending the lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClockObservation {
    /// Target node's local clock.
    pub local_now: UnixMicros,
    /// Authoritative control-plane time.
    pub control_now: UnixMicros,
    /// Configured maximum clock skew allowance.
    pub max_skew_micros: u64,
}

/// Committed control-plane state for one instance (a Raft log entry).
///
/// The same type is also used as a linearizable observation (`observed`)
/// passed to node-local transitions; callers must not fabricate it except in
/// tests or when acting as the authoritative control plane itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedControl {
    /// Current owner node.
    pub owner: NodeId,
    /// Current fencing epoch (`>= 1`).
    pub epoch: Epoch,
    /// Lease deadline in control-plane time.
    pub lease_until: UnixMicros,
}

impl CommittedControl {
    /// Initial committed state with epoch 1.
    pub fn initial(owner: NodeId, lease_until: UnixMicros) -> Self {
        Self {
            owner,
            epoch: Epoch::INITIAL,
            lease_until,
        }
    }

    /// True while a node's own local clock is strictly before the committed
    /// lease deadline (`lease_until` is never extended by local skew here;
    /// skew is accounted for by the takeover margin below).
    pub fn lease_valid_at(&self, local_now: UnixMicros) -> bool {
        local_now.get() < self.lease_until.get()
    }

    /// True when a target node's local clock is late enough to attempt a
    /// failure takeover. Under `|local - control| <= S`, this guarantees the
    /// old owner has passed its latest possible execution time.
    pub fn takeover_allowed_at(&self, local_now: UnixMicros, max_skew_micros: u64) -> bool {
        local_now.get()
            >= self
                .lease_until
                .get()
                .saturating_add(max_skew_micros.saturating_mul(2))
    }
}

/// Committed Active Membership (Raft voter set).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ActiveMembership(BTreeSet<NodeId>);

impl<'de> Deserialize<'de> for ActiveMembership {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let nodes = BTreeSet::<NodeId>::deserialize(deserializer)?;
        Self::new(nodes).map_err(serde::de::Error::custom)
    }
}

impl ActiveMembership {
    /// Creates a non-empty Active set.
    pub fn new(nodes: impl IntoIterator<Item = NodeId>) -> Result<Self, ControlError> {
        let nodes: BTreeSet<NodeId> = nodes.into_iter().collect();
        if nodes.is_empty() {
            return Err(ControlError::MembershipEmpty);
        }
        Ok(Self(nodes))
    }

    /// True when `node` is in the Active set.
    pub fn contains(&self, node: &NodeId) -> bool {
        self.0.contains(node)
    }

    /// Number of Active members.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Always false once constructed; provided for API symmetry.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Iterates Active members in deterministic order.
    pub fn iter(&self) -> impl Iterator<Item = &NodeId> {
        self.0.iter()
    }

    /// Adds a node. Joint-consensus quorum checks belong to the cluster layer.
    pub fn add(&mut self, node: NodeId) -> Result<(), ControlError> {
        if self.0.contains(&node) {
            return Err(ControlError::MemberAlreadyPresent(node));
        }
        self.0.insert(node);
        Ok(())
    }

    /// Removes a non-owner node from the Active set.
    ///
    /// The caller must already have completed handoff of every instance owned
    /// by `node`; this domain guard only forbids removing the supplied current
    /// owner or the last member. Membership changes are forbidden while any
    /// handoff is in progress (enforced by the cluster layer).
    pub fn remove(&mut self, node: &NodeId, current_owner: &NodeId) -> Result<(), ControlError> {
        if node == current_owner {
            return Err(ControlError::CannotRemoveOwner(node.clone()));
        }
        if !self.0.contains(node) {
            return Err(ControlError::NotActiveMember(node.clone()));
        }
        if self.0.len() <= 1 {
            return Err(ControlError::CannotRemoveLastMember);
        }
        self.0.remove(node);
        Ok(())
    }
}

/// Stage of an in-progress graceful handoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HandoffStage {
    /// New triggers rejected; waiting for in-flight handlers and `simple` drain.
    Draining,
    /// State cut frozen locally; waiting for the bundle to be transferred.
    Frozen,
    /// Target staged the bundle; ready for the control-plane Commit.
    Staged,
    /// Ownership switched by Raft (`epoch + 1`); waiting for target activation.
    Committed,
}

impl HandoffStage {
    /// True before the Commit point, when an abort can still resume the owner.
    pub fn is_pre_commit(self) -> bool {
        matches!(self, Self::Draining | Self::Frozen | Self::Staged)
    }
}

/// In-progress graceful handoff between two nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handoff {
    /// Current owner (source).
    pub from: NodeId,
    /// Target node.
    pub to: NodeId,
    /// Current stage.
    pub stage: HandoffStage,
}

/// Ownership control state for a single instance.
///
/// Invariants:
/// - `epoch >= 1` and only increases (at Commit or Takeover);
/// - handoff source/target differ, and the committed owner matches the active
///   side (source before Commit, target after Commit);
/// - node-local transitions require a linearizable `observed` view equal to
///   the committed state;
/// - `can_execute` can hold for at most one node at a time under the clock
///   contract documented at module level.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ControlState {
    committed: CommittedControl,
    handoff: Option<Handoff>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawControlState {
    committed: CommittedControl,
    #[serde(default)]
    handoff: Option<Handoff>,
}

impl<'de> Deserialize<'de> for ControlState {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawControlState::deserialize(deserializer)?;
        Self::from_parts(raw.committed, raw.handoff).map_err(serde::de::Error::custom)
    }
}

impl ControlState {
    /// Creates an initial state owned by `owner` at epoch 1.
    pub fn new(owner: NodeId, initial_lease_until: UnixMicros) -> Self {
        Self::from_committed(CommittedControl::initial(owner, initial_lease_until))
    }

    /// Wraps committed control state with no handoff in progress.
    ///
    /// The linearizable read path uses this to expose a committed view
    /// (including epochs advanced by handoff or takeover) as a full state.
    pub fn from_committed(committed: CommittedControl) -> Self {
        Self {
            committed,
            handoff: None,
        }
    }

    fn from_parts(
        committed: CommittedControl,
        handoff: Option<Handoff>,
    ) -> Result<Self, ControlError> {
        if let Some(handoff) = &handoff {
            if handoff.from == handoff.to {
                return Err(ControlError::InvalidControlState(
                    "handoff source and target must differ",
                ));
            }
            match handoff.stage {
                HandoffStage::Draining | HandoffStage::Frozen | HandoffStage::Staged => {
                    if committed.owner != handoff.from {
                        return Err(ControlError::InvalidControlState(
                            "pre-commit handoff source must be the committed owner",
                        ));
                    }
                }
                HandoffStage::Committed => {
                    if committed.owner != handoff.to {
                        return Err(ControlError::InvalidControlState(
                            "committed handoff target must be the committed owner",
                        ));
                    }
                    if committed.epoch.get() < 2 {
                        return Err(ControlError::InvalidControlState(
                            "committed handoff must have advanced the epoch",
                        ));
                    }
                }
            }
        }
        Ok(Self { committed, handoff })
    }

    /// Current committed control-plane state.
    pub fn committed(&self) -> &CommittedControl {
        &self.committed
    }

    /// Current in-progress handoff, if any.
    pub fn handoff(&self) -> Option<&Handoff> {
        self.handoff.as_ref()
    }

    /// True when no handoff is in progress.
    pub fn is_running_normally(&self) -> bool {
        self.handoff.is_none()
    }

    /// Whether `node` is allowed to execute triggers / I/O at its own local
    /// time `local_now`.
    pub fn can_execute(&self, node: &NodeId, local_now: UnixMicros) -> bool {
        self.handoff.is_none()
            && self.committed.owner == *node
            && self.committed.lease_valid_at(local_now)
    }

    fn ensure_no_handoff(&self) -> Result<(), ControlError> {
        match &self.handoff {
            None => Ok(()),
            Some(handoff) => Err(ControlError::HandoffInProgress {
                from: handoff.from.clone(),
                to: handoff.to.clone(),
            }),
        }
    }

    fn require_observed(&self, observed: &CommittedControl) -> Result<(), ControlError> {
        if observed == &self.committed {
            Ok(())
        } else {
            Err(ControlError::StaleControlView)
        }
    }

    /// Starts a graceful handoff from the current owner to `to`.
    ///
    /// `observed` is the owner's linearizable view of committed control.
    pub fn begin_handoff(
        &mut self,
        from: &NodeId,
        to: &NodeId,
        active: &ActiveMembership,
        observed: &CommittedControl,
        local_now: UnixMicros,
    ) -> Result<(), ControlError> {
        self.ensure_no_handoff()?;
        self.require_observed(observed)?;
        if self.committed.owner != *from {
            return Err(ControlError::NotOwner {
                owner: self.committed.owner.clone(),
                actual: from.clone(),
            });
        }
        if from == to {
            return Err(ControlError::SameNode);
        }
        if !active.contains(from) {
            return Err(ControlError::NotActiveMember(from.clone()));
        }
        if !active.contains(to) {
            return Err(ControlError::NotActiveMember(to.clone()));
        }
        if !self.committed.lease_valid_at(local_now) {
            return Err(ControlError::LeaseExpired {
                local_now,
                lease_until: self.committed.lease_until,
            });
        }
        self.handoff = Some(Handoff {
            from: from.clone(),
            to: to.clone(),
            stage: HandoffStage::Draining,
        });
        Ok(())
    }

    /// Marks the drain as complete; the owner is frozen and no longer executes.
    pub fn finish_drain(&mut self, from: &NodeId) -> Result<(), ControlError> {
        let handoff = self.handoff.as_mut().ok_or(ControlError::NoHandoff)?;
        if handoff.from != *from {
            return Err(ControlError::HandoffNodeMismatch {
                from: handoff.from.clone(),
                to: handoff.to.clone(),
                node: from.clone(),
            });
        }
        if handoff.stage != HandoffStage::Draining {
            return Err(ControlError::InvalidHandoffStage {
                expected: "draining",
                actual: handoff.stage,
            });
        }
        handoff.stage = HandoffStage::Frozen;
        Ok(())
    }

    /// Marks the target as having staged the received State Bundle.
    pub fn stage_bundle(&mut self, to: &NodeId) -> Result<(), ControlError> {
        let handoff = self.handoff.as_mut().ok_or(ControlError::NoHandoff)?;
        if handoff.to != *to {
            return Err(ControlError::HandoffNodeMismatch {
                from: handoff.from.clone(),
                to: handoff.to.clone(),
                node: to.clone(),
            });
        }
        if handoff.stage != HandoffStage::Frozen {
            return Err(ControlError::InvalidHandoffStage {
                expected: "frozen",
                actual: handoff.stage,
            });
        }
        handoff.stage = HandoffStage::Staged;
        Ok(())
    }

    /// Commits a handoff after the bundle was staged: `owner = to`, `epoch + 1`.
    ///
    /// - `active`: committed Active Membership (both nodes must be members).
    /// - `observed`: the target's linearizable view before Commit; it must
    ///   match the current committed state.
    /// - `control_now`: authoritative control-plane time used for the new
    ///   lease deadline (never a node-local clock).
    ///
    /// The returned state is the newly committed control entry. The old owner
    /// must observe the new epoch before discarding its frozen execution, and
    /// the target must linearizably read it before activation.
    pub fn commit_handoff(
        &mut self,
        active: &ActiveMembership,
        observed: &CommittedControl,
        control_now: UnixMicros,
        lease_ttl_micros: u64,
    ) -> Result<CommittedControl, ControlError> {
        if lease_ttl_micros == 0 {
            return Err(ControlError::ZeroLeaseTtl);
        }
        let (from, to, stage) = {
            let handoff = self.handoff.as_ref().ok_or(ControlError::NoHandoff)?;
            (handoff.from.clone(), handoff.to.clone(), handoff.stage)
        };
        if stage != HandoffStage::Staged {
            return Err(ControlError::InvalidHandoffStage {
                expected: "staged",
                actual: stage,
            });
        }
        self.require_observed(observed)?;
        if !active.contains(&from) {
            return Err(ControlError::NotActiveMember(from));
        }
        if !active.contains(&to) {
            return Err(ControlError::NotActiveMember(to.clone()));
        }
        let epoch = self.committed.epoch.next()?;
        let committed = CommittedControl {
            owner: to,
            epoch,
            lease_until: control_now.saturating_add(lease_ttl_micros),
        };
        self.committed = committed.clone();
        if let Some(handoff) = self.handoff.as_mut() {
            handoff.stage = HandoffStage::Committed;
        }
        Ok(committed)
    }

    /// Activates the staged owner after it observed the committed new epoch.
    ///
    /// `observed` must be the target's linearizable read after Commit, and
    /// `local_now` is the target's local clock (its lease must still be valid).
    pub fn activate(
        &mut self,
        to: &NodeId,
        observed: &CommittedControl,
        local_now: UnixMicros,
    ) -> Result<(), ControlError> {
        let (from, target, stage) = {
            let handoff = self.handoff.as_ref().ok_or(ControlError::NoHandoff)?;
            (handoff.from.clone(), handoff.to.clone(), handoff.stage)
        };
        if target != *to {
            return Err(ControlError::HandoffNodeMismatch {
                from,
                to: target,
                node: to.clone(),
            });
        }
        if stage != HandoffStage::Committed {
            return Err(ControlError::InvalidHandoffStage {
                expected: "committed",
                actual: stage,
            });
        }
        self.require_observed(observed)?;
        if self.committed.owner != *to {
            return Err(ControlError::NotOwner {
                owner: self.committed.owner.clone(),
                actual: to.clone(),
            });
        }
        if !self.committed.lease_valid_at(local_now) {
            return Err(ControlError::LeaseExpired {
                local_now,
                lease_until: self.committed.lease_until,
            });
        }
        self.handoff = None;
        Ok(())
    }

    /// Activates the staged owner and refreshes the lease using the
    /// authoritative control-plane time.
    ///
    /// While a handoff is `Committed`, failure takeover is blocked, so it is
    /// safe to activate even if the lease issued at Commit has expired.
    pub fn activate_with_lease(
        &mut self,
        to: &NodeId,
        observed: &CommittedControl,
        control_now: UnixMicros,
        lease_ttl_micros: u64,
    ) -> Result<CommittedControl, ControlError> {
        if lease_ttl_micros == 0 {
            return Err(ControlError::ZeroLeaseTtl);
        }
        let (from, target, stage) = {
            let handoff = self.handoff.as_ref().ok_or(ControlError::NoHandoff)?;
            (handoff.from.clone(), handoff.to.clone(), handoff.stage)
        };
        if target != *to {
            return Err(ControlError::HandoffNodeMismatch {
                from,
                to: target,
                node: to.clone(),
            });
        }
        if stage != HandoffStage::Committed {
            return Err(ControlError::InvalidHandoffStage {
                expected: "committed",
                actual: stage,
            });
        }
        self.require_observed(observed)?;
        if self.committed.owner != *to {
            return Err(ControlError::NotOwner {
                owner: self.committed.owner.clone(),
                actual: to.clone(),
            });
        }
        self.committed.lease_until = control_now.saturating_add(lease_ttl_micros);
        self.handoff = None;
        Ok(self.committed.clone())
    }

    /// Aborts a pre-Commit handoff and resumes the original owner.
    ///
    /// `observed` must be the old owner's linearizable read of the committed
    /// control state (owner, epoch, and lease). The abort is rejected unless
    /// that view still matches, so a frozen node cannot resume after ownership
    /// moved or its lease was renewed.
    pub fn abort_before_commit(&mut self, observed: &CommittedControl) -> Result<(), ControlError> {
        let stage = self.handoff.as_ref().ok_or(ControlError::NoHandoff)?.stage;
        if !stage.is_pre_commit() {
            return Err(ControlError::InvalidHandoffStage {
                expected: "draining, frozen, or staged",
                actual: stage,
            });
        }
        self.require_observed(observed)?;
        self.handoff = None;
        Ok(())
    }

    /// Extends the current owner's lease without changing owner or epoch.
    ///
    /// `observed` is the owner's linearizable view; `control_now` is the
    /// authoritative control-plane timestamp.
    pub fn renew_lease(
        &mut self,
        owner: &NodeId,
        active: &ActiveMembership,
        observed: &CommittedControl,
        control_now: UnixMicros,
        lease_ttl_micros: u64,
    ) -> Result<CommittedControl, ControlError> {
        if lease_ttl_micros == 0 {
            return Err(ControlError::ZeroLeaseTtl);
        }
        self.ensure_no_handoff()?;
        self.require_observed(observed)?;
        if self.committed.owner != *owner {
            return Err(ControlError::NotOwner {
                owner: self.committed.owner.clone(),
                actual: owner.clone(),
            });
        }
        if !active.contains(owner) {
            return Err(ControlError::NotActiveMember(owner.clone()));
        }
        self.committed.lease_until = control_now.saturating_add(lease_ttl_micros);
        Ok(self.committed.clone())
    }

    /// Failure takeover: moves ownership to `new_owner` with `epoch + 1` once
    /// the new owner's local clock is at or past `lease_until + 2 * skew`.
    ///
    /// - `observed`: the target's linearizable view of the old committed state.
    /// - `local_now`: the target's own local clock (takeover guard).
    /// - `control_now`: authoritative control-plane time for the new lease.
    pub fn takeover(
        &mut self,
        new_owner: &NodeId,
        active: &ActiveMembership,
        observed: &CommittedControl,
        clocks: ClockObservation,
        lease_ttl_micros: u64,
    ) -> Result<CommittedControl, ControlError> {
        self.ensure_no_handoff()?;
        if lease_ttl_micros == 0 {
            return Err(ControlError::ZeroLeaseTtl);
        }
        self.require_observed(observed)?;
        if self.committed.owner == *new_owner {
            return Err(ControlError::AlreadyOwner(new_owner.clone()));
        }
        if !active.contains(new_owner) {
            return Err(ControlError::NotActiveMember(new_owner.clone()));
        }
        if !self
            .committed
            .takeover_allowed_at(clocks.local_now, clocks.max_skew_micros)
        {
            return Err(ControlError::TakeoverTooEarly {
                local_now: clocks.local_now,
                lease_until: self.committed.lease_until,
                max_skew_micros: clocks.max_skew_micros,
            });
        }
        let epoch = self.committed.epoch.next()?;
        let committed = CommittedControl {
            owner: new_owner.clone(),
            epoch,
            lease_until: clocks.control_now.saturating_add(lease_ttl_micros),
        };
        self.committed = committed.clone();
        Ok(committed)
    }

    /// Operator-forced release of a `Committed` handoff whose target is lost.
    ///
    /// This is the recovery path for a committed handoff whose target can no
    /// longer activate (dead disk, node gone): [`Self::activate_with_lease`]
    /// is the only other transition that clears a `Committed` handoff, and it
    /// must run on the target. [`Self::takeover`] refuses while a handoff
    /// exists and [`Self::abort_before_commit`] refuses `Committed`, so without
    /// this transition the instance would be permanently unable to start.
    ///
    /// # Why the lease guard is deliberately omitted
    ///
    /// Every other ownership move waits for `lease_until + 2 * skew` on the
    /// new owner's clock because it cannot prove the old owner stopped.
    /// Here the operator has confirmed the target is lost, so waiting would
    /// only extend the outage. Safety instead comes from the fencing epoch:
    /// this transition advances `epoch`, so if the lost target ever returns it
    /// observes a newer epoch and is fenced by every `can_execute` /
    /// replication check.
    ///
    /// # Why only `Committed`
    ///
    /// A pre-Commit handoff still has a live source that can abort and resume,
    /// so moving ownership there would transfer an instance without draining
    /// the running owner — an unguarded ownership move. Restricting this to
    /// `Committed` keeps it a recovery path rather than a general takeover.
    pub fn force_takeover(
        &mut self,
        new_owner: &NodeId,
        active: &ActiveMembership,
        observed: &CommittedControl,
        control_now: UnixMicros,
        lease_ttl_micros: u64,
    ) -> Result<CommittedControl, ControlError> {
        if lease_ttl_micros == 0 {
            return Err(ControlError::ZeroLeaseTtl);
        }
        self.require_observed(observed)?;
        let stage = self.handoff.as_ref().ok_or(ControlError::NoHandoff)?.stage;
        if stage != HandoffStage::Committed {
            return Err(ControlError::InvalidHandoffStage {
                expected: "committed",
                actual: stage,
            });
        }
        if !active.contains(new_owner) {
            return Err(ControlError::NotActiveMember(new_owner.clone()));
        }
        let epoch = self.committed.epoch.next()?;
        let committed = CommittedControl {
            owner: new_owner.clone(),
            epoch,
            lease_until: control_now.saturating_add(lease_ttl_micros),
        };
        self.committed = committed.clone();
        self.handoff = None;
        Ok(committed)
    }
}

/// Errors from control-plane state transitions.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ControlError {
    /// Epoch counter overflowed.
    #[error("epoch overflow")]
    EpochOverflow,
    /// Epoch zero is invalid.
    #[error("epoch must be greater than zero")]
    InvalidEpoch,
    /// A deserialized control state violates structural invariants.
    #[error("invalid control state: {0}")]
    InvalidControlState(&'static str),
    /// Lease TTL must be positive.
    #[error("lease TTL must be greater than zero")]
    ZeroLeaseTtl,
    /// A handoff is already in progress.
    #[error("handoff already in progress from {from} to {to}")]
    HandoffInProgress {
        /// Current owner.
        from: NodeId,
        /// Target node.
        to: NodeId,
    },
    /// No handoff is in progress.
    #[error("no handoff in progress")]
    NoHandoff,
    /// The acting node is not the current owner.
    #[error("node {actual} is not the current owner {owner}")]
    NotOwner {
        /// Current owner.
        owner: NodeId,
        /// Acting node.
        actual: NodeId,
    },
    /// The target is already the owner.
    #[error("node {0} is already the owner")]
    AlreadyOwner(NodeId),
    /// Node is not in the committed Active set.
    #[error("node {0} is not an active member")]
    NotActiveMember(NodeId),
    /// Handoff source and target are the same node.
    #[error("handoff source and target must differ")]
    SameNode,
    /// The owner's lease is already expired at the given local time.
    #[error("lease expired: local_now={local_now:?}, lease_until={lease_until:?}")]
    LeaseExpired {
        /// Acting node's local time.
        local_now: UnixMicros,
        /// Committed lease deadline in control-plane time.
        lease_until: UnixMicros,
    },
    /// Takeover was attempted before `lease_until + 2 * skew` on the target's
    /// local clock.
    #[error(
        "takeover too early: local_now={local_now:?}, lease_until={lease_until:?}, skew={max_skew_micros}us"
    )]
    TakeoverTooEarly {
        /// Target node's local time.
        local_now: UnixMicros,
        /// Committed lease deadline in control-plane time.
        lease_until: UnixMicros,
        /// Configured clock skew allowance.
        max_skew_micros: u64,
    },
    /// Transition is invalid for the current handoff stage.
    #[error("invalid handoff transition: expected {expected}, actual {actual:?}")]
    InvalidHandoffStage {
        /// Required stage description.
        expected: &'static str,
        /// Actual stage.
        actual: HandoffStage,
    },
    /// The transition named a node that is not part of this handoff side.
    #[error("handoff is {from} -> {to}, not node {node}")]
    HandoffNodeMismatch {
        /// Handoff source.
        from: NodeId,
        /// Handoff target.
        to: NodeId,
        /// Node named by the transition.
        node: NodeId,
    },
    /// A linearizable read no longer matches the committed control state.
    #[error("stale control view: observed owner/epoch/lease does not match committed state")]
    StaleControlView,
    /// Active membership cannot be empty.
    #[error("active membership must not be empty")]
    MembershipEmpty,
    /// Cannot remove the current owner from the Active set.
    #[error("cannot remove the current owner {0} from the active set")]
    CannotRemoveOwner(NodeId),
    /// Cannot remove the last Active member.
    #[error("cannot remove the last active member")]
    CannotRemoveLastMember,
    /// Node is already an Active member.
    #[error("node {0} is already an active member")]
    MemberAlreadyPresent(NodeId),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str) -> NodeId {
        NodeId::new(name).unwrap()
    }

    fn active(names: &[&str]) -> ActiveMembership {
        ActiveMembership::new(names.iter().map(|n| node(n))).unwrap()
    }

    fn t(us: u64) -> UnixMicros {
        UnixMicros::new(us)
    }

    fn ep(value: u64) -> Epoch {
        Epoch::new(value).unwrap()
    }

    const SKEW: u64 = 10;

    fn view(state: &ControlState) -> CommittedControl {
        state.committed().clone()
    }

    fn clocks(local_now: u64, control_now: u64) -> ClockObservation {
        ClockObservation {
            local_now: t(local_now),
            control_now: t(control_now),
            max_skew_micros: SKEW,
        }
    }

    #[test]
    fn lease_validity_and_takeover_boundaries() {
        let control = CommittedControl::initial(node("a"), t(100));
        // Old owner is valid strictly before its local lease deadline.
        assert!(control.lease_valid_at(t(99)));
        assert!(!control.lease_valid_at(t(100)));
        // A different node waits until lease + 2 * skew on its own clock.
        assert!(!control.takeover_allowed_at(t(119), SKEW));
        assert!(control.takeover_allowed_at(t(120), SKEW));
    }

    #[test]
    fn independent_local_clocks_never_overlap_execution_and_takeover() {
        // For every control-plane time, a slow old owner and a fast new owner
        // (each offset within +/-S) must not be able to execute and take over
        // in the same instant.
        let lease = 1_000u64;
        let control = CommittedControl::initial(node("a"), t(lease));
        for control_now in 900u64..=1_100u64 {
            let old_peak = (-(SKEW as i64)..=(SKEW as i64)).any(|offset| {
                let local = (control_now as i64 + offset).max(0) as u64;
                control.lease_valid_at(t(local))
            });
            let new_peak = (-(SKEW as i64)..=(SKEW as i64)).any(|offset| {
                let local = (control_now as i64 + offset).max(0) as u64;
                control.takeover_allowed_at(t(local), SKEW)
            });
            assert!(
                !(old_peak && new_peak),
                "execution/takeover overlap at control time {control_now}"
            );
        }
        // Boundary sanity checks: an old owner at local lease-1 is still
        // valid; a new owner at local lease+2*S may take over.
        assert!(control.lease_valid_at(t(lease - 1)));
        assert!(control.takeover_allowed_at(t(lease + 2 * SKEW), SKEW));
    }

    #[test]
    fn graceful_handoff_lifecycle_uses_views_and_clock_domains() {
        let a = node("a");
        let b = node("b");
        let active_set = active(&["a", "b"]);
        let mut state = ControlState::new(a.clone(), t(100));

        assert!(state.can_execute(&a, t(99)));
        assert!(!state.can_execute(&a, t(100)));
        assert!(!state.can_execute(&b, t(50)));

        let observed = view(&state);
        state
            .begin_handoff(&a, &b, &active_set, &observed, t(50))
            .unwrap();
        // Draining: the old owner no longer executes.
        assert!(!state.can_execute(&a, t(50)));
        assert_eq!(state.handoff().unwrap().stage, HandoffStage::Draining);

        state.finish_drain(&a).unwrap();
        assert_eq!(state.handoff().unwrap().stage, HandoffStage::Frozen);
        state.stage_bundle(&b).unwrap();
        assert_eq!(state.handoff().unwrap().stage, HandoffStage::Staged);

        // Commit uses the target's linearizable view and control-plane time
        // (which may differ from the target's local clock).
        let target_view = view(&state);
        let committed = state
            .commit_handoff(&active_set, &target_view, t(60), 30)
            .unwrap();
        assert_eq!(committed.owner, b);
        assert_eq!(committed.epoch, ep(2));
        assert_eq!(committed.lease_until, t(90));
        assert!(
            !state.can_execute(&b, t(61)),
            "not executable before activation"
        );

        let observed_post = view(&state);
        state.activate(&b, &observed_post, t(61)).unwrap();
        assert!(state.is_running_normally());
        assert!(state.can_execute(&b, t(61)));
        assert!(!state.can_execute(&b, t(90)));
        assert!(!state.can_execute(&a, t(61)));
    }

    #[test]
    fn commit_requires_staged_view_active_members_and_nonzero_ttl() {
        let a = node("a");
        let b = node("b");
        let c = node("c");
        let active_set = active(&["a", "b"]);
        let mut state = ControlState::new(a.clone(), t(100));
        let observed_initial = view(&state);
        state
            .begin_handoff(&a, &b, &active_set, &observed_initial, t(50))
            .unwrap();

        let observed = view(&state);
        assert!(matches!(
            state.commit_handoff(&active_set, &observed, t(60), 30),
            Err(ControlError::InvalidHandoffStage {
                expected: "staged",
                ..
            })
        ));
        state.finish_drain(&a).unwrap();
        state.stage_bundle(&b).unwrap();
        assert!(matches!(
            state.stage_bundle(&c),
            Err(ControlError::HandoffNodeMismatch { .. })
        ));

        let observed = view(&state);
        assert_eq!(
            state.commit_handoff(&active_set, &observed, t(60), 0),
            Err(ControlError::ZeroLeaseTtl)
        );
        let mut stale = observed.clone();
        stale.lease_until = t(99);
        assert_eq!(
            state.commit_handoff(&active_set, &stale, t(60), 30),
            Err(ControlError::StaleControlView)
        );
        let without_b = active(&["a"]);
        assert!(matches!(
            state.commit_handoff(&without_b, &observed, t(60), 30),
            Err(ControlError::NotActiveMember(_))
        ));

        let committed = state
            .commit_handoff(&active_set, &observed, t(60), 30)
            .unwrap();
        assert_eq!(committed.epoch, ep(2));
        assert_eq!(state.committed().owner, b);

        // A duplicate commit cannot change owner again.
        assert!(
            state
                .commit_handoff(&active_set, &observed, t(70), 30)
                .is_err()
        );
        assert!(state.activate(&c, &view(&state), t(71)).is_err());
        assert!(state.activate(&b, &view(&state), t(71)).is_ok());
    }

    #[test]
    fn activate_requires_post_commit_view_and_valid_lease() {
        let a = node("a");
        let b = node("b");
        let active_set = active(&["a", "b"]);
        let mut state = ControlState::new(a.clone(), t(100));
        let observed = view(&state);
        state
            .begin_handoff(&a, &b, &active_set, &observed, t(50))
            .unwrap();
        state.finish_drain(&a).unwrap();
        state.stage_bundle(&b).unwrap();
        let observed = view(&state);
        state
            .commit_handoff(&active_set, &observed, t(60), 30)
            .unwrap();

        // The pre-commit view is stale for activation.
        assert_eq!(
            state.activate(&b, &observed, t(61)),
            Err(ControlError::StaleControlView)
        );
        // Lease expires at local 90.
        let post = view(&state);
        assert!(matches!(
            state.activate(&b, &post, t(90)),
            Err(ControlError::LeaseExpired { .. })
        ));
        assert!(state.activate(&b, &post, t(89)).is_ok());
    }

    #[test]
    fn abort_requires_linearizable_view_matching_owner_epoch_and_lease() {
        let a = node("a");
        let b = node("b");
        let active_set = active(&["a", "b"]);
        let mut state = ControlState::new(a.clone(), t(100));
        let observed = view(&state);
        state
            .begin_handoff(&a, &b, &active_set, &observed, t(50))
            .unwrap();
        state.finish_drain(&a).unwrap();

        let mut stale = state.committed().clone();
        stale.epoch = ep(2);
        assert_eq!(
            state.abort_before_commit(&stale),
            Err(ControlError::StaleControlView)
        );
        let mut stale_lease = state.committed().clone();
        stale_lease.lease_until = t(200);
        assert_eq!(
            state.abort_before_commit(&stale_lease),
            Err(ControlError::StaleControlView)
        );
        assert_eq!(state.handoff().unwrap().stage, HandoffStage::Frozen);

        let observed = view(&state);
        state.abort_before_commit(&observed).unwrap();
        assert!(state.is_running_normally());
        assert!(state.can_execute(&a, t(51)));

        // After Commit, abort is impossible even with the old view.
        let mut state = ControlState::new(a.clone(), t(100));
        let observed = view(&state);
        state
            .begin_handoff(&a, &b, &active_set, &observed, t(50))
            .unwrap();
        state.finish_drain(&a).unwrap();
        state.stage_bundle(&b).unwrap();
        let observed = view(&state);
        state
            .commit_handoff(&active_set, &observed, t(60), 30)
            .unwrap();
        let old_view = CommittedControl {
            owner: a.clone(),
            epoch: Epoch::INITIAL,
            lease_until: t(100),
        };
        assert!(matches!(
            state.abort_before_commit(&old_view),
            Err(ControlError::InvalidHandoffStage {
                expected: "draining, frozen, or staged",
                ..
            })
        ));
    }

    #[test]
    fn force_takeover_recovers_committed_handoff_and_guards() {
        let a = node("a");
        let b = node("b");
        let c = node("c");
        let active_set = active(&["a", "b", "c"]);
        let mut state = ControlState::new(a.clone(), t(100));

        // No handoff in progress at all.
        let observed = view(&state);
        assert_eq!(
            state.force_takeover(&a, &active_set, &observed, t(200), 30),
            Err(ControlError::NoHandoff)
        );

        // A pre-Commit handoff is not a forced release: the source can still
        // abort and resume.
        let observed = view(&state);
        state
            .begin_handoff(&a, &b, &active_set, &observed, t(50))
            .unwrap();
        let observed = view(&state);
        assert_eq!(
            state.force_takeover(&a, &active_set, &observed, t(200), 30),
            Err(ControlError::InvalidHandoffStage {
                expected: "committed",
                actual: HandoffStage::Draining,
            })
        );

        state.finish_drain(&a).unwrap();
        state.stage_bundle(&b).unwrap();
        let observed = view(&state);
        state
            .commit_handoff(&active_set, &observed, t(60), 30)
            .unwrap();

        // TTL must be positive.
        let observed = view(&state);
        assert_eq!(
            state.force_takeover(&a, &active_set, &observed, t(200), 0),
            Err(ControlError::ZeroLeaseTtl)
        );
        // The observed view must be the linearizable committed state.
        let mut stale = observed.clone();
        stale.lease_until = t(1);
        assert_eq!(
            state.force_takeover(&a, &active_set, &stale, t(200), 30),
            Err(ControlError::StaleControlView)
        );
        // The new owner must be an Active member.
        let without_c = active(&["a", "b"]);
        assert_eq!(
            state.force_takeover(&c, &without_c, &observed, t(200), 30),
            Err(ControlError::NotActiveMember(c.clone()))
        );

        // Success: no lease guard, so a long-expired lease does not block the
        // recovery. The epoch advances to fence the lost target.
        let committed = state
            .force_takeover(&a, &active_set, &observed, t(200), 30)
            .unwrap();
        assert_eq!(committed.owner, a);
        assert_eq!(committed.epoch, ep(3));
        assert_eq!(committed.lease_until, t(230));
        assert!(state.is_running_normally());
        assert!(state.can_execute(&a, t(229)));
        assert!(!state.can_execute(&b, t(229)), "lost target is fenced");
    }

    #[test]
    fn takeover_after_expiry_plus_double_skew_increments_epoch() {
        let a = node("a");
        let b = node("b");
        let outsider = node("c");
        let active_set = active(&["a", "b"]);
        let mut state = ControlState::new(a.clone(), t(100));
        let observed = view(&state);

        assert_eq!(
            state.takeover(&b, &active_set, &observed, clocks(119, 119), 50),
            Err(ControlError::TakeoverTooEarly {
                local_now: t(119),
                lease_until: t(100),
                max_skew_micros: SKEW,
            })
        );
        assert!(matches!(
            state.takeover(&outsider, &active_set, &observed, clocks(200, 200), 50),
            Err(ControlError::NotActiveMember(_))
        ));
        assert!(matches!(
            state.takeover(&a, &active_set, &observed, clocks(200, 200), 50),
            Err(ControlError::AlreadyOwner(_))
        ));
        // local_now may be ahead of control_now; new lease uses control_now.
        let committed = state
            .takeover(&b, &active_set, &observed, clocks(125, 120), 50)
            .unwrap();
        assert_eq!(committed.owner, b);
        assert_eq!(committed.epoch, ep(2));
        assert_eq!(committed.lease_until, t(170));
        assert!(state.can_execute(&b, t(169)));
        assert!(!state.can_execute(&a, t(120)));
    }

    #[test]
    fn takeover_is_blocked_during_handoff_and_requires_stale_free_view() {
        let a = node("a");
        let b = node("b");
        let active_set = active(&["a", "b"]);
        let mut state = ControlState::new(a.clone(), t(100));
        let observed = view(&state);
        state
            .begin_handoff(&a, &b, &active_set, &observed, t(50))
            .unwrap();
        let observed = view(&state);
        assert!(matches!(
            state.takeover(&b, &active_set, &observed, clocks(500, 500), 50),
            Err(ControlError::HandoffInProgress { .. })
        ));
    }

    #[test]
    fn renew_lease_requires_view_owner_active_and_no_handoff() {
        let a = node("a");
        let b = node("b");
        let active_set = active(&["a", "b"]);
        let mut state = ControlState::new(a.clone(), t(100));
        let observed = view(&state);
        assert_eq!(
            state.renew_lease(&a, &active_set, &observed, t(50), 0),
            Err(ControlError::ZeroLeaseTtl)
        );
        assert!(matches!(
            state.renew_lease(&b, &active_set, &observed, t(50), 30),
            Err(ControlError::NotOwner { .. })
        ));
        let mut stale = observed.clone();
        stale.epoch = ep(2);
        assert_eq!(
            state.renew_lease(&a, &active_set, &stale, t(50), 30),
            Err(ControlError::StaleControlView)
        );
        assert!(matches!(
            state.renew_lease(&a, &active(&["b"]), &observed, t(50), 30),
            Err(ControlError::NotActiveMember(_))
        ));
        let committed = state
            .renew_lease(&a, &active_set, &observed, t(50), 60)
            .unwrap();
        assert_eq!(committed.lease_until, t(110));
        assert_eq!(committed.epoch, Epoch::INITIAL);

        let observed = view(&state);
        state
            .begin_handoff(&a, &b, &active_set, &observed, t(55))
            .unwrap();
        let observed = view(&state);
        assert!(matches!(
            state.renew_lease(&a, &active_set, &observed, t(56), 30),
            Err(ControlError::HandoffInProgress { .. })
        ));
    }

    #[test]
    fn begin_handoff_rejects_stale_lease_view_and_invalid_nodes() {
        let a = node("a");
        let b = node("b");
        let active_set = active(&["a", "b"]);
        let mut state = ControlState::new(a.clone(), t(100));
        let observed = view(&state);

        // Lease expired at local 100 (no implicit skew extension).
        assert!(matches!(
            state.begin_handoff(&a, &b, &active_set, &observed, t(100)),
            Err(ControlError::LeaseExpired { .. })
        ));
        assert!(matches!(
            state.begin_handoff(&a, &a, &active_set, &observed, t(50)),
            Err(ControlError::SameNode)
        ));
        assert!(matches!(
            state.begin_handoff(&b, &a, &active_set, &observed, t(50)),
            Err(ControlError::NotOwner { .. })
        ));
        let mut stale = observed.clone();
        stale.owner = b.clone();
        assert_eq!(
            state.begin_handoff(&a, &b, &active_set, &stale, t(50)),
            Err(ControlError::StaleControlView)
        );
        state
            .begin_handoff(&a, &b, &active_set, &observed, t(99))
            .unwrap();
        let observed = view(&state);
        assert!(matches!(
            state.begin_handoff(&a, &b, &active_set, &observed, t(50)),
            Err(ControlError::HandoffInProgress { .. })
        ));
    }

    #[test]
    fn active_membership_guards() {
        assert_eq!(
            ActiveMembership::new(std::iter::empty()),
            Err(ControlError::MembershipEmpty)
        );
        let a = node("a");
        let b = node("b");
        let mut members = active(&["a", "b"]);
        assert!(matches!(
            members.remove(&a, &a),
            Err(ControlError::CannotRemoveOwner(_))
        ));
        assert!(matches!(
            members.remove(&node("c"), &a),
            Err(ControlError::NotActiveMember(_))
        ));
        members.remove(&b, &a).unwrap();
        assert!(!members.contains(&b));
        assert!(matches!(
            members.add(a.clone()),
            Err(ControlError::MemberAlreadyPresent(_))
        ));
        members.add(b.clone()).unwrap();
        assert!(members.contains(&b));
        assert!(matches!(
            members.remove(&b, &b),
            Err(ControlError::CannotRemoveOwner(_))
        ));
    }

    #[test]
    fn epoch_and_membership_deserialization_validates_invariants() {
        assert_eq!(Epoch::new(0), Err(ControlError::InvalidEpoch));
        assert!(
            serde_json::from_str::<Epoch>("0")
                .unwrap_err()
                .to_string()
                .contains("epoch must be greater than zero")
        );
        assert_eq!(serde_json::from_str::<Epoch>("2").unwrap(), ep(2));
        assert!(serde_json::from_str::<ActiveMembership>("[]").is_err());
        let roundtrip: ActiveMembership = serde_json::from_str(r#"["node-a"]"#).unwrap();
        assert!(roundtrip.contains(&node("node-a")));
    }

    #[test]
    fn control_state_deserialization_rejects_inconsistent_handoff() {
        let state = {
            let a = node("a");
            let b = node("b");
            let active_set = active(&["a", "b"]);
            let mut state = ControlState::new(a.clone(), t(100));
            let observed = view(&state);
            state
                .begin_handoff(&a, &b, &active_set, &observed, t(50))
                .unwrap();
            state
        };
        let json = serde_json::to_value(&state).unwrap();
        assert_eq!(serde_json::from_value::<ControlState>(json).unwrap(), state);

        let bad = serde_json::json!({
            "committed": {"owner": "node-b", "epoch": 1, "lease_until": 100},
            "handoff": {"from": "node-a", "to": "node-b", "stage": "frozen"}
        });
        assert!(serde_json::from_value::<ControlState>(bad).is_err());

        let same_node = serde_json::json!({
            "committed": {"owner": "node-a", "epoch": 1, "lease_until": 100},
            "handoff": {"from": "node-a", "to": "node-a", "stage": "draining"}
        });
        assert!(serde_json::from_value::<ControlState>(same_node).is_err());

        let committed_without_epoch_bump = serde_json::json!({
            "committed": {"owner": "node-b", "epoch": 1, "lease_until": 100},
            "handoff": {"from": "node-a", "to": "node-b", "stage": "committed"}
        });
        assert!(serde_json::from_value::<ControlState>(committed_without_epoch_bump).is_err());
    }

    #[test]
    fn epoch_overflow_is_an_error() {
        assert_eq!(
            Epoch::new(u64::MAX).unwrap().next(),
            Err(ControlError::EpochOverflow)
        );
    }
}
