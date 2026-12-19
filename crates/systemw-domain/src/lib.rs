//! Pure, I/O-independent domain model for `systemw`.
//!
//! This crate is the bottom of the dependency graph. It must not depend on
//! Tokio, SQLite, Wasmtime, Iroh, or any other I/O or runtime crate. Everything
//! here is deterministic and directly unit-testable.

pub mod alarm;
pub mod bundle;
pub mod capability;
pub mod control;
pub mod id;
pub mod kv;
pub mod node;
pub mod policy;

pub use alarm::AlarmUpdate;
pub use bundle::StateBundle;
pub use capability::{CapabilityDiff, CapabilityRequirements};
pub use control::{
    ActiveMembership, ClockObservation, CommittedControl, ControlError, ControlState, Epoch,
    Handoff, HandoffStage, UnixMicros,
};
pub use id::{AppId, ExtId, IdError, InstanceId, NodeId, TriggerName};
pub use kv::{KvDelta, KvMutation};
pub use node::NodeType;
pub use policy::ConsistencyPolicy;
