//! Wire and configuration contracts for `systemw`.
//!
//! - [`manifest`]: `systemw-app.toml` and `instance.toml` schemas + static validation.
//! - [`admin`]: local management API DTOs and newline-delimited JSON framing.
//! - [`pattern`]: HTTP URL pattern grammar shared with runtime allowlist checks.
//!
//! Cluster wire DTOs (Iroh/OpenRaft control RPCs and State Bundle envelopes)
//! will be added here in Phase 3 once the protocol framing is specified.

pub mod admin;
pub mod capability;
pub mod digest;
pub mod manifest;
pub mod pattern;
pub mod wit;

pub use capability::{
    ApprovalDiff, CapabilityEntry, EffectiveCapabilities, SecretHeaderCapability,
};
pub use digest::{BlobId, ContentDigest, DigestError, compute_revision_id};
pub use manifest::{
    AppManifest, InstanceManifest, ManifestError, ValidationError, parse_app_manifest,
    parse_instance_manifest, validate_instance_against_app,
};
pub use wit::{
    WitContract, WitInterfaceRef, WitParseError, WitPolicy, WitPolicyError, validate_component_wit,
};
