//! Validated identifiers used across the control plane, protocol, and store.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

const SHORT_NAME_MAX_BYTES: usize = 63;
const NODE_ID_MAX_BYTES: usize = 128;

/// Error produced when an identifier fails its grammar.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {kind} '{value}': {reason}")]
pub struct IdError {
    /// Identifier kind (for diagnostics).
    pub kind: &'static str,
    /// Rejected input.
    pub value: String,
    /// Human-readable reason.
    pub reason: &'static str,
}

impl IdError {
    fn new(kind: &'static str, value: &str, reason: &'static str) -> Self {
        Self {
            kind,
            value: value.to_owned(),
            reason,
        }
    }
}

/// Validates the shared `[a-z][a-z0-9-]{0,62}` grammar used for App, Instance,
/// trigger, and Extension names (systemw.md §3.3, §3.4, §4.3).
fn check_short_name(kind: &'static str, value: &str) -> Result<(), IdError> {
    let bytes = value.as_bytes();
    if bytes.is_empty() {
        return Err(IdError::new(kind, value, "must not be empty"));
    }
    if bytes.len() > SHORT_NAME_MAX_BYTES {
        return Err(IdError::new(
            kind,
            value,
            "must be at most 63 ASCII characters",
        ));
    }
    if !bytes[0].is_ascii_lowercase() {
        return Err(IdError::new(
            kind,
            value,
            "must start with a lowercase ASCII letter",
        ));
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
    {
        return Err(IdError::new(
            kind,
            value,
            "may only contain lowercase ASCII letters, digits, and '-'",
        ));
    }
    Ok(())
}

macro_rules! short_name_id {
    ($(#[$meta:meta])* $name:ident, $kind:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String")]
        pub struct $name(String);

        impl $name {
            /// Parses and validates the identifier.
            pub fn parse(value: impl Into<String>) -> Result<Self, IdError> {
                let value = value.into();
                check_short_name($kind, &value)?;
                Ok(Self(value))
            }

            /// Returns the identifier as a string slice.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::parse(value)
            }
        }

        impl TryFrom<&str> for $name {
            type Error = IdError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::parse(value)
            }
        }

        impl FromStr for $name {
            type Err = IdError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::parse(s)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
    };
}

short_name_id!(
    /// Application template identifier (`[a-z][a-z0-9-]{0,62}`).
    AppId,
    "app id"
);
short_name_id!(
    /// Running instance identifier (`[a-z][a-z0-9-]{0,62}`).
    InstanceId,
    "instance id"
);
short_name_id!(
    /// Named trigger identifier (`[a-z][a-z0-9-]{0,62}`).
    TriggerName,
    "trigger name"
);
short_name_id!(
    /// Extension identifier (`[a-z][a-z0-9-]{0,62}`, e.g. `harmion`).
    ExtId,
    "extension id"
);

impl InstanceId {
    /// Virtual internal-mesh host for this instance.
    pub fn internal_host(&self) -> String {
        format!("{}.systemw.internal", self.0)
    }

    /// Loopback Surface origin host for this instance (`<instance>.localhost`).
    pub fn surface_host(&self) -> String {
        format!("{}.localhost", self.0)
    }
}

/// Identifier of a cluster node.
///
/// The transport-level node identity (public key / Node ID in Iroh terms) is
/// bound to this string by the cluster membership layer. This type only
/// guarantees a safe, bounded, printable identifier.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct NodeId(String);

impl NodeId {
    /// Parses and validates a node identifier.
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        let bytes = value.as_bytes();
        if bytes.is_empty() {
            return Err(IdError::new("node id", &value, "must not be empty"));
        }
        if bytes.len() > NODE_ID_MAX_BYTES {
            return Err(IdError::new(
                "node id",
                &value,
                "must be at most 128 ASCII characters",
            ));
        }
        if !bytes[0].is_ascii_alphanumeric() {
            return Err(IdError::new(
                "node id",
                &value,
                "must start with an ASCII letter or digit",
            ));
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
        {
            return Err(IdError::new(
                "node id",
                &value,
                "may only contain ASCII letters, digits, '.', '_', ':', and '-'",
            ));
        }
        Ok(Self(value))
    }

    /// Returns the identifier as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for NodeId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl TryFrom<&str> for NodeId {
    type Error = IdError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl FromStr for NodeId {
    type Err = IdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for NodeId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_names_follow_the_documented_grammar() {
        for valid in ["a", "llm-router", "mote-to-anki-2", "a0"] {
            assert!(AppId::parse(valid).is_ok(), "{valid} should be valid");
            let id = InstanceId::parse(valid).unwrap();
            assert_eq!(id.as_str(), valid);
        }
        assert!(AppId::parse("").is_err());
        assert!(AppId::parse("Uppercase").is_err());
        assert!(AppId::parse("0start").is_err());
        assert!(AppId::parse("-start").is_err());
        assert!(AppId::parse("under_score").is_err());
        assert!(AppId::parse("a".repeat(64)).is_err());
        assert!(AppId::parse("a".repeat(63)).is_ok());
    }

    #[test]
    fn instance_hosts_are_derived() {
        let id = InstanceId::parse("mote-summarizer").unwrap();
        assert_eq!(id.internal_host(), "mote-summarizer.systemw.internal");
        assert_eq!(id.surface_host(), "mote-summarizer.localhost");
    }

    #[test]
    fn node_ids_are_bounded_printable_identifiers() {
        assert!(NodeId::new("node-a").is_ok());
        assert!(NodeId::new("peer:abcd_123").is_ok());
        assert!(NodeId::new("").is_err());
        assert!(NodeId::new("-leading").is_err());
        assert!(NodeId::new("has space").is_err());
        assert!(NodeId::new("x".repeat(129)).is_err());
    }
}
