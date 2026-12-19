//! Node kinds used for trigger placement (systemw.md §3.4).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Coarse node type derived from the host platform.
///
/// `node_types` in trigger definitions list these values; they are never
/// individual node identities.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeType {
    /// Linux host (PC, server, etc.).
    Linux,
    /// Android device.
    Android,
}

impl NodeType {
    /// Canonical lowercase name used in TOML and logs.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Linux => "linux",
            Self::Android => "android",
        }
    }

    /// Parses a node type name.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "linux" => Some(Self::Linux),
            "android" => Some(Self::Android),
            _ => None,
        }
    }
}

impl fmt::Display for NodeType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NodeType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).ok_or_else(|| format!("unknown node type `{s}`"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_type_names_roundtrip() {
        assert_eq!(NodeType::Linux.as_str(), "linux");
        assert_eq!(NodeType::Android.as_str(), "android");
        assert_eq!(NodeType::parse("linux"), Some(NodeType::Linux));
        assert_eq!(NodeType::parse("macos"), None);
    }
}
