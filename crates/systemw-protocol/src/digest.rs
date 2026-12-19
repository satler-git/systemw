//! Content digests and opaque blob identifiers used in manifests and the
//! management API contract.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Error produced when parsing a digest or blob identifier.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {kind} `{value}`: {reason}")]
pub struct DigestError {
    /// Identifier kind.
    pub kind: &'static str,
    /// Rejected value.
    pub value: String,
    /// Human-readable reason.
    pub reason: &'static str,
}

impl DigestError {
    fn new(kind: &'static str, value: &str, reason: &'static str) -> Self {
        Self {
            kind,
            value: value.to_owned(),
            reason,
        }
    }
}

/// Canonical content digest in `sha256:<64 lowercase hex>` form.
///
/// Used for App revision IDs, artifact digests, and capability fingerprints.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ContentDigest(String);

impl ContentDigest {
    /// Parses and validates a content digest.
    pub fn parse(value: impl Into<String>) -> Result<Self, DigestError> {
        let value = value.into();
        let Some(hex) = value.strip_prefix("sha256:") else {
            return Err(DigestError::new(
                "content digest",
                &value,
                "expected the `sha256:` prefix",
            ));
        };
        if hex.len() != 64 {
            return Err(DigestError::new(
                "content digest",
                &value,
                "expected exactly 64 hex characters after `sha256:`",
            ));
        }
        if !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(DigestError::new(
                "content digest",
                &value,
                "hex digits must be lowercase ASCII `0-9` or `a-f`",
            ));
        }
        Ok(Self(value))
    }

    /// Full `sha256:<hex>` string.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Algorithm name (`sha256`).
    pub fn algorithm(&self) -> &str {
        "sha256"
    }

    /// 64-character lowercase hex digest.
    pub fn hex(&self) -> &str {
        &self.0["sha256:".len()..]
    }
}

impl TryFrom<String> for ContentDigest {
    type Error = DigestError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl FromStr for ContentDigest {
    type Err = DigestError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for ContentDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for ContentDigest {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Opaque content-addressed blob locator in a node's artifact store.
///
/// Phase 1 uses a local content-addressed store; Phase 3 maps this to an
/// `iroh-blobs` hash. The value is restricted to safe printable characters.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct BlobId(String);

impl BlobId {
    /// Parses and validates a blob identifier.
    pub fn parse(value: impl Into<String>) -> Result<Self, DigestError> {
        let value = value.into();
        let bytes = value.as_bytes();
        if bytes.is_empty() || bytes.len() > 256 {
            return Err(DigestError::new(
                "blob id",
                &value,
                "must be between 1 and 256 bytes",
            ));
        }
        if !bytes[0].is_ascii_alphanumeric() {
            return Err(DigestError::new(
                "blob id",
                &value,
                "must start with an ASCII letter or digit",
            ));
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
        {
            return Err(DigestError::new(
                "blob id",
                &value,
                "may only contain ASCII letters, digits, '.', '_', ':', and '-'",
            ));
        }
        Ok(Self(value))
    }

    /// Identifier as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for BlobId {
    type Error = DigestError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl FromStr for BlobId {
    type Err = DigestError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for BlobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for BlobId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn digest_requires_canonical_sha256_form() {
        let digest = ContentDigest::parse(format!("sha256:{HEX}")).unwrap();
        assert_eq!(digest.algorithm(), "sha256");
        assert_eq!(digest.hex(), HEX);
        assert_eq!(digest.to_string(), format!("sha256:{HEX}"));

        for bad in [
            String::new(),
            format!("sha256:{}", &HEX[..63]),
            format!("sha256:{}", HEX.to_uppercase()),
            format!("sha256:g{HEX}"),
            format!("SHA256:{HEX}"),
            format!("blake3:{HEX}"),
            format!("sha256:{HEX}0"),
        ] {
            assert!(ContentDigest::parse(bad.clone()).is_err(), "accepted {bad}");
        }
    }

    #[test]
    fn app_revision_id_binds_manifest_and_artifacts() {
        let wasm = ContentDigest::parse(format!("sha256:{HEX}")).unwrap();
        let a = compute_revision_id("[app]\nid = \"a\"\n", &wasm, None);
        let b = compute_revision_id("[app]\nid = \"b\"\n", &wasm, None);
        assert_ne!(a, b);
        let assets = ContentDigest::parse(format!("sha256:{}", "f".repeat(64))).unwrap();
        assert_ne!(
            a,
            compute_revision_id("[app]\nid = \"a\"\n", &wasm, Some(&assets))
        );
        assert_eq!(a, compute_revision_id("[app]\nid = \"a\"\n", &wasm, None));
    }

    #[test]
    fn blob_ids_reject_unsafe_locators() {
        assert!(BlobId::parse("sha256:abc_-").is_ok());
        for bad in ["", "-lead", "has space", "../etc", "x/y", "x\ny"] {
            assert!(BlobId::parse(bad).is_err(), "accepted {bad}");
        }
    }
}

/// Domain separator for App revision identifiers.
pub const APP_REVISION_FORMAT: &[u8] = b"systemw-app-revision-v1";

/// Computes the immutable content-addressed revision identifier from the raw
/// App manifest, wasm digest, and optional assets digest.
pub fn compute_revision_id(
    manifest_toml: &str,
    wasm_digest: &ContentDigest,
    assets_digest: Option<&ContentDigest>,
) -> ContentDigest {
    let mut hasher = Sha256::new();
    hasher.update((APP_REVISION_FORMAT.len() as u64).to_be_bytes());
    hasher.update(APP_REVISION_FORMAT);
    hasher.update((manifest_toml.len() as u64).to_be_bytes());
    hasher.update(manifest_toml.as_bytes());
    let wasm = wasm_digest.as_str().as_bytes();
    hasher.update((wasm.len() as u64).to_be_bytes());
    hasher.update(wasm);
    match assets_digest {
        Some(digest) => {
            hasher.update(1u8.to_be_bytes());
            let assets = digest.as_str().as_bytes();
            hasher.update((assets.len() as u64).to_be_bytes());
            hasher.update(assets);
        }
        None => hasher.update(0u8.to_be_bytes()),
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        hex.push(HEX[(byte >> 4) as usize] as char);
        hex.push(HEX[(byte & 0x0f) as usize] as char);
    }
    ContentDigest::parse(format!("sha256:{hex}")).expect("sha256 digest is canonical")
}
