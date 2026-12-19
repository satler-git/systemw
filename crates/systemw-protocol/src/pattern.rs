//! HTTP outgoing URL pattern grammar (systemw.md §3.3, §5.7).
//!
//! This module only validates and compares declarative patterns. Actual URL
//! normalization, DNS resolution, IP checks, and transport policy are enforced
//! by `systemw-runtime` at request time.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Allowed URL schemes for outgoing HTTP patterns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum HttpScheme {
    /// Plain HTTP, only allowed for `*.systemw.internal` destinations.
    Http,
    /// HTTPS, required for all external destinations.
    Https,
}

impl HttpScheme {
    /// Canonical scheme name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    /// Default port for the scheme.
    pub const fn default_port(self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }
}

/// Syntax error for a declarative HTTP URL pattern.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid HTTP URL pattern `{pattern}`: {reason}")]
pub struct PatternError {
    /// Original pattern text.
    pub pattern: String,
    /// Human-readable reason.
    pub reason: String,
}

fn err(pattern: &str, reason: impl Into<String>) -> PatternError {
    PatternError {
        pattern: pattern.to_owned(),
        reason: reason.into(),
    }
}

/// Parsed `scheme://host[:port]/path` allowlist pattern.
///
/// Rules enforced here:
/// - scheme is `https`, or `http` only for `*.systemw.internal` hosts
/// - no userinfo, no query/fragment, no whitespace/control characters
/// - lowercase DNS host, optional non-zero numeric port
/// - path starts with `/` and is already canonical: no `.`/`..` segments, no
///   empty segments (`//`), no percent-encoding or backslash; allowed path
///   bytes are RFC 3986 `pchar` without `%` plus `/`
/// - `*` is allowed only as the complete final path segment (`/*`)
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct HttpUrlPattern {
    scheme: HttpScheme,
    host: String,
    port: Option<u16>,
    path: String,
}

impl HttpUrlPattern {
    /// Parses and validates a pattern.
    pub fn parse(pattern: &str) -> Result<Self, PatternError> {
        if pattern.is_empty() {
            return Err(err(pattern, "pattern is empty"));
        }
        if pattern
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return Err(err(
                pattern,
                "must not contain whitespace or control characters",
            ));
        }
        if pattern.contains('?') || pattern.contains('#') {
            return Err(err(
                pattern,
                "query and fragment components are not allowed",
            ));
        }
        let (scheme_text, rest) = pattern
            .split_once("://")
            .ok_or_else(|| err(pattern, "expected `scheme://host/path`"))?;
        let scheme = match scheme_text {
            "https" => HttpScheme::Https,
            "http" => HttpScheme::Http,
            other => {
                return Err(err(
                    pattern,
                    format!("unsupported scheme `{other}` (expected `https` or `http`)"),
                ));
            }
        };
        let (authority, path_tail) = rest
            .split_once('/')
            .ok_or_else(|| err(pattern, "path is required and must start with `/`"))?;
        let path = format!("/{path_tail}");
        if authority.is_empty() {
            return Err(err(pattern, "host is empty"));
        }
        if authority.contains('@') {
            return Err(err(pattern, "userinfo is not allowed"));
        }

        let (host, port) = match authority.rsplit_once(':') {
            Some((host, port_text)) => {
                if host.contains(':') {
                    return Err(err(pattern, "IPv6 literals are not supported here"));
                }
                let port = port_text
                    .parse::<u16>()
                    .map_err(|_| err(pattern, "port must be a number between 1 and 65535"))?;
                if port == 0 {
                    return Err(err(pattern, "port 0 is not allowed"));
                }
                (host, Some(port))
            }
            None => (authority, None),
        };
        validate_hostname(host).map_err(|reason| err(pattern, reason))?;

        if scheme == HttpScheme::Http
            && !(host == "systemw.internal" || host.ends_with(".systemw.internal"))
        {
            return Err(err(
                pattern,
                "plain http is only allowed for `*.systemw.internal` hosts",
            ));
        }

        validate_pattern_path(pattern, &path)?;

        Ok(Self {
            scheme,
            host: host.to_owned(),
            port,
            path,
        })
    }

    /// Parsed scheme.
    pub fn scheme(&self) -> HttpScheme {
        self.scheme
    }

    /// Normalized lowercase host (without port).
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Explicit port, if present in the pattern.
    pub fn port(&self) -> Option<u16> {
        self.port
    }

    /// Port after applying the scheme default.
    pub fn effective_port(&self) -> u16 {
        self.port.unwrap_or(self.scheme.default_port())
    }

    /// Path component, starting with `/`, possibly ending with `*`.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// True when this pattern permits a subset of the requests allowed by
    /// `broader` (used for Instance narrowing and Secret header host checks).
    ///
    /// Comparison is syntactic on the already-validated pattern grammar.
    /// Because [`HttpUrlPattern::parse`] rejects non-canonical paths, prefix
    /// comparison is equivalent to segment-prefix containment.
    pub fn narrower_or_equal(&self, broader: &Self) -> bool {
        if self.scheme != broader.scheme
            || self.host != broader.host
            || self.effective_port() != broader.effective_port()
        {
            return false;
        }
        match broader.path.strip_suffix('*') {
            Some(broader_prefix) => match self.path.strip_suffix('*') {
                Some(self_prefix) => self_prefix.starts_with(broader_prefix),
                None => self.path.starts_with(broader_prefix),
            },
            None => !self.path.ends_with('*') && self.path == broader.path,
        }
    }
}

/// Validates the canonical path grammar (see type-level docs).
fn validate_pattern_path(pattern: &str, path: &str) -> Result<(), PatternError> {
    if !path.starts_with('/') {
        return Err(err(pattern, "path must start with `/`"));
    }
    let without_wildcard = match path.strip_suffix('*') {
        Some(prefix) => {
            if !prefix.ends_with('/') {
                return Err(err(
                    pattern,
                    "wildcard `*` must be a complete final path segment (`/*`)",
                ));
            }
            prefix
        }
        None => path,
    };
    let core = without_wildcard
        .strip_suffix('/')
        .unwrap_or(without_wildcard);
    for segment in core.split('/').skip(1) {
        if segment.is_empty() {
            return Err(err(pattern, "path must not contain empty segments (`//`)"));
        }
        if segment == "." || segment == ".." {
            return Err(err(
                pattern,
                "dot path segments are not allowed; patterns must be canonical",
            ));
        }
        if !segment.bytes().all(is_pattern_path_byte) {
            return Err(err(
                pattern,
                "path contains characters outside the canonical pattern set (percent-encoding, `*`, backslash, and non-ASCII are not allowed)",
            ));
        }
    }
    Ok(())
}

fn is_pattern_path_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'-' | b'.'
                | b'_'
                | b'~'
                | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'@'
        )
}

impl fmt::Display for HttpUrlPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}", self.scheme.as_str(), self.host)?;
        if let Some(port) = self.port {
            write!(f, ":{port}")?;
        }
        f.write_str(&self.path)
    }
}

/// Validates a lowercase DNS hostname for patterns and secret-header hosts.
pub fn validate_hostname(host: &str) -> Result<(), String> {
    if host.is_empty() {
        return Err("host is empty".to_owned());
    }
    if host.len() > 253 {
        return Err("host exceeds 253 bytes".to_owned());
    }
    if host != host.to_ascii_lowercase() {
        return Err("host must be lowercase".to_owned());
    }
    if host.ends_with('.') {
        return Err("host must not end with a trailing dot".to_owned());
    }
    if host.parse::<std::net::Ipv4Addr>().is_ok() {
        return Err("IP literals are not valid DNS hosts".to_owned());
    }
    for label in host.split('.') {
        if label.is_empty() {
            return Err("host contains an empty label".to_owned());
        }
        if label.len() > 63 {
            return Err("host label exceeds 63 bytes".to_owned());
        }
        let bytes = label.as_bytes();
        if !bytes[0].is_ascii_alphanumeric() || !bytes[bytes.len() - 1].is_ascii_alphanumeric() {
            return Err("host labels must start and end with an ASCII letter or digit".to_owned());
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        {
            return Err(
                "host may only contain lowercase ASCII letters, digits, '-' and '.'".to_owned(),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_patterns() {
        let p = HttpUrlPattern::parse("https://api.openai.com/v1/*").unwrap();
        assert_eq!(p.scheme(), HttpScheme::Https);
        assert_eq!(p.host(), "api.openai.com");
        assert_eq!(p.port(), None);
        assert_eq!(p.effective_port(), 443);
        assert_eq!(p.path(), "/v1/*");
        assert_eq!(p.to_string(), "https://api.openai.com/v1/*");

        let internal = HttpUrlPattern::parse("http://llm-gateway.systemw.internal/*").unwrap();
        assert_eq!(internal.scheme(), HttpScheme::Http);
        assert_eq!(internal.effective_port(), 80);

        let explicit = HttpUrlPattern::parse("https://api.example.com:8443/").unwrap();
        assert_eq!(explicit.effective_port(), 8443);
    }

    #[test]
    fn rejects_invalid_patterns() {
        for bad in [
            "",
            "https://api.example.com",
            "https://api.example.com/v1?x=1",
            "https://api.example.com/v1#frag",
            "ftp://api.example.com/*",
            "https://user:pass@api.example.com/*",
            "https://*.*.example.com/*",
            "https://api.example.com/v1/*/x",
            "https://api.example.com/v1*",
            "https://Api.Example.com/*",
            "https://api.example.com:0/*",
            "https://api.example.com:70000/*",
            "http://api.openai.com/*",
            "https://api.example.com/a b",
            "http://localhost/*",
            "https://api.example.com./*",
            "https://api.example.com/v1/../admin/*",
            "https://api.example.com/v1/./admin/*",
            "https://api.example.com/%2e%2e/admin/*",
            "https://api.example.com/v1/%2f/x",
            "https://api.example.com/v1\\admin/*",
            "https://api.example.com/v1//admin/*",
            "https://api.example.com/v1/chat*",
        ] {
            assert!(
                HttpUrlPattern::parse(bad).is_err(),
                "pattern should be rejected: {bad}"
            );
        }
    }

    #[test]
    fn narrowing_checks_scheme_host_port_and_path() {
        let broad = HttpUrlPattern::parse("https://api.openai.com/v1/*").unwrap();
        let narrow = HttpUrlPattern::parse("https://api.openai.com/v1/chat/*").unwrap();
        let exact = HttpUrlPattern::parse("https://api.openai.com/v1/chat").unwrap();
        let other_host = HttpUrlPattern::parse("https://evil.example/v1/*").unwrap();
        let other_port = HttpUrlPattern::parse("https://api.openai.com:8443/v1/*").unwrap();
        let broader_path = HttpUrlPattern::parse("https://api.openai.com/*").unwrap();

        assert!(narrow.narrower_or_equal(&broad));
        assert!(exact.narrower_or_equal(&broad));
        assert!(!other_host.narrower_or_equal(&broad));
        assert!(!other_port.narrower_or_equal(&broad));
        assert!(!broader_path.narrower_or_equal(&broad));
        assert!(!broad.narrower_or_equal(&narrow));

        // Default port equals explicitly spelled default port.
        let default_explicit = HttpUrlPattern::parse("https://api.openai.com:443/v1/*").unwrap();
        assert!(default_explicit.narrower_or_equal(&broad));
    }

    #[test]
    fn exact_patterns_only_cover_the_same_exact_path() {
        let exact = HttpUrlPattern::parse("https://api.example.com/v1/chat").unwrap();
        let same = HttpUrlPattern::parse("https://api.example.com/v1/chat").unwrap();
        let wildcard = HttpUrlPattern::parse("https://api.example.com/v1/*").unwrap();
        assert!(same.narrower_or_equal(&exact));
        assert!(!wildcard.narrower_or_equal(&exact));
    }
}
