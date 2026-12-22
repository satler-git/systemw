//! Outgoing `wasi:http` policy: canonical URL normalization, allowlist
//! matching, DNS/IP SSRF checks, pinned transport, and host-controlled Secret
//! header injection (systemw.md §3.3, §5.7).
//!
//! Secret values are only held in host memory for the duration of an
//! invocation. They are never logged, returned to the guest, or included in
//! [`HttpEvent`].

use std::collections::BTreeSet;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use http::header::{HeaderName, HeaderValue};
use http_body_util::BodyExt;
use reqwest::redirect::Policy as RedirectPolicy;
use wasmtime_wasi_http::{Error as HttpError, WasiBody};

/// One host-controlled Secret header injection rule with the resolved secret
/// value. `hosts` is the sorted set of eligible HTTPS destination hosts.
#[derive(Clone)]
pub struct SecretHeaderRule {
    /// Secret value (never logged or returned to the guest).
    pub secret_value: String,
    /// Lowercase HTTP header name.
    pub header: String,
    /// Header template containing `{secret}` exactly once.
    pub template: String,
    /// Eligible destination hosts (lowercase DNS names).
    pub hosts: BTreeSet<String>,
}

impl std::fmt::Debug for SecretHeaderRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretHeaderRule")
            .field("secret_value", &"<redacted>")
            .field("header", &self.header)
            .field("template", &self.template)
            .field("hosts", &self.hosts)
            .finish()
    }
}

/// Timeouts applied to outgoing requests.
#[derive(Debug, Clone, Copy)]
pub struct HttpTimeouts {
    /// TCP/TLS connect timeout.
    pub connect: Duration,
    /// Total request timeout.
    pub total: Duration,
}

impl Default for HttpTimeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(10),
            total: Duration::from_secs(30),
        }
    }
}

/// Effective outgoing HTTP policy for one instance invocation.
#[derive(Debug, Clone, Default)]
pub struct OutgoingHttpPolicy {
    patterns: Vec<AllowPattern>,
    secret_headers: Vec<SecretHeaderRule>,
    timeouts: HttpTimeouts,
    lease_fence: Option<Arc<LeaseFence>>,
}

/// Live ownership-lease deadline shared with the node's lease keeper.
/// External HTTP I/O is refused once the local clock reaches the deadline.
#[derive(Debug)]
pub struct LeaseFence {
    deadline_micros: AtomicU64,
}

impl LeaseFence {
    /// Creates a fence that is live while `local_now < deadline`.
    pub fn new(deadline: systemw_domain::UnixMicros) -> Self {
        Self {
            deadline_micros: AtomicU64::new(deadline.get()),
        }
    }

    /// Updates the fence after a successful lease renewal.
    pub fn update(&self, deadline: systemw_domain::UnixMicros) {
        self.deadline_micros.store(deadline.get(), Ordering::SeqCst);
    }

    /// True while the local clock is inside the committed lease.
    pub fn is_live(&self) -> bool {
        self.is_live_at(SystemTime::now())
    }

    fn is_live_at(&self, time: SystemTime) -> bool {
        crate::host::unix_micros_at(time) < self.deadline_micros.load(Ordering::SeqCst)
    }
}

impl OutgoingHttpPolicy {
    /// Builds a policy from canonical allowlist patterns (as validated by the
    /// manifest parser) and resolved Secret header rules.
    pub fn new(
        patterns: Vec<String>,
        secret_headers: Vec<SecretHeaderRule>,
    ) -> Result<Self, String> {
        let mut parsed = Vec::with_capacity(patterns.len());
        for raw in patterns {
            parsed.push(AllowPattern::parse(&raw)?);
        }
        Ok(Self {
            patterns: parsed,
            secret_headers,
            timeouts: HttpTimeouts::default(),
            lease_fence: None,
        })
    }

    /// Overrides request timeouts (primarily for tests).
    pub fn with_timeouts(mut self, timeouts: HttpTimeouts) -> Self {
        self.timeouts = timeouts;
        self
    }

    /// Attaches a live lease fence; external I/O is refused at expiry.
    pub fn with_lease_fence(mut self, fence: Arc<LeaseFence>) -> Self {
        self.lease_fence = Some(fence);
        self
    }

    fn lease_expired(&self) -> bool {
        self.lease_fence
            .as_ref()
            .is_some_and(|fence| !fence.is_live())
    }

    /// True when at least one outgoing pattern is allowed.
    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }

    /// Canonical patterns in policy order (for diagnostics/tests).
    pub fn patterns(&self) -> Vec<String> {
        self.patterns.iter().map(ToString::to_string).collect()
    }

    fn allows(&self, url: &NormalizedUrl) -> bool {
        self.patterns.iter().any(|pattern| pattern.allows(url))
    }
}

/// Loggable audit event for an outgoing HTTP attempt. Never contains secret
/// values or header values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpEvent {
    /// Normalized URL (or raw URI when normalization failed), without
    /// credentials.
    pub url: String,
    /// Whether the request was permitted and attempted.
    pub allowed: bool,
    /// Lowercase names of headers injected by the host.
    pub injected_headers: Vec<String>,
    /// Response status when a response was received.
    pub status: Option<u16>,
    /// Rejection or transport failure reason (no secrets).
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scheme {
    Http,
    Https,
}

impl Scheme {
    fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }
    fn default_port(self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AllowPattern {
    scheme: Scheme,
    host: String,
    port: u16,
    path: String,
}

impl AllowPattern {
    fn parse(raw: &str) -> Result<Self, String> {
        if raw.is_empty()
            || raw
                .bytes()
                .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        {
            return Err(format!("invalid HTTP pattern `{raw}`"));
        }
        if raw.contains('?') || raw.contains('#') {
            return Err(format!(
                "pattern `{raw}` must not contain query or fragment"
            ));
        }
        let (scheme_text, rest) = raw
            .split_once("://")
            .ok_or_else(|| format!("invalid HTTP pattern `{raw}`"))?;
        let scheme = match scheme_text {
            "https" => Scheme::Https,
            "http" => Scheme::Http,
            _ => return Err(format!("unsupported scheme in pattern `{raw}`")),
        };
        let (authority, path_tail) = rest
            .split_once('/')
            .ok_or_else(|| format!("pattern `{raw}` requires a path"))?;
        if authority.is_empty() || authority.contains('@') || authority.contains('[') {
            return Err(format!("invalid authority in pattern `{raw}`"));
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((host, port_text)) => {
                if host.contains(':') {
                    return Err(format!("IPv6 is not supported in pattern `{raw}`"));
                }
                let port: u16 = port_text
                    .parse()
                    .map_err(|_| format!("invalid port in pattern `{raw}`"))?;
                if port == 0 {
                    return Err(format!("port 0 is not allowed in pattern `{raw}`"));
                }
                (host, port)
            }
            None => (authority, scheme.default_port()),
        };
        validate_dns_host(host).map_err(|e| format!("{e} in pattern `{raw}`"))?;
        if scheme == Scheme::Http && !is_internal_host(host) {
            return Err(format!(
                "plain http pattern `{raw}` is only allowed for *.systemw.internal"
            ));
        }
        let path = format!("/{path_tail}");
        validate_pattern_path(&path).map_err(|e| format!("{e} in pattern `{raw}`"))?;
        Ok(Self {
            scheme,
            host: host.to_owned(),
            port,
            path,
        })
    }

    fn allows(&self, url: &NormalizedUrl) -> bool {
        if self.scheme != url.scheme || self.host != url.host || self.port != url.port {
            return false;
        }
        match self.path.strip_suffix("/*") {
            Some(prefix) => {
                let prefix = format!("{prefix}/");
                url.path.starts_with(&prefix)
            }
            None => url.path == self.path,
        }
    }
}

impl std::fmt::Display for AllowPattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}://{}", self.scheme.as_str(), self.host)?;
        if self.port != self.scheme.default_port() {
            write!(f, ":{}", self.port)?;
        }
        f.write_str(&self.path)
    }
}

fn is_internal_host(host: &str) -> bool {
    host == "systemw.internal" || host.ends_with(".systemw.internal")
}

fn validate_dns_host(host: &str) -> Result<(), &'static str> {
    if host.is_empty() || host.len() > 253 {
        return Err("host length is invalid");
    }
    if host != host.to_ascii_lowercase() {
        return Err("host must be lowercase");
    }
    if host.ends_with('.') {
        return Err("host must not end with a dot");
    }
    if host.parse::<Ipv4Addr>().is_ok() {
        return Err("IP literals are not valid DNS hosts");
    }
    for label in host.split('.') {
        if label.is_empty() || label.len() > 63 {
            return Err("host label is invalid");
        }
        let bytes = label.as_bytes();
        if !bytes[0].is_ascii_alphanumeric() || !bytes[bytes.len() - 1].is_ascii_alphanumeric() {
            return Err("host label must start and end alphanumeric");
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        {
            return Err("host contains invalid characters");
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

fn validate_pattern_path(path: &str) -> Result<(), &'static str> {
    if !path.starts_with('/') {
        return Err("path must start with `/`");
    }
    let without_wildcard = match path.strip_suffix('*') {
        Some(prefix) => {
            if !prefix.ends_with('/') {
                return Err("wildcard must be the complete final segment");
            }
            prefix
        }
        None => path,
    };
    let core = without_wildcard
        .strip_suffix('/')
        .unwrap_or(without_wildcard);
    for segment in core.split('/').skip(1) {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err("path must be canonical");
        }
        if !segment.bytes().all(is_pattern_path_byte) {
            return Err("path contains characters outside the pattern set");
        }
    }
    Ok(())
}

/// Canonicalized outgoing URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NormalizedUrl {
    scheme: Scheme,
    host: String,
    port: u16,
    path: String,
    query: Option<String>,
}

impl NormalizedUrl {
    /// Canonical URL string sent on the wire.
    pub(crate) fn canonical(&self) -> String {
        let mut out = format!("{}://{}", self.scheme.as_str(), self.host);
        if self.port != self.scheme.default_port() {
            out.push(':');
            out.push_str(&self.port.to_string());
        }
        out.push_str(&self.path);
        if let Some(query) = &self.query {
            out.push('?');
            out.push_str(query);
        }
        out
    }

    fn authority(&self) -> String {
        if self.port == self.scheme.default_port() {
            self.host.clone()
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// Normalizes an absolute URL. Rejects userinfo, fragments, raw backslashes,
/// control characters, non-ASCII bytes, non-http(s) schemes, malformed
/// percent-encodings, and non-canonical hosts.
pub(crate) fn normalize_url(raw: &str) -> Result<NormalizedUrl, &'static str> {
    if raw.is_empty() || raw.len() > 8192 {
        return Err("url length is invalid");
    }
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f || b >= 0x80) {
        return Err("url contains control or non-ASCII bytes");
    }
    if raw.contains(' ') || raw.contains('\t') || raw.contains('\\') || raw.contains('#') {
        return Err("url contains forbidden characters");
    }
    let (scheme_raw, rest) = raw.split_once("://").ok_or("url must be absolute")?;
    let scheme = match scheme_raw.to_ascii_lowercase().as_str() {
        "https" => Scheme::Https,
        "http" => Scheme::Http,
        _ => return Err("unsupported url scheme"),
    };
    let (before_query, query) = match rest.split_once('?') {
        Some((left, right)) => (left, Some(right)),
        None => (rest, None),
    };
    if before_query.contains('?') {
        return Err("invalid query");
    }
    let (authority, path_raw) = match before_query.split_once('/') {
        Some((authority, tail)) => (authority, format!("/{tail}")),
        None => (before_query, "/".to_owned()),
    };
    if authority.is_empty() || authority.contains('@') || authority.contains('[') {
        return Err("invalid authority");
    }
    let (host_raw, port_raw) = match authority.rsplit_once(':') {
        Some((host, port)) => {
            if host.contains(':') || port.is_empty() {
                return Err("invalid authority");
            }
            (host, Some(port))
        }
        None => (authority, None),
    };
    let host = host_raw.to_ascii_lowercase();
    let host = host.strip_suffix('.').unwrap_or(&host).to_owned();
    validate_dns_host(&host).map_err(|_| "invalid host")?;
    let port = match port_raw {
        Some(text) => {
            let port: u16 = text.parse().map_err(|_| "invalid port")?;
            if port == 0 {
                return Err("port 0 is not allowed");
            }
            port
        }
        None => scheme.default_port(),
    };
    if scheme == Scheme::Http && !is_internal_host(&host) {
        return Err("plain http is only allowed for *.systemw.internal");
    }
    let path = normalize_path(&path_raw)?;
    if let Some(query) = query {
        validate_query(query)?;
    }
    Ok(NormalizedUrl {
        scheme,
        host,
        port,
        path,
        query: query.map(str::to_owned),
    })
}

fn normalize_path(raw: &str) -> Result<String, &'static str> {
    if !raw.starts_with('/') {
        return Err("path must start with `/`");
    }
    let mut resolved: Vec<String> = Vec::new();
    let trailing_slash = raw.ends_with('/') || raw.ends_with("/.") || raw.ends_with("/..");
    let raw_segments: Vec<&str> = raw.split('/').skip(1).collect();
    for (idx, segment) in raw_segments.iter().enumerate() {
        if segment.is_empty() {
            if idx + 1 == raw_segments.len() {
                continue; // trailing slash
            }
            return Err("empty path segment");
        }
        let normalized = normalize_segment(segment)?;
        match normalized.as_str() {
            "." => {}
            ".." => {
                resolved.pop();
            }
            _ => resolved.push(normalized),
        }
    }
    let mut path = String::from("/");
    path.push_str(&resolved.join("/"));
    if trailing_slash && !path.ends_with('/') {
        path.push('/');
    }
    Ok(path)
}

fn normalize_segment(segment: &str) -> Result<String, &'static str> {
    let bytes = segment.as_bytes();
    let mut out = String::with_capacity(segment.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%' {
            if i + 2 >= bytes.len() {
                return Err("truncated percent encoding");
            }
            let hi = hex_value(bytes[i + 1]).ok_or("invalid percent encoding")?;
            let lo = hex_value(bytes[i + 2]).ok_or("invalid percent encoding")?;
            let decoded = (hi << 4) | lo;
            if decoded < 0x21 || decoded == 0x7f {
                return Err("encoded control character in path");
            }
            if matches!(decoded, b'/' | b'\\' | b'?' | b'#' | b'%') {
                return Err("encoded path delimiter is not allowed");
            }
            if decoded.is_ascii_alphanumeric() || matches!(decoded, b'-' | b'.' | b'_' | b'~') {
                out.push(decoded as char);
            } else {
                out.push('%');
                out.push(hex_digit(hi));
                out.push(hex_digit(lo));
            }
            i += 3;
        } else {
            if !(b.is_ascii_alphanumeric()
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
                ))
            {
                return Err("invalid byte in path");
            }
            out.push(b as char);
            i += 1;
        }
    }
    Ok(out)
}

fn validate_query(query: &str) -> Result<(), &'static str> {
    if query.bytes().any(|b| b < 0x21 || b == 0x7f || b == b'\\') {
        return Err("invalid query");
    }
    let bytes = query.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len()
                || hex_value(bytes[i + 1]).is_none()
                || hex_value(bytes[i + 2]).is_none()
            {
                return Err("invalid percent encoding in query");
            }
            i += 3;
        } else {
            i += 1;
        }
    }
    Ok(())
}

fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn hex_digit(v: u8) -> char {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    HEX[(v & 0x0f) as usize] as char
}

/// True when an IP must not be contacted by an outgoing request (SSRF).
pub fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_ipv4(v4),
        IpAddr::V6(v6) => is_forbidden_ipv6(v6),
    }
}

fn is_forbidden_ipv4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    a == 0 // "this network"/unspecified
        || a == 10 // private
        || (a == 100 && (64..=127).contains(&b)) // CGNAT
        || a == 127 // loopback
        || (a == 169 && b == 254) // link-local
        || (a == 172 && (16..=31).contains(&b)) // private
        || (a == 192 && b == 0 && (c == 0 || c == 2)) // IETF protocol / TEST-NET-1
        || (a == 192 && b == 168) // private
        || (a == 198 && (b == 18 || b == 19)) // benchmarking
        || (a == 198 && b == 51 && c == 100) // TEST-NET-2
        || (a == 203 && b == 0 && c == 113) // TEST-NET-3
        || (a == 192 && b == 88 && c == 99) // 6to4 relay anycast
        || a >= 224 // multicast, reserved, broadcast
}

fn first_is_ietf_protocol_assignments(first: u16, second: u16) -> bool {
    // 2001::/23 IETF protocol assignments: Teredo, benchmarking, AMT,
    // AS112, ORCHID, and other special-purpose ranges.
    first == 0x2001 && second < 0x0200
}

fn is_forbidden_ipv6(ip: Ipv6Addr) -> bool {
    let segs = ip.segments();
    // IPv4-mapped (::ffff:0:0/96), IPv4-compatible (::/96), NAT64
    // (64:ff9b::/96) and 6to4 (2002::/16) embed an IPv4 address that must
    // also be globally routable.
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_forbidden_ipv4(v4);
    }
    let embedded_v4 =
        |hi: u16, lo: u16| Ipv4Addr::new((hi >> 8) as u8, hi as u8, (lo >> 8) as u8, lo as u8);
    if segs[0..6] == [0, 0, 0, 0, 0, 0] && segs[6] == 0
        || (segs[0..6] == [0, 0, 0, 0, 0, 0] && segs[7] > 1)
    {
        return true;
    }
    if segs[0..6] == [0, 0, 0, 0, 0, 0] && segs[7] == 1 {
        return true; // ::1 loopback
    }
    if segs[0] == 0x64 && segs[1] == 0xff9b && segs[2..6] == [0, 0, 0, 0] {
        return is_forbidden_ipv4(embedded_v4(segs[6], segs[7]));
    }
    if segs[0] == 0x2002 {
        // 6to4 transition prefix.
        return true;
    }
    if first_is_ietf_protocol_assignments(segs[0], segs[1]) {
        return true;
    }
    if segs[0] == 0x2001 && segs[1] == 0x0db8 {
        return true; // documentation
    }
    if (segs[0] & 0xfff0) == 0x3ff0 {
        return true; // 3ffe::/16 (6bone) and 3fff::/20 documentation
    }
    let first = segs[0];
    if first == 0 {
        return true; // unspecified / reserved
    }
    if (first & 0xffc0) == 0xfe80 {
        return true; // link-local
    }
    if (first & 0xffc0) == 0xfec0 {
        return true; // deprecated site-local
    }
    if (first & 0xfe00) == 0xfc00 {
        return true; // unique local
    }
    if (first & 0xff00) == 0xff00 {
        return true; // multicast
    }
    if first == 0x0100 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0 {
        return true; // discard-only 100::/64
    }
    if first == 0x2001 && segs[1] == 0x0db8 {
        return true; // documentation
    }
    if first == 0x2001 && segs[1] == 0x0002 && segs[2] == 0 {
        return true; // benchmarking 2001:2::/48
    }
    if first == 0x2001 && (segs[1] & 0xfff0) == 0x0010 {
        return true; // ORCHID 2001:10::/28
    }
    if first == 0x2001 && (segs[1] & 0xfff0) == 0x0020 {
        return true; // ORCHIDv2 2001:20::/28
    }
    if first >= 0xe000 {
        return true; // reserved
    }
    // Only global unicast 2000::/3 is allowed beyond this point.
    if (first & 0xe000) != 0x2000 {
        return true;
    }
    false
}

/// Applies host-controlled Secret headers for an allowed HTTPS destination.
/// Any guest-supplied header with the same name is replaced. Returns the
/// lowercased injected header names.
fn apply_secret_headers(
    policy: &OutgoingHttpPolicy,
    url: &NormalizedUrl,
    headers: &mut http::HeaderMap,
) -> Result<Vec<String>, String> {
    let mut injected = Vec::new();
    if url.scheme != Scheme::Https {
        return Ok(injected);
    }
    for rule in &policy.secret_headers {
        if !rule.hosts.contains(&url.host) {
            continue;
        }
        if rule
            .secret_value
            .bytes()
            .any(|b| b == b'\r' || b == b'\n' || b == 0)
        {
            return Err("secret value contains forbidden control bytes".to_owned());
        }
        let value_text = rule.template.replace("{secret}", &rule.secret_value);
        let name = HeaderName::from_bytes(rule.header.as_bytes())
            .map_err(|_| "invalid secret header name".to_owned())?;
        let value = HeaderValue::from_str(&value_text)
            .map_err(|_| "invalid secret header value".to_owned())?;
        // Host-controlled injection replaces any guest-supplied value.
        headers.insert(name, value);
        injected.push(rule.header.to_ascii_lowercase());
    }
    Ok(injected)
}

/// Hosts outgoing requests for a single invocation.
pub(crate) async fn send_outgoing(
    request: http::Request<WasiBody>,
    _fut: Box<dyn Future<Output = Result<(), HttpError>> + Send>,
    policy: OutgoingHttpPolicy,
    events: Arc<Mutex<Vec<HttpEvent>>>,
    internal: Option<Arc<dyn crate::InternalHttpRouter>>,
) -> Result<
    (
        http::Response<WasiBody>,
        Box<dyn Future<Output = Result<(), HttpError>> + Send>,
    ),
    HttpError,
> {
    let raw_uri = request.uri().to_string();
    let url = match normalize_url(&raw_uri) {
        Ok(url) => url,
        Err(reason) => {
            record_event(
                &events,
                HttpEvent {
                    url: sanitize_url_for_log(&raw_uri),
                    allowed: false,
                    injected_headers: vec![],
                    status: None,
                    reason: Some(reason.to_owned()),
                },
            );
            return Err(HttpError::HttpRequestUriInvalid);
        }
    };
    let canonical = url.canonical();
    if !policy.allows(&url) {
        record_event(
            &events,
            HttpEvent {
                url: canonical,
                allowed: false,
                injected_headers: vec![],
                status: None,
                reason: Some("url is not in the outgoing allowlist".to_owned()),
            },
        );
        return Err(HttpError::HttpRequestDenied);
    }
    if policy.lease_expired() {
        record_event(
            &events,
            HttpEvent {
                url: canonical,
                allowed: false,
                injected_headers: vec![],
                status: None,
                reason: Some("ownership lease expired".to_owned()),
            },
        );
        return Err(HttpError::HttpRequestDenied);
    }
    if url.scheme == Scheme::Http {
        const MAX_INTERNAL_BODY_BYTES: usize = 16 * 1024 * 1024;
        let Some(router) = internal else {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: false,
                    injected_headers: vec![],
                    status: None,
                    reason: Some("internal mesh router is unavailable".to_owned()),
                },
            );
            return Err(HttpError::DestinationNotFound);
        };
        let Some(instance_name) = url
            .host
            .strip_suffix(".systemw.internal")
            .filter(|name| !name.is_empty())
        else {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: false,
                    injected_headers: vec![],
                    status: None,
                    reason: Some("invalid internal mesh host".to_owned()),
                },
            );
            return Err(HttpError::DestinationNotFound);
        };
        let Ok(instance_id) = systemw_domain::InstanceId::parse(instance_name) else {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: false,
                    injected_headers: vec![],
                    status: None,
                    reason: Some("invalid internal mesh instance".to_owned()),
                },
            );
            return Err(HttpError::DestinationNotFound);
        };
        let path_with_query = match &url.query {
            Some(query) => format!("{}?{query}", url.path),
            None => url.path.clone(),
        };
        let (parts, body) = request.into_parts();
        let headers = parts
            .headers
            .iter()
            .filter(|(name, _)| {
                !matches!(
                    name.as_str(),
                    "host"
                        | "content-length"
                        | "transfer-encoding"
                        | "connection"
                        | "keep-alive"
                        | "proxy-connection"
                        | "te"
                        | "trailer"
                        | "upgrade"
                )
            })
            .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
            .collect();
        let body = match collect_limited(body, MAX_INTERNAL_BODY_BYTES, || {
            HttpError::HttpRequestBodySize(Some(MAX_INTERNAL_BODY_BYTES as u64))
        })
        .await
        {
            Ok(bytes) => bytes.to_vec(),
            Err(err) => {
                record_event(
                    &events,
                    HttpEvent {
                        url: canonical,
                        allowed: true,
                        injected_headers: vec![],
                        status: None,
                        reason: Some("internal request body is too large".to_owned()),
                    },
                );
                return Err(err);
            }
        };
        if policy.lease_expired() {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: true,
                    injected_headers: vec![],
                    status: None,
                    reason: Some("ownership lease expired before send".to_owned()),
                },
            );
            return Err(HttpError::HttpRequestDenied);
        }
        let response = match router
            .route(crate::InternalHttpRequest {
                instance_id,
                method: parts.method.as_str().to_owned(),
                path_with_query,
                headers,
                body,
            })
            .await
        {
            Ok(response) => response,
            Err(reason) => {
                record_event(
                    &events,
                    HttpEvent {
                        url: canonical,
                        allowed: true,
                        injected_headers: vec![],
                        status: None,
                        reason: Some(reason),
                    },
                );
                return Err(HttpError::DestinationNotFound);
            }
        };
        if response.body.len() > MAX_INTERNAL_BODY_BYTES {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: true,
                    injected_headers: vec![],
                    status: Some(response.status),
                    reason: Some("internal response body exceeded the host limit".to_owned()),
                },
            );
            return Err(HttpError::HttpResponseBodySize(Some(
                MAX_INTERNAL_BODY_BYTES as u64,
            )));
        }
        let status = match http::StatusCode::from_u16(response.status) {
            Ok(status) => status,
            Err(_) => {
                record_event(
                    &events,
                    HttpEvent {
                        url: canonical,
                        allowed: true,
                        injected_headers: vec![],
                        status: None,
                        reason: Some("internal response status is invalid".to_owned()),
                    },
                );
                return Err(HttpError::HttpResponseIncomplete);
            }
        };
        let mut response_headers = http::HeaderMap::new();
        for (name, value) in response.headers {
            let Ok(name) = http::HeaderName::from_bytes(name.as_bytes()) else {
                record_event(
                    &events,
                    HttpEvent {
                        url: canonical,
                        allowed: true,
                        injected_headers: vec![],
                        status: Some(status.as_u16()),
                        reason: Some("internal response header name is invalid".to_owned()),
                    },
                );
                return Err(HttpError::HttpResponseIncomplete);
            };
            let Ok(value) = http::HeaderValue::from_bytes(&value) else {
                record_event(
                    &events,
                    HttpEvent {
                        url: canonical,
                        allowed: true,
                        injected_headers: vec![],
                        status: Some(status.as_u16()),
                        reason: Some("internal response header value is invalid".to_owned()),
                    },
                );
                return Err(HttpError::HttpResponseIncomplete);
            };
            response_headers.append(name, value);
        }
        response_headers.remove(http::header::CONTENT_LENGTH);
        response_headers.remove(http::header::TRANSFER_ENCODING);
        let wasi_body = http_body_util::Full::new(Bytes::from(response.body))
            .map_err(|never| match never {})
            .boxed_unsync();
        let mut response_builder = http::Response::builder().status(status);
        *response_builder.headers_mut().expect("valid builder") = response_headers;
        let response = response_builder
            .body(wasi_body)
            .map_err(|_| HttpError::HttpResponseIncomplete)?;
        record_event(
            &events,
            HttpEvent {
                url: canonical,
                allowed: true,
                injected_headers: vec![],
                status: Some(status.as_u16()),
                reason: None,
            },
        );
        let io: Box<dyn Future<Output = Result<(), HttpError>> + Send> = Box::new(async { Ok(()) });
        return Ok((response, io));
    }

    // Resolve and validate every address before sending anything. DNS is
    // bounded by the same policy timeout as the request.
    let lookup = tokio::time::timeout(
        policy.timeouts.connect,
        tokio::net::lookup_host((url.host.as_str(), url.port)),
    )
    .await;
    let addrs: Vec<SocketAddr> = match lookup {
        Ok(Ok(iter)) => iter.collect(),
        Ok(Err(_)) => {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: false,
                    injected_headers: vec![],
                    status: None,
                    reason: Some("dns resolution failed".to_owned()),
                },
            );
            return Err(HttpError::DnsError {
                rcode: None,
                info_code: None,
            });
        }
        Err(_) => {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: false,
                    injected_headers: vec![],
                    status: None,
                    reason: Some("dns resolution timed out".to_owned()),
                },
            );
            return Err(HttpError::DnsTimeout);
        }
    };
    if addrs.is_empty() {
        record_event(
            &events,
            HttpEvent {
                url: canonical,
                allowed: false,
                injected_headers: vec![],
                status: None,
                reason: Some("dns resolution returned no addresses".to_owned()),
            },
        );
        return Err(HttpError::DestinationNotFound);
    }
    if addrs.iter().any(|addr| is_forbidden_ip(addr.ip())) {
        record_event(
            &events,
            HttpEvent {
                url: canonical,
                allowed: false,
                injected_headers: vec![],
                status: None,
                reason: Some("resolved address is not globally routable".to_owned()),
            },
        );
        return Err(HttpError::DestinationIpProhibited);
    }
    let pinned = addrs[0];

    let (parts, body) = request.into_parts();
    let mut headers = parts.headers;
    let injected_headers = match apply_secret_headers(&policy, &url, &mut headers) {
        Ok(injected) => injected,
        Err(reason) => {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: false,
                    injected_headers: vec![],
                    status: None,
                    reason: Some(reason.clone()),
                },
            );
            return Err(HttpError::HttpRequestDenied);
        }
    };

    const MAX_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;
    let body_bytes = collect_limited(body, MAX_HTTP_BODY_BYTES, || {
        HttpError::HttpRequestBodySize(Some(MAX_HTTP_BODY_BYTES as u64))
    })
    .await?;

    let mut client = reqwest::Client::builder()
        .redirect(RedirectPolicy::none())
        .no_proxy()
        .resolve(&url.host, pinned)
        .connect_timeout(policy.timeouts.connect)
        .timeout(policy.timeouts.total);
    if url.scheme == Scheme::Https {
        client = client.https_only(true);
    }
    let client = match client.build() {
        Ok(client) => client,
        Err(_) => {
            return Err(HttpError::InternalError(Some(
                "http client setup failed".into(),
            )));
        }
    };
    let method = reqwest::Method::from_bytes(parts.method.as_str().as_bytes())
        .map_err(|_| HttpError::HttpRequestMethodInvalid)?;
    let authority = url.authority();
    // Replace any guest/wasi-http generated Host header with the canonical one.
    let host_value =
        HeaderValue::from_str(&authority).map_err(|_| HttpError::HttpRequestUriInvalid)?;
    headers.insert(http::header::HOST, host_value);
    if policy.lease_expired() {
        record_event(
            &events,
            HttpEvent {
                url: canonical,
                allowed: true,
                injected_headers,
                status: None,
                reason: Some("ownership lease expired before send".to_owned()),
            },
        );
        return Err(HttpError::HttpRequestDenied);
    }
    let mut builder = client.request(method, &canonical).headers(headers);
    builder = builder.body(body_bytes);
    let response = match builder.send().await {
        Ok(response) => response,
        Err(err) => {
            let reason = if err.is_timeout() {
                "outgoing request timed out"
            } else if err.is_connect() {
                "outgoing connection failed"
            } else {
                "outgoing request failed"
            };
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: true,
                    injected_headers,
                    status: None,
                    reason: Some(reason.to_owned()),
                },
            );
            return Err(if err.is_timeout() {
                HttpError::ConnectionTimeout
            } else {
                HttpError::InternalError(Some(reason.into()))
            });
        }
    };

    let status = response.status();
    let mut response_headers = response.headers().clone();
    response_headers.remove(http::header::CONTENT_LENGTH);
    response_headers.remove(http::header::TRANSFER_ENCODING);
    let mut response = response;
    let mut bytes = Vec::new();
    loop {
        if policy.lease_expired() {
            record_event(
                &events,
                HttpEvent {
                    url: canonical,
                    allowed: true,
                    injected_headers,
                    status: Some(status.as_u16()),
                    reason: Some("ownership lease expired while reading response".to_owned()),
                },
            );
            return Err(HttpError::HttpRequestDenied);
        }
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if bytes.len().saturating_add(chunk.len()) > MAX_HTTP_BODY_BYTES {
                    record_event(
                        &events,
                        HttpEvent {
                            url: canonical,
                            allowed: true,
                            injected_headers,
                            status: Some(status.as_u16()),
                            reason: Some("response body exceeded the host limit".to_owned()),
                        },
                    );
                    return Err(HttpError::HttpResponseBodySize(Some(
                        MAX_HTTP_BODY_BYTES as u64,
                    )));
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(err) => {
                record_event(
                    &events,
                    HttpEvent {
                        url: canonical,
                        allowed: true,
                        injected_headers,
                        status: Some(status.as_u16()),
                        reason: Some(
                            if err.is_timeout() {
                                "reading response timed out"
                            } else {
                                "reading response failed"
                            }
                            .to_owned(),
                        ),
                    },
                );
                return Err(HttpError::InternalError(Some(
                    "reading response failed".into(),
                )));
            }
        }
    }
    let wasi_body = http_body_util::Full::new(Bytes::from(bytes))
        .map_err(|never| match never {})
        .boxed_unsync();
    let mut response_builder = http::Response::builder().status(status.as_u16());
    *response_builder.headers_mut().expect("valid builder") = response_headers;
    let response = response_builder
        .body(wasi_body)
        .map_err(|_| HttpError::HttpResponseIncomplete)?;
    record_event(
        &events,
        HttpEvent {
            url: canonical,
            allowed: true,
            injected_headers,
            status: Some(status.as_u16()),
            reason: None,
        },
    );
    let io: Box<dyn Future<Output = Result<(), HttpError>> + Send> = Box::new(async { Ok(()) });
    Ok((response, io))
}

fn sanitize_url_for_log(raw: &str) -> String {
    let without_fragment = raw.split('#').next().unwrap_or(raw);
    let Some((scheme, rest)) = without_fragment.split_once("://") else {
        return if without_fragment.contains('@') {
            "<redacted>".to_owned()
        } else {
            without_fragment.to_owned()
        };
    };
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.contains('@') {
        let tail = &rest[authority_end..];
        return format!("{scheme}://<redacted>{tail}");
    }
    without_fragment.to_owned()
}

const MAX_HTTP_EVENTS: usize = 1024;

fn record_event(events: &Arc<Mutex<Vec<HttpEvent>>>, event: HttpEvent) {
    let mut events = events
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if events.len() < MAX_HTTP_EVENTS {
        events.push(event);
    }
}

/// Collects a `wasi:http` body while enforcing the byte limit during
/// collection (never buffers an unbounded response first).
pub(crate) async fn collect_limited(
    mut body: WasiBody,
    limit: usize,
    too_large: impl FnOnce() -> HttpError,
) -> Result<Bytes, HttpError> {
    let mut out = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame?;
        if let Ok(data) = frame.into_data() {
            if out.len().saturating_add(data.len()) > limit {
                return Err(too_large());
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(Bytes::from(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::UNIX_EPOCH;

    #[test]
    fn normalizes_urls_and_rejects_unsafe_forms() {
        assert_eq!(
            normalize_url("HTTPS://API.Example.com.:443/v1/%7euser?q=1")
                .unwrap()
                .canonical(),
            "https://api.example.com/v1/~user?q=1"
        );
        assert_eq!(
            normalize_url("https://api.example.com/a/b/../c/./d")
                .unwrap()
                .canonical(),
            "https://api.example.com/a/c/d"
        );
        assert_eq!(
            normalize_url("https://api.example.com/%2e%2e/admin")
                .unwrap()
                .canonical(),
            "https://api.example.com/admin"
        );
        assert!(normalize_url("https://api.example.com/v1/..%2Fadmin").is_err());
        assert!(normalize_url("https://api.example.com/v1/%5cadmin").is_err());
        assert_eq!(
            sanitize_url_for_log("https://user:pass@api.example.com/v1?token=secret"),
            "https://<redacted>/v1?token=secret"
        );
        assert!(!sanitize_url_for_log("https://user:pass@api.example.com/x").contains("user"));
        for bad in [
            "http://api.example.com/v1",
            "http://localhost/v1",
            "https://user:pass@api.example.com/v1",
            "https://api.example.com/v1#frag",
            "https://api.example.com/v1\\admin",
            "https://api.example.com//admin",
            "https://api.example.com/%zz",
            "https://api.example.com/%00",
            "https://api.example.com/a b",
            "ftp://api.example.com/x",
            "https://127.0.0.1/x",
            "https://[::1]/x",
            "https://api.example.com:0/x",
        ] {
            assert!(normalize_url(bad).is_err(), "accepted {bad}");
        }
    }

    #[test]
    fn lease_fence_fails_closed_when_clock_is_unreadable() {
        let before_epoch = UNIX_EPOCH
            .checked_sub(Duration::from_secs(1))
            .expect("platform clock supports pre-epoch time");
        assert_eq!(crate::host::unix_micros_at(before_epoch), u64::MAX);
        let fence = LeaseFence::new(systemw_domain::UnixMicros::new(u64::MAX));
        assert!(
            !fence.is_live_at(before_epoch),
            "an unreadable clock must expire the lease, not renew it"
        );
        assert!(fence.is_live_at(UNIX_EPOCH + Duration::from_secs(1)));
    }

    #[test]
    fn allowlist_matches_canonical_patterns() {
        let policy = OutgoingHttpPolicy::new(
            vec![
                "https://api.example.com/v1/*".to_owned(),
                "https://exact.example.com/a".to_owned(),
            ],
            vec![],
        )
        .unwrap();
        assert!(policy.allows(&normalize_url("https://api.example.com/v1/chat?x=1").unwrap()));
        assert!(policy.allows(&normalize_url("https://API.EXAMPLE.COM:443/v1/chat").unwrap()));
        assert!(!policy.allows(&normalize_url("https://api.example.com/v1").unwrap()));
        assert!(!policy.allows(&normalize_url("https://api.example.com/v2/chat").unwrap()));
        assert!(!policy.allows(&normalize_url("https://api.example.com/v1/../v2/chat").unwrap()));
        assert!(policy.allows(&normalize_url("https://exact.example.com/a").unwrap()));
        assert!(!policy.allows(&normalize_url("https://exact.example.com/a/b").unwrap()));
    }

    #[test]
    fn ssrf_ip_ranges_are_rejected() {
        for bad in [
            "127.0.0.1",
            "10.0.0.1",
            "172.16.5.4",
            "192.168.1.1",
            "169.254.169.254",
            "0.0.0.0",
            "100.64.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "::1",
            "::",
            "fe80::1",
            "fc00::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "2001:db8::1",
            "64:ff9b::7f00:1",
        ] {
            let ip: IpAddr = bad.parse().unwrap();
            assert!(is_forbidden_ip(ip), "accepted forbidden IP {bad}");
        }
        for bad_v6 in [
            "2001::1",           // Teredo
            "2001:2::1",         // benchmarking
            "2001:3::1",         // AMT
            "2001:4:112::1",     // AS112
            "2001:10::1",        // ORCHID
            "2001:20::1",        // ORCHIDv2
            "2002:c000:0201::1", // 6to4
            "3ffe::1",           // 6bone
            "3fff::1",           // documentation
        ] {
            let ip: IpAddr = bad_v6.parse().unwrap();
            assert!(is_forbidden_ip(ip), "accepted forbidden IPv6 {bad_v6}");
        }
        for good in [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "2606:4700:4700::1111",
            "2001:4860:4860::8888",
            "2a00:1450:4001:800::200e",
        ] {
            let ip: IpAddr = good.parse().unwrap();
            assert!(!is_forbidden_ip(ip), "rejected public IP {good}");
        }
    }

    #[test]
    fn secret_headers_only_inject_for_eligible_https_hosts_and_override_guest() {
        let policy = OutgoingHttpPolicy::new(
            vec!["https://api.example.com/*".to_owned()],
            vec![SecretHeaderRule {
                secret_value: "real-secret".to_owned(),
                header: "authorization".to_owned(),
                template: "Bearer {secret}".to_owned(),
                hosts: ["api.example.com".to_owned()].into_iter().collect(),
            }],
        )
        .unwrap();
        let url = normalize_url("https://api.example.com/v1/x").unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_static("Bearer guest-supplied"),
        );
        let injected = apply_secret_headers(&policy, &url, &mut headers).unwrap();
        assert_eq!(injected, ["authorization"]);
        assert_eq!(headers.get("authorization").unwrap(), "Bearer real-secret");
        assert_eq!(headers.get_all("authorization").iter().count(), 1);

        // Different host: no injection.
        let other = normalize_url("https://other.example.com/v1/x").unwrap();
        let mut headers = http::HeaderMap::new();
        headers.insert("authorization", HeaderValue::from_static("Bearer guest"));
        assert!(
            apply_secret_headers(&policy, &other, &mut headers)
                .unwrap()
                .is_empty()
        );
        assert_eq!(headers.get("authorization").unwrap(), "Bearer guest");

        // Event audit never contains the secret value.
        let event = HttpEvent {
            url: "https://api.example.com/v1/x".to_owned(),
            allowed: true,
            injected_headers: vec!["authorization".to_owned()],
            status: Some(200),
            reason: None,
        };
        assert!(!format!("{event:?}").contains("real-secret"));
        assert!(!format!("{:?}", policy).contains("real-secret"));
    }

    #[test]
    fn secret_value_with_control_bytes_is_never_injected() {
        let policy = OutgoingHttpPolicy::new(
            vec!["https://api.example.com/*".to_owned()],
            vec![SecretHeaderRule {
                secret_value: "bad\r\nX-Injected: 1".to_owned(),
                header: "authorization".to_owned(),
                template: "Bearer {secret}".to_owned(),
                hosts: ["api.example.com".to_owned()].into_iter().collect(),
            }],
        )
        .unwrap();
        let url = normalize_url("https://api.example.com/v1/x").unwrap();
        let mut headers = http::HeaderMap::new();
        assert!(apply_secret_headers(&policy, &url, &mut headers).is_err());
    }

    #[tokio::test]
    #[ignore = "requires outbound network access to httpbin.org"]
    async fn live_https_request_injects_host_secret_header() {
        use http_body_util::BodyExt;
        let policy = OutgoingHttpPolicy::new(
            vec!["https://httpbin.org/*".to_owned()],
            vec![SecretHeaderRule {
                secret_value: "phase1-secret".to_owned(),
                header: "authorization".to_owned(),
                template: "Bearer {secret}".to_owned(),
                hosts: ["httpbin.org".to_owned()].into_iter().collect(),
            }],
        )
        .unwrap();
        let body = http_body_util::Full::new(bytes::Bytes::new())
            .map_err(|never| -> HttpError { match never {} })
            .boxed_unsync();
        let request = http::Request::builder()
            .method("GET")
            .uri("https://httpbin.org/headers")
            .header("authorization", "Bearer guest-supplied")
            .header("x-guest", "yes")
            .body(body)
            .unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let (response, _io) = send_outgoing(
            request,
            Box::new(async { Ok(()) }),
            policy,
            Arc::clone(&events),
            None,
        )
        .await
        .unwrap();
        assert_eq!(response.status(), 200);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("Bearer phase1-secret"), "{text}");
        assert!(!text.contains("guest-supplied"), "{text}");
        assert!(text.contains("X-Guest"), "{text}");
        let event = events.lock().unwrap()[0].clone();
        assert!(event.allowed);
        assert_eq!(event.injected_headers, ["authorization"]);
        assert!(!format!("{event:?}").contains("phase1-secret"));
    }
}
