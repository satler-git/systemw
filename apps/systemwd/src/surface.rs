//! Local Surface HTTP entry (systemw.md §5.6).
//!
//! Binds loopback only, routes `<instance_id>.localhost:<port>` by the Host
//! header to instances with `[triggers.http].ingress = "local"`, and enforces
//! same-origin rules for non-GET requests. No host-injected Secret ever flows
//! into these inbound requests.

use std::sync::Arc;
use std::time::Duration;

use systemw_domain::InstanceId;
use systemw_node::Node;
use systemw_runtime::HttpRequestData;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_HEADERS: usize = 100;
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Serves Surface connections until the listener fails or the task is aborted.
pub async fn serve(listener: TcpListener, node: Arc<Node>, port: u16) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                if !peer.ip().is_loopback() {
                    continue;
                }
                let node = Arc::clone(&node);
                tokio::spawn(async move {
                    if let Err(err) = handle_connection(stream, node, port).await {
                        tracing::debug!(error = %err, "surface connection ended");
                    }
                });
            }
            Err(err) => {
                tracing::warn!(error = %err, "surface accept failed");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

struct IncomingRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl IncomingRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

struct SurfaceResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl SurfaceResponse {
    fn text(status: u16, message: &str) -> Self {
        Self {
            status,
            headers: vec![(
                "content-type".to_owned(),
                "text/plain; charset=utf-8".to_owned(),
            )],
            body: message.as_bytes().to_vec(),
        }
    }
}

fn status_reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        301 => "Moved Permanently",
        302 => "Found",
        304 => "Not Modified",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

async fn read_request(stream: &mut TcpStream) -> Result<IncomingRequest, (u16, &'static str)> {
    let mut buffer = Vec::new();
    let header_end;
    let read_future = async {
        loop {
            if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                return Ok(());
            }
            if buffer.len() >= MAX_HEADER_BYTES {
                return Err((431, "request headers too large"));
            }
            let mut chunk = [0u8; 4096];
            let read = stream
                .read(&mut chunk)
                .await
                .map_err(|_| (400, "failed to read request"))?;
            if read == 0 {
                return Err((400, "connection closed before headers completed"));
            }
            buffer.extend_from_slice(&chunk[..read]);
            if buffer.len() > MAX_HEADER_BYTES {
                return Err((431, "request headers too large"));
            }
        }
    };
    match tokio::time::timeout(Duration::from_secs(5), read_future).await {
        Err(_) => return Err((408, "request timed out")),
        Ok(Err(err)) => return Err(err),
        Ok(Ok(())) => {}
    }
    header_end = buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|position| position + 4)
        .ok_or((400, "malformed request headers"))?;
    let head = String::from_utf8(buffer[..header_end].to_vec())
        .map_err(|_| (400, "request headers are not UTF-8"))?;
    let mut lines = head.split("\r\n");
    let request_line = lines.next().ok_or((400, "missing request line"))?;
    let mut parts = request_line.split(' ');
    let method = parts.next().ok_or((400, "missing method"))?.to_owned();
    let target = parts.next().ok_or((400, "missing target"))?.to_owned();
    let version = parts.next().ok_or((400, "missing HTTP version"))?;
    if parts.next().is_some()
        || method.is_empty()
        || !method.bytes().all(|b| b.is_ascii_uppercase())
        || !matches!(version, "HTTP/1.1" | "HTTP/1.0")
    {
        return Err((400, "malformed request line"));
    }
    if target.len() > 8192
        || !target.starts_with('/')
        || target
            .bytes()
            .any(|b| b < 0x21 || b == 0x7f || b == b'#' || b == b'\\')
    {
        return Err((400, "invalid request target"));
    }
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        if headers.len() >= MAX_HEADERS {
            return Err((431, "too many request headers"));
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err((400, "malformed header"));
        };
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
            || value.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0)
        {
            return Err((400, "invalid header"));
        }
        headers.push((name.to_ascii_lowercase(), value.trim().to_owned()));
    }
    if headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("transfer-encoding"))
    {
        return Err((
            501,
            "chunked request bodies are not supported on the Surface",
        ));
    }
    let content_lengths: Vec<&str> = headers
        .iter()
        .filter(|(name, _)| name == "content-length")
        .map(|(_, value)| value.as_str())
        .collect();
    if content_lengths.len() > 1 {
        return Err((400, "duplicate content-length"));
    }
    let content_length = match content_lengths.first() {
        Some(value) => value
            .parse::<usize>()
            .map_err(|_| (400, "invalid content-length"))?,
        None => 0,
    };
    if content_length > MAX_BODY_BYTES {
        return Err((413, "request body too large"));
    }
    let mut body = buffer[header_end..].to_vec();
    if body.len() > content_length {
        return Err((400, "request body exceeds content-length"));
    }
    while body.len() < content_length {
        let mut chunk = vec![0u8; (content_length - body.len()).min(64 * 1024)];
        let read = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut chunk))
            .await
            .map_err(|_| (408, "request body timed out"))?
            .map_err(|_| (400, "failed to read request body"))?;
        if read == 0 {
            return Err((400, "truncated request body"));
        }
        body.extend_from_slice(&chunk[..read]);
    }
    let _ = version;
    Ok(IncomingRequest {
        method,
        target,
        headers,
        body,
    })
}

async fn handle_request(node: &Arc<Node>, port: u16, request: IncomingRequest) -> SurfaceResponse {
    if request
        .headers
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case("host"))
        .count()
        != 1
    {
        return SurfaceResponse::text(403, "exactly one Host header is required");
    }
    let Some(host) = request.header("host") else {
        return SurfaceResponse::text(403, "missing Host");
    };
    let Some((host_name, host_port)) = host.rsplit_once(':') else {
        return SurfaceResponse::text(403, "Host must include the Surface port");
    };
    let Ok(host_port) = host_port.parse::<u16>() else {
        return SurfaceResponse::text(403, "invalid Host port");
    };
    if host_port != port {
        return SurfaceResponse::text(403, "Host port does not match the Surface");
    }
    let host_lower = host_name.to_ascii_lowercase();
    let Some(instance_text) = host_lower.strip_suffix(".localhost") else {
        return SurfaceResponse::text(403, "Host is not on the localhost Surface");
    };
    if instance_text.is_empty() || instance_text.contains('.') {
        return SurfaceResponse::text(403, "invalid Surface host");
    }
    let Ok(instance_id) = InstanceId::parse(instance_text) else {
        return SurfaceResponse::text(403, "invalid instance host");
    };
    let expected_origin = format!("http://{}.localhost:{}", instance_id.as_str(), port);
    if let Some(origin) = request.header("origin")
        && !origin.eq_ignore_ascii_case(&expected_origin)
    {
        return SurfaceResponse::text(403, "cross-origin request rejected");
    }
    if request.method != "GET" && request.header("origin").is_none() {
        return SurfaceResponse::text(403, "Origin is required for non-GET Surface requests");
    }
    if let Some(site) = request.header("sec-fetch-site")
        && !site.eq_ignore_ascii_case("same-origin")
        && !site.eq_ignore_ascii_case("none")
    {
        return SurfaceResponse::text(403, "cross-site request rejected");
    }
    if node.surface_instance(&instance_id).is_err() {
        return SurfaceResponse::text(404, "not found");
    }
    let headers = request
        .headers
        .iter()
        .filter(|(name, _)| name != "connection" && name != "transfer-encoding")
        .map(|(name, value)| (name.clone(), value.as_bytes().to_vec()))
        .collect();
    let incoming = HttpRequestData {
        method: request.method,
        scheme: "http".to_owned(),
        authority: format!("{}.localhost:{}", instance_id.as_str(), port),
        path_with_query: request.target,
        headers,
        body: request.body,
    };
    match node.handle_http(&instance_id, incoming).await {
        Ok(summary) => match summary.http_response {
            Some(response) => {
                let headers = response
                    .headers
                    .iter()
                    .filter_map(|(name, value)| {
                        let lower = name.to_ascii_lowercase();
                        if lower == "connection"
                            || lower == "transfer-encoding"
                            || lower == "content-length"
                        {
                            return None;
                        }
                        let value = String::from_utf8(value.clone()).ok()?;
                        if value.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
                            return None;
                        }
                        Some((name.clone(), value))
                    })
                    .collect();
                SurfaceResponse {
                    status: response.status,
                    headers,
                    body: response.body,
                }
            }
            None => SurfaceResponse::text(500, "handler returned no response"),
        },
        Err(systemw_node::NodeError::ApprovalRequired) => {
            SurfaceResponse::text(503, "instance is awaiting owner approval")
        }
        Err(systemw_node::NodeError::ServiceUnavailable(message)) => {
            let mut response = SurfaceResponse::text(503, &message);
            response
                .headers
                .push(("retry-after".to_owned(), "1".to_owned()));
            response
        }
        Err(_) => SurfaceResponse::text(500, "handler failed"),
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    node: Arc<Node>,
    port: u16,
) -> Result<(), std::io::Error> {
    let request = match read_request(&mut stream).await {
        Ok(request) => request,
        Err((status, message)) => {
            write_response(&mut stream, SurfaceResponse::text(status, message)).await?;
            return Ok(());
        }
    };
    let response = handle_request(&node, port, request).await;
    write_response(&mut stream, response).await
}

async fn write_response(
    stream: &mut TcpStream,
    response: SurfaceResponse,
) -> Result<(), std::io::Error> {
    let mut head = format!(
        "HTTP/1.1 {} {}\r\n",
        response.status,
        status_reason(response.status)
    );
    for (name, value) in &response.headers {
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str(&format!("content-length: {}\r\n", response.body.len()));
    head.push_str("connection: close\r\nx-content-type-options: nosniff\r\n\r\n");
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&response.body).await?;
    stream.flush().await?;
    Ok(())
}
