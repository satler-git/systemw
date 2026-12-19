//! Shared helpers for the Phase 2 reference workloads.
//!
//! The macros expand against the WIT bindings generated in the guest crate
//! itself, so `wasi:http` resources keep the guest crate's nominal types.

/// Reply from an outgoing HTTP request (status and body only; headers are not
/// needed by the reference workloads).
#[derive(Debug, Clone)]
pub struct HttpReply {
    /// HTTP status code.
    pub status: u16,
    /// Response body bytes.
    pub body: Vec<u8>,
}

/// Lowercase hex encoding.
pub fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Percent-encodes an arbitrary string for use in a URL query component.
pub fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    out
}

/// Outgoing HTTP client helpers for guests importing `wasi:http/client`.
#[macro_export]
macro_rules! reference_http_client {
    () => {
        /// Parses an absolute HTTP(S) URL into scheme, authority and path.
        pub fn reference_parse_url(
            url: &str,
        ) -> Result<(wasi::http::types::Scheme, String, String), String> {
            let (scheme_raw, rest) = url
                .split_once("://")
                .ok_or_else(|| format!("URL must be absolute: {url}"))?;
            let scheme = match scheme_raw {
                "http" => wasi::http::types::Scheme::Http,
                "https" => wasi::http::types::Scheme::Https,
                other => return Err(format!("unsupported URL scheme `{other}`")),
            };
            let (authority, path) = match rest.split_once('/') {
                Some((authority, tail)) => (authority.to_owned(), format!("/{tail}")),
                None => (rest.to_owned(), "/".to_owned()),
            };
            if authority.is_empty() || authority.contains('@') || path.contains('#') {
                return Err(format!("unsupported URL `{url}`"));
            }
            Ok((scheme, authority, path))
        }

        /// Sends an outgoing HTTP request. `body` is streamed concurrently with
        /// the request; `None` sends an empty body.
        pub async fn reference_http_send(
            url: &str,
            method: &str,
            body: Option<Vec<u8>>,
            content_type: Option<&str>,
        ) -> Result<$crate::HttpReply, String> {
            let (scheme, authority, path) = reference_parse_url(url)?;
            let headers = wasi::http::types::Fields::new();
            if let Some(content_type) = content_type {
                headers
                    .set("content-type", &[content_type.as_bytes().to_vec()])
                    .map_err(|err| format!("set content-type: {err:?}"))?;
            }
            let contents = match body {
                Some(bytes) => {
                    let (mut writer, reader) = wit_stream::new::<u8>();
                    wit_bindgen::rt::async_support::spawn_local(async move {
                        let _leftover = writer.write_all(bytes).await;
                        drop(writer);
                    });
                    Some(reader)
                }
                None => None,
            };
            let (trailers_tx, trailers_rx) = wit_future::new(|| Ok(None));
            drop(trailers_tx);
            let (request, request_result) =
                wasi::http::types::Request::new(headers, contents, trailers_rx, None);
            let method_value = match method {
                "GET" => wasi::http::types::Method::Get,
                "POST" => wasi::http::types::Method::Post,
                "PUT" => wasi::http::types::Method::Put,
                other => wasi::http::types::Method::Other(other.to_owned()),
            };
            request
                .set_method(&method_value)
                .map_err(|err| format!("set method: {err:?}"))?;
            request
                .set_scheme(Some(&scheme))
                .map_err(|err| format!("set scheme: {err:?}"))?;
            request
                .set_authority(Some(&authority))
                .map_err(|err| format!("set authority: {err:?}"))?;
            request
                .set_path_with_query(Some(&path))
                .map_err(|err| format!("set path: {err:?}"))?;
            let result = wasi::http::client::send(request).await;
            drop(request_result);
            let response = result.map_err(|err| format!("http send failed: {err:?}"))?;
            let status = response.get_status_code();
            let (result_tx, result_rx) = wit_future::new(|| Ok(()));
            let (body_stream, _trailers) =
                wasi::http::types::Response::consume_body(response, result_rx);
            let bytes = body_stream.collect().await;
            drop(result_tx);
            Ok($crate::HttpReply {
                status,
                body: bytes,
            })
        }

        /// Sends a JSON request body with `application/json`.
        pub async fn reference_http_send_json(
            url: &str,
            method: &str,
            body: Option<Vec<u8>>,
        ) -> Result<$crate::HttpReply, String> {
            reference_http_send(url, method, body, Some("application/json")).await
        }
    };
}

/// Incoming HTTP handler helpers for guests exporting `wasi:http/handler`.
#[macro_export]
macro_rules! reference_http_server {
    () => {
        /// Builds a JSON HTTP response. The body is written from a detached
        /// async task so the host can stream it after `handle` returns.
        pub fn reference_http_respond_json(
            status: u16,
            json: &str,
        ) -> Result<wasi::http::types::Response, wasi::http::types::ErrorCode> {
            let headers = wasi::http::types::Fields::new();
            headers
                .set("content-type", &[b"application/json".to_vec()])
                .map_err(|_| {
                    wasi::http::types::ErrorCode::InternalError(Some("response headers".to_owned()))
                })?;
            let bytes = json.as_bytes().to_vec();
            let (mut writer, reader) = wit_stream::new::<u8>();
            wit_bindgen::rt::async_support::spawn_local(async move {
                let _leftover = writer.write_all(bytes).await;
                drop(writer);
            });
            let (trailers_tx, trailers_rx) = wit_future::new(|| Ok(None));
            drop(trailers_tx);
            let (response, _response_result) =
                wasi::http::types::Response::new(headers, Some(reader), trailers_rx);
            response.set_status_code(status).map_err(|_| {
                wasi::http::types::ErrorCode::InternalError(Some("response status".to_owned()))
            })?;
            Ok(response)
        }

        /// Consumes an incoming request body into memory.
        pub async fn reference_http_read_body(request: wasi::http::types::Request) -> Vec<u8> {
            let (result_tx, result_rx) = wit_future::new(|| Ok(()));
            let (body_stream, _trailers) =
                wasi::http::types::Request::consume_body(request, result_rx);
            let bytes = body_stream.collect().await;
            drop(result_tx);
            bytes
        }
    };
}
