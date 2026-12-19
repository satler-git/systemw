//! Host-to-host routing for `http://<instance>.systemw.internal/...`
//! (`systemw.md` §5.7). The runtime owns URL policy and audit events; the
//! node supplies the router that invokes the target instance's
//! `wasi:http/handler` with loop/hop protection.

use async_trait::async_trait;
use systemw_domain::InstanceId;

/// Request routed to another instance through the internal mesh name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalHttpRequest {
    /// Target instance parsed from `<instance>.systemw.internal`.
    pub instance_id: InstanceId,
    /// HTTP method.
    pub method: String,
    /// Canonical path plus optional query string.
    pub path_with_query: String,
    /// Request headers.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Request body bytes.
    pub body: Vec<u8>,
}

/// Response from the routed instance handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalHttpResponse {
    /// Status code.
    pub status: u16,
    /// Response headers.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Response body.
    pub body: Vec<u8>,
}

/// Node-provided routing hook for plain-HTTP internal mesh requests.
#[async_trait]
pub trait InternalHttpRouter: Send + Sync {
    /// Routes one request to a local instance. Returns a safe reason on
    /// failure; callers never expose sensitive request details.
    async fn route(&self, request: InternalHttpRequest) -> Result<InternalHttpResponse, String>;
}
