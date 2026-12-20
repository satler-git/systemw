//! Incoming HTTP invocation of a guest `wasi:http/handler` export.

use bytes::Bytes;
use http::header::{HeaderName, HeaderValue};
use http_body_util::{BodyExt, Full};
use wasmtime_wasi_http::WasiHttpHooks;

use crate::engine::{CompiledComponent, Runtime, RuntimeError};
use crate::host::HostState;
use crate::http_policy::collect_limited;
use crate::run::{HttpRequestData, HttpResponseData, RunConfig, RunOutcome};

pub(crate) async fn run_http(
    runtime: &Runtime,
    component: &CompiledComponent,
    config: RunConfig,
    request: HttpRequestData,
) -> Result<RunOutcome, RuntimeError> {
    let mut linker = wasmtime::component::Linker::<HostState>::new(runtime.engine());
    runtime.add_host_imports(&mut linker)?;
    let drain = std::sync::Arc::clone(&config.drain_requested);
    let deadline = std::time::Instant::now() + config.invocation_timeout;
    let mut store = runtime
        .prepare_store(&config, drain, crate::run::WatchMode::Timeout(deadline))
        .await?;

    // Build the incoming request as a host-owned wasi:http request resource.
    let method = http::Method::from_bytes(request.method.as_bytes())
        .map_err(|_| RuntimeError::Run("invalid HTTP method".to_owned()))?;
    let uri_text = format!(
        "{}://{}{}",
        request.scheme, request.authority, request.path_with_query
    );
    let uri: http::Uri = uri_text
        .parse()
        .map_err(|_| RuntimeError::Run("invalid HTTP request URI".to_owned()))?;
    let mut headers_builder = http::HeaderMap::new();
    for (name, value) in &request.headers {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| RuntimeError::Run("invalid incoming header name".to_owned()))?;
        let value = HeaderValue::from_bytes(value)
            .map_err(|_| RuntimeError::Run("invalid incoming header value".to_owned()))?;
        headers_builder.append(name, value);
    }
    let body = Full::new(Bytes::from(request.body))
        .map_err(|never| -> wasmtime_wasi_http::Error { match never {} })
        .boxed_unsync();
    let body_req = http::Request::builder()
        .method(method)
        .uri(uri)
        .body(body)
        .map_err(|e| RuntimeError::Run(format!("failed to build incoming request: {e}")))?;
    let mut hooks = LocalHooks;
    let (wasi_request, _request_result) =
        wasmtime_wasi_http::p3::Request::from_http(&mut hooks, body_req);
    let request_resource = store
        .data_mut()
        .table
        .push(wasi_request)
        .map_err(|e| RuntimeError::Run(format!("failed to store request resource: {e}")))?;

    let instance =
        crate::bindings::http::HostHttp::instantiate_async(&mut store, &component.inner, &linker)
            .await
            .map_err(|e| RuntimeError::Run(e.to_string()))?;
    let result = store
        .run_concurrent(async move |store| {
            instance
                .wasi_http_handler()
                .call_handle(store, request_resource)
                .await
        })
        .await;
    let mut http_response = None;
    let mut trap = None;
    match result {
        Ok(Ok(Ok(response_resource))) => {
            let response = store
                .data_mut()
                .table
                .delete(response_resource)
                .map_err(|e| RuntimeError::Run(format!("failed to take response resource: {e}")))?;
            let response_http = response
                .into_http(&mut store, async { Ok(()) })
                .map_err(|e| RuntimeError::Run(format!("failed to convert response: {e}")))?;
            let (parts, body) = response_http.into_parts();
            const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
            let collected = store
                .run_concurrent(async move |_store| {
                    collect_limited(body, MAX_RESPONSE_BYTES, || {
                        wasmtime_wasi_http::Error::HttpResponseBodySize(Some(
                            MAX_RESPONSE_BYTES as u64,
                        ))
                    })
                    .await
                })
                .await
                .map_err(|e| RuntimeError::Run(format!("failed to collect response body: {e}")))?
                .map_err(|e| RuntimeError::Run(format!("failed to read response body: {e}")))?;
            let mut headers = Vec::new();
            for (name, value) in parts.headers.iter() {
                headers.push((name.as_str().to_owned(), value.as_bytes().to_vec()));
            }
            http_response = Some(HttpResponseData {
                status: parts.status.as_u16(),
                headers,
                body: collected.to_vec(),
            });
        }
        Ok(Ok(Err(error_code))) => {
            trap = Some(format!("guest http handler returned error: {error_code:?}"));
        }
        Ok(Err(err)) | Err(err) => {
            trap = Some(err.to_string());
        }
    }
    if trap.is_some() {
        store.data_mut().trap_rollback();
    } else {
        let checkpoint_error = store.data_mut().persist_pending().await.err();
        if checkpoint_error.is_some() {
            trap = Some("auto-checkpoint failed".to_owned());
            store.data_mut().trap_rollback();
        }
    }
    let outcome = runtime.finish_outcome(store, trap, None, false, http_response);
    Ok(outcome)
}

/// Minimal hooks used only to construct incoming `wasi:http/types.fields`;
/// no outgoing path goes through this instance.
struct LocalHooks;

impl WasiHttpHooks for LocalHooks {
    fn send_request(
        &mut self,
        _request: http::Request<wasmtime_wasi_http::WasiBody>,
        _options: Option<wasmtime_wasi_http::RequestOptions>,
        _fut: Box<dyn std::future::Future<Output = Result<(), wasmtime_wasi_http::Error>> + Send>,
    ) -> Box<
        dyn std::future::Future<
                Output = Result<
                    (
                        http::Response<wasmtime_wasi_http::WasiBody>,
                        Box<
                            dyn std::future::Future<Output = Result<(), wasmtime_wasi_http::Error>>
                                + Send,
                        >,
                    ),
                    wasmtime_wasi_http::Error,
                >,
            > + Send,
    > {
        Box::new(async { Err(wasmtime_wasi_http::Error::HttpRequestDenied) })
    }
}
