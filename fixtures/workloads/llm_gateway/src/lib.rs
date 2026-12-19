//! Reference `llm-gateway` instance with the privilege boundary from
//! `systemw.md` §5.7: the Mote router has no internet/API-key capability and
//! calls this instance over `http://llm-gateway.systemw.internal/`.
//!
//! The reference gateway uses deterministic rules instead of an external LLM
//! so acceptance runs without network credentials; production gateways can
//! add external `https` allowlists and Secret headers without changing the
//! router.

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:llm-gateway@0.1.0;

        world llm-gateway {
            import systemw:state/state@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            import wasi:logging/logging;
            export wasi:http/handler@0.3.0;
        }
    "#,
    world: "llm-gateway",
    with: {
        "systemw:state/state@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "wasi:logging/logging": generate,
        "wasi:clocks/types@0.3.0": generate,
        "wasi:http/types@0.3.0": generate,
        "wasi:http/handler@0.3.0": generate,
    },
});

reference_guest_common::reference_http_server!();

use serde_json::{Value as Json, json};
use systemw_sdk::KvStore;
use systemw_sdk::wasm::WasmKv;

fn classify(body: &str, image_hex: Option<&str>) -> Vec<String> {
    let lower = body.to_lowercase();
    let mut labels = Vec::new();
    if ["invoice", "receipt", "payment", "total", "請求", "領収"]
        .iter()
        .any(|needle| lower.contains(needle))
    {
        labels.push("finance".to_owned());
    }
    if ["meeting", "schedule", "calendar", "予定"]
        .iter()
        .any(|needle| lower.contains(needle))
    {
        labels.push("calendar".to_owned());
    }
    if image_hex.is_some_and(|hex| !hex.is_empty()) {
        labels.push("visual".to_owned());
    }
    if labels.is_empty() {
        labels.push("general".to_owned());
    }
    labels
}

struct Component;

impl exports::wasi::http::handler::Guest for Component {
    async fn handle(
        request: wasi::http::types::Request,
    ) -> Result<wasi::http::types::Response, wasi::http::types::ErrorCode> {
        let method = format!("{:?}", request.get_method());
        let path = request
            .get_path_with_query()
            .unwrap_or_else(|| "/".to_owned());
        let body = reference_http_read_body(request).await;
        if !method.contains("Post") || !path.starts_with("/v1/interpret") {
            return reference_http_respond_json(404, r#"{"error":"not-found"}"#);
        }
        let payload: Json = match serde_json::from_slice(&body) {
            Ok(value) => value,
            Err(_) => {
                return reference_http_respond_json(400, r#"{"error":"invalid-json"}"#);
            }
        };
        let Some(capture_body) = payload.get("body").and_then(Json::as_str) else {
            return reference_http_respond_json(400, r#"{"error":"missing-body"}"#);
        };
        let image_hex = payload
            .get("image_hex")
            .and_then(Json::as_str)
            .filter(|hex| !hex.is_empty());
        let labels = classify(capture_body, image_hex);
        let mut summary: String = capture_body.chars().take(120).collect();
        if capture_body.chars().count() > 120 {
            summary.push_str("...");
        }
        if let Some(hex) = image_hex {
            summary.push_str(&format!(" [image: {} bytes]", hex.len() / 2));
        }
        let mut kv = WasmKv::open_default()
            .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("kv".into())))?;
        let previous = kv
            .get("gateway_requests")
            .ok()
            .flatten()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .and_then(|text| text.parse::<u64>().ok())
            .unwrap_or(0);
        kv.set("gateway_requests", (previous + 1).to_string().as_bytes())
            .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("kv".into())))?;
        let source = payload
            .get("content_id")
            .and_then(Json::as_str)
            .unwrap_or("");
        kv.set("gateway_last_source", source.as_bytes())
            .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("kv".into())))?;
        let image_bytes = image_hex.map_or(0, |hex| hex.len() / 2);
        kv.set(
            "gateway_last_image_bytes",
            image_bytes.to_string().as_bytes(),
        )
        .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("kv".into())))?;
        let response = json!({
            "summary": summary,
            "labels": labels,
            "model": "reference-rule-v1",
        });
        reference_http_respond_json(
            200,
            &serde_json::to_string(&response).expect("serialize gateway response"),
        )
    }
}

export!(Component);
