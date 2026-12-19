//! Acceptance stand-in for the Cloudflare Worker that serves billing email
//! batches and accepts ACK once the collector has saved + checkpointed.

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:billing-worker-mock@0.1.0;

        world billing-worker-mock {
            import systemw:state/state@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            import wasi:logging/logging;
            import wasi:http/types@0.3.0;
            export wasi:http/handler@0.3.0;
            export systemw:trigger/oneshot@0.1.0;
        }
    "#,
    world: "billing-worker-mock",
    with: {
        "systemw:state/state@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "wasi:logging/logging": generate,
        "wasi:clocks/types@0.3.0": generate,
        "wasi:http/types@0.3.0": generate,
        "wasi:http/handler@0.3.0": generate,
        "systemw:trigger/oneshot@0.1.0": generate,
    },
});

reference_guest_common::reference_http_server!();

use serde_json::json;
use systemw_sdk::KvStore;
use systemw_sdk::wasm::WasmKv;

fn text(kv: &WasmKv, key: &str) -> String {
    kv.get(key)
        .ok()
        .flatten()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_default()
}

fn bump(kv: &mut WasmKv, key: &str) -> u64 {
    let value = text(kv, key).parse::<u64>().unwrap_or(0) + 1;
    kv.set(key, value.to_string().as_bytes())
        .expect("set counter");
    value
}

fn batch_payload() -> String {
    serde_json::to_string(&json!({
        "batch_id": "batch-1",
        "next_cursor": "cursor-1",
        "emails": [
            {
                "email_id": "email-100",
                "message_id": "message-100",
                "from": "billing@vendor.example",
                "subject": "Invoice 100",
                "body": "Your invoice 100 for 12.99 USD",
                "payment": {
                    "payment_id": "payment-42",
                    "amount_cents": 1299,
                    "currency": "USD",
                    "merchant": "Vendor A"
                }
            },
            {
                "email_id": "email-101",
                "message_id": "message-101",
                "from": "ap@vendor.example",
                "subject": "Invoice 101",
                "body": "Second invoice 101 for 18.00 USD",
                "payment": {
                    "payment_id": "payment-42",
                    "amount_cents": 1800,
                    "currency": "USD",
                    "merchant": "Vendor A"
                }
            }
        ]
    }))
    .expect("serialize batch")
}

impl exports::wasi::http::handler::Guest for Component {
    async fn handle(
        request: wasi::http::types::Request,
    ) -> Result<wasi::http::types::Response, wasi::http::types::ErrorCode> {
        let method = format!("{:?}", request.get_method());
        let path = request
            .get_path_with_query()
            .unwrap_or_else(|| "/".to_owned());
        let _body = reference_http_read_body(request).await;
        let mut kv = WasmKv::open_default()
            .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("kv".into())))?;
        if path.starts_with("/billing/ack") {
            if !method.contains("Post") {
                return reference_http_respond_json(405, r#"{"error":"method-not-allowed"}"#);
            }
            kv.set("acked", b"true")
                .map_err(|_| wasi::http::types::ErrorCode::InternalError(Some("kv".into())))?;
            bump(&mut kv, "ack_count");
            reference_http_respond_json(200, r#"{"ok":true}"#)
        } else if path.starts_with("/billing/emails") {
            if !method.contains("Get") {
                return reference_http_respond_json(405, r#"{"error":"method-not-allowed"}"#);
            }
            let acked = text(&kv, "acked") == "true";
            if acked {
                let empty = serde_json::to_string(&json!({
                    "batch_id": "batch-empty",
                    "next_cursor": "cursor-1",
                    "emails": []
                }))
                .expect("serialize empty batch");
                reference_http_respond_json(200, &empty)
            } else {
                bump(&mut kv, "deliver_count");
                reference_http_respond_json(200, &batch_payload())
            }
        } else {
            reference_http_respond_json(404, r#"{"error":"not-found"}"#)
        }
    }
}

struct Component;

impl exports::systemw::trigger::oneshot::Guest for Component {
    async fn handle(trigger: String) {
        if trigger == "reset" {
            let mut kv = WasmKv::open_default().expect("open kv");
            kv.set("acked", b"false").expect("reset acked");
            systemw_sdk::wasm::checkpoint()
                .await
                .expect("checkpoint reset");
        }
    }
}

export!(Component);
