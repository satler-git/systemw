//! Reference workload: Mote -> LLM routing (`bounded-lease`).
//!
//! Subscribes to Harmion Mote captures through `ext-harmion`, fetches an
//! attached original image when `mote.image_id` is present, sends the capture
//! to the internal `llm-gateway` instance through `wasi:http`, and writes the
//! interpretation back as a `mote-summary` Content. Versions are deduplicated
//! with the SDK `VersionLedger` so snapshot/changes replays and restarts do
//! not double-process a capture. The version hash covers body, kinds and
//! attributes, including attribute-only edits.

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:mote-router@0.1.0;

        world mote-router {
            import systemw:state/state@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            import wasi:config/store@0.2.0-rc.1;
            import wasi:logging/logging;
            import wasi:http/types@0.3.0;
            import wasi:http/client@0.3.0;
            import harmion:content/content@0.1.0;
            export harmion:subscribe/trigger@0.1.0;
        }
    "#,
    world: "mote-router",
    with: {
        "systemw:state/state@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "wasi:config/store@0.2.0-rc.1": generate,
        "wasi:logging/logging": generate,
        "wasi:clocks/types@0.3.0": generate,
        "wasi:http/types@0.3.0": generate,
        "wasi:http/client@0.3.0": generate,
        "harmion:content/content@0.1.0": generate,
        "harmion:subscribe/trigger@0.1.0": generate,
    },
});

reference_guest_common::reference_http_client!();

use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use systemw_harmion_sdk::wasm::{
    self, Field, FieldValue, SaveCommand, Value as SaveValue, WasmVersionStore,
};
use systemw_harmion_sdk::{Dedupe, EditSession, VersionLedger};
use systemw_sdk::KvStore;
use systemw_sdk::wasm::WasmKv;

const SUMMARY_KIND: &str = "mote-summary";
const LEDGER_PREFIX: &str = "mote-router:seen";

fn id32(domain: &str, parts: &[&str]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(domain.as_bytes());
    for part in parts {
        hasher.update([0u8]);
        hasher.update(part.as_bytes());
    }
    hasher.finalize().into()
}

fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (index, pair) in text.as_bytes().chunks_exact(2).enumerate() {
        let high = (pair[0] as char).to_digit(16)?;
        let low = (pair[1] as char).to_digit(16)?;
        out[index] = ((high << 4) | low) as u8;
    }
    Some(out)
}

fn attr(namespace: &str, key: &str, value: &Json) -> FieldValue {
    FieldValue {
        field: Field::Attribute((namespace.to_owned(), key.to_owned())),
        value: SaveValue::Attribute(serde_json::to_string(value).expect("serialize attribute")),
    }
}

fn bump(kv: &mut WasmKv, key: &str, delta: u64) {
    let previous = kv
        .get(key)
        .ok()
        .flatten()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|text| text.parse::<u64>().ok())
        .unwrap_or(0);
    kv.set(key, previous.saturating_add(delta).to_string().as_bytes())
        .expect("write counter");
}

fn log(level: systemw_sdk::wasm::logging::Level, message: &str) {
    systemw_sdk::wasm::log(level, "mote-router", message);
}

struct LocalAttribute {
    namespace: String,
    key: String,
    value_json: String,
}

struct Upsert {
    id: Vec<u8>,
    body: String,
    kinds: Vec<String>,
    attributes: Vec<LocalAttribute>,
    body_update_id: Option<Vec<u8>>,
}

/// Composite Content version so attribute-only and kind-only changes are not
/// mistaken for duplicates of an earlier body version.
fn version_of(view: &Upsert) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"systemw/mote-content-version/v1");
    hasher.update([0u8]);
    hasher.update(reference_guest_common::hex(&view.id).as_bytes());
    hasher.update([0u8]);
    hasher.update(view.body.as_bytes());
    hasher.update([0u8]);
    let mut kinds = view.kinds.clone();
    kinds.sort();
    for kind in kinds {
        hasher.update(kind.as_bytes());
        hasher.update([0x1f]);
    }
    hasher.update([0u8]);
    let mut attributes: Vec<String> = view
        .attributes
        .iter()
        .map(|attribute| {
            format!(
                "{}\u{1f}{}\u{1f}{}",
                attribute.namespace, attribute.key, attribute.value_json
            )
        })
        .collect();
    attributes.sort();
    for attribute in attributes {
        hasher.update(attribute.as_bytes());
        hasher.update([0x1e]);
    }
    hasher.update([0u8]);
    if let Some(body_update_id) = &view.body_update_id {
        hasher.update(reference_guest_common::hex(body_update_id).as_bytes());
    }
    hasher.finalize().into()
}

fn existing_source_version(view: &wasm::ReadView) -> Option<String> {
    view.attributes
        .iter()
        .find(|attribute| attribute.namespace == "mote" && attribute.key == "source_version")
        .and_then(|attribute| serde_json::from_str::<String>(&attribute.value_json).ok())
}

fn summary_fields(
    source_hex: &str,
    version_hex: &str,
    reply: &GatewayReply,
    image_bytes: Option<usize>,
    include_absent_image: bool,
) -> Vec<FieldValue> {
    let mut fields = vec![
        FieldValue {
            field: Field::Body,
            value: SaveValue::Body(reply.summary.clone()),
        },
        FieldValue {
            field: Field::Kind(SUMMARY_KIND.to_owned()),
            value: SaveValue::Kind(true),
        },
        attr("mote", "source_id", &json!(source_hex)),
        attr("mote", "source_version", &json!(version_hex)),
        attr("mote", "labels", &json!(reply.labels)),
        attr("mote", "model", &json!(reply.model)),
        attr("mote", "origin", &json!("mote-router")),
    ];
    match image_bytes {
        Some(bytes) => fields.push(attr("mote", "image_bytes", &json!(bytes))),
        None if include_absent_image => fields.push(FieldValue {
            field: Field::Attribute(("mote".to_owned(), "image_bytes".to_owned())),
            value: SaveValue::Absent,
        }),
        None => {}
    }
    fields
}

struct GatewayReply {
    summary: String,
    labels: Vec<String>,
    model: String,
}

async fn call_gateway(gateway_url: &str, payload: &Json) -> Result<GatewayReply, String> {
    let body = serde_json::to_vec(payload).map_err(|err| format!("serialize payload: {err}"))?;
    let reply = reference_http_send_json(gateway_url, "POST", Some(body))
        .await
        .map_err(|err| format!("llm-gateway call failed: {err}"))?;
    if !(200..300).contains(&reply.status) {
        return Err(format!("llm-gateway returned {}", reply.status));
    }
    if reply.body.len() > 64 * 1024 {
        return Err("llm-gateway response exceeds 64 KiB".to_owned());
    }
    let json: Json =
        serde_json::from_slice(&reply.body).map_err(|err| format!("invalid gateway JSON: {err}"))?;
    let summary = json
        .get("summary")
        .and_then(Json::as_str)
        .filter(|text| !text.is_empty() && text.len() <= 8192)
        .ok_or_else(|| "llm-gateway summary missing or too long".to_owned())?
        .to_owned();
    let label_items = json
        .get("labels")
        .and_then(Json::as_array)
        .ok_or_else(|| "llm-gateway labels missing or not an array".to_owned())?;
    if label_items.is_empty() || label_items.len() > 32 {
        return Err("llm-gateway labels count out of range".to_owned());
    }
    let mut labels = Vec::with_capacity(label_items.len());
    for item in label_items {
        let label = item
            .as_str()
            .filter(|text| !text.is_empty() && text.len() <= 64)
            .ok_or_else(|| "llm-gateway label is not a bounded string".to_owned())?;
        labels.push(label.to_owned());
    }
    let model = json
        .get("model")
        .and_then(Json::as_str)
        .filter(|text| !text.is_empty() && text.len() <= 128)
        .ok_or_else(|| "llm-gateway model missing or too long".to_owned())?
        .to_owned();
    Ok(GatewayReply {
        summary,
        labels,
        model,
    })
}

async fn write_summary(
    source_id: &[u8],
    version: &[u8],
    reply: &GatewayReply,
    image_bytes: Option<usize>,
) -> Result<(), String> {
    let source_hex = reference_guest_common::hex(source_id);
    let version_hex = reference_guest_common::hex(version);
    let summary_id = id32("systemw/mote-summary/v1", &[&source_hex]);
    match wasm::get(&summary_id, true).await {
        Ok(view) => {
            if existing_source_version(&view).as_deref() == Some(version_hex.as_str()) {
                // A crash after the summary save but before the ledger mark
                // must not re-use the Create request ID with Edit bytes.
                return Ok(());
            }
            let mut session = EditSession::from_view(
                &summary_id,
                &view.edit_token,
                view.body_update_id.as_deref(),
            )
            .map_err(|err| format!("summary edit session: {err:?}"))?;
            let fields =
                summary_fields(&source_hex, &version_hex, reply, image_bytes, true);
            let command = session.edit_command(fields);
            let request_id = id32(
                "systemw/mote-summary-edit-request/v1",
                &[&source_hex, &version_hex],
            );
            wasm::save_with_session(&mut session, &request_id, command)
                .await
                .map_err(|err| format!("summary edit failed: {err:?}"))?;
        }
        Err(err) if err.is_not_found() => {
            let fields =
                summary_fields(&source_hex, &version_hex, reply, image_bytes, false);
            let request_id = id32(
                "systemw/mote-summary-create-request/v1",
                &[&source_hex, &version_hex],
            );
            wasm::save(&request_id, &summary_id, SaveCommand::Create(fields))
                .await
                .map_err(|err| format!("summary create failed: {err:?}"))?;
        }
        Err(err) => return Err(format!("summary lookup failed: {err:?}")),
    }
    let mut kv = WasmKv::open_default().map_err(|err| format!("open kv: {err}"))?;
    kv.set("mote_last_summary_id", &summary_id)
        .map_err(|err| format!("set summary id: {err}"))?;
    kv.set("mote_last_summary_body", reply.summary.as_bytes())
        .map_err(|err| format!("set summary body: {err}"))?;
    kv.set(
        "mote_last_labels",
        serde_json::to_string(&reply.labels)
            .map_err(|err| format!("serialize labels: {err}"))?
            .as_bytes(),
    )
    .map_err(|err| format!("set labels: {err}"))?;
    kv.set("mote_last_model", reply.model.as_bytes())
        .map_err(|err| format!("set model: {err}"))?;
    bump(&mut kv, "mote_processed", 1);
    Ok(())
}

async fn process_upsert(
    gateway_url: &str,
    kv: &mut WasmKv,
    upsert: &Upsert,
) -> Result<(), String> {
    let version = version_of(upsert);
    let duplicate = {
        let mut store = WasmVersionStore::open_default().map_err(|err| format!("{err:?}"))?;
        let ledger =
            VersionLedger::new(&mut store, LEDGER_PREFIX).map_err(|err| format!("{err:?}"))?;
        ledger
            .check(&upsert.id, &version)
            .map_err(|err| format!("check version: {err:?}"))?
            == Dedupe::Duplicate
    };
    if duplicate {
        bump(kv, "mote_duplicates", 1);
        return Ok(());
    }

    let mut image_hex: Option<String> = None;
    let mut image_bytes: Option<usize> = None;
    let mut image_id: Option<[u8; 32]> = None;
    for attribute in &upsert.attributes {
        if attribute.namespace == "mote" && attribute.key == "image_id" {
            if let Ok(Json::String(hex_text)) =
                serde_json::from_str::<Json>(&attribute.value_json)
            {
                image_id = parse_hex32(&hex_text);
            }
        }
    }
    if let Some(image_id) = image_id {
        match wasm::original_open(&image_id).await {
            Ok(bytes) => {
                image_bytes = Some(bytes.len());
                image_hex = Some(reference_guest_common::hex(&bytes));
                bump(kv, "mote_images", 1);
                kv.set("mote_last_image_len", bytes.len().to_string().as_bytes())
                    .map_err(|err| format!("set image len: {err}"))?;
            }
            Err(err) => {
                // A missing/forbidden original is a normal capture without
                // an attached image; keep processing the capture's text.
                log(
                    systemw_sdk::wasm::logging::Level::Warn,
                    &format!(
                        "original-open failed for {}: {err:?}; continuing without image",
                        reference_guest_common::hex(&image_id)
                    ),
                );
            }
        }
    }

    let attributes: Vec<Json> = upsert
        .attributes
        .iter()
        .map(|attribute| {
            json!({
                "namespace": attribute.namespace,
                "key": attribute.key,
                "value_json": attribute.value_json,
            })
        })
        .collect();
    let payload = json!({
        "content_id": reference_guest_common::hex(&upsert.id),
        "body": upsert.body,
        "kinds": upsert.kinds,
        "attributes": attributes,
        "image_hex": image_hex,
    });
    let reply = call_gateway(gateway_url, &payload).await?;
    write_summary(&upsert.id, &version, &reply, image_bytes).await?;

    let mut store = WasmVersionStore::open_default().map_err(|err| format!("{err:?}"))?;
    let mut ledger =
        VersionLedger::new(&mut store, LEDGER_PREFIX).map_err(|err| format!("{err:?}"))?;
    ledger
        .mark(&upsert.id, &version)
        .map_err(|err| format!("mark version: {err:?}"))?;
    systemw_sdk::wasm::checkpoint()
        .await
        .map_err(|err| format!("checkpoint mote processing: {err}"))?;
    Ok(())
}

struct Component;

impl exports::harmion::subscribe::trigger::Guest for Component {
    async fn handle(event: exports::harmion::subscribe::trigger::Event) {
        let gateway_url = systemw_sdk::wasm::config_get("llm_gateway_url")
            .filter(|value| !value.is_empty())
            .expect("llm_gateway_url is required");
        let mut kv = WasmKv::open_default().expect("open kv");
        let last_sequence = kv
            .get("mote_last_sequence")
            .ok()
            .flatten()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .and_then(|text| text.parse::<u64>().ok())
            .unwrap_or(0);
        if !event.snapshot && event.sequence < last_sequence {
            log(
                systemw_sdk::wasm::logging::Level::Warn,
                &format!(
                    "ignoring stale subscribe event sequence {} (last {last_sequence})",
                    event.sequence
                ),
            );
            return;
        }

        let mut failed = 0u64;
        for upsert in &event.upserts {
            let upsert = Upsert {
                id: upsert.id.clone(),
                body: upsert.body.clone(),
                kinds: upsert.kinds.clone(),
                attributes: upsert
                    .attributes
                    .iter()
                    .map(|attribute| LocalAttribute {
                        namespace: attribute.namespace.clone(),
                        key: attribute.key.clone(),
                        value_json: attribute.value_json.clone(),
                    })
                    .collect(),
                body_update_id: upsert.body_update_id.clone(),
            };
            match process_upsert(&gateway_url, &mut kv, &upsert).await {
                Ok(()) => {}
                Err(err) => {
                    failed += 1;
                    log(
                        systemw_sdk::wasm::logging::Level::Error,
                        &format!(
                            "capture {} failed: {err}",
                            reference_guest_common::hex(&upsert.id)
                        ),
                    );
                }
            }
        }
        for removed in &event.removes {
            let mut store = WasmVersionStore::open_default().expect("open version store");
            let mut ledger = VersionLedger::new(&mut store, LEDGER_PREFIX).expect("ledger");
            ledger
                .forget(removed)
                .map_err(|err| format!("forget version: {err:?}"))
                .expect("forget removed version");
            bump(&mut kv, "mote_removes", 1);
        }
        if !event.snapshot && event.sequence > last_sequence {
            kv.set("mote_last_sequence", event.sequence.to_string().as_bytes())
                .expect("set last sequence");
        }
        systemw_sdk::wasm::checkpoint()
            .await
            .expect("checkpoint subscribe");
        if failed > 0 {
            // Trap so the host withholds cursor acknowledgment and retries
            // the same event. Already-processed captures are skipped by the
            // composite VersionLedger.
            panic!("mote-router: {failed} capture(s) failed");
        }
    }
}

export!(Component);
