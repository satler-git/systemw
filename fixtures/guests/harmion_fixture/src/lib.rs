//! Guest fixture exercising `harmion:content` and `harmion:subscribe`.
//! Build with:
//!   nix develop --command cargo build --release --target wasm32-wasip3

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:harmion@0.1.0;

        world guest-harmion {
            import systemw:state/state@0.1.0;
            import systemw:alarm/alarm@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            import wasi:config/store@0.2.0-rc.1;
            import wasi:logging/logging;
            import harmion:content/content@0.1.0;
            export systemw:trigger/scheduled@0.1.0;
            export systemw:trigger/oneshot@0.1.0;
            export harmion:subscribe/trigger@0.1.0;
        }
    "#,
    world: "guest-harmion",
    with: {
        "systemw:state/state@0.1.0": generate,
        "systemw:alarm/alarm@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "wasi:config/store@0.2.0-rc.1": generate,
        "wasi:logging/logging": generate,
        "harmion:content/content@0.1.0": generate,
        "systemw:trigger/scheduled@0.1.0": generate,
        "systemw:trigger/oneshot@0.1.0": generate,
        "harmion:subscribe/trigger@0.1.0": generate,
    },
});

use systemw_harmion_sdk::wasm::{self, BatchOperation, Field, FieldValue, SaveCommand, Value};
use systemw_harmion_sdk::{Condition, Dedupe, EditSession, VersionLedger};
use systemw_sdk::KvStore;
use systemw_sdk::wasm::WasmKv;

const CONTENT_ID: [u8; 32] = [0x22; 32];
const REQUEST_ID: [u8; 32] = [0x44; 32];
const PAGE_ID: [u8; 32] = [0x55; 32];
const IMAGE_ID: [u8; 32] = [0x66; 32];

fn put(kv: &mut WasmKv, key: &str, value: &[u8]) {
    kv.set(key, value).expect("set kv");
}

fn put_text(kv: &mut WasmKv, key: &str, value: impl ToString) {
    put(kv, key, value.to_string().as_bytes());
}

struct Component;

async fn handle_trigger(trigger: String) {
    let mut kv = WasmKv::open_default().expect("open kv");
    match trigger.as_str() {
        "create" => {
            let command = SaveCommand::Create(vec![
                FieldValue {
                    field: Field::Body,
                    value: Value::Body("hello from guest".to_owned()),
                },
                FieldValue {
                    field: Field::Kind("mote".to_owned()),
                    value: Value::Kind(true),
                },
            ]);
            let result = wasm::save(&REQUEST_ID, &CONTENT_ID, command)
                .await
                .expect("harmion save");
            put(&mut kv, "update_id", &result.update_id);
            put(&mut kv, "edit_token", &result.edit_token);
            put_text(&mut kv, "token_len", result.edit_token.len());
        }
        "create-edit" => {
            let created = wasm::save(
                &[0x47; 32],
                &CONTENT_ID,
                SaveCommand::Create(vec![
                    FieldValue {
                        field: Field::Body,
                        value: Value::Body("initial".to_owned()),
                    },
                    FieldValue {
                        field: Field::Kind("mote".to_owned()),
                        value: Value::Kind(true),
                    },
                ]),
            )
            .await
            .expect("harmion create");
            let mut session =
                EditSession::from_view(&CONTENT_ID, &created.edit_token, None).expect("session");
            let command = session.edit_command(vec![FieldValue {
                field: Field::Body,
                value: Value::Body("edited hello".to_owned()),
            }]);
            let edited = wasm::save_with_session(&mut session, &[0x48; 32], command)
                .await
                .expect("harmion edit");
            put(&mut kv, "edit_update_id", &edited.update_id);
            put(&mut kv, "edit_token", session.token());
            put_text(&mut kv, "token_len", session.token().len());
        }
        "fetch" => {
            let view = wasm::get(&CONTENT_ID, true).await.expect("harmion get");
            put(&mut kv, "body", view.body.as_bytes());
            put(&mut kv, "edit_token", &view.edit_token);
            put_text(&mut kv, "token_len", view.edit_token.len());
            put_text(&mut kv, "attr_count", view.attributes.len());
            put_text(
                &mut kv,
                "body_update_id_len",
                view.body_update_id.as_ref().map_or(0, Vec::len),
            );
            put_text(&mut kv, "kinds", view.kinds.join(","));
        }
        "query" => {
            let page = wasm::query(&Condition::kind("mote"), 32, false)
                .await
                .expect("harmion query");
            put_text(&mut kv, "query_count", page.items.len());
            put_text(
                &mut kv,
                "query_cursor_len",
                page.next.as_ref().map_or(0, Vec::len),
            );
            if let Some(item) = page.items.first() {
                put(&mut kv, "query_body", item.body.as_bytes());
                put_text(&mut kv, "query_token_len", item.edit_token.len());
            }
        }
        "search" => {
            let page = wasm::search("hello", Some(&[Field::Body]), &Condition::kind("mote"), 32)
                .await
                .expect("harmion search");
            put_text(&mut kv, "search_count", page.items.len());
            if let Some(item) = page.items.first() {
                put_text(
                    &mut kv,
                    "search_excerpt",
                    item.fields
                        .first()
                        .and_then(|f| f.excerpt.clone())
                        .unwrap_or_default(),
                );
            }
        }
        "conflicts" => {
            let conflicts = wasm::get_conflicts(&CONTENT_ID, false)
                .await
                .expect("harmion conflicts");
            put_text(&mut kv, "conflict_count", conflicts.candidates.len());
            put_text(
                &mut kv,
                "conflict_token_len",
                conflicts.view.edit_token.len(),
            );
        }
        "batch" => {
            let result = wasm::save_batch(
                &[0x49; 32],
                vec![BatchOperation {
                    content_id: vec![0x23; 32],
                    command: SaveCommand::Create(vec![FieldValue {
                        field: Field::Body,
                        value: Value::Body("batch".to_owned()),
                    }]),
                }],
            )
            .await
            .expect("harmion batch");
            put_text(&mut kv, "batch_count", result.results.len());
            put_text(&mut kv, "batch_saved", result.saved);
        }
        "original" => {
            let descriptor = wasm::original_prepare(&IMAGE_ID, "pic.png", "image/png", b"123")
                .await
                .expect("harmion original prepare");
            let committed = wasm::original_commit(
                &[0x4a; 32],
                &PAGE_ID,
                vec![descriptor],
                SaveCommand::Create(vec![FieldValue {
                    field: Field::Body,
                    value: Value::Body("page".to_owned()),
                }]),
            )
            .await
            .expect("harmion original commit");
            let opened = wasm::original_open(&IMAGE_ID)
                .await
                .expect("harmion original open");
            put_text(&mut kv, "original_commit_id_len", committed.update_id.len());
            put(&mut kv, "original_bytes", &opened);
        }
        "typed-error" => match wasm::get(&CONTENT_ID, true).await {
            Ok(_) => put_text(&mut kv, "typed_error", "ok"),
            Err(systemw_harmion_sdk::SdkError::Api(err)) => {
                put_text(&mut kv, "typed_error", format!("{err:?}"));
            }
            Err(other) => put_text(&mut kv, "typed_error", format!("{other}")),
        },
        "mote-image" => {
            let image_hex = "66".repeat(32);
            let fields = vec![
                FieldValue {
                    field: Field::Body,
                    value: Value::Body("Receipt for lunch: total 12.00 USD".to_owned()),
                },
                FieldValue {
                    field: Field::Kind("mote".to_owned()),
                    value: Value::Kind(true),
                },
                FieldValue {
                    field: Field::Attribute(("mote".to_owned(), "capture_id".to_owned())),
                    value: Value::Attribute("\"capture-1\"".to_owned()),
                },
                FieldValue {
                    field: Field::Attribute(("mote".to_owned(), "image_id".to_owned())),
                    value: Value::Attribute(format!("\"{image_hex}\"")),
                },
            ];
            if let Err(err) =
                wasm::save(&[0x4b; 32], &[0x24; 32], SaveCommand::Create(fields)).await
            {
                systemw_sdk::wasm::log(
                    systemw_sdk::wasm::logging::Level::Error,
                    "fixture",
                    &format!("mote-image save failed: {err:?}"),
                );
                panic!("mote-image save failed");
            }
        }
        "mote-update" => {
            let view = wasm::get(&[0x24; 32], true).await.expect("mote view");
            let mut session = EditSession::from_view(
                &[0x24; 32],
                &view.edit_token,
                view.body_update_id.as_deref(),
            )
            .expect("mote edit session");
            let command = session.edit_command(vec![
                FieldValue {
                    field: Field::Body,
                    value: Value::Body("Receipt for dinner: total 20.00 USD".to_owned()),
                },
                FieldValue {
                    field: Field::Attribute(("mote".to_owned(), "image_id".to_owned())),
                    value: Value::Absent,
                },
            ]);
            wasm::save_with_session(&mut session, &[0x4c; 32], command)
                .await
                .expect("mote update");
            put_text(&mut kv, "mote_update_ok", "1");
        }
        "query-summary" => {
            let page = wasm::query(&Condition::kind("mote-summary"), 32, false)
                .await
                .expect("query summary");
            put_text(&mut kv, "summary_count", page.items.len());
            if let Some(first) = page.items.first() {
                put(&mut kv, "summary_body", first.body.as_bytes());
                put_text(&mut kv, "summary_kinds", first.kinds.join(","));
            }
        }
        "query-billing" => {
            let emails = wasm::query(&Condition::kind("billing-email"), 32, false)
                .await
                .expect("query billing emails");
            put_text(&mut kv, "billing_email_count", emails.items.len());
            if let Some(first) = emails.items.first() {
                put(&mut kv, "billing_email_body", first.body.as_bytes());
            }
            let payments = wasm::query(&Condition::kind("billing-payment"), 32, false)
                .await
                .expect("query billing payments");
            put_text(&mut kv, "billing_payment_count", payments.items.len());
            if let Some(first) = payments.items.first() {
                put(&mut kv, "billing_payment_body", first.body.as_bytes());
                put_text(&mut kv, "billing_payment_attrs", first.attributes.len());
            }
        }
        other => {
            put_text(&mut kv, "unknown_trigger", other);
        }
    }
    systemw_sdk::wasm::checkpoint().await.expect("checkpoint");
}

#[systemw_sdk::scheduled]
async fn on_scheduled(trigger: String) {
    handle_trigger(trigger).await;
}

#[systemw_sdk::oneshot]
async fn on_oneshot(trigger: String) {
    handle_trigger(trigger).await;
}

impl exports::harmion::subscribe::trigger::Guest for Component {
    async fn handle(event: exports::harmion::subscribe::trigger::Event) {
        let mut kv = WasmKv::open_default().expect("open kv");
        let mut store = wasm::WasmVersionStore::open_default().expect("open version store");
        let mut ledger = VersionLedger::new(&mut store, "fixture:seen").expect("ledger");
        let mut processed = 0u32;
        let mut duplicates = 0u32;
        for upsert in &event.upserts {
            let version = upsert
                .body_update_id
                .as_deref()
                .expect("body_update_id in fixture");
            match ledger
                .apply_once(&upsert.id, version, || {
                    processed += 1;
                    Ok(())
                })
                .expect("apply once")
            {
                Dedupe::New => {}
                Dedupe::Duplicate => duplicates += 1,
            }
        }
        let previous = kv
            .get("sub_snapshot_events")
            .expect("get")
            .map(|bytes| String::from_utf8(bytes).unwrap().parse::<u32>().unwrap())
            .unwrap_or(0);
        if event.snapshot {
            put_text(&mut kv, "sub_snapshot_events", previous + 1);
            if let Some(first) = event.upserts.first() {
                put(&mut kv, "sub_first_id", &first.id);
                put(&mut kv, "sub_first_body", first.body.as_bytes());
            }
        } else {
            put_text(&mut kv, "sub_change_events", event.sequence);
        }
        let previous_processed = kv
            .get("sub_processed")
            .expect("get")
            .map(|bytes| String::from_utf8(bytes).unwrap().parse::<u32>().unwrap())
            .unwrap_or(0);
        put_text(&mut kv, "sub_processed", previous_processed + processed);
        put_text(&mut kv, "sub_duplicates", duplicates);
        put_text(&mut kv, "sub_removes", event.removes.len());
        put(&mut kv, "sub_cursor", &event.cursor);
        put_text(&mut kv, "sub_snapshot_flag", event.snapshot);
        systemw_sdk::wasm::checkpoint().await.expect("checkpoint");
    }
}

export!(Component);
