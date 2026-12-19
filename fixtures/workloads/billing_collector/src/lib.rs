//! Reference workload: Billing Collector (`strict`).
//!
//! Pulls payment emails from a Cloudflare Worker, stores each email 1:1 in
//! Harmion as `billing-email`, folds many emails sharing one `payment_id`
//! into a single `billing-payment` Content, then checkpoints local KV before
//! acknowledging the batch to the Worker. Replays after a crash before ACK
//! are idempotent through deterministic Content IDs and read/merge checks.

wit_bindgen::generate!({
    path: "../../../wit",
    inline: r#"
        package fixture:billing-collector@0.1.0;

        world billing-collector {
            import systemw:state/state@0.1.0;
            import wasi:keyvalue/store@0.2.0-draft;
            import wasi:config/store@0.2.0-rc.1;
            import wasi:logging/logging;
            import wasi:http/types@0.3.0;
            import wasi:http/client@0.3.0;
            import harmion:content/content@0.1.0;
            export systemw:trigger/scheduled@0.1.0;
            export systemw:trigger/oneshot@0.1.0;
        }
    "#,
    world: "billing-collector",
    with: {
        "systemw:state/state@0.1.0": generate,
        "wasi:keyvalue/store@0.2.0-draft": generate,
        "wasi:config/store@0.2.0-rc.1": generate,
        "wasi:logging/logging": generate,
        "wasi:clocks/types@0.3.0": generate,
        "wasi:http/types@0.3.0": generate,
        "wasi:http/client@0.3.0": generate,
        "harmion:content/content@0.1.0": generate,
        "systemw:trigger/scheduled@0.1.0": generate,
        "systemw:trigger/oneshot@0.1.0": generate,
    },
});

reference_guest_common::reference_http_client!();

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use systemw_harmion_sdk::EditSession;
use systemw_harmion_sdk::wasm::{self, Field, FieldValue, SaveCommand, Value as SaveValue};
use systemw_sdk::KvStore;
use systemw_sdk::wasm::WasmKv;

const EMAIL_KIND: &str = "billing-email";
const PAYMENT_KIND: &str = "billing-payment";

#[derive(Debug, Clone)]
struct Email {
    email_id: String,
    message_id: String,
    from: String,
    subject: String,
    body: String,
    payment_id: String,
    amount_cents: u64,
    currency: String,
    merchant: String,
}

fn id32(domain: &str, parts: &[&str]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(domain.as_bytes());
    for part in parts {
        hasher.update([0u8]);
        hasher.update(part.as_bytes());
    }
    hasher.finalize().into()
}

fn attr(namespace: &str, key: &str, value: &Json) -> FieldValue {
    FieldValue {
        field: Field::Attribute((namespace.to_owned(), key.to_owned())),
        value: SaveValue::Attribute(serde_json::to_string(value).expect("serialize attribute")),
    }
}

fn text_field<'a>(value: &'a Json, key: &str) -> Result<&'a str, String> {
    value
        .get(key)
        .and_then(Json::as_str)
        .filter(|text| !text.is_empty())
        .ok_or_else(|| format!("missing or empty `{key}`"))
}

fn parse_emails(payload: &Json) -> Result<Vec<Email>, String> {
    let items = payload
        .get("emails")
        .and_then(Json::as_array)
        .ok_or_else(|| "billing batch is missing `emails` array".to_owned())?;
    let mut emails = Vec::with_capacity(items.len());
    for item in items {
        let payment = item
            .get("payment")
            .ok_or_else(|| "email is missing `payment`".to_owned())?;
        let amount_cents = payment
            .get("amount_cents")
            .and_then(Json::as_u64)
            .ok_or_else(|| "payment is missing `amount_cents`".to_owned())?;
        emails.push(Email {
            email_id: text_field(item, "email_id")?.to_owned(),
            message_id: text_field(item, "message_id")?.to_owned(),
            from: text_field(item, "from")?.to_owned(),
            subject: text_field(item, "subject")?.to_owned(),
            body: text_field(item, "body")?.to_owned(),
            payment_id: text_field(payment, "payment_id")?.to_owned(),
            amount_cents,
            currency: text_field(payment, "currency")?.to_owned(),
            merchant: text_field(payment, "merchant")?.to_owned(),
        });
    }
    Ok(emails)
}

async fn ensure_email(email: &Email) -> bool {
    let content_id = id32("systemw/billing/email/v1", &[&email.email_id]);
    match wasm::get(&content_id, false).await {
        Ok(_) => return false,
        Err(err) if err.is_not_found() => {}
        Err(err) => panic!("billing email lookup failed: {err:?}"),
    }
    let request_id = id32("systemw/billing/email-request/v1", &[&email.email_id]);
    let fields = vec![
        FieldValue {
            field: Field::Body,
            value: SaveValue::Body(email.body.clone()),
        },
        FieldValue {
            field: Field::Kind(EMAIL_KIND.to_owned()),
            value: SaveValue::Kind(true),
        },
        attr("billing", "email_id", &json!(email.email_id)),
        attr("billing", "message_id", &json!(email.message_id)),
        attr("billing", "from", &json!(email.from)),
        attr("billing", "subject", &json!(email.subject)),
        attr("billing", "payment_id", &json!(email.payment_id)),
        attr("billing", "amount_cents", &json!(email.amount_cents)),
        attr("billing", "currency", &json!(email.currency)),
    ];
    wasm::save(&request_id, &content_id, SaveCommand::Create(fields))
        .await
        .unwrap_or_else(|err| panic!("billing email save failed: {err:?}"));
    true
}

fn payment_fields(
    payment_id: &str,
    body: &str,
    email_count: u64,
    total_cents: u64,
    currency: &str,
    merchant: &str,
) -> Vec<FieldValue> {
    vec![
        FieldValue {
            field: Field::Body,
            value: SaveValue::Body(body.to_owned()),
        },
        FieldValue {
            field: Field::Kind(PAYMENT_KIND.to_owned()),
            value: SaveValue::Kind(true),
        },
        attr("billing", "payment_id", &json!(payment_id)),
        attr("billing", "email_count", &json!(email_count)),
        attr("billing", "total_cents", &json!(total_cents)),
        attr("billing", "currency", &json!(currency)),
        attr("billing", "merchant", &json!(merchant)),
    ]
}

async fn ensure_payment(payment_id: &str, emails: &[Email]) -> Result<bool, String> {
    let content_id = id32("systemw/billing/payment/v1", &[payment_id]);
    match wasm::get(&content_id, true).await {
        Ok(view) => {
            let existing: Json = serde_json::from_str(&view.body)
                .unwrap_or_else(|err| panic!("invalid existing payment body: {err}"));
            let mut existing_ids: BTreeSet<String> = existing
                .get("email_ids")
                .and_then(Json::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Json::as_str)
                        .map(ToOwned::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            let mut added_ids = Vec::new();
            let mut added_cents = 0u64;
            for email in emails {
                if existing_ids.insert(email.email_id.clone()) {
                    added_ids.push(email.email_id.clone());
                    added_cents = added_cents.saturating_add(email.amount_cents);
                }
            }
            if added_ids.is_empty() {
                return Ok(false);
            }
            let sorted_ids: Vec<String> = existing_ids.into_iter().collect();
            let total_cents = existing
                .get("total_cents")
                .and_then(Json::as_u64)
                .unwrap_or(0)
                .saturating_add(added_cents);
            let currency = existing
                .get("currency")
                .and_then(Json::as_str)
                .filter(|value| !value.is_empty())
                .or_else(|| emails.first().map(|email| email.currency.as_str()))
                .unwrap_or("USD");
            let merchant = existing
                .get("merchant")
                .and_then(Json::as_str)
                .filter(|value| !value.is_empty())
                .or_else(|| emails.first().map(|email| email.merchant.as_str()))
                .unwrap_or("");
            for email in emails
                .iter()
                .filter(|email| added_ids.contains(&email.email_id))
            {
                if email.currency != currency || email.merchant != merchant {
                    return Err(format!(
                        "payment `{payment_id}` email `{}` uses different currency/merchant",
                        email.email_id
                    ));
                }
            }
            let body = serde_json::to_string(&json!({
                "payment_id": payment_id,
                "email_ids": sorted_ids,
                "total_cents": total_cents,
                "currency": currency,
                "merchant": merchant,
            }))
            .expect("serialize payment body");
            let fields = payment_fields(
                payment_id,
                &body,
                sorted_ids.len() as u64,
                total_cents,
                currency,
                merchant,
            );
            let mut session = EditSession::from_view(
                &content_id,
                &view.edit_token,
                view.body_update_id.as_deref(),
            )
            .expect("payment edit session");
            let command = session.edit_command(fields);
            let request_key = format!(
                "{}:{}:{}",
                added_ids.join(","),
                total_cents,
                sorted_ids.len()
            );
            let request_id = id32(
                "systemw/billing/payment-request/v1",
                &[payment_id, &request_key],
            );
            wasm::save_with_session(&mut session, &request_id, command)
                .await
                .unwrap_or_else(|err| panic!("billing payment edit failed: {err:?}"));
            Ok(true)
        }
        Err(err) if err.is_not_found() => {
            let mut sorted = emails.to_vec();
            sorted.sort_by(|left, right| left.email_id.cmp(&right.email_id));
            let email_ids: Vec<&str> = sorted.iter().map(|email| email.email_id.as_str()).collect();
            let total_cents = sorted
                .iter()
                .fold(0u64, |sum, email| sum.saturating_add(email.amount_cents));
            let currency = sorted
                .first()
                .map(|email| email.currency.as_str())
                .unwrap_or("USD");
            let merchant = sorted
                .first()
                .map(|email| email.merchant.as_str())
                .unwrap_or("");
            let body = serde_json::to_string(&json!({
                "payment_id": payment_id,
                "email_ids": email_ids,
                "total_cents": total_cents,
                "currency": currency,
                "merchant": merchant,
            }))
            .expect("serialize payment body");
            let fields = payment_fields(
                payment_id,
                &body,
                sorted.len() as u64,
                total_cents,
                currency,
                merchant,
            );
            let request_key = format!("{}:{}", email_ids.join(","), total_cents);
            let request_id = id32(
                "systemw/billing/payment-create-request/v1",
                &[payment_id, &request_key],
            );
            wasm::save(&request_id, &content_id, SaveCommand::Create(fields))
                .await
                .unwrap_or_else(|err| panic!("billing payment save failed: {err:?}"));
            Ok(true)
        }
        Err(err) => panic!("billing payment lookup failed: {err:?}"),
    }
}

fn bump_counter(kv: &mut WasmKv, key: &str, delta: u64) {
    let previous = kv
        .get(key)
        .expect("read counter")
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|text| text.parse::<u64>().ok())
        .unwrap_or(0);
    kv.set(key, previous.saturating_add(delta).to_string().as_bytes())
        .expect("write counter");
}

async fn poll() {
    let base_url = systemw_sdk::wasm::config_get("billing_worker_url")
        .filter(|value| !value.is_empty())
        .expect("billing_worker_url is required");
    let base_url = base_url.trim_end_matches('/').to_owned();
    let mut kv = WasmKv::open_default().expect("open default bucket");
    let cursor = kv
        .get("billing_cursor")
        .expect("read cursor")
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_default();

    let url = format!(
        "{base_url}/emails?after={}",
        reference_guest_common::percent_encode(&cursor)
    );
    let reply = reference_http_send(&url, "GET", None, None)
        .await
        .unwrap_or_else(|err| panic!("billing worker GET failed: {err}"));
    if !(200..300).contains(&reply.status) {
        panic!("billing worker GET returned {}", reply.status);
    }
    let payload: Json = serde_json::from_slice(&reply.body)
        .unwrap_or_else(|err| panic!("billing worker returned invalid JSON: {err}"));
    let batch_id = text_field(&payload, "batch_id")
        .unwrap_or_else(|err| panic!("invalid billing batch: {err}"))
        .to_owned();
    let next_cursor = text_field(&payload, "next_cursor")
        .unwrap_or_else(|err| panic!("invalid billing batch: {err}"))
        .to_owned();
    let emails =
        parse_emails(&payload).unwrap_or_else(|err| panic!("invalid billing batch: {err}"));

    let mut groups: BTreeMap<String, Vec<Email>> = BTreeMap::new();
    for email in &emails {
        groups
            .entry(email.payment_id.clone())
            .or_default()
            .push(email.clone());
    }
    let mut new_emails = 0u64;
    let mut new_payments = 0u64;
    for email in &emails {
        if ensure_email(email).await {
            new_emails += 1;
        }
    }
    for (payment_id, group) in &groups {
        if ensure_payment(payment_id, group)
            .await
            .unwrap_or_else(|err| panic!("billing payment merge failed: {err}"))
        {
            new_payments += 1;
        }
    }

    bump_counter(&mut kv, "billing_emails_seen", new_emails);
    bump_counter(&mut kv, "billing_payments_seen", new_payments);
    bump_counter(&mut kv, "billing_batches", 1);
    kv.set("billing_last_batch", batch_id.as_bytes())
        .expect("set last batch");
    // Persist local progress only after all Harmion saves succeeded, and
    // before ACKing the Worker (at-least-once + idempotent replay).
    systemw_sdk::wasm::checkpoint()
        .await
        .expect("checkpoint before ack");

    let ack_url = format!(
        "{base_url}/ack?cursor={}&batch={}",
        reference_guest_common::percent_encode(&next_cursor),
        reference_guest_common::percent_encode(&batch_id),
    );
    let ack = reference_http_send(&ack_url, "POST", None, None)
        .await
        .unwrap_or_else(|err| panic!("billing worker ACK failed: {err}"));
    if !(200..300).contains(&ack.status) {
        panic!("billing worker ACK returned {}", ack.status);
    }
    kv.set("billing_cursor", next_cursor.as_bytes())
        .expect("set cursor");
    kv.set("billing_acked_cursor", next_cursor.as_bytes())
        .expect("set acked cursor");
    systemw_sdk::wasm::checkpoint()
        .await
        .expect("checkpoint after ack");
}

struct Component;

impl exports::systemw::trigger::scheduled::Guest for Component {
    async fn handle(trigger: String) {
        if trigger == "poll" {
            poll().await;
        }
    }
}

impl exports::systemw::trigger::oneshot::Guest for Component {
    async fn handle(trigger: String) {
        if trigger == "poll" {
            poll().await;
        }
    }
}

export!(Component);
