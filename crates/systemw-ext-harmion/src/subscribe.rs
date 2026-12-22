//! Host-managed `harmion:subscribe` TriggerSource.
//!
//! Subscription id, resume cursor, and delivered-id tracking live only in
//! this task's memory. No `SubscriptionCache` or other persistence is used;
//! restart and handoff start from a fresh initial snapshot.

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use async_trait::async_trait;
use harmion_client::protocol::query::{
    Condition, MAX_QUERY_PAGE_ITEMS, QueryRequest, encode_request,
};
use harmion_client::protocol::subscription::{ResumeCursor, SubscriptionId, encode_resume};
use harmion_client::protocol::{self, ReadView};
use systemw_runtime::{
    ContentReadView, ExtensionError, SubscribeEvent, TriggerEvent, TriggerSource,
};
use tokio::time::{Instant, sleep};

use crate::condition::decode_condition_json;
use crate::config::HarmionConfig;
use crate::convert::read_view_to_dto_optional;
use crate::manager::HarmionManager;

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
const MAX_IDLE_BEFORE_RESUBSCRIBE: Duration = Duration::from_secs(5 * 60);
const MAX_DELIVERED_IDS: usize = 100_000;
/// Consecutive failed acknowledgements before abandoning the subscription and
/// resynchronizing from a fresh snapshot with `reset=true`.
const MAX_ACK_FAILURES: u32 = 2;

/// In-memory host trigger source for one instance's subscribe condition.
pub struct SubscribeTriggerSource {
    manager: HarmionManager,
    condition: Condition,
    config: HarmionConfig,
    queue: VecDeque<TriggerEvent>,
    active: Option<ActiveSubscription>,
    delivered: BTreeSet<[u8; 32]>,
    pending_cursor: Option<ResumeCursor>,
    pending_tracking: Vec<([u8; 32], bool)>,
    last_event_at: Instant,
    backoff: Duration,
    ack_failures: u32,
    /// True between opening a subscription and receiving its `snapshot_end`;
    /// changes observed in this window are initial state, not live changes.
    snapshot_open: bool,
}

#[derive(Clone, Copy)]
struct ActiveSubscription {
    id: SubscriptionId,
    cursor: ResumeCursor,
}

enum RawResume {
    SnapshotChunk {
        items: Vec<ReadView>,
        cursor: ResumeCursor,
    },
    SnapshotEnd {
        cursor: ResumeCursor,
    },
    Changes {
        sequence: u64,
        upserts: Vec<ReadView>,
        removes: Vec<[u8; 32]>,
        cursor: ResumeCursor,
    },
    Idle,
    ResetRequired,
}

impl SubscribeTriggerSource {
    /// Creates a trigger source for one instance. The condition JSON is
    /// already validated by configuration parsing.
    pub fn new(
        manager: HarmionManager,
        condition_json: &str,
        config: HarmionConfig,
    ) -> Result<Self, ExtensionError> {
        let condition = decode_condition_json(condition_json)
            .map_err(|err| ExtensionError::new(format!("invalid subscribe condition: {err}")))?;
        if !config.allows_condition(&condition) {
            return Err(ExtensionError::new(
                "subscribe condition references kinds or attribute namespaces outside the read filters",
            ));
        }
        Ok(Self {
            manager,
            condition,
            config,
            queue: VecDeque::new(),
            active: None,
            delivered: BTreeSet::new(),
            pending_cursor: None,
            pending_tracking: Vec::new(),
            last_event_at: Instant::now(),
            backoff: INITIAL_BACKOFF,
            ack_failures: 0,
            snapshot_open: false,
        })
    }

    async fn open_subscription(&mut self) -> Result<ActiveSubscription, String> {
        let request = encode_request(&QueryRequest::Start {
            condition: self.condition.clone(),
            limit: MAX_QUERY_PAGE_ITEMS,
        })
        .map_err(|_| "failed to encode subscribe request".to_owned())?;
        let response = self
            .manager
            .run(move |client| {
                let request = request.clone();
                async move { client.call("subscribe", &request).await }
            })
            .await
            .map_err(|err| err.to_string())?;
        if response.get("type").and_then(serde_json::Value::as_str) != Some("snapshot_begin") {
            return Err("unexpected subscribe response".to_owned());
        }
        let id = hex32_field(&response, "subscription")?;
        let cursor = hex32_field(&response, "cursor")?;
        tracing::debug!("Harmion subscription opened");
        self.delivered.clear();
        self.pending_cursor = None;
        self.pending_tracking.clear();
        // Keep any queued `reset=true` event from the abandoned subscription:
        // the guest must see the reset before the new initial snapshot.
        self.snapshot_open = true;
        self.ack_failures = 0;
        self.last_event_at = Instant::now();
        Ok(ActiveSubscription {
            id: SubscriptionId(id),
            cursor: ResumeCursor(cursor),
        })
    }

    /// Abandons the active subscription and clears per-subscription state,
    /// returning the id that must be unsubscribed best-effort.
    fn abandon_subscription(&mut self) -> Option<SubscriptionId> {
        let active = self.active.take()?;
        self.delivered.clear();
        self.pending_cursor = None;
        self.pending_tracking.clear();
        self.queue.clear();
        self.snapshot_open = false;
        self.ack_failures = 0;
        Some(active.id)
    }

    /// Queues a guest-visible reset so it drops state derived from the
    /// abandoned subscription before the next snapshot is delivered.
    fn queue_reset(&mut self) {
        self.queue
            .push_back(TriggerEvent::Subscribe(SubscribeEvent {
                snapshot: false,
                snapshot_end: false,
                reset: true,
                sequence: 0,
                cursor: Vec::new(),
                upserts: Vec::new(),
                removes: Vec::new(),
            }));
    }

    async fn unsubscribe_best_effort(&self, id: SubscriptionId) {
        let body = id.0.to_vec();
        let _ = self
            .manager
            .run(move |client| {
                let body = body.clone();
                async move { client.call("unsubscribe", &body).await }
            })
            .await;
    }

    fn plan_event(
        &mut self,
        event: TriggerEvent,
        cursor: ResumeCursor,
        tracking: Vec<([u8; 32], bool)>,
    ) {
        self.pending_cursor = Some(cursor);
        self.pending_tracking = tracking;
        self.queue.push_back(event);
    }

    async fn resume_once(&mut self) -> Result<(), String> {
        let active = self
            .active
            .ok_or_else(|| "no active subscription".to_owned())?;
        let body = encode_resume(active.id, active.cursor);
        let response = self
            .manager
            .run(move |client| async move { client.call("resume", &body).await })
            .await
            .map_err(|err| err.to_string())?;
        match parse_resume(&response)? {
            RawResume::SnapshotChunk { items, cursor } => {
                self.last_event_at = Instant::now();
                tracing::debug!(items = items.len(), "Harmion snapshot chunk received");
                let mut visible: Vec<ContentReadView> = Vec::new();
                let mut insert_ids: BTreeSet<[u8; 32]> = BTreeSet::new();
                for view in items {
                    let id = view.content.id.0;
                    if let Some(dto) = read_view_to_dto_optional(&view, &self.config)
                        .map_err(|err| format!("failed to filter snapshot view: {err:?}"))?
                    {
                        if !self.delivered.contains(&id) {
                            insert_ids.insert(id);
                        }
                        visible.push(dto);
                    }
                }
                if visible.is_empty() {
                    // Nothing to hand to the guest; advance immediately.
                    if let Some(active) = &mut self.active {
                        active.cursor = cursor;
                    }
                    return Ok(());
                }
                if self.delivered.len().saturating_add(insert_ids.len()) > MAX_DELIVERED_IDS {
                    return Err("subscription visible-id tracking capacity exceeded".to_owned());
                }
                let tracking = insert_ids
                    .into_iter()
                    .filter(|id| !self.delivered.contains(id))
                    .map(|id| (id, true))
                    .collect();
                let event = TriggerEvent::Subscribe(SubscribeEvent {
                    snapshot: true,
                    snapshot_end: false,
                    reset: false,
                    sequence: 0,
                    cursor: cursor.0.to_vec(),
                    upserts: visible,
                    removes: Vec::new(),
                });
                self.plan_event(event, cursor, tracking);
            }
            RawResume::SnapshotEnd { cursor } => {
                self.last_event_at = Instant::now();
                tracing::debug!("Harmion snapshot end received");
                self.snapshot_open = false;
                let event = TriggerEvent::Subscribe(SubscribeEvent {
                    snapshot: true,
                    snapshot_end: true,
                    reset: false,
                    sequence: 0,
                    cursor: cursor.0.to_vec(),
                    upserts: Vec::new(),
                    removes: Vec::new(),
                });
                self.plan_event(event, cursor, Vec::new());
            }
            RawResume::Changes {
                sequence,
                upserts,
                removes,
                cursor,
            } => {
                self.last_event_at = Instant::now();
                let mut visible = Vec::new();
                let mut visible_ids: BTreeSet<[u8; 32]> = BTreeSet::new();
                let mut removed: BTreeSet<[u8; 32]> = BTreeSet::new();
                for view in upserts {
                    let id = view.content.id.0;
                    match read_view_to_dto_optional(&view, &self.config)
                        .map_err(|err| format!("failed to filter change view: {err:?}"))?
                    {
                        Some(dto) => {
                            visible_ids.insert(id);
                            visible.push(dto);
                        }
                        None => {
                            if self.delivered.contains(&id) {
                                removed.insert(id);
                            }
                        }
                    }
                }
                for id in removes {
                    if self.delivered.contains(&id) {
                        removed.insert(id);
                    }
                }
                removed.retain(|id| !visible_ids.contains(id));
                if visible.is_empty() && removed.is_empty() {
                    if let Some(active) = &mut self.active {
                        active.cursor = cursor;
                    }
                    return Ok(());
                }
                let insert_ids: Vec<[u8; 32]> = visible_ids
                    .iter()
                    .filter(|id| !self.delivered.contains(*id))
                    .copied()
                    .collect();
                let projected = self
                    .delivered
                    .len()
                    .saturating_sub(removed.len())
                    .saturating_add(insert_ids.len());
                if projected > MAX_DELIVERED_IDS {
                    return Err("subscription visible-id tracking capacity exceeded".to_owned());
                }
                let mut tracking = Vec::with_capacity(removed.len() + insert_ids.len());
                for id in &removed {
                    tracking.push((*id, false));
                }
                for id in insert_ids {
                    tracking.push((id, true));
                }
                let removes: Vec<Vec<u8>> = removed.into_iter().map(|id| id.to_vec()).collect();
                let event = changes_event(self.snapshot_open, sequence, cursor, visible, removes);
                self.plan_event(event, cursor, tracking);
            }
            RawResume::Idle => {
                tracing::debug!("Harmion subscription idle");
                if self.last_event_at.elapsed() >= MAX_IDLE_BEFORE_RESUBSCRIBE {
                    tracing::debug!("Harmion subscription idle timeout; resubscribing");
                    if let Some(id) = self.abandon_subscription() {
                        self.unsubscribe_best_effort(id).await;
                    }
                    self.backoff = INITIAL_BACKOFF;
                    self.queue_reset();
                    return Ok(());
                }
                // The node long-polls; yield briefly for capacity/idle returns
                // so a tight loop cannot starve the runtime.
                sleep(Duration::from_millis(25)).await;
            }
            RawResume::ResetRequired => {
                tracing::debug!("Harmion subscription requested a reset; resubscribing");
                if let Some(id) = self.abandon_subscription() {
                    self.unsubscribe_best_effort(id).await;
                }
                self.backoff = INITIAL_BACKOFF;
                self.queue_reset();
            }
        }
        Ok(())
    }

    fn grow_backoff(&mut self) {
        self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
    }
}

#[async_trait]
impl TriggerSource for SubscribeTriggerSource {
    fn name(&self) -> &str {
        "harmion:subscribe"
    }

    async fn next_event(&mut self) -> Option<TriggerEvent> {
        loop {
            if let Some(event) = self.queue.pop_front() {
                return Some(event);
            }
            if self.active.is_none() {
                match self.open_subscription().await {
                    Ok(active) => {
                        self.active = Some(active);
                        self.backoff = INITIAL_BACKOFF;
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "Harmion subscribe failed; retrying");
                        let delay = self.backoff;
                        self.grow_backoff();
                        sleep(delay).await;
                        continue;
                    }
                }
            }
            if let Err(error) = self.resume_once().await {
                tracing::warn!(error = %error, "Harmion subscription resume failed; resubscribing");
                if let Some(id) = self.abandon_subscription() {
                    self.unsubscribe_best_effort(id).await;
                }
                self.queue_reset();
                let delay = self.backoff;
                self.grow_backoff();
                sleep(delay).await;
            }
        }
    }

    async fn acknowledge(&mut self, success: bool) {
        if success {
            if let Some(cursor) = self.pending_cursor.take()
                && let Some(active) = &mut self.active
            {
                active.cursor = cursor;
            }
            for (id, present) in self.pending_tracking.drain(..) {
                if present {
                    self.delivered.insert(id);
                } else {
                    self.delivered.remove(&id);
                }
            }
            self.backoff = INITIAL_BACKOFF;
            self.ack_failures = 0;
        } else {
            // Keep the old cursor and delivered-id set so the next resume
            // re-fetches and re-delivers the failed event.
            self.pending_cursor = None;
            self.pending_tracking.clear();
            self.queue.clear();
            self.ack_failures = self.ack_failures.saturating_add(1);
            if self.ack_failures >= MAX_ACK_FAILURES {
                // Repeated failures with the same cursor mean resuming cannot
                // make progress; abandon the subscription and force a fresh
                // snapshot with `reset=true`.
                if let Some(id) = self.abandon_subscription() {
                    self.unsubscribe_best_effort(id).await;
                }
                self.backoff = INITIAL_BACKOFF;
                self.queue_reset();
                return;
            }
            let delay = self.backoff;
            self.grow_backoff();
            sleep(delay).await;
        }
    }
}

impl Drop for SubscribeTriggerSource {
    fn drop(&mut self) {
        let Some(active) = self.active.take() else {
            return;
        };
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let manager = self.manager.clone();
        handle.spawn(async move {
            let body = active.id.0.to_vec();
            let _ = manager
                .run(move |client| {
                    let body = body.clone();
                    async move { client.call("unsubscribe", &body).await }
                })
                .await;
        });
    }
}

fn hex32_field(value: &serde_json::Value, field: &str) -> Result<[u8; 32], String> {
    let text = value
        .get(field)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| format!("missing `{field}` in subscribe response"))?;
    protocol::unhex::<32>(text).map_err(|_| format!("invalid `{field}` in subscribe response"))
}

/// Builds the event for a `changes` response. A change observed before the
/// subscription's `snapshot_end` is part of the initial state and must be
/// presented as a snapshot event rather than a live change.
fn changes_event(
    in_snapshot: bool,
    sequence: u64,
    cursor: ResumeCursor,
    visible: Vec<ContentReadView>,
    removes: Vec<Vec<u8>>,
) -> TriggerEvent {
    TriggerEvent::Subscribe(SubscribeEvent {
        snapshot: in_snapshot,
        snapshot_end: false,
        reset: false,
        sequence: if in_snapshot { 0 } else { sequence },
        cursor: cursor.0.to_vec(),
        upserts: visible,
        removes,
    })
}

fn parse_resume(value: &serde_json::Value) -> Result<RawResume, String> {
    let kind = value
        .get("type")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "resume response missing `type`".to_owned())?;
    match kind {
        "snapshot_chunk" => {
            let items = decode_items(value, "items")?;
            let cursor = ResumeCursor(hex32_field(value, "cursor")?);
            Ok(RawResume::SnapshotChunk { items, cursor })
        }
        "snapshot_end" => Ok(RawResume::SnapshotEnd {
            cursor: ResumeCursor(hex32_field(value, "cursor")?),
        }),
        "changes" => {
            let sequence = match value.get("sequence") {
                Some(serde_json::Value::String(text)) => text
                    .parse::<u64>()
                    .map_err(|_| "invalid changes sequence".to_owned())?,
                Some(serde_json::Value::Number(number)) => number
                    .as_u64()
                    .ok_or_else(|| "invalid changes sequence".to_owned())?,
                _ => return Err("missing changes sequence".to_owned()),
            };
            let upserts = decode_items(value, "upserts")?;
            let removes_array = value
                .get("removes")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| "changes response is missing `removes` array".to_owned())?;
            let mut removes = Vec::with_capacity(removes_array.len());
            for item in removes_array {
                let text = item
                    .as_str()
                    .ok_or_else(|| "invalid removed content id".to_owned())?;
                removes.push(
                    protocol::unhex::<32>(text)
                        .map_err(|_| "invalid removed content id".to_owned())?,
                );
            }
            let cursor = ResumeCursor(hex32_field(value, "cursor")?);
            Ok(RawResume::Changes {
                sequence,
                upserts,
                removes,
                cursor,
            })
        }
        "idle" => Ok(RawResume::Idle),
        "reset_required" => Ok(RawResume::ResetRequired),
        other => Err(format!("unexpected resume event `{other}`")),
    }
}

fn decode_items(value: &serde_json::Value, field: &str) -> Result<Vec<ReadView>, String> {
    let array = value
        .get(field)
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| format!("resume response is missing `{field}` array"))?;
    let mut items = Vec::with_capacity(array.len());
    for item in array {
        let view = protocol::decode_read_view(item)
            .map_err(|_| "invalid read view in subscription event".to_owned())?;
        items.push(view);
    }
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_changes_with_v2_style_edit_tokens_and_removes() {
        let token = "aa".repeat(48);
        let value = serde_json::json!({
            "type": "changes",
            "sequence": "7",
            "cursor": "11".repeat(32),
            "upserts": [{
                "content": {
                    "id": "22".repeat(32),
                    "body": "b",
                    "attributes": [],
                    "kinds": ["mote"]
                },
                "edit_token": token,
                "created_at": "1",
                "updated_at": "2",
                "body_update_id": "33".repeat(32),
                "conflicts": [],
                "deletion_conflict": false
            }],
            "removes": ["44".repeat(32)]
        });
        match parse_resume(&value).unwrap() {
            RawResume::Changes {
                sequence,
                upserts,
                removes,
                ..
            } => {
                tracing::debug!(
                    sequence,
                    upserts = upserts.len(),
                    removes = removes.len(),
                    "Harmion subscription changes received"
                );
                assert_eq!(sequence, 7);
                assert_eq!(upserts.len(), 1);
                assert_eq!(upserts[0].edit_token.as_bytes().len(), 48);
                assert_eq!(removes, vec![[0x44; 32]]);
            }
            _ => panic!("expected changes"),
        }
    }

    #[test]
    fn rejects_unknown_events_and_short_cursors() {
        assert!(parse_resume(&serde_json::json!({"type": "wat"})).is_err());
        assert!(
            parse_resume(&serde_json::json!({"type": "snapshot_end", "cursor": "11"})).is_err()
        );
        assert!(parse_resume(&serde_json::json!({"type": "idle"})).is_ok());
        assert!(matches!(
            parse_resume(&serde_json::json!({"type": "reset_required"})).unwrap(),
            RawResume::ResetRequired
        ));
        assert!(
            parse_resume(&serde_json::json!({
                "type": "changes",
                "sequence": "1",
                "cursor": "11".repeat(32),
                "upserts": []
            }))
            .is_err()
        );
        assert!(
            parse_resume(&serde_json::json!({
                "type": "snapshot_chunk",
                "cursor": "11".repeat(32)
            }))
            .is_err()
        );
    }

    #[tokio::test]
    async fn failed_ack_keeps_cursor_and_retries_without_losing_delivered_state() {
        let manager = HarmionManager::with_clock(
            std::sync::Arc::new(crate::credentials::MemoryCredentialStore::new()),
            std::sync::Arc::new(|| 0),
        );
        let mut source = SubscribeTriggerSource::new(
            manager,
            r#"{"type":"kind","name":"mote"}"#,
            HarmionConfig::default(),
        )
        .unwrap();
        source.backoff = Duration::ZERO;
        let old = ResumeCursor([1; 32]);
        let next = ResumeCursor([2; 32]);
        source.active = Some(ActiveSubscription {
            id: SubscriptionId([9; 32]),
            cursor: old,
        });
        let event = || {
            TriggerEvent::Subscribe(SubscribeEvent {
                snapshot: false,
                snapshot_end: false,
                reset: false,
                sequence: 1,
                cursor: next.0.to_vec(),
                upserts: Vec::new(),
                removes: vec![vec![5; 32]],
            })
        };
        source.queue.push_back(event());
        source.pending_cursor = Some(next);
        source.pending_tracking = vec![([5; 32], true)];
        source.acknowledge(false).await;
        assert_eq!(source.active.unwrap().cursor, old);
        assert!(source.delivered.is_empty());
        assert!(source.pending_cursor.is_none());
        assert!(source.queue.is_empty());

        source.queue.push_back(event());
        source.pending_cursor = Some(next);
        source.pending_tracking = vec![([5; 32], true)];
        source.acknowledge(true).await;
        assert_eq!(source.active.unwrap().cursor, next);
        assert!(source.delivered.contains(&[5; 32]));
        assert!(source.pending_tracking.is_empty());
    }

    fn test_source() -> SubscribeTriggerSource {
        let manager = HarmionManager::with_clock(
            std::sync::Arc::new(crate::credentials::MemoryCredentialStore::new()),
            std::sync::Arc::new(|| 0),
        );
        let mut source = SubscribeTriggerSource::new(
            manager,
            r#"{"type":"kind","name":"mote"}"#,
            HarmionConfig::default(),
        )
        .unwrap();
        source.backoff = Duration::ZERO;
        source
    }

    fn queued_event() -> TriggerEvent {
        TriggerEvent::Subscribe(SubscribeEvent {
            snapshot: false,
            snapshot_end: false,
            reset: false,
            sequence: 1,
            cursor: vec![2; 32],
            upserts: Vec::new(),
            removes: Vec::new(),
        })
    }

    #[test]
    fn abandoning_a_subscription_returns_its_id_for_unsubscribe() {
        let mut source = test_source();
        source.active = Some(ActiveSubscription {
            id: SubscriptionId([9; 32]),
            cursor: ResumeCursor([1; 32]),
        });
        source.delivered.insert([5; 32]);
        source.pending_cursor = Some(ResumeCursor([2; 32]));
        source.pending_tracking = vec![([5; 32], true)];
        source.queue.push_back(queued_event());
        source.snapshot_open = true;

        let id = source
            .abandon_subscription()
            .expect("abandoning yields the active id to unsubscribe");
        assert_eq!(id.0, [9; 32]);
        assert!(source.active.is_none());
        assert!(source.delivered.is_empty());
        assert!(source.pending_cursor.is_none());
        assert!(source.pending_tracking.is_empty());
        assert!(source.queue.is_empty());
        assert!(!source.snapshot_open);
        assert!(source.abandon_subscription().is_none());
    }

    #[tokio::test]
    async fn resume_failure_abandons_the_subscription_and_emits_reset() {
        let mut source = test_source();
        source.active = Some(ActiveSubscription {
            id: SubscriptionId([9; 32]),
            cursor: ResumeCursor([1; 32]),
        });
        source.delivered.insert([5; 32]);
        source.snapshot_open = true;

        // No connection is configured, so the resume call fails immediately.
        let event = source.next_event().await.expect("reset event");
        let TriggerEvent::Subscribe(event) = event;
        assert!(event.reset, "guest must be told to drop old state");
        assert!(!event.snapshot);
        assert!(!event.snapshot_end);
        assert!(source.active.is_none());
        assert!(source.delivered.is_empty());
        assert!(!source.snapshot_open);
    }

    #[tokio::test]
    async fn repeated_ack_failures_abandon_and_reset_instead_of_retrying_same_cursor() {
        let mut source = test_source();
        source.active = Some(ActiveSubscription {
            id: SubscriptionId([9; 32]),
            cursor: ResumeCursor([1; 32]),
        });
        source.delivered.insert([5; 32]);
        source.snapshot_open = true;
        source.ack_failures = MAX_ACK_FAILURES - 1;
        source.pending_cursor = Some(ResumeCursor([2; 32]));
        source.pending_tracking = vec![([5; 32], true)];
        source.queue.push_back(queued_event());

        source.acknowledge(false).await;

        assert!(source.active.is_none());
        assert!(source.delivered.is_empty());
        assert!(source.pending_cursor.is_none());
        assert!(!source.snapshot_open);
        match source.queue.front() {
            Some(TriggerEvent::Subscribe(event)) => {
                assert!(
                    event.reset,
                    "escalation must reset before the next snapshot"
                );
                assert!(!event.snapshot);
            }
            _ => panic!("expected reset event"),
        }
    }

    #[test]
    fn changes_before_snapshot_end_are_treated_as_initial_snapshot() {
        let cursor = ResumeCursor([3; 32]);
        let TriggerEvent::Subscribe(event) = changes_event(true, 7, cursor, Vec::new(), Vec::new());
        assert!(event.snapshot);
        assert!(!event.snapshot_end);
        assert!(!event.reset);
        assert_eq!(event.sequence, 0);
        assert_eq!(event.cursor, vec![3; 32]);

        let TriggerEvent::Subscribe(event) =
            changes_event(false, 7, cursor, Vec::new(), vec![vec![4; 32]]);
        assert!(!event.snapshot);
        assert_eq!(event.sequence, 7);
        assert_eq!(event.removes, vec![vec![4; 32]]);
    }
}
