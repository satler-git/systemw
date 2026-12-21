//! Resident (`simple`) lifecycle, scheduled cron ticks, and dynamic alarm
//! firing with retry backoff.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use systemw_cluster::ControlPlane;

use chrono::{Datelike, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use systemw_domain::{InstanceId, TriggerName};

use crate::clock::now_micros;
use crate::node::{AlarmBackoffState, Node, NodeError, stopped_setting_key};
use crate::service::instance_exports_trigger;
use crate::trigger::{TriggerKind, node_type_allowed};

/// Delay before alarm retry attempt `attempts` (1-based): `base` doubled on
/// every consecutive failure, clamped to `max`. Once the configured retry
/// budget is exhausted the caller keeps passing growing `attempts`, and this
/// saturates at `max` — a low-frequency retry rather than a permanent stop
/// (systemw.md §4.7).
///
/// All arithmetic is saturating so a long-lived failing alarm cannot overflow
/// `u64`/`i64` or panic.
fn alarm_backoff_delay(attempts: u32, base: Duration, max: Duration) -> Duration {
    let shift = attempts.saturating_sub(1).min(63);
    let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
    let base_micros = u64::try_from(base.as_micros()).unwrap_or(u64::MAX);
    let max_micros = u64::try_from(max.as_micros()).unwrap_or(u64::MAX);
    let delay = base_micros.saturating_mul(factor).min(max_micros);
    Duration::from_micros(delay)
}

fn duration_micros_i64(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

impl Node {
    /// Ensures a resident `simple` task is running for `instance_id` when the
    /// component exports `simple` and the trigger is enabled for this node
    /// type. Non-simple instances are ignored.
    pub async fn reconcile_instance(
        self: &Arc<Self>,
        instance_id: &InstanceId,
    ) -> Result<(), NodeError> {
        if self.is_stopped(instance_id) || !self.locally_owns_instance(instance_id) {
            return Ok(());
        }
        if self.trigger_block_reason(instance_id).is_some() {
            return Ok(());
        }
        let record = self
            .with_store(|store| store.load_instance(instance_id))?
            .ok_or_else(|| NodeError::NotFound(format!("instance `{instance_id}`")))?;
        let resolved = self.resolve_instance(&record.manifest_toml)?;
        // With no `[triggers.simple]` table the export alone keeps the loop
        // running, which is why this is not `configured_triggers`: a missing
        // table must read as enabled here (unchanged behaviour).
        let simple_enabled = resolved
            .instance
            .triggers
            .simple
            .as_ref()
            .is_none_or(|config| {
                config.enabled && node_type_allowed(self.node_type, &config.node_types)
            });
        // `simple` is the only resident kind (`TriggerKind::is_resident`), so
        // this is exactly "the component exports a resident trigger".
        let exports_resident_trigger = TriggerKind::ALL
            .iter()
            .filter(|kind| kind.is_resident())
            .any(|kind| instance_exports_trigger(&resolved.contract, kind));
        if !simple_enabled || !exports_resident_trigger {
            return Ok(());
        }
        self.ensure_capabilities_covered(&resolved)?;

        let mut residents = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((drain, task)) = residents.get(instance_id)
            && !task.is_finished()
            && !drain.load(Ordering::SeqCst)
        {
            return Ok(());
        }
        let drain = Arc::new(AtomicBool::new(false));
        let node = Arc::clone(self);
        let task_resolved = resolved.clone();
        let task_drain = Arc::clone(&drain);
        let task_id = instance_id.clone();
        let task = tokio::spawn(async move {
            if let Err(err) = node
                .execute_invocation_with_drain(
                    &task_resolved,
                    systemw_runtime::TriggerInvocation::Simple,
                    Some(task_drain),
                    Arc::new(std::collections::BTreeSet::new()),
                )
                .await
            {
                let _ = node.with_store(|store| {
                    store.append_logs(
                        &task_id,
                        &[systemw_store::StoredLog {
                            timestamp_micros: now_micros(),
                            level: "error".to_owned(),
                            message: format!("simple resident stopped: {err}"),
                        }],
                    )
                });
            }
        });
        residents.insert(instance_id.clone(), (drain, task));
        Ok(())
    }

    /// Reconciles resident tasks for all stored instances (called on daemon
    /// startup). Individual failures are logged and do not block others.
    pub async fn reconcile_all_residents(self: &Arc<Self>) {
        let records = match self.with_store(|store| store.list_instances()) {
            Ok(records) => records,
            Err(err) => {
                tracing::warn!(error = %err, "failed to list instances for resident reconciliation");
                return;
            }
        };
        for record in records {
            if let Err(err) = self.reconcile_instance(&record.instance_id).await {
                tracing::warn!(instance = %record.instance_id, error = %err, "resident reconciliation skipped");
            }
        }
    }

    /// Stops a resident instance: blocks new triggers, requests drain, waits
    /// up to the configured drain timeout for the final checkpoint, then
    /// aborts remaining work. The instance stays stopped until re-applied.
    /// Removes an instance and all of its node-local state.
    ///
    /// The store rows (KV, alarms, logs, approvals, baseline) are purged, so
    /// re-applying the same id starts from a clean slate, and the in-memory
    /// per-instance state is dropped. `raft_control` is deliberately kept: the
    /// committed ownership belongs to the Raft state machine, and a node that
    /// forgot it locally could accept a stale epoch.
    ///
    /// Refuses while the instance is running, because deleting the rows under a
    /// live guest would break the single-execution guarantee; `instance stop`
    /// first. Refuses while a handoff is in progress, since the cluster is
    /// mid-migration.
    pub async fn remove_instance(&self, instance_id: &InstanceId) -> Result<(), NodeError> {
        if self
            .with_store(|store| store.load_instance(instance_id))?
            .is_none()
        {
            return Err(NodeError::NotFound(format!("instance `{instance_id}`")));
        }
        if !self.is_stopped(instance_id) {
            return Err(NodeError::Conflict(format!(
                "instance `{instance_id}` is running; stop it before removing it"
            )));
        }
        if let Some(cluster) = self.cluster() {
            if let Ok(Some(state)) = cluster.read_control_state(instance_id).await {
                if state.handoff().is_some() {
                    return Err(NodeError::Conflict(format!(
                        "instance `{instance_id}` has a handoff in progress; finish or force-release it before removing it"
                    )));
                }
            }
        }
        self.stop_extension_triggers(instance_id);
        self.with_store(|store| store.delete_instance(instance_id))?;
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance_id);
        self.optimistic_owners
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance_id);
        self.cluster_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .forget(instance_id);
        self.alarm_backoff
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance_id);
        self.drop_checkpoint_health(instance_id);
        Ok(())
    }

    pub async fn stop_instance(&self, instance_id: &InstanceId) -> Result<(), NodeError> {
        if self
            .with_store(|store| store.load_instance(instance_id))?
            .is_none()
        {
            return Err(NodeError::NotFound(format!("instance `{instance_id}`")));
        }
        self.with_store(|store| {
            store.set_setting(&stopped_setting_key(instance_id), "1")?;
            Ok::<_, systemw_store::StoreError>(())
        })?;
        self.stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(instance_id.clone());
        self.stop_extension_triggers(instance_id);
        let handle = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance_id);
        if let Some((drain, task)) = handle {
            drain.store(true, Ordering::SeqCst);
            let wait = self.runtime.config().drain_timeout + Duration::from_secs(2);
            let mut task = task;
            if tokio::time::timeout(wait, &mut task).await.is_err() {
                task.abort();
            }
        }
        self.alarm_backoff
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance_id);
        self.drop_checkpoint_health(instance_id);
        Ok(())
    }

    /// Stops all resident tasks during daemon shutdown after requesting drain.
    pub async fn stop_all_residents(&self) {
        self.stop_all_extension_triggers().await;
        let handles: Vec<_> = {
            let mut residents = self
                .residents
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            residents.drain().map(|(_, handle)| handle).collect()
        };
        let wait = self.runtime.config().drain_timeout + Duration::from_secs(2);
        for (drain, mut task) in handles {
            drain.store(true, Ordering::SeqCst);
            if tokio::time::timeout(wait, &mut task).await.is_err() {
                task.abort();
            }
        }
        let slots: Vec<InstanceId> = self
            .checkpoint_health
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        for instance_id in slots {
            self.drop_checkpoint_health(&instance_id);
        }
    }

    /// Advances scheduled triggers and dynamic alarms to `now_micros`.
    /// The daemon calls this periodically; tests can call it deterministically.
    pub async fn tick(&self, now_micros: i64) {
        let records = match self.with_store(|store| store.list_instances()) {
            Ok(records) => records,
            Err(err) => {
                tracing::warn!(error = %err, "tick: failed to list instances");
                return;
            }
        };
        let now_secs = now_micros.div_euclid(1_000_000);
        let utc_minute = now_secs.div_euclid(60);
        // Resident `simple` checkpoint-forgotten detection (systemw.md §9).
        self.warn_if_checkpoint_forgotten(now_micros);
        for record in records {
            let instance_id = record.instance_id.clone();
            if self.is_stopped(&instance_id)
                || !self.locally_owns_instance(&instance_id)
                || self.trigger_block_reason(&instance_id).is_some()
            {
                continue;
            }
            let Ok(resolved) = self.resolve_stored_instance(&instance_id) else {
                continue;
            };

            // Scheduled cron endpoints.
            if instance_exports_trigger(&resolved.contract, &TriggerKind::Scheduled) {
                for (name, config) in &resolved.instance.triggers.scheduled {
                    if !config.enabled || !node_type_allowed(self.node_type, &config.node_types) {
                        continue;
                    }
                    let tz: Tz = config
                        .timezone
                        .as_deref()
                        .unwrap_or("UTC")
                        .parse()
                        .unwrap_or(Tz::UTC);
                    if !cron_matches(&config.cron, tz, now_secs) {
                        continue;
                    }
                    let key = (instance_id.clone(), name.clone());
                    let should_fire = {
                        let mut fired = self
                            .schedule_last_fired
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if fired.get(&key) == Some(&utc_minute) {
                            false
                        } else {
                            fired.insert(key, utc_minute);
                            true
                        }
                    };
                    if !should_fire {
                        continue;
                    }
                    if let Ok(trigger) = TriggerName::parse(name.as_str())
                        && let Err(err) = self.run_scheduled(&instance_id, &trigger).await
                    {
                        tracing::warn!(instance = %instance_id, trigger = %name, error = %err, "scheduled trigger failed");
                    }
                }
            }

            // Dynamic alarm reservation.
            let alarm_enabled = instance_exports_trigger(&resolved.contract, &TriggerKind::Alarm)
                && resolved
                    .instance
                    .triggers
                    .alarm
                    .as_ref()
                    .is_none_or(|config| {
                        config.enabled && node_type_allowed(self.node_type, &config.node_types)
                    });
            if !alarm_enabled {
                continue;
            }
            let alarm = match self.with_store(|store| store.load_alarm(&instance_id)) {
                Ok(alarm) => alarm,
                Err(_) => continue,
            };
            let Some(at) = alarm else {
                self.alarm_backoff
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&instance_id);
                continue;
            };
            if at.get() > now_micros.max(0) as u64 {
                continue;
            }
            let can_attempt = {
                let backoff = self
                    .alarm_backoff
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match backoff.get(&instance_id) {
                    None => true,
                    // Retries never stop permanently: after the configured
                    // budget the delay saturates at `backoff_max`.
                    Some(state) => state.next_attempt_micros <= now_micros,
                }
            };
            if !can_attempt {
                continue;
            }
            match self.run_alarm_firing(&instance_id, at).await {
                Ok(_) => {
                    self.alarm_backoff
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&instance_id);
                }
                Err(err) => {
                    let previous_attempts = {
                        let backoff = self
                            .alarm_backoff
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        backoff
                            .get(&instance_id)
                            .map(|state| state.attempts)
                            .unwrap_or(0)
                    };
                    let attempts = previous_attempts.saturating_add(1);
                    let delay = alarm_backoff_delay(
                        attempts,
                        self.alarm_config.backoff_base,
                        self.alarm_config.backoff_max,
                    );
                    let next_attempt_micros = now_micros.saturating_add(duration_micros_i64(delay));
                    self.alarm_backoff
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(
                            instance_id.clone(),
                            AlarmBackoffState {
                                attempts,
                                next_attempt_micros,
                            },
                        );
                    if attempts > self.alarm_config.max_retries
                        && previous_attempts <= self.alarm_config.max_retries
                    {
                        let _ = self.with_store(|store| {
                            store.append_logs(
                                &instance_id,
                                &[systemw_store::StoredLog {
                                    timestamp_micros: now_micros,
                                    level: "error".to_owned(),
                                    message: format!(
                                        "alarm retry budget of {} exhausted; retrying every {:?} instead of stopping permanently: {err}",
                                        self.alarm_config.max_retries, delay
                                    ),
                                }],
                            )
                        });
                    }
                }
            }
        }
    }

    /// Warns at most once per un-checkpointed stretch when a resident `simple`
    /// handler has pending `wasi:keyvalue` writes that were never committed
    /// (systemw.md §9). Only resident instances are inspected, so non-`simple`
    /// triggers and idle residents are never reported, and a checkpoint resets
    /// the counters so a tick immediately after `checkpoint()` is silent.
    fn warn_if_checkpoint_forgotten(&self, now_micros: i64) {
        let live: HashSet<InstanceId> = self
            .residents
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        let mut overdue_entries = Vec::new();
        {
            let mut slots = self
                .checkpoint_health
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            // Drop slots whose resident task is gone so the process-wide
            // registry does not grow without bound.
            slots.retain(|instance_id, health_id| {
                if live.contains(instance_id) {
                    true
                } else {
                    systemw_runtime::kv::unregister_checkpoint_health(*health_id);
                    false
                }
            });
            for (instance_id, health_id) in slots.iter() {
                let Some(health) = systemw_runtime::kv::checkpoint_health(*health_id) else {
                    continue;
                };
                if let Some(overdue) = health.take_overdue(now_micros) {
                    overdue_entries.push((instance_id.clone(), overdue));
                }
            }
        }
        for (instance_id, overdue) in overdue_entries {
            let message = format!(
                "simple handler has {} uncommitted `wasi:keyvalue` write(s) after {} us without checkpoint()",
                overdue.writes, overdue.since_micros
            );
            tracing::warn!(
                instance = %instance_id,
                writes = overdue.writes,
                since_micros = overdue.since_micros,
                "simple handler is not checkpointing pending KV writes"
            );
            let _ = self.with_store(|store| {
                store.append_logs(
                    &instance_id,
                    &[systemw_store::StoredLog {
                        timestamp_micros: now_micros,
                        level: "warn".to_owned(),
                        message,
                    }],
                )
            });
        }
    }
}

#[derive(Clone, Copy)]
enum CronKind {
    Minute,
    Hour,
    DayOfMonth,
    Month,
    DayOfWeek,
}

fn cron_field_value(kind: CronKind, token: &str) -> Option<u32> {
    if let Ok(value) = token.parse::<u32>() {
        return Some(value);
    }
    let upper = token.to_ascii_uppercase();
    match kind {
        CronKind::Month => {
            const MONTHS: [&str; 12] = [
                "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
            ];
            MONTHS
                .iter()
                .position(|name| *name == upper)
                .map(|index| index as u32 + 1)
        }
        CronKind::DayOfWeek => {
            const DAYS: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];
            DAYS.iter()
                .position(|name| *name == upper)
                .map(|index| index as u32)
        }
        _ => None,
    }
}

fn cron_item_matches(kind: CronKind, item: &str, value: u32, min: u32, max: u32) -> bool {
    let (base, step) = match item.split_once('/') {
        Some((base, step)) => match step.parse::<u32>() {
            Ok(step) if step > 0 => (base, Some(step)),
            _ => return false,
        },
        None => (item, None),
    };
    let normalize = |v: u32| -> Option<u32> {
        let v = if matches!(kind, CronKind::DayOfWeek) && v == 7 {
            0
        } else {
            v
        };
        (v >= min && v <= max).then_some(v)
    };
    let (start, end) = if base == "*" {
        (min, max)
    } else if let Some((a, b)) = base.split_once('-') {
        let Some(start) = cron_field_value(kind, a).and_then(normalize) else {
            return false;
        };
        let Some(end) = cron_field_value(kind, b).and_then(normalize) else {
            return false;
        };
        if start > end {
            return false;
        }
        (start, end)
    } else {
        let Some(single) = cron_field_value(kind, base).and_then(normalize) else {
            return false;
        };
        if step.is_some() && base != "*" {
            (single, max)
        } else {
            (single, single)
        }
    };
    let step = step.unwrap_or(1);
    value >= start && value <= end && (value - start) % step == 0
}

fn cron_field_matches(kind: CronKind, field: &str, value: u32, min: u32, max: u32) -> bool {
    field
        .split(',')
        .any(|item| cron_item_matches(kind, item, value, min, max))
}

/// Matches a five-field cron expression in `tz` at `now_secs`.
pub(crate) fn cron_matches(expr: &str, tz: Tz, now_secs: i64) -> bool {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return false;
    }
    let Some(utc) = Utc.timestamp_opt(now_secs, 0).single() else {
        return false;
    };
    let local = utc.with_timezone(&tz);
    let minute = local.minute();
    let hour = local.hour();
    let day = local.day();
    let month = local.month();
    let weekday = local.weekday().num_days_from_sunday();
    if !cron_field_matches(CronKind::Minute, fields[0], minute, 0, 59)
        || !cron_field_matches(CronKind::Hour, fields[1], hour, 0, 23)
        || !cron_field_matches(CronKind::Month, fields[3], month, 1, 12)
    {
        return false;
    }
    let dom_match = cron_field_matches(CronKind::DayOfMonth, fields[2], day, 1, 31);
    let dow_match = cron_field_matches(CronKind::DayOfWeek, fields[4], weekday, 0, 6);
    let dom_restricted = fields[2] != "*";
    let dow_restricted = fields[4] != "*";
    if dom_restricted && dow_restricted {
        dom_match || dow_match
    } else {
        dom_match && dow_match
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::NodeConfig;
    use systemw_runtime::KvBuffer;
    use systemw_runtime::kv::{KvCheckpointPolicy, KvLimits};

    #[test]
    fn cron_matches_fields_and_timezones() {
        let utc = Tz::UTC;
        let tokyo: Tz = "Asia/Tokyo".parse().unwrap();
        // 2026-12-19 23:05:00 UTC == 2026-12-20 08:05 JST (Saturday UTC / Sunday JST)
        let ts = Utc
            .with_ymd_and_hms(2026, 12, 19, 23, 5, 0)
            .single()
            .unwrap()
            .timestamp();
        assert!(cron_matches("*/5 * * * *", utc, ts));
        assert!(cron_matches("5 23 * * *", utc, ts));
        assert!(!cron_matches("6 23 * * *", utc, ts));
        assert!(cron_matches("5 8 * * *", tokyo, ts));
        assert!(cron_matches("0 3 * * *", utc, ts) == false);
        assert!(cron_matches("5 8 20 12 *", tokyo, ts));
        assert!(cron_matches("5 8 * * SUN", tokyo, ts));
        assert!(cron_matches("0-10/5 23 * * *", utc, ts));
        // Both day fields restricted -> OR semantics.
        assert!(cron_matches("5 23 1 * 6", utc, ts));
        assert!(cron_matches("5 23 19 * SAT", utc, ts));
    }

    #[test]
    fn alarm_backoff_delay_is_exponential_clamped_and_overflow_safe() {
        let base = Duration::from_secs(2);
        let max = Duration::from_secs(300);
        assert_eq!(alarm_backoff_delay(0, base, max), base);
        assert_eq!(alarm_backoff_delay(1, base, max), Duration::from_secs(2));
        assert_eq!(alarm_backoff_delay(2, base, max), Duration::from_secs(4));
        assert_eq!(alarm_backoff_delay(3, base, max), Duration::from_secs(8));
        // 2 * 2^7 = 256 s is the last value below the ceiling; 2 * 2^8 = 512 s
        // clamps to 300 s.
        assert_eq!(alarm_backoff_delay(8, base, max), Duration::from_secs(256));
        assert_eq!(alarm_backoff_delay(9, base, max), max);
        // Far past the retry budget it keeps returning the ceiling rather than
        // overflowing the shift or the multiplication.
        assert_eq!(alarm_backoff_delay(64, base, max), max);
        assert_eq!(alarm_backoff_delay(u32::MAX, base, max), max);
        assert_eq!(
            alarm_backoff_delay(u32::MAX, Duration::from_secs(u64::MAX / 2), max),
            max
        );
    }

    fn health_policy(warn_after: Duration) -> KvCheckpointPolicy {
        KvCheckpointPolicy {
            warn_after,
            // Disable the count threshold so only time is exercised.
            warn_writes: 0,
        }
    }

    fn open_checkpoint_node(dir: &std::path::Path) -> Arc<Node> {
        Arc::new(
            Node::open(
                NodeConfig::new(systemw_domain::NodeId::new("node-a").unwrap(), dir)
                    .with_checkpoint_policy(health_policy(Duration::from_secs(30))),
            )
            .unwrap(),
        )
    }

    fn warn_logs(node: &Node, id: &InstanceId) -> usize {
        node.instance_logs(id, Some(50))
            .unwrap()
            .iter()
            .filter(|log| log.level == "warn")
            .count()
    }

    #[tokio::test]
    async fn forgotten_checkpoint_warns_once_for_a_resident_simple() {
        let dir = tempfile::tempdir().unwrap();
        let node = open_checkpoint_node(dir.path());
        let id = InstanceId::parse("svc").unwrap();
        let health_id = node.checkpoint_health_id(&id);
        node.residents.lock().unwrap().insert(
            id.clone(),
            (Arc::new(AtomicBool::new(false)), tokio::spawn(async {})),
        );
        // A resident `simple` buffer writes without ever checkpointing.
        let mut kv = KvBuffer::new(
            std::collections::BTreeMap::new(),
            KvLimits::default().with_checkpoint_health(health_id),
        )
        .unwrap();
        kv.set("k", b"v".to_vec()).unwrap();

        // A tick before the interval is silent.
        node.tick(now_micros()).await;
        assert_eq!(warn_logs(&node, &id), 0);

        // The first tick past the interval warns exactly once.
        let after = now_micros() + 31_000_000;
        node.tick(after).await;
        assert_eq!(warn_logs(&node, &id), 1, "expected one warning");
        node.tick(after + 60_000_000).await;
        assert_eq!(
            warn_logs(&node, &id),
            1,
            "must not repeat before a checkpoint"
        );

        // A checkpoint re-arms the detector and silences it.
        let token = kv.snapshot_checkpoint();
        kv.commit_checkpoint(&token).unwrap();
        node.tick(after + 120_000_000).await;
        assert_eq!(
            warn_logs(&node, &id),
            1,
            "checkpoint must silence the warning"
        );
    }

    #[tokio::test]
    async fn forgotten_checkpoint_ignores_instances_without_a_resident() {
        let dir = tempfile::tempdir().unwrap();
        let node = open_checkpoint_node(dir.path());
        let id = InstanceId::parse("not-simple").unwrap();
        let health_id = node.checkpoint_health_id(&id);
        let mut kv = KvBuffer::new(
            std::collections::BTreeMap::new(),
            KvLimits::default().with_checkpoint_health(health_id),
        )
        .unwrap();
        kv.set("k", b"v".to_vec()).unwrap();

        // No resident task exists, so this is not a running `simple` handler:
        // it must not warn even though writes are pending.
        node.tick(now_micros() + 120_000_000).await;
        assert_eq!(warn_logs(&node, &id), 0);
        // The stale slot is pruned from the process-wide registry.
        assert!(systemw_runtime::kv::checkpoint_health(health_id).is_none());
    }
}
