//! Resident (`simple`) lifecycle, scheduled cron ticks, and dynamic alarm
//! firing with retry backoff.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::{Datelike, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use systemw_domain::{InstanceId, TriggerName};

use crate::node::{AlarmBackoffState, Node, NodeError, stopped_setting_key};
use crate::service::{instance_exports_trigger, node_type_allowed};

/// Maximum consecutive alarm failures before the host stops retrying until
/// the instance is re-applied or the daemon restarts.
const MAX_ALARM_RETRIES: u32 = 6;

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
        let simple_enabled = if let Some(config) = &resolved.instance.triggers.simple {
            config.enabled && node_type_allowed(self.node_type, &config.node_types)
        } else {
            true
        };
        if !simple_enabled || !instance_exports_trigger(&resolved.contract, "simple") {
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
            if instance_exports_trigger(&resolved.contract, "scheduled") {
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
            let alarm_enabled = instance_exports_trigger(&resolved.contract, "alarm")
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
                    Some(state) => {
                        state.attempts <= MAX_ALARM_RETRIES
                            && state
                                .next_attempt_micros
                                .is_some_and(|next| next <= now_micros)
                    }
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
                    let attempts = {
                        let backoff = self
                            .alarm_backoff
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        backoff
                            .get(&instance_id)
                            .map(|state| state.attempts)
                            .unwrap_or(0)
                            + 1
                    };
                    let next_attempt_micros = if attempts <= MAX_ALARM_RETRIES {
                        let delay_secs = 2u64.saturating_mul(1u64 << (attempts - 1).min(8));
                        let delay_secs = delay_secs.min(300);
                        Some(now_micros.saturating_add((delay_secs as i64) * 1_000_000))
                    } else {
                        None
                    };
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
                    if attempts > MAX_ALARM_RETRIES {
                        let _ = self.with_store(|store| {
                            store.append_logs(
                                &instance_id,
                                &[systemw_store::StoredLog {
                                    timestamp_micros: now_micros,
                                    level: "error".to_owned(),
                                    message: format!(
                                        "alarm retries exhausted after {MAX_ALARM_RETRIES} attempts: {err}"
                                    ),
                                }],
                            )
                        });
                    }
                }
            }
        }
    }
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(0)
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
}
