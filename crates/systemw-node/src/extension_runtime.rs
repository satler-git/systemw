//! Host-managed Extension trigger sources (Harmion Subscribe) wired to guest
//! trigger invocations.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use systemw_domain::InstanceId;
use systemw_runtime::TriggerEvent;

use crate::node::{Node, NodeError};

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

impl Node {
    /// Stops all extension trigger source tasks for one instance.
    pub fn stop_extension_triggers(&self, instance_id: &InstanceId) {
        let _guard = self
            .extension_reconcile_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.stop_extension_triggers_unlocked(instance_id);
    }

    fn stop_extension_triggers_unlocked(&self, instance_id: &InstanceId) {
        let handles = self
            .extension_triggers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(instance_id);
        if let Some(handles) = handles {
            for handle in handles {
                handle.abort();
            }
        }
    }

    /// Stops every extension trigger task (daemon shutdown or reapply).
    pub async fn stop_all_extension_triggers(&self) {
        let _guard = self
            .extension_reconcile_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let handles: Vec<_> = self
            .extension_triggers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain()
            .flat_map(|(_, handles)| handles)
            .collect();
        for handle in handles {
            handle.abort();
        }
    }

    /// Reconciles trigger sources for every stored instance (daemon startup).
    pub async fn reconcile_all_extension_triggers(self: &Arc<Self>) {
        let records = match self.with_store(|store| store.list_instances()) {
            Ok(records) => records,
            Err(err) => {
                tracing::warn!(error = %err, "failed to list instances for extension trigger reconciliation");
                return;
            }
        };
        for record in records {
            if let Err(err) = self.reconcile_extension_triggers(&record.instance_id).await {
                tracing::warn!(
                    instance = %record.instance_id,
                    error = %err,
                    "extension trigger reconciliation skipped"
                );
            }
        }
    }

    /// Starts configured extension trigger sources for one instance, replacing
    /// any previous source tasks. The subscription itself is opened by the
    /// trigger source in its own task.
    pub async fn reconcile_extension_triggers(
        self: &Arc<Self>,
        instance_id: &InstanceId,
    ) -> Result<(), NodeError> {
        let result = self.reconcile_extension_triggers_inner(instance_id);
        if let Err(error) = &result {
            let entry = systemw_store::StoredLog {
                timestamp_micros: now_micros(),
                level: "error".to_owned(),
                message: format!("extension trigger reconciliation failed: {error}"),
            };
            let _ = self
                .with_store(|store| store.append_logs(instance_id, std::slice::from_ref(&entry)));
        }
        result
    }

    fn reconcile_extension_triggers_inner(
        self: &Arc<Self>,
        instance_id: &InstanceId,
    ) -> Result<(), NodeError> {
        let _guard = self
            .extension_reconcile_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.stop_extension_triggers_unlocked(instance_id);
        if self.is_stopped(instance_id)
            || !self.locally_owns_instance(instance_id)
            || self.trigger_block_reason(instance_id).is_some()
        {
            return Ok(());
        }
        let record = self
            .with_store(|store| store.load_instance(instance_id))?
            .ok_or_else(|| NodeError::NotFound(format!("instance `{instance_id}`")))?;
        let resolved = self.resolve_instance(&record.manifest_toml)?;
        let mut sources = Vec::new();
        for (extension, ctx) in &resolved.extension_contexts {
            let ext_sources = match extension.trigger_sources(ctx) {
                Ok(sources) => sources,
                Err(err) => {
                    return Err(NodeError::ExtensionUnavailable {
                        extension: ctx.extension_id.to_string(),
                        reason: err.to_string(),
                    });
                }
            };
            for source in ext_sources {
                sources.push((ctx.extension_id.clone(), source));
            }
        }
        let mut handles = Vec::new();
        for (extension_id, mut source) in sources {
            tracing::debug!(
                instance = %instance_id,
                extension = %extension_id,
                source = source.name(),
                "extension trigger source task started"
            );
            let node = Arc::clone(self);
            let id = instance_id.clone();
            handles.push(tokio::spawn(async move {
                while let Some(event) = source.next_event().await {
                    let event = match event {
                        TriggerEvent::Subscribe(event) => event,
                        TriggerEvent::Named { trigger } => {
                            tracing::warn!(
                                instance = %id,
                                trigger = %trigger,
                                "named extension trigger events are not wired yet"
                            );
                            continue;
                        }
                    };
                    let success = match node.run_extension_subscribe(&id, event).await {
                        Ok(_) => true,
                        Err(err) => {
                            tracing::warn!(
                                instance = %id,
                                error = %err,
                                "extension subscribe trigger failed"
                            );
                            let entry = systemw_store::StoredLog {
                                timestamp_micros: now_micros(),
                                level: "error".to_owned(),
                                message: format!("extension subscribe trigger failed: {err}"),
                            };
                            let _ = node.with_store(|store| {
                                store.append_logs(&id, std::slice::from_ref(&entry))
                            });
                            false
                        }
                    };
                    source.acknowledge(success).await;
                }
            }));
        }
        if !handles.is_empty() {
            self.extension_triggers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(instance_id.clone(), handles);
        }
        Ok(())
    }
}
