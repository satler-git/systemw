//! Trigger runner: instantiates a compiled component, supplies the host
//! bindings, runs one trigger invocation, and applies the automatic
//! checkpoint/rollback contract (systemw.md §4.5–§4.7).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use systemw_domain::{AlarmUpdate, Epoch, InstanceId, KvDelta, UnixMicros};
use wasmtime::component::Linker;
use wasmtime::{Store, StoreLimitsBuilder};

use crate::bindings::base;
use crate::content::{ContentProvider, SubscribeEvent};
use crate::engine::{CompiledComponent, Runtime, RuntimeError};
use crate::host::HostState;
use crate::http_policy::{HttpEvent, OutgoingHttpPolicy};
use crate::kv::KvLimits;

/// Durable checkpoint target supplied by the node orchestrator. The sink must
/// persist the KV delta and alarm update atomically under the given epoch
/// before returning `Ok`.
#[async_trait::async_trait]
pub trait CheckpointSink: Send + Sync {
    /// Persists (and, for `strict`, replicates) one checkpoint before the
    /// guest is told it succeeded. Returning an error leaves the guest's
    /// pending buffer intact (the guest sees `state::error::unavailable`).
    async fn persist(
        &self,
        instance_id: &InstanceId,
        epoch: Epoch,
        delta: &KvDelta,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), String>;
}

/// A log line captured from the guest (`wasi:logging`, stdout/stderr) or the
/// host's own records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    /// Unix timestamp in microseconds.
    pub timestamp_micros: i64,
    /// Severity/stream label (`info`, `warn`, `error`, `stdout`, ...).
    pub level: String,
    /// Log message (secrets are never included).
    pub message: String,
}

/// Per-invocation host configuration.
pub struct RunConfig {
    /// Instance identifier.
    pub instance_id: InstanceId,
    /// Ownership epoch used for checkpoint fencing.
    pub epoch: Epoch,
    /// Committed KV snapshot loaded from the store.
    pub kv_committed: BTreeMap<String, Vec<u8>>,
    /// KV size limits.
    pub kv_limits: KvLimits,
    /// Committed dynamic alarm reservation.
    pub committed_alarm: Option<UnixMicros>,
    /// `[config]` map for `wasi:config/store`.
    pub config: BTreeMap<String, String>,
    /// Shared drain flag for resident (`simple`) handlers.
    pub drain_requested: Arc<AtomicBool>,
    /// Optional `harmion:content` provider registered by an extension for this
    /// instance. With the `ext-harmion` feature the WIT import is linked and
    /// `None` makes every call fail unavailable; without the feature the host
    /// binding is not compiled in at all and such a component cannot be
    /// applied (the WIT allowlist has no extension declaring it).
    pub content_provider: Option<Arc<dyn ContentProvider>>,
    /// Durable checkpoint sink.
    pub checkpoint_sink: Arc<dyn CheckpointSink>,
    /// Outgoing HTTP policy (allowlist + resolved Secret header rules).
    pub http_policy: OutgoingHttpPolicy,
    /// Optional node router for `http://<instance>.systemw.internal/...`.
    pub internal_http: Option<Arc<dyn crate::InternalHttpRouter>>,
    /// Optional memory cap for the store.
    pub max_memory_bytes: Option<usize>,
    /// Optional fuel budget per invocation.
    pub fuel_per_call: Option<u64>,
    /// Drain timeout before epoch interruption forces a stop.
    pub drain_timeout: Duration,
    /// Wall-clock timeout before epoch interruption aborts a non-resident
    /// invocation.
    pub invocation_timeout: Duration,
    /// Per-invocation abort flag checked by the store's epoch callback.
    pub abort_flag: Arc<AtomicBool>,
}

impl RunConfig {
    /// Creates a minimal configuration for an instance and checkpoint sink.
    pub fn new(
        instance_id: InstanceId,
        epoch: Epoch,
        checkpoint_sink: Arc<dyn CheckpointSink>,
    ) -> Self {
        Self {
            instance_id,
            epoch,
            kv_committed: BTreeMap::new(),
            kv_limits: KvLimits::default(),
            committed_alarm: None,
            config: BTreeMap::new(),
            drain_requested: Arc::new(AtomicBool::new(false)),
            content_provider: None,
            checkpoint_sink,
            http_policy: OutgoingHttpPolicy::default(),
            internal_http: None,
            max_memory_bytes: None,
            fuel_per_call: None,
            drain_timeout: Duration::from_secs(30),
            invocation_timeout: Duration::from_secs(30),
            abort_flag: Arc::new(AtomicBool::new(false)),
        }
    }
}

/// Incoming HTTP request exposed to the runtime without Wasmtime types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequestData {
    /// HTTP method (e.g. `GET`).
    pub method: String,
    /// Scheme (`http` or `https`).
    pub scheme: String,
    /// Authority (`host[:port]`).
    pub authority: String,
    /// Path plus optional query string.
    pub path_with_query: String,
    /// Request headers.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Request body bytes.
    pub body: Vec<u8>,
}

/// Response returned by an `wasi:http/handler` export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponseData {
    /// Status code.
    pub status: u16,
    /// Response headers.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Response body bytes.
    pub body: Vec<u8>,
}

/// Trigger invocation requested by the node.
#[derive(Debug, Clone)]
pub enum TriggerInvocation {
    /// `systemw:trigger/scheduled`.
    Scheduled {
        /// Named endpoint.
        trigger: String,
    },
    /// `systemw:trigger/oneshot`.
    Oneshot {
        /// Named endpoint.
        trigger: String,
    },
    /// `systemw:trigger/simple` resident loop.
    Simple,
    /// `systemw:trigger/alarm` firing for a committed reservation.
    Alarm {
        /// Reserved firing time.
        at: UnixMicros,
    },
    /// `wasi:http/handler` incoming request.
    Http(HttpRequestData),
    /// Host-managed `harmion:subscribe/trigger@0.1.0` event.
    Subscribe(SubscribeEvent),
}

/// Result of one trigger invocation.
#[derive(Debug)]
pub struct RunOutcome {
    /// Captured guest/host logs.
    pub logs: Vec<LogRecord>,
    /// Number of successful checkpoints (explicit and automatic).
    pub checkpoints: u32,
    /// Number of guest-invoked rollbacks.
    pub rollbacks: u32,
    /// Guest trap / host run error message, if any. Uncommitted state has
    /// already been rolled back.
    pub trap: Option<String>,
    /// Return value of `simple.run` (`Some(Ok(()))` on clean drain).
    pub simple_result: Option<Result<(), String>>,
    /// True when the drain timeout forced an epoch interruption.
    pub drain_timeout: bool,
    /// Outgoing HTTP audit events.
    pub http_events: Vec<HttpEvent>,
    /// HTTP response when an HTTP request was handled.
    pub http_response: Option<HttpResponseData>,
}

pub(crate) fn build_host(
    config: &RunConfig,
    drain: Arc<AtomicBool>,
) -> Result<HostState, RuntimeError> {
    let limiter = match config.max_memory_bytes {
        Some(limit) => StoreLimitsBuilder::new().memory_size(limit).build(),
        None => StoreLimitsBuilder::new().build(),
    };
    HostState::new(
        config.instance_id.clone(),
        config.epoch,
        config.kv_committed.clone(),
        config.kv_limits,
        config.committed_alarm,
        config.config.clone(),
        Arc::clone(&config.checkpoint_sink),
        drain,
        config.http_policy.clone(),
        config.internal_http.clone(),
        config.content_provider.clone(),
        limiter,
    )
    .map_err(RuntimeError::Run)
}

pub(crate) enum WatchMode {
    Timeout(Instant),
    Drain {
        drain: Arc<AtomicBool>,
        timeout: Duration,
    },
}

impl Runtime {
    pub(crate) fn add_host_imports(
        &self,
        linker: &mut Linker<HostState>,
    ) -> Result<(), RuntimeError> {
        let map = |err: wasmtime::Error| RuntimeError::Run(err.to_string());
        wasmtime_wasi::p3::cli::add_to_linker(linker).map_err(map)?;
        wasmtime_wasi::p3::clocks::add_to_linker(linker).map_err(map)?;
        wasmtime_wasi::p3::random::add_to_linker(linker).map_err(map)?;
        // Only `wasi:http/types` + `wasi:http/client`; the host hook enforces
        // the outgoing allowlist and SSRF policy.
        wasmtime_wasi_http::p3::add_to_linker(linker).map_err(map)?;
        base::systemw::state::state::add_to_linker::<HostState, HostState>(linker, |cx| cx)
            .map_err(map)?;
        base::systemw::alarm::alarm::add_to_linker::<HostState, HostState>(linker, |cx| cx)
            .map_err(map)?;
        base::wasi::keyvalue::store::add_to_linker::<HostState, HostState>(linker, |cx| cx)
            .map_err(map)?;
        base::wasi::config::store::add_to_linker::<HostState, HostState>(linker, |cx| cx)
            .map_err(map)?;
        base::wasi::logging::logging::add_to_linker::<HostState, HostState>(linker, |cx| cx)
            .map_err(map)?;
        // `harmion:content` is an optional extension capability. With the
        // feature off nothing is linked here; the apply-time WIT allowlist
        // rejects any component that imports it (no registered extension
        // declares the interface), so a missing link is unreachable. See the
        // `harmion_host` gate note in `lib.rs`.
        #[cfg(feature = "ext-harmion")]
        crate::bindings::harmion_content::harmion::content::content::add_to_linker::<
            HostState,
            HostState,
        >(linker, |cx| cx)
        .map_err(map)?;
        Ok(())
    }

    /// Runs one trigger invocation to completion. Guest traps are reported in
    /// [`RunOutcome::trap`] after rolling back uncommitted state rather than
    /// as `Err`; `Err` is reserved for engine/link/instantiation failures.
    pub async fn run_trigger(
        &self,
        component: &CompiledComponent,
        config: RunConfig,
        invocation: TriggerInvocation,
    ) -> Result<RunOutcome, RuntimeError> {
        match invocation {
            TriggerInvocation::Scheduled { trigger } => {
                self.run_simple_export(component, config, Some(trigger), None)
                    .await
            }
            TriggerInvocation::Oneshot { trigger } => {
                self.run_oneshot_export(component, config, trigger).await
            }
            TriggerInvocation::Simple => self.run_simple(component, config).await,
            TriggerInvocation::Alarm { at } => self.run_alarm(component, config, at).await,
            TriggerInvocation::Http(request) => self.run_http(component, config, request).await,
            TriggerInvocation::Subscribe(event) => {
                // The subscribe host binding and its instantiation are gated by
                // `ext-harmion`. With the feature off no extension can register
                // a subscribe trigger source, and a component exporting
                // `harmion:subscribe/trigger` is rejected by the WIT allowlist
                // at apply time, so this arm is unreachable; return an explicit
                // error rather than silently dropping the event.
                #[cfg(feature = "ext-harmion")]
                {
                    self.run_subscribe(component, config, event).await
                }
                #[cfg(not(feature = "ext-harmion"))]
                {
                    let _ = (component, config, event);
                    Err(RuntimeError::Run(
                        "harmion:subscribe/trigger support is not compiled in \
                         (enable the `ext-harmion` feature)"
                            .to_owned(),
                    ))
                }
            }
        }
    }

    pub(crate) async fn prepare_store(
        &self,
        config: &RunConfig,
        drain: Arc<AtomicBool>,
        mode: WatchMode,
    ) -> Result<Store<HostState>, RuntimeError> {
        let host = build_host(config, drain)?;
        let mut store = Store::new(self.engine(), host);
        store.limiter(|state| &mut state.limiter);
        let abort = Arc::clone(&config.abort_flag);
        let mut drain_started: Option<Instant> = None;
        store.epoch_deadline_callback(move |_state| {
            let now = Instant::now();
            let expired = match &mode {
                WatchMode::Timeout(deadline) => now >= *deadline,
                WatchMode::Drain { drain, timeout } => {
                    if drain_started.is_none() && drain.load(std::sync::atomic::Ordering::SeqCst) {
                        drain_started = Some(now);
                    }
                    drain_started.is_some_and(|started| now.duration_since(started) >= *timeout)
                }
            };
            if expired {
                abort.store(true, std::sync::atomic::Ordering::SeqCst);
                Err(wasmtime::Error::msg("execution interrupted after timeout"))
            } else {
                Ok(wasmtime::UpdateDeadline::Continue(1))
            }
        });
        store.set_epoch_deadline(1);
        if let Some(fuel) = config.fuel_per_call {
            store
                .set_fuel(fuel)
                .map_err(|err| RuntimeError::Run(err.to_string()))?;
        }
        Ok(store)
    }

    pub(crate) fn finish_outcome(
        &self,
        store: Store<HostState>,
        trap: Option<String>,
        simple_result: Option<Result<(), String>>,
        drain_timeout: bool,
        http_response: Option<HttpResponseData>,
    ) -> RunOutcome {
        let host = store.into_data();
        let logs = host.take_logs();
        let http_events = host
            .http_events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        RunOutcome {
            logs,
            checkpoints: host.checkpoints,
            rollbacks: host.rollbacks,
            trap,
            simple_result,
            drain_timeout,
            http_events,
            http_response,
        }
    }

    async fn run_simple_export(
        &self,
        component: &CompiledComponent,
        config: RunConfig,
        trigger: Option<String>,
        _unused: Option<()>,
    ) -> Result<RunOutcome, RuntimeError> {
        let mut linker = Linker::new(self.engine());
        self.add_host_imports(&mut linker)?;
        let drain = Arc::clone(&config.drain_requested);
        let deadline = Instant::now() + config.invocation_timeout;
        let mut store = self
            .prepare_store(&config, drain, WatchMode::Timeout(deadline))
            .await?;
        let instance = crate::bindings::scheduled::HostScheduled::instantiate_async(
            &mut store,
            &component.inner,
            &linker,
        )
        .await
        .map_err(|e| RuntimeError::Run(e.to_string()))?;
        let trigger = trigger.unwrap_or_default();
        let result = store
            .run_concurrent(async move |store| {
                instance
                    .systemw_trigger_scheduled()
                    .call_handle(store, trigger)
                    .await
            })
            .await;
        match result {
            Ok(Ok(())) => {
                let checkpoint_error = store.data_mut().persist_pending().await.err();
                let trap = checkpoint_error.map(|e| format!("auto-checkpoint failed: {e:?}"));
                if trap.is_some() {
                    store.data_mut().trap_rollback();
                }
                Ok(self.finish_outcome(store, trap, None, false, None))
            }
            Ok(Err(err)) | Err(err) => {
                store.data_mut().trap_rollback();
                Ok(self.finish_outcome(store, Some(err.to_string()), None, false, None))
            }
        }
    }

    async fn run_oneshot_export(
        &self,
        component: &CompiledComponent,
        config: RunConfig,
        trigger: String,
    ) -> Result<RunOutcome, RuntimeError> {
        let mut linker = Linker::new(self.engine());
        self.add_host_imports(&mut linker)?;
        let drain = Arc::clone(&config.drain_requested);
        let deadline = Instant::now() + config.invocation_timeout;
        let mut store = self
            .prepare_store(&config, drain, WatchMode::Timeout(deadline))
            .await?;
        let instance = crate::bindings::oneshot::HostOneshot::instantiate_async(
            &mut store,
            &component.inner,
            &linker,
        )
        .await
        .map_err(|e| RuntimeError::Run(e.to_string()))?;
        let result = store
            .run_concurrent(async move |store| {
                instance
                    .systemw_trigger_oneshot()
                    .call_handle(store, trigger)
                    .await
            })
            .await;
        match result {
            Ok(Ok(())) => {
                let trap = store
                    .data_mut()
                    .persist_pending()
                    .await
                    .err()
                    .map(|e| format!("auto-checkpoint failed: {e:?}"));
                if trap.is_some() {
                    store.data_mut().trap_rollback();
                }
                Ok(self.finish_outcome(store, trap, None, false, None))
            }
            Ok(Err(err)) | Err(err) => {
                store.data_mut().trap_rollback();
                Ok(self.finish_outcome(store, Some(err.to_string()), None, false, None))
            }
        }
    }

    async fn run_alarm(
        &self,
        component: &CompiledComponent,
        config: RunConfig,
        at: UnixMicros,
    ) -> Result<RunOutcome, RuntimeError> {
        let mut linker = Linker::new(self.engine());
        self.add_host_imports(&mut linker)?;
        let drain = Arc::clone(&config.drain_requested);
        let deadline = Instant::now() + config.invocation_timeout;
        let mut store = self
            .prepare_store(&config, drain, WatchMode::Timeout(deadline))
            .await?;
        if let Err(err) = store.data_mut().alarm.begin_firing(at) {
            return Ok(self.finish_outcome(
                store,
                Some(format!("alarm firing context rejected: {err}")),
                None,
                false,
                None,
            ));
        }
        let instance = crate::bindings::alarm::HostAlarm::instantiate_async(
            &mut store,
            &component.inner,
            &linker,
        )
        .await
        .map_err(|e| RuntimeError::Run(e.to_string()))?;
        let result = store
            .run_concurrent(async move |store| {
                instance
                    .systemw_trigger_alarm()
                    .call_handle(store, at.get())
                    .await
            })
            .await;
        match result {
            Ok(Ok(())) => {
                let trap = store
                    .data_mut()
                    .persist_pending()
                    .await
                    .err()
                    .map(|e| format!("auto-checkpoint failed: {e:?}"));
                if trap.is_some() {
                    store.data_mut().trap_rollback();
                }
                Ok(self.finish_outcome(store, trap, None, false, None))
            }
            Ok(Err(err)) | Err(err) => {
                store.data_mut().trap_rollback();
                Ok(self.finish_outcome(store, Some(err.to_string()), None, false, None))
            }
        }
    }

    async fn run_simple(
        &self,
        component: &CompiledComponent,
        config: RunConfig,
    ) -> Result<RunOutcome, RuntimeError> {
        let mut linker = Linker::new(self.engine());
        self.add_host_imports(&mut linker)?;
        let drain = Arc::clone(&config.drain_requested);
        // The store callback traps only this store when its abort flag is set
        // after the drain deadline; the watchdog advances the shared engine
        // epoch so the callback is polled.
        let mut store = self
            .prepare_store(
                &config,
                Arc::clone(&drain),
                WatchMode::Drain {
                    drain: Arc::clone(&drain),
                    timeout: config.drain_timeout,
                },
            )
            .await?;
        let instance = crate::bindings::simple::HostSimple::instantiate_async(
            &mut store,
            &component.inner,
            &linker,
        )
        .await
        .map_err(|e| RuntimeError::Run(e.to_string()))?;
        let result = store
            .run_concurrent(async move |store| {
                instance.systemw_trigger_simple().call_run(store).await
            })
            .await;
        let forced = config.abort_flag.load(std::sync::atomic::Ordering::SeqCst);
        match result {
            Ok(Ok(Ok(()))) => {
                let trap = store
                    .data_mut()
                    .persist_pending()
                    .await
                    .err()
                    .map(|e| format!("auto-checkpoint failed: {e:?}"));
                if trap.is_some() {
                    store.data_mut().trap_rollback();
                }
                Ok(self.finish_outcome(store, trap, Some(Ok(())), false, None))
            }
            Ok(Ok(Err(message))) => {
                store.data_mut().trap_rollback();
                Ok(self.finish_outcome(store, None, Some(Err(message)), false, None))
            }
            Ok(Err(err)) => {
                if forced {
                    store.data_mut().trap_rollback();
                    Ok(self.finish_outcome(store, None, None, true, None))
                } else {
                    store.data_mut().trap_rollback();
                    Ok(self.finish_outcome(store, Some(err.to_string()), None, false, None))
                }
            }
            Err(err) => {
                store.data_mut().trap_rollback();
                if forced {
                    Ok(self.finish_outcome(store, None, None, true, None))
                } else {
                    Ok(self.finish_outcome(store, Some(err.to_string()), None, false, None))
                }
            }
        }
    }

    async fn run_http(
        &self,
        component: &CompiledComponent,
        config: RunConfig,
        request: HttpRequestData,
    ) -> Result<RunOutcome, RuntimeError> {
        crate::http_host::run_http(self, component, config, request).await
    }

    #[cfg(feature = "ext-harmion")]
    async fn run_subscribe(
        &self,
        component: &CompiledComponent,
        config: RunConfig,
        event: SubscribeEvent,
    ) -> Result<RunOutcome, RuntimeError> {
        let mut linker = Linker::new(self.engine());
        self.add_host_imports(&mut linker)?;
        let drain = Arc::clone(&config.drain_requested);
        let deadline = Instant::now() + config.invocation_timeout;
        let mut store = self
            .prepare_store(&config, drain, WatchMode::Timeout(deadline))
            .await?;
        let instance = crate::bindings::harmion_subscribe::HostHarmionSubscribe::instantiate_async(
            &mut store,
            &component.inner,
            &linker,
        )
        .await
        .map_err(|e| RuntimeError::Run(e.to_string()))?;
        let event = crate::harmion_host::subscribe_event_to_wit(event);
        let result = store
            .run_concurrent(async move |store| {
                instance
                    .harmion_subscribe_trigger()
                    .call_handle(store, event)
                    .await
            })
            .await;
        match result {
            Ok(Ok(())) => {
                let trap = store
                    .data_mut()
                    .persist_pending()
                    .await
                    .err()
                    .map(|e| format!("auto-checkpoint failed: {e:?}"));
                if trap.is_some() {
                    store.data_mut().trap_rollback();
                }
                Ok(self.finish_outcome(store, trap, None, false, None))
            }
            Ok(Err(err)) | Err(err) => {
                store.data_mut().trap_rollback();
                Ok(self.finish_outcome(store, Some(err.to_string()), None, false, None))
            }
        }
    }
}
