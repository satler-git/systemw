//! Host state shared by all guest trigger invocations.
//!
//! The guest sees exactly the WIT capabilities allowed by the manifest
//! validation: `systemw:state`, `systemw:alarm`, `wasi:keyvalue/store`,
//! `wasi:config/store`, `wasi:logging`, clock/random/CLI std streams, and
//! (when enabled) `wasi:http`. Writes are buffered with Read-Your-Writes
//! semantics in [`KvBuffer`] and committed through the node-provided
//! [`CheckpointSink`] only at `checkpoint()` or automatic end-of-trigger
//! checkpoints.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use systemw_domain::{Epoch, InstanceId, UnixMicros};
use tokio::io::AsyncWrite;
use wasmtime::StoreLimits;
use wasmtime::component::ResourceTable;
use wasmtime_wasi::cli::{IsTerminal, StdoutStream};
use wasmtime_wasi::{WasiCtx, WasiCtxBuilder, WasiView};
use wasmtime_wasi_http::{WasiHttpCtx, WasiHttpCtxView, WasiHttpHooks, WasiHttpView};

use crate::alarm::AlarmBuffer;
use crate::bindings::base;
use crate::content::ContentProvider;
use crate::http_policy::OutgoingHttpPolicy;
use crate::kv::{KvBuffer, KvLimits};
use crate::run::{CheckpointSink, LogRecord};

/// Resource stored for an opened `wasi:keyvalue/store.bucket` handle.
pub struct HostBucket;

#[allow(dead_code)]
pub type RequestOptionsResource =
    wasmtime_wasi_http::p3::MaybeMutable<wasmtime_wasi_http::RequestOptions>;

const MAX_LOG_ENTRIES: usize = 4096;
const MAX_LOG_MESSAGE_BYTES: usize = 16 * 1024;
const MAX_LOG_TOTAL_BYTES: usize = 1024 * 1024;

/// Converts a wall-clock reading to Unix microseconds, failing closed
/// (`u64::MAX`) when the clock is unreadable (before the Unix epoch).
pub(crate) fn unix_micros_at(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(u64::MAX)
}

pub(crate) fn unix_micros_now() -> u64 {
    unix_micros_at(SystemTime::now())
}

#[derive(Debug, Clone)]
pub(crate) struct SharedLogBuffer {
    entries: Vec<LogRecord>,
    total_bytes: usize,
}

impl SharedLogBuffer {
    fn push(&mut self, level: &str, message: String) {
        let message = truncate_utf8(&message, MAX_LOG_MESSAGE_BYTES);
        let added = message.len().saturating_add(64);
        while !self.entries.is_empty()
            && (self.entries.len() >= MAX_LOG_ENTRIES
                || self.total_bytes.saturating_add(added) > MAX_LOG_TOTAL_BYTES)
        {
            if let Some(removed) = self.entries.first() {
                self.total_bytes = self
                    .total_bytes
                    .saturating_sub(removed.message.len().saturating_add(64));
            }
            self.entries.remove(0);
        }
        self.total_bytes = self.total_bytes.saturating_add(added);
        self.entries.push(LogRecord {
            timestamp_micros: i64::try_from(unix_micros_now()).unwrap_or(i64::MAX),
            level: level.to_owned(),
            message,
        });
    }
}

fn truncate_utf8(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let mut end = max;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

/// `wasi:cli/stdout` and `stderr` sink that feeds the node log ring buffer.
#[derive(Clone)]
pub(crate) struct CapturedStdout {
    logs: Arc<Mutex<SharedLogBuffer>>,
    level: &'static str,
}

impl IsTerminal for CapturedStdout {
    fn is_terminal(&self) -> bool {
        false
    }
}

impl StdoutStream for CapturedStdout {
    fn async_stream(&self) -> Box<dyn AsyncWrite + Send + Sync> {
        Box::new(CapturedWriter {
            logs: Arc::clone(&self.logs),
            level: self.level,
        })
    }
}

struct CapturedWriter {
    logs: Arc<Mutex<SharedLogBuffer>>,
    level: &'static str,
}

impl AsyncWrite for CapturedWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let text = String::from_utf8_lossy(buf);
        let trimmed = text.trim_end_matches(['\r', '\n']);
        if !trimmed.is_empty() {
            let mut logs = self
                .logs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            logs.push(self.level, trimmed.to_owned());
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Owned checkpoint request produced before awaiting the async sink.
pub(crate) struct PendingCheckpoint {
    sink: Arc<dyn CheckpointSink>,
    instance_id: InstanceId,
    epoch: Epoch,
    checkpoint: crate::kv::KvCheckpoint,
    alarm: Option<systemw_domain::AlarmUpdate>,
}

impl PendingCheckpoint {
    pub(crate) async fn persist(&self) -> Result<(), String> {
        self.sink
            .persist(
                &self.instance_id,
                self.epoch,
                self.checkpoint.delta(),
                self.alarm,
            )
            .await
    }
}

pub(crate) struct HostState {
    wasi: WasiCtx,
    pub(crate) table: ResourceTable,
    http: WasiHttpCtx,
    hooks: OutgoingHooks,
    pub(crate) kv: KvBuffer,
    pub(crate) alarm: AlarmBuffer,
    config: BTreeMap<String, String>,
    pub(crate) logs: Arc<Mutex<SharedLogBuffer>>,
    pub(crate) checkpoints: u32,
    pub(crate) rollbacks: u32,
    pub(crate) drain: Arc<AtomicBool>,
    /// Serializes checkpoint stage→persist→commit across guest tasks.
    checkpoint_lock: Arc<tokio::sync::Mutex<()>>,
    // Only the gated `harmion_host` bindings read this; without the feature the
    // field is still constructed for a uniform `HostState`, so silence the
    // resulting dead-code lint rather than threading `cfg` through the
    // constructor and every caller.
    #[cfg_attr(not(feature = "ext-harmion"), allow(dead_code))]
    pub(crate) content_provider: Option<Arc<dyn ContentProvider>>,
    sink: Arc<dyn CheckpointSink>,
    instance_id: InstanceId,
    epoch: Epoch,
    pub(crate) http_events: Arc<Mutex<Vec<crate::http_policy::HttpEvent>>>,
    pub(crate) limiter: StoreLimits,
}

impl HostState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        instance_id: InstanceId,
        epoch: Epoch,
        kv_committed: BTreeMap<String, Vec<u8>>,
        limits: KvLimits,
        alarm: Option<UnixMicros>,
        config: BTreeMap<String, String>,
        sink: Arc<dyn CheckpointSink>,
        drain: Arc<AtomicBool>,
        http_policy: OutgoingHttpPolicy,
        internal_http: Option<Arc<dyn crate::InternalHttpRouter>>,
        content_provider: Option<Arc<dyn ContentProvider>>,
        limiter: StoreLimits,
    ) -> Result<Self, String> {
        let kv = KvBuffer::new(kv_committed, limits).map_err(|e| e.to_string())?;
        let logs = Arc::new(Mutex::new(SharedLogBuffer {
            entries: Vec::new(),
            total_bytes: 0,
        }));
        let mut wasi_builder = WasiCtxBuilder::new();
        // Empty environment/arguments/cwd, closed stdin, no terminals.
        wasi_builder
            .stdout(CapturedStdout {
                logs: Arc::clone(&logs),
                level: "stdout",
            })
            .stderr(CapturedStdout {
                logs: Arc::clone(&logs),
                level: "stderr",
            });
        let wasi = wasi_builder.build();
        let http_events = Arc::new(Mutex::new(Vec::new()));
        Ok(Self {
            wasi,
            table: ResourceTable::new(),
            http: WasiHttpCtx::new(),
            hooks: OutgoingHooks::new(http_policy.clone(), Arc::clone(&http_events), internal_http),
            kv,
            alarm: AlarmBuffer::new(alarm),
            config,
            logs,
            checkpoints: 0,
            rollbacks: 0,
            drain,
            checkpoint_lock: Arc::new(tokio::sync::Mutex::new(())),
            content_provider,
            sink,
            instance_id,
            epoch,
            http_events,
            limiter,
        })
    }

    pub(crate) fn take_logs(&self) -> Vec<LogRecord> {
        self.logs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entries
            .clone()
    }

    pub(crate) fn push_host_log(&self, level: &str, message: impl Into<String>) {
        self.logs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(level, message.into());
    }

    /// Snapshots pending KV/alarm state into an owned request that can be
    /// persisted (and replicated) asynchronously without holding the store.
    pub(crate) fn stage_checkpoint(&mut self) -> Option<PendingCheckpoint> {
        let token = self.kv.snapshot_checkpoint();
        let alarm_update = self.alarm.pending_update();
        if token.is_empty() && alarm_update.is_none() {
            return None;
        }
        Some(PendingCheckpoint {
            sink: Arc::clone(&self.sink),
            instance_id: self.instance_id.clone(),
            epoch: self.epoch,
            checkpoint: token,
            alarm: alarm_update,
        })
    }

    /// Commits a checkpoint after its sink returned success.
    pub(crate) fn commit_staged_checkpoint(
        &mut self,
        pending: &PendingCheckpoint,
    ) -> Result<(), base::systemw::state::state::Error> {
        self.kv
            .commit_checkpoint_preserving_concurrent(&pending.checkpoint);
        self.alarm.commit_persisted(pending.alarm);
        self.checkpoints = self.checkpoints.saturating_add(1);
        Ok(())
    }

    /// Host-initiated checkpoint of pending KV/alarm state. Used for both
    /// explicit guest `checkpoint()` and automatic end-of-trigger commits.
    pub(crate) async fn persist_pending(
        &mut self,
    ) -> Result<(), base::systemw::state::state::Error> {
        let lock = Arc::clone(&self.checkpoint_lock);
        let _guard = lock.lock().await;
        let Some(pending) = self.stage_checkpoint() else {
            return Ok(());
        };
        pending
            .persist()
            .await
            .map_err(|_| base::systemw::state::state::Error::Unavailable)?;
        self.commit_staged_checkpoint(&pending)
    }

    /// Discards all uncommitted KV and alarm staging and ends any firing
    /// context. Committed checkpoints are preserved.
    pub(crate) fn rollback_all(&mut self) {
        self.kv.rollback();
        self.alarm.rollback();
        self.rollbacks = self.rollbacks.saturating_add(1);
    }

    /// Trap rollback does not count as a guest-visible rollback call.
    pub(crate) fn trap_rollback(&mut self) {
        self.kv.rollback();
        self.alarm.rollback();
    }
}

impl wasmtime::component::HasData for HostState {
    type Data<'a> = &'a mut HostState;
}

impl WasiView for HostState {
    fn ctx(&mut self) -> wasmtime_wasi::WasiCtxView<'_> {
        wasmtime_wasi::WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for HostState {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.hooks,
        }
    }
}

pub(crate) struct OutgoingHooks {
    policy: OutgoingHttpPolicy,
    events: Arc<Mutex<Vec<crate::http_policy::HttpEvent>>>,
    internal: Option<Arc<dyn crate::InternalHttpRouter>>,
}

impl OutgoingHooks {
    fn new(
        policy: OutgoingHttpPolicy,
        events: Arc<Mutex<Vec<crate::http_policy::HttpEvent>>>,
        internal: Option<Arc<dyn crate::InternalHttpRouter>>,
    ) -> Self {
        Self {
            policy,
            events,
            internal,
        }
    }
}

impl WasiHttpHooks for OutgoingHooks {
    fn send_request(
        &mut self,
        request: http::Request<wasmtime_wasi_http::WasiBody>,
        _options: Option<wasmtime_wasi_http::RequestOptions>,
        fut: Box<dyn Future<Output = Result<(), wasmtime_wasi_http::Error>> + Send>,
    ) -> Box<
        dyn Future<
                Output = Result<
                    (
                        http::Response<wasmtime_wasi_http::WasiBody>,
                        Box<dyn Future<Output = Result<(), wasmtime_wasi_http::Error>> + Send>,
                    ),
                    wasmtime_wasi_http::Error,
                >,
            > + Send,
    > {
        let policy = self.policy.clone();
        let events = Arc::clone(&self.events);
        let internal = self.internal.clone();
        Box::new(async move {
            crate::http_policy::send_outgoing(request, fut, policy, events, internal).await
        })
    }
}

impl base::systemw::state::state::HostWithStore<HostState> for HostState {
    fn checkpoint(
        accessor: &wasmtime::component::Accessor<HostState, Self>,
    ) -> impl Future<Output = Result<(), base::systemw::state::state::Error>> + Send {
        async move {
            let lock = accessor.with(|mut access| Arc::clone(&access.get().checkpoint_lock));
            let _guard = lock.lock().await;
            let Some(pending) = accessor.with(|mut access| access.get().stage_checkpoint()) else {
                return Ok(());
            };
            if pending.persist().await.is_err() {
                return Err(base::systemw::state::state::Error::Unavailable);
            }
            accessor.with(|mut access| access.get().commit_staged_checkpoint(&pending))
        }
    }
}

impl base::systemw::state::state::Host for HostState {
    fn rollback(&mut self) -> Result<(), base::systemw::state::state::Error> {
        self.rollback_all();
        Ok(())
    }

    fn drain_requested(&mut self) -> bool {
        self.drain.load(Ordering::SeqCst)
    }
}

impl base::systemw::alarm::alarm::Host for HostState {
    fn set_alarm(&mut self, at: u64) -> Result<(), base::systemw::alarm::alarm::Error> {
        let now = UnixMicros::new(unix_micros_now());
        self.alarm
            .set(UnixMicros::new(at), now)
            .map_err(|_| base::systemw::alarm::alarm::Error::InvalidTime)
    }

    fn clear_alarm(&mut self) -> Result<(), base::systemw::alarm::alarm::Error> {
        self.alarm.clear();
        Ok(())
    }

    fn get_alarm(&mut self) -> Option<u64> {
        self.alarm.get().map(|at| at.get())
    }
}

fn kv_error(err: crate::kv::KvError) -> base::wasi::keyvalue::store::Error {
    base::wasi::keyvalue::store::Error::Other(err.to_string())
}

impl base::wasi::keyvalue::store::Host for HostState {
    fn open(
        &mut self,
        identifier: String,
    ) -> Result<wasmtime::component::Resource<HostBucket>, base::wasi::keyvalue::store::Error> {
        if identifier != "default" {
            return Err(base::wasi::keyvalue::store::Error::NoSuchStore);
        }
        self.table
            .push(HostBucket)
            .map_err(|e| base::wasi::keyvalue::store::Error::Other(e.to_string()))
    }
}

impl base::wasi::keyvalue::store::HostBucket for HostState {
    fn get(
        &mut self,
        _bucket: wasmtime::component::Resource<HostBucket>,
        key: String,
    ) -> Result<Option<Vec<u8>>, base::wasi::keyvalue::store::Error> {
        self.kv
            .get(&key)
            .map(|v| v.map(|b| b.to_vec()))
            .map_err(kv_error)
    }

    fn set(
        &mut self,
        _bucket: wasmtime::component::Resource<HostBucket>,
        key: String,
        value: Vec<u8>,
    ) -> Result<(), base::wasi::keyvalue::store::Error> {
        self.kv.set(&key, value).map_err(kv_error)
    }

    fn delete(
        &mut self,
        _bucket: wasmtime::component::Resource<HostBucket>,
        key: String,
    ) -> Result<(), base::wasi::keyvalue::store::Error> {
        self.kv.delete(&key).map_err(kv_error)
    }

    fn exists(
        &mut self,
        _bucket: wasmtime::component::Resource<HostBucket>,
        key: String,
    ) -> Result<bool, base::wasi::keyvalue::store::Error> {
        self.kv.exists(&key).map_err(kv_error)
    }

    fn list_keys(
        &mut self,
        _bucket: wasmtime::component::Resource<HostBucket>,
        cursor: Option<u64>,
    ) -> Result<base::wasi::keyvalue::store::KeyResponse, base::wasi::keyvalue::store::Error> {
        let page = self.kv.list_keys(cursor, None);
        Ok(base::wasi::keyvalue::store::KeyResponse {
            keys: page.keys,
            cursor: page.cursor,
        })
    }

    fn drop(&mut self, bucket: wasmtime::component::Resource<HostBucket>) -> wasmtime::Result<()> {
        self.table.delete(bucket)?;
        Ok(())
    }
}

impl base::wasi::config::store::Host for HostState {
    fn get(&mut self, key: String) -> Result<Option<String>, base::wasi::config::store::Error> {
        Ok(self.config.get(&key).cloned())
    }

    fn get_all(&mut self) -> Result<Vec<(String, String)>, base::wasi::config::store::Error> {
        Ok(self
            .config
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

fn logging_level(level: base::wasi::logging::logging::Level) -> &'static str {
    use base::wasi::logging::logging::Level;
    match level {
        Level::Trace => "trace",
        Level::Debug => "debug",
        Level::Info => "info",
        Level::Warn => "warn",
        Level::Error => "error",
        Level::Critical => "critical",
    }
}

impl base::wasi::logging::logging::Host for HostState {
    fn log(
        &mut self,
        level: base::wasi::logging::logging::Level,
        context: String,
        message: String,
    ) {
        let prefix = if context.is_empty() {
            String::new()
        } else {
            format!("[{context}] ")
        };
        self.push_host_log(logging_level(level), format!("{prefix}{message}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use systemw_domain::{AlarmUpdate, KvDelta};
    use wasmtime::StoreLimitsBuilder;

    #[derive(Default)]
    struct RecordingSink {
        kv: Mutex<BTreeMap<String, Vec<u8>>>,
        alarm: Mutex<Option<UnixMicros>>,
    }

    #[async_trait::async_trait]
    impl CheckpointSink for RecordingSink {
        async fn persist(
            &self,
            _instance_id: &InstanceId,
            _epoch: Epoch,
            delta: &KvDelta,
            alarm: Option<AlarmUpdate>,
        ) -> Result<(), String> {
            delta.apply_to(&mut self.kv.lock().unwrap());
            if let Some(update) = alarm {
                *self.alarm.lock().unwrap() = update.apply();
            }
            Ok(())
        }
    }

    fn host(sink: Arc<RecordingSink>) -> HostState {
        HostState::new(
            InstanceId::parse("test-instance").unwrap(),
            Epoch::INITIAL,
            BTreeMap::new(),
            KvLimits::default(),
            None,
            BTreeMap::new(),
            sink,
            Arc::new(AtomicBool::new(false)),
            OutgoingHttpPolicy::default(),
            None,
            None,
            StoreLimitsBuilder::new().build(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn concurrent_mutation_during_persist_cannot_diverge_durable_and_committed() {
        let sink = Arc::new(RecordingSink::default());
        let mut host = host(Arc::clone(&sink));
        host.kv.set("a", b"staged".to_vec()).unwrap();
        host.alarm
            .set(UnixMicros::new(42), UnixMicros::new(1))
            .unwrap();

        let pending = host.stage_checkpoint().unwrap();
        // Another guest task mutates KV and alarm while persist is pending.
        host.kv.set("b", b"later".to_vec()).unwrap();
        host.kv.set("a", b"newer".to_vec()).unwrap();
        host.alarm
            .set(UnixMicros::new(99), UnixMicros::new(1))
            .unwrap();
        pending.persist().await.unwrap();
        host.commit_staged_checkpoint(&pending).unwrap();

        // Durable and in-memory committed state are identical.
        let durable_kv = sink.kv.lock().unwrap().clone();
        assert_eq!(durable_kv, host.kv.committed_snapshot().clone());
        assert_eq!(*sink.alarm.lock().unwrap(), host.alarm.committed());
        assert_eq!(
            durable_kv.get("a").map(Vec::as_slice),
            Some(b"staged".as_slice())
        );
        assert_eq!(*sink.alarm.lock().unwrap(), Some(UnixMicros::new(42)));

        // Concurrent mutations remain pending for the next checkpoint.
        assert_eq!(host.kv.get("a").unwrap(), Some(b"newer".as_slice()));
        assert_eq!(host.kv.get("b").unwrap(), Some(b"later".as_slice()));
        assert_eq!(host.kv.pending_len(), 2);
        assert_eq!(host.alarm.get(), Some(UnixMicros::new(99)));
        assert_eq!(
            host.alarm.pending_update(),
            Some(AlarmUpdate::Set(UnixMicros::new(99)))
        );
    }
}
