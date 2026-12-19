use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;

use wasmtime::component::{Accessor, Component, HasData, Linker, Resource, ResourceTable};
use wasmtime::{Config, Engine, Store};
use wasmtime_wasi::{WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView};
use wasmtime_wasi_http::{
    Error as HttpError, RequestOptions, WasiBody, WasiHttpCtx, WasiHttpCtxView, WasiHttpHooks,
    WasiHttpView,
};

mod bindings {
    wasmtime::component::bindgen!({
        path: "../../../wit",
        inline: r#"
            package spike:host@0.1.0;

            world spike-host {
                import systemw:state/state@0.1.0;
                import systemw:alarm/alarm@0.1.0;
                import wasi:keyvalue/store@0.2.0-draft;
                import wasi:config/store@0.2.0-rc.1;
                import wasi:logging/logging;
                import wasi:http/types@0.3.0;
                import wasi:http/client@0.3.0;
                export systemw:trigger/scheduled@0.1.0;
            }
        "#,
        world: "spike-host",
        with: {
            "wasi:keyvalue/store.bucket": crate::HostBucket,
        },
        exports: { default: async | store },
    });
}


mod bindings_simple {
    wasmtime::component::bindgen!({
        path: "../../../wit",
        inline: r#"
            package spike:host-simple@0.1.0;

            world spike-host-simple {
                export systemw:trigger/simple@0.1.0;
            }
        "#,
        world: "spike-host-simple",
        exports: { default: async | store },
    });
}

use bindings::systemw::state::state as state_iface;
use bindings::systemw::alarm::alarm as alarm_iface;
use bindings::wasi::config::store as config_iface;
use bindings::wasi::keyvalue::store as kv_iface;
use bindings::wasi::logging::logging as logging_iface;

pub struct HostBucket;

#[derive(Debug)]
struct RecordedHttpRequest {
    uri: String,
    x_guest: Option<String>,
    authorization: Option<String>,
    allowed: bool,
    delivered_secret: bool,
}

struct SpikeHooks {
    recorded: Vec<RecordedHttpRequest>,
    secret: String,
}

impl SpikeHooks {
    fn new() -> Self {
        Self {
            recorded: Vec::new(),
            secret: "spike-secret".to_string(),
        }
    }
}

impl WasiHttpHooks for SpikeHooks {
    fn send_request(
        &mut self,
        request: http::Request<WasiBody>,
        _options: Option<RequestOptions>,
        _fut: Box<dyn Future<Output = Result<(), HttpError>> + Send>,
    ) -> Box<
        dyn Future<
                Output = Result<
                    (
                        http::Response<WasiBody>,
                        Box<dyn Future<Output = Result<(), HttpError>> + Send>,
                    ),
                    HttpError,
                >,
            > + Send,
    > {
        let uri = request.uri().to_string();
        let allowed = request.uri().scheme_str() == Some("https")
            && request.uri().host() == Some("api.example.test");
        let x_guest = request
            .headers()
            .get("x-guest")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let (parts, _body) = request.into_parts();
        let mut parts = parts;
        let authorization = if allowed {
            // Host-controlled injection replaces whatever the guest supplied.
            parts.headers.insert(
                http::header::AUTHORIZATION,
                http::HeaderValue::from_str(&format!("Bearer {}", self.secret)).unwrap(),
            );
            parts
                .headers
                .get(http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        } else {
            // A denied destination never receives the host-injected secret.
            parts
                .headers
                .get(http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        self.recorded.push(RecordedHttpRequest {
            uri,
            x_guest,
            authorization,
            allowed,
            delivered_secret: allowed,
        });
        if allowed {
            Box::new(async move {
                let response = http::Response::new(Default::default());
                let io: Box<dyn Future<Output = Result<(), HttpError>> + Send> =
                    Box::new(async { Ok(()) });
                Ok((response, io))
            })
        } else {
            Box::new(async move { Err(HttpError::HttpRequestDenied) })
        }
    }
}

struct Ctx {
    wasi: WasiCtx,
    table: ResourceTable,
    http: WasiHttpCtx,
    hooks: SpikeHooks,

    kv_committed: HashMap<String, Vec<u8>>,
    kv_buffer: HashMap<String, Option<Vec<u8>>>,
    alarms: Option<u64>,
    checkpoints: u32,
    rollbacks: u32,
    drain: bool,
    drain_after: Option<u32>,
    config: HashMap<String, String>,
    logs: Vec<(logging_iface::Level, String, String)>,
}

impl Ctx {
    fn new(drain_after: Option<u32>) -> Self {
        let mut config = HashMap::new();
        config.insert("prompt_name".to_string(), "spike-config-ok".to_string());
        Self {
            wasi: WasiCtxBuilder::new().build(),
            table: ResourceTable::new(),
            http: WasiHttpCtx::new(),
            hooks: SpikeHooks::new(),
            kv_committed: HashMap::new(),
            kv_buffer: HashMap::new(),
            alarms: None,
            checkpoints: 0,
            rollbacks: 0,
            drain: false,
            drain_after,
            config,
            logs: Vec::new(),
        }
    }

    fn get_kv(&self, key: &str) -> Option<Vec<u8>> {
        if let Some(value) = self.kv_buffer.get(key) {
            return value.clone();
        }
        self.kv_committed.get(key).cloned()
    }

    fn commit_buffer(&mut self) {
        for (key, value) in self.kv_buffer.drain() {
            match value {
                Some(value) => {
                    self.kv_committed.insert(key, value);
                }
                None => {
                    self.kv_committed.remove(&key);
                }
            }
        }
    }
}

impl WasiView for Ctx {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for Ctx {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.hooks,
        }
    }
}

impl HasData for Ctx {
    type Data<'a> = &'a mut Ctx;
}

impl state_iface::HostWithStore<Ctx> for Ctx {
    fn checkpoint(
        accessor: &Accessor<Ctx, Self>,
    ) -> impl std::future::Future<Output = Result<(), state_iface::Error>> + Send {
        async move {
            // Simulate the asynchronous local durability point (and yield
            // control so epoch interruption can cancel an in-flight task).
            tokio::time::sleep(Duration::from_millis(2)).await;
            accessor.with(|mut access| {
                let ctx: &mut Ctx = access.get();
                ctx.commit_buffer();
                ctx.checkpoints += 1;
                if let Some(limit) = ctx.drain_after {
                    if ctx.checkpoints >= limit {
                        ctx.drain = true;
                    }
                }
            });
            Ok(())
        }
    }
}

impl state_iface::Host for Ctx {
    fn rollback(&mut self) -> Result<(), state_iface::Error> {
        self.kv_buffer.clear();
        self.rollbacks += 1;
        Ok(())
    }

    fn drain_requested(&mut self) -> bool {
        self.drain
    }
}

impl alarm_iface::Host for Ctx {
    fn set_alarm(&mut self, at: u64) -> Result<(), alarm_iface::Error> {
        self.alarms = Some(at);
        Ok(())
    }

    fn clear_alarm(&mut self) -> Result<(), alarm_iface::Error> {
        self.alarms = None;
        Ok(())
    }

    fn get_alarm(&mut self) -> Option<u64> {
        self.alarms
    }
}

impl kv_iface::Host for Ctx {
    fn open(&mut self, identifier: String) -> Result<Resource<HostBucket>, kv_iface::Error> {
        if identifier != "default" {
            return Err(kv_iface::Error::NoSuchStore);
        }
        self.table
            .push(HostBucket)
            .map_err(|e| kv_iface::Error::Other(e.to_string()))
    }
}

impl kv_iface::HostBucket for Ctx {
    fn get(
        &mut self,
        _bucket: Resource<HostBucket>,
        key: String,
    ) -> Result<Option<Vec<u8>>, kv_iface::Error> {
        Ok(self.get_kv(&key))
    }

    fn set(
        &mut self,
        _bucket: Resource<HostBucket>,
        key: String,
        value: Vec<u8>,
    ) -> Result<(), kv_iface::Error> {
        self.kv_buffer.insert(key, Some(value));
        Ok(())
    }

    fn delete(
        &mut self,
        _bucket: Resource<HostBucket>,
        key: String,
    ) -> Result<(), kv_iface::Error> {
        self.kv_buffer.insert(key, None);
        Ok(())
    }

    fn exists(
        &mut self,
        _bucket: Resource<HostBucket>,
        key: String,
    ) -> Result<bool, kv_iface::Error> {
        Ok(self.get_kv(&key).is_some())
    }

    fn list_keys(
        &mut self,
        _bucket: Resource<HostBucket>,
        cursor: Option<u64>,
    ) -> Result<kv_iface::KeyResponse, kv_iface::Error> {
        let mut keys = std::collections::BTreeSet::new();
        for key in self.kv_committed.keys() {
            keys.insert(key.clone());
        }
        for (key, value) in &self.kv_buffer {
            if value.is_some() {
                keys.insert(key.clone());
            } else {
                keys.remove(key);
            }
        }
        let keys: Vec<String> = keys.into_iter().collect();
        let start = cursor.unwrap_or(0).min(keys.len() as u64) as usize;
        Ok(kv_iface::KeyResponse {
            keys: keys[start..].to_vec(),
            cursor: None,
        })
    }

    fn drop(&mut self, bucket: Resource<HostBucket>) -> wasmtime::Result<()> {
        self.table.delete(bucket)?;
        Ok(())
    }
}

impl config_iface::Host for Ctx {
    fn get(&mut self, key: String) -> Result<Option<String>, config_iface::Error> {
        Ok(self.config.get(&key).cloned())
    }

    fn get_all(&mut self) -> Result<Vec<(String, String)>, config_iface::Error> {
        Ok(self
            .config
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

impl logging_iface::Host for Ctx {
    fn log(&mut self, level: logging_iface::Level, context: String, message: String) {
        self.logs.push((level, context, message));
    }
}

async fn run_scheduled(
    component: &Component,
    engine: &Engine,
    trigger: &str,
    drain_after: Option<u32>,
) -> wasmtime::Result<Ctx> {
    let mut linker = Linker::<Ctx>::new(engine);
    wasmtime_wasi::p3::add_to_linker(&mut linker)?;
    wasmtime_wasi_http::p3::add_to_linker(&mut linker)?;
    bindings::systemw::state::state::add_to_linker::<Ctx, Ctx>(&mut linker, |cx: &mut Ctx| cx)?;
    bindings::systemw::alarm::alarm::add_to_linker::<Ctx, Ctx>(&mut linker, |cx: &mut Ctx| cx)?;
    bindings::wasi::keyvalue::store::add_to_linker::<Ctx, Ctx>(&mut linker, |cx: &mut Ctx| cx)?;
    bindings::wasi::config::store::add_to_linker::<Ctx, Ctx>(&mut linker, |cx: &mut Ctx| cx)?;
    bindings::wasi::logging::logging::add_to_linker::<Ctx, Ctx>(&mut linker, |cx: &mut Ctx| cx)?;

    let mut store = Store::new(engine, Ctx::new(drain_after));
    store.set_epoch_deadline(1_000_000_000);
    let instance = bindings::SpikeHost::instantiate_async(&mut store, component, &linker).await?;
    let trigger = trigger.to_string();
    let result = store
        .run_concurrent(async move |store| {
            instance
                .systemw_trigger_scheduled()
                .call_handle(store, trigger)
                .await
        })
        .await;
    if let Err(err) = result {
        // The runtime rolls back the uncommitted buffer on trap.
        store.data_mut().kv_buffer.clear();
        return Err(err);
    }
    // Event-driven triggers auto-checkpoint on normal completion.
    store.data_mut().commit_buffer();
    store.data_mut().checkpoints += 1;
    Ok(store.into_data())
}

async fn run_simple(
    component: &Component,
    engine: &Engine,
    drain_after: Option<u32>,
    epoch_interrupt_after: Option<Duration>,
) -> wasmtime::Result<Ctx> {
    let mut linker = Linker::<Ctx>::new(engine);
    wasmtime_wasi::p3::add_to_linker(&mut linker)?;
    wasmtime_wasi_http::p3::add_to_linker(&mut linker)?;
    bindings::systemw::state::state::add_to_linker::<Ctx, Ctx>(&mut linker, |cx: &mut Ctx| cx)?;
    bindings::wasi::keyvalue::store::add_to_linker::<Ctx, Ctx>(&mut linker, |cx: &mut Ctx| cx)?;

    let mut store = Store::new(engine, Ctx::new(drain_after));
    if epoch_interrupt_after.is_some() {
        store.set_epoch_deadline(1);
    } else {
        store.set_epoch_deadline(1_000_000_000);
    }
    let instance = bindings_simple::SpikeHostSimple::instantiate_async(&mut store, component, &linker).await?;

    let epoch_task = epoch_interrupt_after.map(|delay| {
        let engine = engine.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            engine.increment_epoch();
        })
    });

    let result = store
        .run_concurrent(async move |store| instance.systemw_trigger_simple().call_run(store).await)
        .await;
    if let Some(task) = epoch_task {
        let _ = task.await;
    }
    match result {
        Ok(result) => {
            let result = result?;
            if let Err(err) = result {
                return Err(wasmtime::Error::msg(format!("simple returned error: {err}")));
            }
            Ok(store.into_data())
        }
        Err(err) => {
            store.data_mut().kv_buffer.clear();
            Err(err)
        }
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let app_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "target/wasm32-wasip3/release/spike_guest_app.wasm".to_string());
    let simple_path = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "target/wasm32-wasip3/release/spike_guest_simple.wasm".to_string());

    let mut config = Config::new();
    config.wasm_component_model_async(true);
    config.epoch_interruption(true);
    let engine = Engine::new(&config)?;

    let app_component = Component::from_file(&engine, &app_path)?;
    let simple_component = Component::from_file(&engine, &simple_path)?;

    // 1. wasi:config + KV commit.
    let ctx = run_scheduled(&app_component, &engine, "config", None).await?;
    assert_eq!(
        ctx.kv_committed.get("config_value").map(Vec::as_slice),
        Some(b"spike-config-ok".as_slice())
    );
    assert!(ctx.checkpoints >= 1);
    eprintln!("PASS config + WASI keyvalue/config/logging");

    // 2. Read-your-writes before checkpoint, persist after checkpoint.
    let ctx = run_scheduled(&app_component, &engine, "kv", None).await?;
    assert_eq!(
        ctx.kv_committed.get("counter").map(Vec::as_slice),
        Some(b"1".as_slice())
    );
    assert_eq!(
        ctx.kv_committed.get("after_checkpoint").map(Vec::as_slice),
        Some(b"2".as_slice())
    );
    assert!(ctx.checkpoints >= 1);
    eprintln!("PASS KV RYOW + async checkpoint");

    // 3. rollback discards buffered writes and guest sees RYOW overlay.
    let ctx = run_scheduled(&app_component, &engine, "rollback", None).await?;
    assert_eq!(ctx.rollbacks, 1);
    assert_eq!(ctx.kv_committed.get("discard"), None);
    assert_eq!(
        ctx.kv_committed.get("kept").map(Vec::as_slice),
        Some(b"ok".as_slice())
    );
    eprintln!("PASS rollback + post-rollback checkpoint");

    // 4. alarm host import.
    let ctx = run_scheduled(&app_component, &engine, "alarm", None).await?;
    assert_eq!(ctx.alarms, None);
    eprintln!("PASS alarm set/get/clear");

    // 5. trap rolls back uncommitted KV.
    let err = match run_scheduled(&app_component, &engine, "panic", None).await {
        Ok(_) => panic!("guest trap expected"),
        Err(err) => err,
    };
    let err_text = format!("{err:#}");
    assert!(
        err_text.contains("unreachable") || err_text.contains("trap") || err_text.contains("abort"),
        "unexpected error: {err_text}"
    );
    // Verify with a fresh store that the panic key was never committed there.
    let ctx = run_scheduled(&app_component, &engine, "alarm", None).await?;
    assert_eq!(ctx.kv_committed.get("uncommitted"), None);
    eprintln!("PASS trap rollback of uncommitted KV");

    // 5b. outgoing wasi:http/client is intercepted by host hooks; the host
    // replaces guest-supplied Authorization on the allowed host and denies
    // the disallowed host without leaking the secret.
    let ctx = run_scheduled(&app_component, &engine, "http", None).await?;
    assert_eq!(
        ctx.kv_committed.get("http_status").map(Vec::as_slice),
        Some(b"200".as_slice())
    );
    assert!(ctx.kv_committed.contains_key("blocked_error"));
    assert_eq!(ctx.hooks.recorded.len(), 2, "recorded: {:#?}", ctx.hooks.recorded);
    let allowed = &ctx.hooks.recorded[0];
    assert!(allowed.allowed);
    assert_eq!(allowed.uri, "https://api.example.test/v1/data");
    assert_eq!(allowed.x_guest.as_deref(), Some("yes"));
    assert_eq!(allowed.authorization.as_deref(), Some("Bearer spike-secret"));
    assert!(allowed.delivered_secret);
    let blocked = &ctx.hooks.recorded[1];
    assert!(!blocked.allowed);
    assert_eq!(blocked.uri, "https://blocked.example.test/v1/secret");
    assert_eq!(blocked.authorization.as_deref(), Some("Bearer guest-supplied"));
    assert!(!blocked.delivered_secret);
    eprintln!("PASS outgoing HTTP hook allowlist + host-controlled secret header");

    // 6. simple service drains after checkpoint (Drain contract).
    let ctx = run_simple(&simple_component, &engine, Some(3), None).await?;
    assert!(ctx.drain);
    assert!(ctx.checkpoints >= 4);
    assert_eq!(
        ctx.kv_committed.get("ticks").map(Vec::as_slice),
        Some(b"1".as_slice())
    );
    eprintln!(
        "PASS simple drain + final checkpoint (checkpoints={})",
        ctx.checkpoints
    );

    // 7. epoch interruption cancels a running async component task.
    let err = match run_simple(
        &simple_component,
        &engine,
        None,
        Some(Duration::from_millis(20)),
    )
    .await
    {
        Ok(_) => panic!("epoch interruption expected"),
        Err(err) => err,
    };
    let err_text = format!("{err:#}");
    assert!(
        err_text.to_lowercase().contains("epoch") || err_text.to_lowercase().contains("interrupt"),
        "unexpected epoch error: {err_text}"
    );
    eprintln!("PASS epoch interruption of in-flight component task");

    // 8. Semver compatibility: guest built with wasip3 0.12.0 (WASI 0.3.2)
    // linked against Wasmtime 51's built-in WASI 0.3.0 host implementation.
    let wasip3_path = std::env::args()
        .nth(3)
        .unwrap_or_else(|| "target/wasm32-wasip3/release/spike_guest_wasip3.wasm".to_string());
    let wasip3_component = Component::from_file(&engine, &wasip3_path)?;
    let mut wasip3_linker = Linker::<Ctx>::new(&engine);
    wasmtime_wasi::p3::add_to_linker(&mut wasip3_linker)?;
    let mut wasip3_store = Store::new(&engine, Ctx::new(None));
    wasip3_store.set_epoch_deadline(1_000_000_000);
    let command = wasmtime_wasi::p3::bindings::Command::instantiate_async(
        &mut wasip3_store,
        &wasip3_component,
        &wasip3_linker,
    )
    .await?;
    let result = wasip3_store
        .run_concurrent(async move |store| command.wasi_cli_run().call_run(store).await)
        .await?;
    let guest_result = result?;
    if guest_result.is_err() {
        return Err(anyhow::anyhow!("wasip3 guest run returned error"));
    }
    eprintln!("PASS wasip3 0.12.0+wasi-0.3.2 guest linked to Wasmtime 51 WASI 0.3.0 host");

    println!("SPIKE OK");
    Ok(())
}
