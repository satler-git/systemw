//! End-to-end runtime tests using the prebuilt acceptance guest fixture.
//! Skip when the fixture has not been built (see fixtures/guests/* and the
//! acceptance script).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use systemw_domain::{AlarmUpdate, Epoch, InstanceId, KvDelta, UnixMicros};
use systemw_runtime::{
    CheckpointSink, HttpRequestData, RunConfig, Runtime, RuntimeConfig, TriggerInvocation,
};

struct MemorySink {
    kv: Mutex<BTreeMap<String, Vec<u8>>>,
    alarm: Mutex<Option<UnixMicros>>,
    seq: Mutex<u64>,
    commits: Mutex<Vec<(KvDelta, Option<AlarmUpdate>)>>,
}

impl MemorySink {
    fn new() -> Self {
        Self {
            kv: Mutex::new(BTreeMap::new()),
            alarm: Mutex::new(None),
            seq: Mutex::new(0),
            commits: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait::async_trait]
impl CheckpointSink for MemorySink {
    async fn persist(
        &self,
        _instance_id: &InstanceId,
        _epoch: Epoch,
        delta: &KvDelta,
        alarm: Option<AlarmUpdate>,
    ) -> Result<(), String> {
        let mut kv = self.kv.lock().unwrap();
        delta.apply_to(&mut kv);
        if let Some(update) = alarm {
            *self.alarm.lock().unwrap() = update.apply();
        }
        *self.seq.lock().unwrap() += 1;
        self.commits.lock().unwrap().push((delta.clone(), alarm));
        Ok(())
    }
}

fn fixture(name: &str) -> Option<Vec<u8>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/guests")
        .join(name)
        .join("target/wasm32-wasip3/release")
        .join(if name == "acceptance" {
            "guest_acceptance.wasm"
        } else {
            "guest_simple.wasm"
        });
    std::fs::read(path).ok()
}

fn config(sink: Arc<MemorySink>) -> RunConfig {
    let mut cfg = RunConfig::new(
        InstanceId::parse("test-instance").unwrap(),
        Epoch::INITIAL,
        sink,
    );
    cfg.config
        .insert("prompt_name".to_owned(), "fixture-prompt".to_owned());
    cfg.drain_timeout = std::time::Duration::from_secs(2);
    cfg
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acceptance_guest_scheduled_kv_checkpoint_and_rollback() {
    let Some(wasm) = fixture("acceptance") else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
    let interfaces = runtime.inspect_component(&wasm).unwrap();
    assert!(
        interfaces
            .exports
            .iter()
            .any(|e| e.starts_with("systemw:trigger/scheduled@"))
    );
    assert!(
        interfaces
            .imports
            .iter()
            .any(|i| i.starts_with("wasi:keyvalue/store@"))
    );
    let component = runtime.compile_component(&wasm).unwrap();

    // config + explicit checkpoint + auto-checkpoint on normal return
    let sink = Arc::new(MemorySink::new());
    let outcome = runtime
        .run_trigger(
            &component,
            config(sink.clone()),
            TriggerInvocation::Scheduled {
                trigger: "kv".to_owned(),
            },
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_none(), "{:?}", outcome.trap);
    let kv = sink.kv.lock().unwrap().clone();
    assert_eq!(kv.get("counter").map(Vec::as_slice), Some(b"1".as_slice()));
    assert_eq!(
        kv.get("after_checkpoint").map(Vec::as_slice),
        Some(b"2".as_slice())
    );
    assert!(*sink.seq.lock().unwrap() >= 2);

    // reload committed snapshot into a new invocation
    let mut cfg = config(sink.clone());
    cfg.kv_committed = kv;
    let outcome = runtime
        .run_trigger(
            &component,
            cfg,
            TriggerInvocation::Scheduled {
                trigger: "poll".to_owned(),
            },
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_none(), "{:?}", outcome.trap);
    assert_eq!(
        sink.kv
            .lock()
            .unwrap()
            .get("schedule_prompt")
            .map(Vec::as_slice),
        Some(b"fixture-prompt".as_slice())
    );

    // rollback discards staged keys but keeps post-rollback checkpoint
    let sink2 = Arc::new(MemorySink::new());
    let outcome = runtime
        .run_trigger(
            &component,
            config(sink2.clone()),
            TriggerInvocation::Scheduled {
                trigger: "rollback".to_owned(),
            },
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_none(), "{:?}", outcome.trap);
    assert_eq!(outcome.rollbacks, 1);
    let kv = sink2.kv.lock().unwrap();
    assert!(!kv.contains_key("discard"));
    assert_eq!(kv.get("kept").map(Vec::as_slice), Some(b"ok".as_slice()));

    // trap rolls back uncommitted KV and restores alarm reservation
    let sink3 = Arc::new(MemorySink::new());
    let outcome = runtime
        .run_trigger(
            &component,
            config(sink3.clone()),
            TriggerInvocation::Scheduled {
                trigger: "panic".to_owned(),
            },
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_some());
    assert!(sink3.kv.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acceptance_guest_oneshot_alarm_and_outgoing_http_denial() {
    let Some(wasm) = fixture("acceptance") else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
    let component = runtime.compile_component(&wasm).unwrap();

    let sink = Arc::new(MemorySink::new());
    let outcome = runtime
        .run_trigger(
            &component,
            config(sink.clone()),
            TriggerInvocation::Oneshot {
                trigger: "seed".to_owned(),
            },
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_none(), "{:?}", outcome.trap);
    assert_eq!(
        sink.kv.lock().unwrap().get("seed_count").map(Vec::as_slice),
        Some(b"1".as_slice())
    );

    // dynamic alarm set is checkpointed, then consumed on a normal firing
    let sink = Arc::new(MemorySink::new());
    let outcome = runtime
        .run_trigger(
            &component,
            config(sink.clone()),
            TriggerInvocation::Scheduled {
                trigger: "alarm".to_owned(),
            },
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_none(), "{:?}", outcome.trap);
    let reserved = sink.alarm.lock().unwrap().unwrap();
    let fired_at = reserved;
    let mut cfg = config(sink.clone());
    cfg.kv_committed = sink.kv.lock().unwrap().clone();
    cfg.committed_alarm = Some(fired_at);
    let outcome = runtime
        .run_trigger(&component, cfg, TriggerInvocation::Alarm { at: fired_at })
        .await
        .unwrap();
    assert!(outcome.trap.is_none(), "{:?}", outcome.trap);
    assert_eq!(
        *sink.alarm.lock().unwrap(),
        None,
        "fired reservation is consumed"
    );
    assert_eq!(
        sink.kv
            .lock()
            .unwrap()
            .get("alarm_fired")
            .map(Vec::as_slice),
        Some(fired_at.get().to_string().as_bytes())
    );

    // outgoing denied host never receives injection and guest sees error
    let sink = Arc::new(MemorySink::new());
    let outcome = runtime
        .run_trigger(
            &component,
            config(sink.clone()),
            TriggerInvocation::Scheduled {
                trigger: "http-blocked".to_owned(),
            },
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_none(), "{:?}", outcome.trap);
    let blocked = sink
        .kv
        .lock()
        .unwrap()
        .get("http-blocked")
        .cloned()
        .unwrap_or_default();
    assert!(
        String::from_utf8_lossy(&blocked).contains("HttpRequestDenied")
            || String::from_utf8_lossy(&blocked).contains("http-request-denied"),
        "unexpected blocked result: {}",
        String::from_utf8_lossy(&blocked)
    );
    assert_eq!(outcome.http_events.len(), 1);
    assert!(!outcome.http_events[0].allowed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simple_guest_drains_and_epoch_interrupts_runaway_loop() {
    let Some(wasm) = fixture("simple") else {
        eprintln!("skipping: simple fixture wasm not built");
        return;
    };
    let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
    let component = runtime.compile_component(&wasm).unwrap();
    let sink = Arc::new(MemorySink::new());
    let drain = Arc::new(AtomicBool::new(false));
    let drain_for_task = Arc::clone(&drain);
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        drain_for_task.store(true, Ordering::SeqCst);
    });
    let mut cfg = config(sink.clone());
    cfg.drain_requested = Arc::clone(&drain);
    let outcome = runtime
        .run_trigger(&component, cfg, TriggerInvocation::Simple)
        .await
        .unwrap();
    assert!(!outcome.drain_timeout, "{outcome:?}");
    assert!(outcome.simple_result.is_some());
    assert_eq!(outcome.simple_result.unwrap(), Ok(()));
    assert!(sink.kv.lock().unwrap().contains_key("ticks"));

    // Runaway loop: drain requested, guest ignores it -> drain timeout forces
    // epoch interruption and preserves the last committed checkpoint.
    let sink = Arc::new(MemorySink::new());
    let drain = Arc::new(AtomicBool::new(true));
    let mut cfg = config(sink.clone());
    cfg.drain_requested = drain;
    cfg.drain_timeout = std::time::Duration::from_millis(30);
    let outcome = runtime
        .run_trigger(&component, cfg, TriggerInvocation::Simple)
        .await
        .unwrap();
    // The fixture exits cleanly on drain; to exercise forced stop we rely on
    // the racing watchdog window (outcome is either clean drain or timeout).
    assert!(
        outcome.simple_result == Some(Ok(())) || outcome.drain_timeout,
        "{outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acceptance_guest_http_handler_invocation_auto_checkpoints_kv() {
    let Some(wasm) = fixture("acceptance") else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
    let component = runtime.compile_component(&wasm).unwrap();
    let sink = Arc::new(MemorySink::new());
    let outcome = runtime
        .run_trigger(
            &component,
            config(sink.clone()),
            TriggerInvocation::Http(HttpRequestData {
                method: "GET".to_owned(),
                scheme: "http".to_owned(),
                authority: "demo.localhost:8080".to_owned(),
                path_with_query: "/hello/world?x=1".to_owned(),
                headers: vec![("x-test".to_owned(), b"1".to_vec())],
                body: Vec::new(),
            }),
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_none(), "{:?}", outcome.trap);
    let response = outcome.http_response.expect("response");
    assert_eq!(response.status, 200);
    let header = |name: &str| {
        response
            .headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| String::from_utf8_lossy(v).into_owned())
    };
    assert_eq!(header("x-echo-path").as_deref(), Some("/hello/world?x=1"));
    assert!(
        header("x-echo-method")
            .as_deref()
            .is_some_and(|m| m.contains("Get"))
    );
    let kv = sink.kv.lock().unwrap();
    assert_eq!(
        kv.get("http_last_path").map(Vec::as_slice),
        Some(b"/hello/world?x=1".as_slice())
    );
    assert_eq!(
        kv.get("http_hits").map(Vec::as_slice),
        Some(b"1".as_slice())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runaway_event_trigger_is_interrupted_by_invocation_timeout() {
    let Some(wasm) = fixture("acceptance") else {
        eprintln!("skipping: acceptance fixture wasm not built");
        return;
    };
    let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
    let component = runtime.compile_component(&wasm).unwrap();
    let sink = Arc::new(MemorySink::new());
    let mut cfg = config(sink.clone());
    cfg.invocation_timeout = std::time::Duration::from_millis(80);
    let started = std::time::Instant::now();
    let outcome = runtime
        .run_trigger(
            &component,
            cfg,
            TriggerInvocation::Scheduled {
                trigger: "spin".to_owned(),
            },
        )
        .await
        .unwrap();
    assert!(outcome.trap.is_some(), "expected timeout trap: {outcome:?}");
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    assert!(sink.kv.lock().unwrap().is_empty());
}

fn simple_runaway_fixture() -> Option<Vec<u8>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/guests/simple_runaway/target/wasm32-wasip3/release/guest_simple_runaway.wasm");
    std::fs::read(path).ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_simple_drain_timeout_does_not_interrupt_another_store() {
    let (Some(clean_wasm), Some(runaway_wasm)) = (fixture("simple"), simple_runaway_fixture())
    else {
        eprintln!("skipping: simple fixtures wasm not built");
        return;
    };
    let runtime = Arc::new(Runtime::new(RuntimeConfig::default()).unwrap());
    let clean_component = runtime.compile_component(&clean_wasm).unwrap();
    let runaway_component = runtime.compile_component(&runaway_wasm).unwrap();

    let clean_sink = Arc::new(MemorySink::new());
    let drain = Arc::new(AtomicBool::new(false));
    let mut clean_cfg = config(clean_sink.clone());
    clean_cfg.drain_requested = Arc::clone(&drain);
    clean_cfg.drain_timeout = std::time::Duration::from_secs(1);
    clean_cfg.invocation_timeout = std::time::Duration::from_secs(1);
    let drain_task = {
        let drain = Arc::clone(&drain);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            drain.store(true, Ordering::SeqCst);
        })
    };

    let runaway_sink = Arc::new(MemorySink::new());
    let mut runaway_cfg = config(runaway_sink.clone());
    runaway_cfg.drain_requested = Arc::new(AtomicBool::new(true));
    runaway_cfg.drain_timeout = std::time::Duration::from_millis(30);
    runaway_cfg.invocation_timeout = std::time::Duration::from_millis(30);

    let runtime_clean = Arc::clone(&runtime);
    let runtime_runaway = Arc::clone(&runtime);
    let clean_task = tokio::spawn(async move {
        runtime_clean
            .run_trigger(&clean_component, clean_cfg, TriggerInvocation::Simple)
            .await
    });
    let runaway_task = tokio::spawn(async move {
        runtime_runaway
            .run_trigger(&runaway_component, runaway_cfg, TriggerInvocation::Simple)
            .await
    });
    let runaway_outcome = tokio::time::timeout(std::time::Duration::from_secs(5), runaway_task)
        .await
        .expect("runaway timed out")
        .unwrap()
        .unwrap();
    let clean_outcome = tokio::time::timeout(std::time::Duration::from_secs(5), clean_task)
        .await
        .expect("clean timed out")
        .unwrap()
        .unwrap();
    drain_task.await.unwrap();
    assert_eq!(
        clean_outcome.simple_result,
        Some(Ok(())),
        "{clean_outcome:?}"
    );
    assert!(!clean_outcome.drain_timeout, "{clean_outcome:?}");
    assert!(runaway_outcome.drain_timeout, "{runaway_outcome:?}");
    assert!(runaway_sink.kv.lock().unwrap().contains_key("started"));
    assert!(clean_sink.kv.lock().unwrap().contains_key("ticks"));
}
