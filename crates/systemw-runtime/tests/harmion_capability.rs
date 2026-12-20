#![cfg(feature = "ext-harmion")]
//! End-to-end host-binding tests for `harmion:content` using the real
//! wasm32-wasip3 guest fixture and a mock `ContentProvider`.
//! Skip when the fixture has not been built (see
//! `fixtures/guests/harmion_fixture`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use systemw_domain::{AlarmUpdate, Epoch, InstanceId, KvDelta};
use systemw_runtime::{
    CheckpointSink, ContentAttribute, ContentBatchItemResult, ContentBatchOperation,
    ContentBatchResult, ContentConflictCandidate, ContentConflictView, ContentError, ContentField,
    ContentFieldCandidates, ContentProvider, ContentQueryPage, ContentReadView, ContentSaveCommand,
    ContentSaveResult, ContentSearchCoverage, ContentSearchItem, ContentSearchItemField,
    ContentSearchPage, ContentSearchSemantic, ContentSearchSource, ContentValue, RunConfig,
    Runtime, RuntimeConfig, SubscribeEvent, TriggerInvocation,
};

struct MemorySink {
    kv: Mutex<BTreeMap<String, Vec<u8>>>,
    seq: Mutex<u64>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn harmion_subscribe_trigger_delivers_snapshot_and_changes_idempotently() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: harmion fixture wasm not built");
        return;
    };
    let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
    let component = runtime.compile_component(&wasm).unwrap();
    let sink = Arc::new(MemorySink::new());
    let run = |event: SubscribeEvent| {
        let component = &component;
        let runtime = &runtime;
        let sink = Arc::clone(&sink);
        async move {
            let checkpoint_sink: Arc<dyn CheckpointSink> = sink.clone();
            let mut config = RunConfig::new(
                InstanceId::parse("test-instance").unwrap(),
                Epoch::INITIAL,
                checkpoint_sink,
            );
            config.kv_committed = sink.kv.lock().unwrap().clone();
            let outcome = runtime
                .run_trigger(component, config, TriggerInvocation::Subscribe(event))
                .await
                .unwrap();
            assert!(
                outcome.trap.is_none(),
                "unexpected trap: {:?}",
                outcome.trap
            );
        }
    };

    let mut first = view(Vec::new());
    first.body = "first".to_owned();
    first.body_update_id = Some(vec![0x31; 32]);
    run(SubscribeEvent {
        snapshot: true,
        snapshot_end: false,
        reset: false,
        sequence: 0,
        cursor: vec![0x01; 32],
        upserts: vec![first.clone()],
        removes: Vec::new(),
    })
    .await;
    assert_eq!(sink.get_text("sub_snapshot_events").as_deref(), Some("1"));
    assert_eq!(sink.get_text("sub_processed").as_deref(), Some("1"));
    assert_eq!(sink.get_text("sub_first_body").as_deref(), Some("first"));

    // Re-delivered snapshot chunk with the same body_update_id is deduplicated.
    run(SubscribeEvent {
        snapshot: true,
        snapshot_end: false,
        reset: false,
        sequence: 0,
        cursor: vec![0x02; 32],
        upserts: vec![first],
        removes: Vec::new(),
    })
    .await;
    assert_eq!(sink.get_text("sub_snapshot_events").as_deref(), Some("2"));
    assert_eq!(sink.get_text("sub_processed").as_deref(), Some("1"));

    let mut changed = view(Vec::new());
    changed.body = "changed".to_owned();
    changed.body_update_id = Some(vec![0x32; 32]);
    run(SubscribeEvent {
        snapshot: false,
        snapshot_end: false,
        reset: false,
        sequence: 7,
        cursor: vec![0x03; 32],
        upserts: vec![changed],
        removes: vec![vec![0x99; 32]],
    })
    .await;
    assert_eq!(sink.get_text("sub_change_events").as_deref(), Some("7"));
    assert_eq!(sink.get_text("sub_processed").as_deref(), Some("2"));
    assert_eq!(sink.get_text("sub_removes").as_deref(), Some("1"));
    assert_eq!(sink.get_text("sub_snapshot_flag").as_deref(), Some("false"));
}

impl MemorySink {
    fn new() -> Self {
        Self {
            kv: Mutex::new(BTreeMap::new()),
            seq: Mutex::new(0),
        }
    }

    fn get_text(&self, key: &str) -> Option<String> {
        self.kv
            .lock()
            .unwrap()
            .get(key)
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
    }
}

#[async_trait::async_trait]
impl CheckpointSink for MemorySink {
    async fn persist(
        &self,
        _instance_id: &InstanceId,
        _epoch: Epoch,
        delta: &KvDelta,
        _alarm: Option<AlarmUpdate>,
    ) -> Result<(), String> {
        delta.apply_to(&mut self.kv.lock().unwrap());
        *self.seq.lock().unwrap() += 1;
        Ok(())
    }
}

fn view(edit_token: Vec<u8>) -> ContentReadView {
    ContentReadView {
        id: vec![0x22; 32],
        body: "harmion-body".to_owned(),
        attributes: vec![ContentAttribute {
            namespace: "capture".to_owned(),
            key: "tag".to_owned(),
            value_json: "\"x\"".to_owned(),
        }],
        kinds: vec!["mote".to_owned()],
        edit_token,
        created_at: 10,
        updated_at: 20,
        body_update_id: Some(vec![0x33; 32]),
        conflicts: Vec::new(),
        deletion_conflict: false,
    }
}

#[derive(Default)]
struct MockContent {
    calls: Mutex<Vec<String>>,
    reject_reauth: AtomicBool,
}

impl MockContent {
    fn record(&self, event: impl Into<String>) {
        self.calls.lock().unwrap().push(event.into());
    }
}

fn command_shape(command: &ContentSaveCommand) -> String {
    match command {
        ContentSaveCommand::Create(fields) => format!("create:{}", fields.len()),
        ContentSaveCommand::Edit { token, fields } => {
            format!("edit:{}:{}", token.len(), fields.len())
        }
        ContentSaveCommand::Resolve { token, changes } => {
            format!("resolve:{}:{}", token.len(), changes.len())
        }
        ContentSaveCommand::Delete(token) => format!("delete:{}", token.len()),
        ContentSaveCommand::Keep(token) => format!("keep:{}", token.len()),
        ContentSaveCommand::Restore { token, fields } => {
            format!("restore:{}:{}", token.len(), fields.len())
        }
        ContentSaveCommand::Select { token, selections } => {
            format!("select:{}:{}", token.len(), selections.len())
        }
        ContentSaveCommand::RestoreFrom { token, fields, .. } => {
            format!("restore-from:{}:{}", token.len(), fields.len())
        }
    }
}

fn save_receipt() -> ContentSaveResult {
    ContentSaveResult {
        update_id: vec![0x71; 32],
        edit_token: vec![0x81; 48],
        created_at: 1,
        updated_at: 2,
        conflicts: Vec::new(),
        deletion_conflict: false,
        view: None,
        view_error: None,
        conflicts_omitted: false,
    }
}

#[async_trait]
impl ContentProvider for MockContent {
    async fn get(&self, id: Vec<u8>, edit_tokens: bool) -> Result<ContentReadView, ContentError> {
        self.record(format!("get:{}:{edit_tokens}", id.len()));
        if self.reject_reauth.load(Ordering::SeqCst) {
            return Err(ContentError::ReauthRequired);
        }
        Ok(view(if edit_tokens {
            vec![0x55; 48]
        } else {
            Vec::new()
        }))
    }

    async fn query(
        &self,
        condition_json: String,
        limit: u32,
        edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError> {
        self.record(format!("query:{condition_json}:{limit}:{edit_tokens}"));
        Ok(ContentQueryPage {
            items: vec![view(if edit_tokens { vec![1; 48] } else { Vec::new() })],
            next: None,
        })
    }

    async fn query_next(
        &self,
        _cursor: Vec<u8>,
        _limit: u32,
        _edit_tokens: bool,
    ) -> Result<ContentQueryPage, ContentError> {
        self.record("query_next");
        Ok(ContentQueryPage {
            items: Vec::new(),
            next: None,
        })
    }

    async fn search(
        &self,
        text: String,
        fields: Option<Vec<ContentField>>,
        condition_json: String,
        limit: u32,
    ) -> Result<ContentSearchPage, ContentError> {
        self.record(format!(
            "search:{text}:{}:{condition_json}:{limit}",
            fields.as_ref().map_or(0, Vec::len)
        ));
        Ok(ContentSearchPage {
            items: vec![ContentSearchItem {
                id: vec![0x22; 32],
                fields: vec![ContentSearchItemField {
                    field: ContentField::Body,
                    matched: true,
                    excerpt: Some("hello excerpt".to_owned()),
                }],
            }],
            next: None,
            source: ContentSearchSource::Node,
            coverage: ContentSearchCoverage::All,
            semantic: ContentSearchSemantic::Unavailable,
        })
    }

    async fn search_next(
        &self,
        _cursor: Vec<u8>,
        _limit: u32,
    ) -> Result<ContentSearchPage, ContentError> {
        self.record("search_next");
        Ok(ContentSearchPage {
            items: Vec::new(),
            next: None,
            source: ContentSearchSource::Node,
            coverage: ContentSearchCoverage::All,
            semantic: ContentSearchSemantic::Unavailable,
        })
    }

    async fn save(
        &self,
        request_id: Vec<u8>,
        content_id: Vec<u8>,
        command: ContentSaveCommand,
    ) -> Result<ContentSaveResult, ContentError> {
        self.record(format!(
            "save:{}:{}:{}",
            request_id.len(),
            content_id.len(),
            command_shape(&command)
        ));
        Ok(save_receipt())
    }

    async fn save_batch(
        &self,
        request_id: Vec<u8>,
        operations: Vec<ContentBatchOperation>,
    ) -> Result<ContentBatchResult, ContentError> {
        self.record(format!(
            "save_batch:{}:{}",
            request_id.len(),
            operations.len()
        ));
        Ok(ContentBatchResult {
            saved: true,
            results: vec![ContentBatchItemResult {
                update_id: vec![0x99; 32],
                edit_token: vec![0xaa; 32],
            }],
        })
    }

    async fn get_conflicts(
        &self,
        id: Vec<u8>,
        edit_tokens: bool,
    ) -> Result<ContentConflictView, ContentError> {
        self.record(format!("conflicts:{}:{edit_tokens}", id.len()));
        Ok(ContentConflictView {
            view: view(if edit_tokens { vec![9; 48] } else { Vec::new() }),
            candidates: vec![ContentFieldCandidates {
                field: ContentField::Body,
                candidates: vec![ContentConflictCandidate {
                    value: ContentValue::Body("candidate".to_owned()),
                    versions: vec![vec![7; 32]],
                }],
            }],
            deleted: false,
        })
    }

    async fn original_prepare(
        &self,
        _content_id: Vec<u8>,
        file_name: String,
        media_type: String,
        bytes: Vec<u8>,
    ) -> Result<Vec<u8>, ContentError> {
        self.record(format!("prepare:{file_name}:{media_type}:{}", bytes.len()));
        Ok(vec![1, 2, 3, 4])
    }

    async fn original_commit(
        &self,
        _request_id: Vec<u8>,
        _content_id: Vec<u8>,
        descriptors: Vec<Vec<u8>>,
        command: ContentSaveCommand,
    ) -> Result<ContentSaveResult, ContentError> {
        self.record(format!(
            "commit:{}:{}",
            descriptors.len(),
            command_shape(&command)
        ));
        Ok(save_receipt())
    }

    async fn original_open(&self, _content_id: Vec<u8>) -> Result<Vec<u8>, ContentError> {
        self.record("open_original");
        Ok(b"123".to_vec())
    }
}

fn fixture() -> Option<Vec<u8>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../fixtures/guests/harmion_fixture/target/wasm32-wasip3/release/guest_harmion.wasm",
    );
    std::fs::read(path).ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn harmion_content_host_binding_roundtrips_and_maps_errors() {
    let Some(wasm) = fixture() else {
        eprintln!("skipping: harmion fixture wasm not built");
        return;
    };
    let runtime = Runtime::new(RuntimeConfig::default()).unwrap();
    let component = runtime.compile_component(&wasm).unwrap();
    let interfaces = runtime.inspect_component(&wasm).unwrap();
    assert!(
        interfaces
            .imports
            .iter()
            .any(|name| name.starts_with("harmion:content/content@")),
        "{interfaces:?}"
    );
    assert!(
        interfaces
            .exports
            .iter()
            .any(|name| name.starts_with("harmion:subscribe/trigger@")),
        "{interfaces:?}"
    );

    let provider = Arc::new(MockContent::default());
    let sink = Arc::new(MemorySink::new());
    let run = |trigger: &str, provider: Arc<MockContent>| {
        let component = &component;
        let runtime = &runtime;
        let sink = Arc::clone(&sink);
        let trigger = trigger.to_owned();
        async move {
            let checkpoint_sink: Arc<dyn CheckpointSink> = sink.clone();
            let mut config = RunConfig::new(
                InstanceId::parse("test-instance").unwrap(),
                Epoch::INITIAL,
                checkpoint_sink,
            );
            config.kv_committed = sink.kv.lock().unwrap().clone();
            config.content_provider = Some(provider);
            let outcome = runtime
                .run_trigger(component, config, TriggerInvocation::Scheduled { trigger })
                .await
                .unwrap();
            assert!(
                outcome.trap.is_none(),
                "unexpected trap: {:?}",
                outcome.trap
            );
            assert!(outcome.checkpoints >= 1);
        }
    };

    run("create", Arc::clone(&provider)).await;
    assert_eq!(sink.get_text("token_len").as_deref(), Some("48"));
    run("create-edit", Arc::clone(&provider)).await;
    let calls = provider.calls.lock().unwrap().clone();
    assert!(
        calls.contains(&"save:32:32:create:2".to_owned()),
        "{calls:?}"
    );
    assert!(
        calls.contains(&"save:32:32:edit:48:1".to_owned()),
        "{calls:?}"
    );
    assert_eq!(sink.get_text("token_len").as_deref(), Some("48"));

    run("fetch", Arc::clone(&provider)).await;
    assert_eq!(sink.get_text("body").as_deref(), Some("harmion-body"));
    assert_eq!(sink.get_text("attr_count").as_deref(), Some("1"));
    assert_eq!(sink.get_text("body_update_id_len").as_deref(), Some("32"));
    assert_eq!(sink.get_text("token_len").as_deref(), Some("48"));

    run("query", Arc::clone(&provider)).await;
    assert_eq!(sink.get_text("query_count").as_deref(), Some("1"));
    assert_eq!(sink.get_text("query_body").as_deref(), Some("harmion-body"));
    // Display-only query omitted the edit token.
    assert_eq!(sink.get_text("query_token_len").as_deref(), Some("0"));

    run("search", Arc::clone(&provider)).await;
    assert_eq!(sink.get_text("search_count").as_deref(), Some("1"));
    assert_eq!(
        sink.get_text("search_excerpt").as_deref(),
        Some("hello excerpt")
    );

    run("conflicts", Arc::clone(&provider)).await;
    assert_eq!(sink.get_text("conflict_count").as_deref(), Some("1"));
    assert_eq!(sink.get_text("conflict_token_len").as_deref(), Some("0"));

    run("batch", Arc::clone(&provider)).await;
    assert_eq!(sink.get_text("batch_count").as_deref(), Some("1"));
    assert_eq!(sink.get_text("batch_saved").as_deref(), Some("true"));

    run("original", Arc::clone(&provider)).await;
    assert_eq!(
        sink.get_text("original_commit_id_len").as_deref(),
        Some("32")
    );
    assert_eq!(sink.get_text("original_bytes").as_deref(), Some("123"));

    provider.reject_reauth.store(true, Ordering::SeqCst);
    run("typed-error", Arc::clone(&provider)).await;
    let typed = sink.get_text("typed_error").unwrap_or_default();
    assert!(
        typed.contains("reauth-required") || typed.contains("ReauthRequired"),
        "{typed}"
    );
    let calls = provider.calls.lock().unwrap().clone();
    assert!(calls.iter().any(|c| c == "get:32:true"), "{calls:?}");
    assert!(calls.iter().any(|c| c == "prepare:pic.png:image/png:3"));
    assert!(calls.iter().any(|c| c == "commit:1:create:1"));
    assert!(calls.iter().any(|c| c == "open_original"));
    assert!(
        calls
            .iter()
            .any(|c| c.starts_with("query:{") && c.contains("\"type\":\"kind\"")),
        "{calls:?}"
    );
}
