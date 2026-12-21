use systemw_domain::{
    AlarmUpdate, AppId, CommittedControl, ConsistencyPolicy, Epoch, InstanceId, KvDelta,
    KvMutation, NodeId, UnixMicros,
};
use systemw_store::{
    AppRevisionRecord, CapabilityApprovalRecord, InstanceRecord, LATEST_SCHEMA_VERSION, Store,
    StoreError,
};

fn app_id() -> AppId {
    AppId::parse("llm-router").unwrap()
}

fn ep(value: u64) -> Epoch {
    Epoch::new(value).unwrap()
}

fn node(name: &str) -> NodeId {
    NodeId::new(name).unwrap()
}

fn at(value: u64) -> UnixMicros {
    UnixMicros::new(value)
}

fn revision(id: &str) -> AppRevisionRecord {
    AppRevisionRecord {
        app_id: app_id(),
        revision_id: id.to_owned(),
        manifest_toml: format!("[app]\nid = \"llm-router\"\n# {id}\n"),
        wasm_path: "dist/llm_router.wasm".to_owned(),
        wasm_digest: "sha256:abc".to_owned(),
        assets_digest: None,
        created_at_micros: 100,
    }
}

fn put(key: &str, value: &[u8]) -> KvMutation {
    KvMutation::Put {
        key: key.to_owned(),
        value: value.to_vec(),
    }
}

fn delete(key: &str) -> KvMutation {
    KvMutation::Delete {
        key: key.to_owned(),
    }
}

#[test]
fn migrations_are_idempotent_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("systemw.sqlite3");
    let store = Store::open(&path).unwrap();
    assert_eq!(store.schema_version().unwrap(), LATEST_SCHEMA_VERSION);
    assert_eq!(LATEST_SCHEMA_VERSION, 3);
    store.set_setting("node_id", "node-a").unwrap();
    drop(store);

    let reopened = Store::open(&path).unwrap();
    assert_eq!(reopened.schema_version().unwrap(), LATEST_SCHEMA_VERSION);
    assert_eq!(
        reopened.get_setting("node_id").unwrap().as_deref(),
        Some("node-a")
    );

    let memory = Store::open_in_memory().unwrap();
    assert_eq!(memory.schema_version().unwrap(), LATEST_SCHEMA_VERSION);
    assert_eq!(memory.get_setting("missing").unwrap(), None);
}

#[test]
fn app_revisions_track_latest_and_keep_history() {
    let mut store = Store::open_in_memory().unwrap();
    assert!(store.load_latest_app_revision(&app_id()).unwrap().is_none());

    let first = revision("sha256:1");
    let second = revision("sha256:2");
    store.upsert_app_revision(&first).unwrap();
    store.upsert_app_revision(&second).unwrap();

    let latest = store.load_latest_app_revision(&app_id()).unwrap().unwrap();
    assert_eq!(latest, second);
    assert_eq!(
        store
            .load_app_revision(&app_id(), "sha256:1")
            .unwrap()
            .unwrap(),
        first
    );
    assert!(
        store
            .load_app_revision(&app_id(), "sha256:missing")
            .unwrap()
            .is_none()
    );
}

#[test]
fn instances_roundtrip() {
    let mut store = Store::open_in_memory().unwrap();
    store.upsert_app_revision(&revision("sha256:1")).unwrap();

    let record = InstanceRecord {
        instance_id: InstanceId::parse("mote-to-anki").unwrap(),
        app_id: app_id(),
        app_revision_id: None,
        manifest_toml: "[instance]\nid = \"mote-to-anki\"\n".to_owned(),
        consistency: ConsistencyPolicy::Optimistic,
        applied_at_micros: 123,
    };
    assert!(store.load_instance(&record.instance_id).unwrap().is_none());
    store.upsert_instance(&record).unwrap();
    assert_eq!(
        store.load_instance(&record.instance_id).unwrap(),
        Some(record.clone())
    );

    let mut updated = record.clone();
    updated.app_revision_id = Some("sha256:1".to_owned());
    updated.consistency = ConsistencyPolicy::Strict;
    store.upsert_instance(&updated).unwrap();
    assert_eq!(
        store.load_instance(&record.instance_id).unwrap(),
        Some(updated)
    );
}

#[test]
fn capability_approvals_are_traceable_per_fingerprint() {
    let store = Store::open_in_memory().unwrap();
    let instance_id = InstanceId::parse("mote-to-anki").unwrap();
    let fp_1 = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let fp_2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222";

    store
        .record_capability_approval(&CapabilityApprovalRecord {
            instance_id: instance_id.clone(),
            app_id: app_id(),
            app_revision_id: None,
            capability_fingerprint: fp_1.to_owned(),
            approved_by: "owner".to_owned(),
            approved_at_micros: 100,
        })
        .unwrap();
    store
        .record_capability_approval(&CapabilityApprovalRecord {
            instance_id: instance_id.clone(),
            app_id: app_id(),
            app_revision_id: Some("sha256:rev".to_owned()),
            capability_fingerprint: fp_2.to_owned(),
            approved_by: "owner".to_owned(),
            approved_at_micros: 300,
        })
        .unwrap();
    // Rotation of the same fingerprint updates in place.
    store
        .record_capability_approval(&CapabilityApprovalRecord {
            instance_id: instance_id.clone(),
            app_id: app_id(),
            app_revision_id: Some("sha256:rev".to_owned()),
            capability_fingerprint: fp_1.to_owned(),
            approved_by: "owner-2".to_owned(),
            approved_at_micros: 200,
        })
        .unwrap();

    let approvals = store.load_capability_approvals(&instance_id).unwrap();
    assert_eq!(approvals.len(), 2);
    assert_eq!(approvals[0].capability_fingerprint, fp_2);
    assert_eq!(approvals[1].capability_fingerprint, fp_1);
    assert_eq!(approvals[1].approved_by, "owner-2");
    assert_eq!(approvals[1].app_revision_id.as_deref(), Some("sha256:rev"));
    assert_eq!(approvals[1].approved_at_micros, 200);
}

#[test]
fn control_records_are_monotonic_and_owner_changes_need_new_epoch() {
    let mut store = Store::open_in_memory().unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    assert!(store.load_control(&instance).unwrap().is_none());

    let first = CommittedControl {
        owner: node("node-a"),
        epoch: ep(1),
        lease_until: at(100),
    };
    store.commit_control(&instance, &first).unwrap();
    assert_eq!(store.load_control(&instance).unwrap(), Some(first.clone()));

    // Same epoch + same owner allows a lease renewal.
    let renewed = CommittedControl {
        owner: node("node-a"),
        epoch: ep(1),
        lease_until: at(150),
    };
    store.commit_control(&instance, &renewed).unwrap();
    assert_eq!(store.load_control(&instance).unwrap(), Some(renewed));

    // Owner change without bumping epoch is rejected.
    let bad = CommittedControl {
        owner: node("node-b"),
        epoch: ep(1),
        lease_until: at(200),
    };
    assert!(matches!(
        store.commit_control(&instance, &bad),
        Err(StoreError::OwnerChangedWithoutEpoch { .. })
    ));
    assert_eq!(
        store.load_control(&instance).unwrap().unwrap().owner,
        node("node-a")
    );

    let second = CommittedControl {
        owner: node("node-b"),
        epoch: ep(2),
        lease_until: at(250),
    };
    store.commit_control(&instance, &second).unwrap();
    assert_eq!(store.load_control(&instance).unwrap(), Some(second.clone()));

    // Epoch regression is rejected.
    assert!(matches!(
        store.commit_control(&instance, &first),
        Err(StoreError::StaleEpoch {
            current: 2,
            given: 1,
            ..
        })
    ));
    assert_eq!(store.load_control(&instance).unwrap(), Some(second));
}

#[test]
fn kv_checkpoints_are_atomic_and_fenced() {
    let mut store = Store::open_in_memory().unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    assert!(store.load_kv_meta(&instance).unwrap().is_none());
    assert!(store.load_kv(&instance).unwrap().is_empty());

    let first = KvDelta::new(vec![put("a", b"1"), put("b", b"2")]);
    store
        .apply_checkpoint(&instance, ep(1), 1, &first, None)
        .unwrap();
    assert_eq!(store.load_kv_meta(&instance).unwrap().unwrap().kv_seq, 1);
    assert_eq!(store.load_kv_meta(&instance).unwrap().unwrap().epoch, ep(1));
    let map = store.load_kv(&instance).unwrap();
    assert_eq!(map.get("a").unwrap(), b"1");
    assert_eq!(map.get("b").unwrap(), b"2");

    let second = KvDelta::new(vec![delete("a"), put("c", b"3")]);
    store
        .apply_checkpoint(&instance, ep(1), 2, &second, None)
        .unwrap();
    let map = store.load_kv(&instance).unwrap();
    assert!(!map.contains_key("a"));
    assert_eq!(map.get("b").unwrap(), b"2");
    assert_eq!(map.get("c").unwrap(), b"3");

    // A repeated sequence number is rejected without applying any mutation.
    let regression = KvDelta::new(vec![put("d", b"4")]);
    let err = store
        .apply_checkpoint(&instance, ep(1), 2, &regression, None)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::SequenceRegression {
            current: 2,
            given: 2,
            ..
        }
    ));
    assert!(!store.load_kv(&instance).unwrap().contains_key("d"));

    // A new epoch may advance the sequence.
    store
        .apply_checkpoint(
            &instance,
            ep(2),
            3,
            &KvDelta::new(vec![put("e", b"5")]),
            None,
        )
        .unwrap();
    assert_eq!(store.load_kv_meta(&instance).unwrap().unwrap().epoch, ep(2));

    // An older epoch is rejected and leaves data untouched.
    let stale = KvDelta::new(vec![put("f", b"6")]);
    let err = store
        .apply_checkpoint(&instance, ep(1), 4, &stale, None)
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::StaleEpoch {
            current: 2,
            given: 1,
            ..
        }
    ));
    let map = store.load_kv(&instance).unwrap();
    assert!(!map.contains_key("f"));
    assert_eq!(map.get("e").unwrap(), b"5");
    let meta = store.load_kv_meta(&instance).unwrap().unwrap();
    assert_eq!(meta.kv_seq, 3);
    assert_eq!(meta.epoch, ep(2));
}

#[test]
fn committed_control_epoch_fences_checkpoints() {
    let mut store = Store::open_in_memory().unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    store
        .commit_control(
            &instance,
            &CommittedControl {
                owner: node("node-a"),
                epoch: ep(2),
                lease_until: at(300),
            },
        )
        .unwrap();

    // An update from an older epoch is fenced by raft_control.
    let stale = KvDelta::new(vec![put("stale", b"x")]);
    assert!(matches!(
        store.apply_checkpoint(&instance, ep(1), 1, &stale, None),
        Err(StoreError::StaleEpoch {
            current: 2,
            given: 1,
            ..
        })
    ));
    assert!(store.load_kv(&instance).unwrap().is_empty());
    assert!(store.load_kv_meta(&instance).unwrap().is_none());

    // A future epoch not yet committed is also rejected.
    assert!(matches!(
        store.apply_checkpoint(&instance, ep(3), 1, &stale, None),
        Err(StoreError::EpochNotCommitted {
            committed: 2,
            given: 3,
            ..
        })
    ));
    assert!(store.load_kv(&instance).unwrap().is_empty());

    // The committed epoch succeeds.
    let good = KvDelta::new(vec![put("ok", b"y")]);
    store
        .apply_checkpoint(&instance, ep(2), 1, &good, None)
        .unwrap();
    assert_eq!(store.load_kv(&instance).unwrap().get("ok").unwrap(), b"y");
}

#[test]
fn kv_and_alarm_are_committed_atomically() {
    let mut store = Store::open_in_memory().unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    assert_eq!(store.load_alarm(&instance).unwrap(), None);

    store
        .apply_checkpoint(
            &instance,
            ep(1),
            1,
            &KvDelta::new(vec![put("a", b"1")]),
            Some(AlarmUpdate::Set(at(42))),
        )
        .unwrap();
    assert_eq!(store.load_alarm(&instance).unwrap(), Some(at(42)));
    assert_eq!(store.load_kv(&instance).unwrap().get("a").unwrap(), b"1");

    // A failing checkpoint must not leak either the KV or alarm update.
    let fail = store.apply_checkpoint(
        &instance,
        ep(1),
        1,
        &KvDelta::new(vec![put("b", b"2")]),
        Some(AlarmUpdate::Set(at(99))),
    );
    assert!(matches!(fail, Err(StoreError::SequenceRegression { .. })));
    assert_eq!(store.load_alarm(&instance).unwrap(), Some(at(42)));
    assert!(!store.load_kv(&instance).unwrap().contains_key("b"));

    store
        .apply_checkpoint(
            &instance,
            ep(1),
            2,
            &KvDelta::new(vec![delete("a")]),
            Some(AlarmUpdate::Clear),
        )
        .unwrap();
    assert_eq!(store.load_alarm(&instance).unwrap(), None);
    assert!(store.load_kv(&instance).unwrap().is_empty());
    assert_eq!(store.load_kv_meta(&instance).unwrap().unwrap().kv_seq, 2);
}

#[test]
fn app_revisions_are_immutable_content_records() {
    let mut store = Store::open_in_memory().unwrap();
    let first = revision("sha256:1");
    store.upsert_app_revision(&first).unwrap();
    // Exact re-publish is idempotent.
    store.upsert_app_revision(&first).unwrap();
    assert_eq!(
        store.load_latest_app_revision(&app_id()).unwrap().unwrap(),
        first
    );

    let mut tampered = first.clone();
    tampered.manifest_toml = "[app]\nid = \"llm-router\"\n# replaced\n".to_owned();
    let err = store.upsert_app_revision(&tampered).unwrap_err();
    assert!(matches!(err, StoreError::InvalidData(_)), "{err:?}");
    assert_eq!(
        store
            .load_app_revision(&app_id(), "sha256:1")
            .unwrap()
            .unwrap(),
        first,
        "existing immutable revision must not be overwritten"
    );
    // Publishing a new revision advances the latest pointer.
    let second = revision("sha256:2");
    store.upsert_app_revision(&second).unwrap();
    assert_eq!(
        store.load_latest_app_revision(&app_id()).unwrap().unwrap(),
        second
    );
}

#[test]
fn secret_store_encrypts_at_rest_and_key_file_is_private() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("systemw.sqlite3");
    let store = Store::open(&db_path).unwrap();
    let key_path = dir.path().join("systemw.sqlite3.key");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    let plaintext = b"top-secret-value-123";
    store.secret_set("api-key", plaintext).unwrap();
    assert_eq!(store.secret_get("api-key").unwrap().unwrap(), plaintext);
    assert_eq!(store.secret_list().unwrap(), vec!["api-key".to_owned()]);
    let db_bytes = std::fs::read(&db_path).unwrap();
    assert!(!db_bytes.windows(plaintext.len()).any(|w| w == plaintext));
    assert!(store.secret_set("bad", b"a\nb").is_err());
    assert!(store.secret_set("bad", b"a\rb").is_err());
    assert!(store.secret_set("bad", b"a\0b").is_err());
    assert!(store.secret_remove("api-key").unwrap());
    assert!(!store.secret_remove("api-key").unwrap());
    assert!(store.secret_get("api-key").unwrap().is_none());
    drop(store);

    // Reopen decrypts with the persisted node-local key.
    let reopened = Store::open(&db_path).unwrap();
    reopened.secret_set("k", b"v").unwrap();
    assert_eq!(reopened.secret_get("k").unwrap().unwrap(), b"v");
    drop(reopened);

    // A key file with widened permissions is rejected.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let err = Store::open(&db_path)
            .err()
            .expect("insecure key mode must fail");
        assert!(matches!(err, StoreError::InvalidData(_)), "{err:?}");
    }
}

#[test]
fn logs_are_bounded_and_instance_capability_baselines_roundtrip() {
    let mut store = Store::open_in_memory().unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    let entries: Vec<_> = (0..5100)
        .map(|i| systemw_store::StoredLog {
            timestamp_micros: i,
            level: "info".to_owned(),
            message: format!("entry {i}"),
        })
        .collect();
    store.append_logs(&instance, &entries).unwrap();
    let tail = store.load_logs(&instance, 100_000).unwrap();
    assert_eq!(tail.len(), 5000);
    assert_eq!(tail.first().unwrap().message, "entry 100");
    assert_eq!(tail.last().unwrap().message, "entry 5099");
    assert!(store.load_logs(&instance, 0).unwrap().is_empty());

    let baseline = systemw_store::InstanceCapabilitiesRecord {
        instance_id: instance.clone(),
        fingerprint: "sha256:fp".to_owned(),
        capabilities_json: "{\"http_outgoing\":[]}".to_owned(),
        updated_at_micros: 5,
    };
    store
        .save_instance_capabilities_unchecked(&baseline)
        .unwrap();
    assert_eq!(
        store
            .load_instance_capabilities(&instance)
            .unwrap()
            .unwrap(),
        baseline
    );
    store.upsert_app_revision(&revision("sha256:1")).unwrap();
    store
        .upsert_instance(&InstanceRecord {
            instance_id: instance.clone(),
            app_id: app_id(),
            app_revision_id: Some("sha256:1".to_owned()),
            manifest_toml: "x".to_owned(),
            consistency: ConsistencyPolicy::Strict,
            applied_at_micros: 1,
        })
        .unwrap();
    assert_eq!(store.list_instances().unwrap().len(), 1);
    assert!(store.delete_instance(&instance).unwrap());
    assert!(store.load_instance(&instance).unwrap().is_none());
}

#[test]
fn node_identity_is_initialized_atomically_and_verified_afterwards() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("systemw.sqlite3");
    {
        let store = Store::open(&path).unwrap();
        let (id, ty) = store.init_node_identity("node-a", "linux").unwrap();
        assert_eq!(id, "node-a");
        assert_eq!(ty, "linux");
    }
    // Reopening with the same identity succeeds and returns the stored values.
    {
        let store = Store::open(&path).unwrap();
        let (id, ty) = store.init_node_identity("node-a", "linux").unwrap();
        assert_eq!((id.as_str(), ty.as_str()), ("node-a", "linux"));
    }
    // A conflicting identity is reported by the caller, not silently adopted:
    // the store returns whatever is stored so `Node::open_with_control` can
    // raise `NodeIdMismatch`/`NodeTypeMismatch`.
    let store = Store::open(&path).unwrap();
    let (id, ty) = store.init_node_identity("node-b", "android").unwrap();
    assert_eq!((id.as_str(), ty.as_str()), ("node-a", "linux"));
}

#[test]
fn a_half_written_node_identity_is_rejected_instead_of_guessed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("systemw.sqlite3");
    {
        let store = Store::open(&path).unwrap();
        // Simulate a crash between the two writes of the pre-atomic layout.
        store.set_setting("node.id", "node-a").unwrap();
        assert!(store.get_setting("node.type").unwrap().is_none());
    }
    let store = Store::open(&path).unwrap();
    let error = store.init_node_identity("node-a", "linux").unwrap_err();
    assert!(
        matches!(error, StoreError::InvalidData(ref message) if message.contains("incomplete")),
        "{error:?}"
    );

    // The mirror case: a node type without a node id.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("systemw.sqlite3");
    {
        let store = Store::open(&path).unwrap();
        store.set_setting("node.type", "linux").unwrap();
    }
    let store = Store::open(&path).unwrap();
    assert!(matches!(
        store.init_node_identity("node-a", "linux"),
        Err(StoreError::InvalidData(_))
    ));
}

#[test]
fn the_authoritative_store_uses_full_synchronous_durability() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("systemw.sqlite3");
    let store = Store::open(&path).unwrap();
    // A committed checkpoint must survive power loss; WAL's default NORMAL
    // would allow the most recent commit to be lost.
    assert!(
        store.is_fully_synchronous().unwrap(),
        "the authoritative store must use synchronous = FULL"
    );
}

#[test]
fn a_capability_baseline_cannot_be_saved_without_a_matching_approval() {
    let mut store = Store::open_in_memory().unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    let fp_1 = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let fp_2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222";

    let baseline = |fingerprint: &str| systemw_store::InstanceCapabilitiesRecord {
        instance_id: instance.clone(),
        fingerprint: fingerprint.to_owned(),
        capabilities_json: "{\"http_outgoing\":[]}".to_owned(),
        updated_at_micros: 1,
    };

    // No approval row yet: the checked save is rejected and nothing is stored.
    let err = store
        .save_instance_capabilities_checked(&baseline(fp_1))
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::MissingCapabilityApproval { ref instance_id, ref fingerprint }
                if instance_id == "mote-to-anki" && fingerprint == fp_1
        ),
        "{err:?}"
    );
    assert!(
        store
            .load_instance_capabilities(&instance)
            .unwrap()
            .is_none()
    );

    // An approval for a *different* fingerprint does not authorize fp_1.
    store
        .record_capability_approval(&CapabilityApprovalRecord {
            instance_id: instance.clone(),
            app_id: app_id(),
            app_revision_id: None,
            capability_fingerprint: fp_2.to_owned(),
            approved_by: "owner".to_owned(),
            approved_at_micros: 1,
        })
        .unwrap();
    assert!(matches!(
        store.save_instance_capabilities_checked(&baseline(fp_1)),
        Err(StoreError::MissingCapabilityApproval { .. })
    ));

    // Once the matching approval exists the baseline is stored.
    store
        .record_capability_approval(&CapabilityApprovalRecord {
            instance_id: instance.clone(),
            app_id: app_id(),
            app_revision_id: None,
            capability_fingerprint: fp_1.to_owned(),
            approved_by: "implicit:no-new-capabilities".to_owned(),
            approved_at_micros: 2,
        })
        .unwrap();
    store
        .save_instance_capabilities_checked(&baseline(fp_1))
        .unwrap();
    assert_eq!(
        store
            .load_instance_capabilities(&instance)
            .unwrap()
            .unwrap()
            .fingerprint,
        fp_1
    );
}

#[test]
fn delete_instance_removes_every_piece_of_node_local_state() {
    let mut store = Store::open_in_memory().unwrap();
    store.upsert_app_revision(&revision("sha256:1")).unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    let fp = "sha256:4444444444444444444444444444444444444444444444444444444444444444";

    store
        .upsert_instance(&InstanceRecord {
            instance_id: instance.clone(),
            app_id: app_id(),
            app_revision_id: Some("sha256:1".to_owned()),
            manifest_toml: "[instance]\nid = \"mote-to-anki\"\n".to_owned(),
            consistency: ConsistencyPolicy::Optimistic,
            applied_at_micros: 1,
        })
        .unwrap();
    store
        .commit_control(
            &instance,
            &CommittedControl {
                owner: node("node-a"),
                epoch: ep(2),
                lease_until: at(300),
            },
        )
        .unwrap();
    store
        .apply_checkpoint(
            &instance,
            ep(2),
            1,
            &KvDelta::new(vec![put("k", b"v")]),
            Some(AlarmUpdate::Set(at(5))),
        )
        .unwrap();
    store
        .append_logs(
            &instance,
            &[systemw_store::StoredLog {
                timestamp_micros: 1,
                level: "info".to_owned(),
                message: "hello".to_owned(),
            }],
        )
        .unwrap();
    store
        .record_capability_approval(&CapabilityApprovalRecord {
            instance_id: instance.clone(),
            app_id: app_id(),
            app_revision_id: None,
            capability_fingerprint: fp.to_owned(),
            approved_by: "owner".to_owned(),
            approved_at_micros: 1,
        })
        .unwrap();
    store
        .save_instance_capabilities_checked(&systemw_store::InstanceCapabilitiesRecord {
            instance_id: instance.clone(),
            fingerprint: fp.to_owned(),
            capabilities_json: "{}".to_owned(),
            updated_at_micros: 1,
        })
        .unwrap();
    store
        .set_setting("instance.stopped.mote-to-anki", "0")
        .unwrap();

    assert!(store.delete_instance(&instance).unwrap());

    // Everything node-local goes, so re-applying the same id cannot resurrect
    // the previous run's KV, alarm, logs, approvals or baseline.
    assert!(store.load_instance(&instance).unwrap().is_none());
    assert!(store.load_kv(&instance).unwrap().is_empty());
    assert!(store.load_kv_meta(&instance).unwrap().is_none());
    assert!(store.load_alarm(&instance).unwrap().is_none());
    assert!(store.load_logs(&instance, 10).unwrap().is_empty());
    assert!(
        store
            .load_capability_approvals(&instance)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .load_instance_capabilities(&instance)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.get_setting("instance.stopped.mote-to-anki").unwrap(),
        None
    );
    // Committed ownership belongs to the Raft state machine: a node that forgot
    // it locally could accept a stale epoch.
    assert!(store.load_control(&instance).unwrap().is_some());

    assert!(!store.delete_instance(&instance).unwrap());
}

#[test]
fn apply_instance_atomic_rolls_back_every_write_when_the_baseline_is_unapproved() {
    let mut store = Store::open_in_memory().unwrap();
    // `instances.app_id` has a foreign key onto `apps`.
    store.upsert_app_revision(&revision("sha256:1")).unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    let fp_1 = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let fp_2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222";

    let record = InstanceRecord {
        instance_id: instance.clone(),
        app_id: app_id(),
        app_revision_id: None,
        manifest_toml: "[instance]\nid = \"mote-to-anki\"\n".to_owned(),
        consistency: ConsistencyPolicy::Optimistic,
        applied_at_micros: 123,
    };
    let control = CommittedControl {
        owner: node("node-a"),
        epoch: ep(2),
        lease_until: at(300),
    };
    let baseline = |fingerprint: &str| systemw_store::InstanceCapabilitiesRecord {
        instance_id: instance.clone(),
        fingerprint: fingerprint.to_owned(),
        capabilities_json: "{\"http_outgoing\":[]}".to_owned(),
        updated_at_micros: 123,
    };

    // The approval row carries fp_2 while the baseline claims fp_1, so the
    // in-transaction check rejects the whole apply.
    let err = store
        .apply_instance_atomic(
            &record,
            &control,
            &CapabilityApprovalRecord {
                instance_id: instance.clone(),
                app_id: app_id(),
                app_revision_id: None,
                capability_fingerprint: fp_2.to_owned(),
                approved_by: "owner".to_owned(),
                approved_at_micros: 123,
            },
            false,
            &baseline(fp_1),
            "instance:mote-to-anki:stopped",
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::MissingCapabilityApproval { ref fingerprint, .. } if fingerprint == fp_1
        ),
        "{err:?}"
    );

    // Nothing from the rejected apply may survive: not the instance row, not
    // the control state, not the approval, not the baseline, not the flag.
    assert!(store.load_instance(&instance).unwrap().is_none());
    assert!(store.load_control(&instance).unwrap().is_none());
    assert!(
        store
            .load_instance_capabilities(&instance)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .load_capability_approvals(&instance)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.get_setting("instance:mote-to-anki:stopped").unwrap(),
        None
    );

    // With the fingerprints aligned every write lands.
    store
        .apply_instance_atomic(
            &record,
            &control,
            &CapabilityApprovalRecord {
                instance_id: instance.clone(),
                app_id: app_id(),
                app_revision_id: None,
                capability_fingerprint: fp_1.to_owned(),
                approved_by: "owner".to_owned(),
                approved_at_micros: 123,
            },
            false,
            &baseline(fp_1),
            "instance:mote-to-anki:stopped",
        )
        .unwrap();
    assert_eq!(store.load_instance(&instance).unwrap(), Some(record));
    assert_eq!(store.load_control(&instance).unwrap(), Some(control));
    assert_eq!(
        store
            .load_instance_capabilities(&instance)
            .unwrap()
            .unwrap()
            .fingerprint,
        fp_1
    );
    assert_eq!(store.load_capability_approvals(&instance).unwrap().len(), 1);
    assert_eq!(
        store
            .get_setting("instance:mote-to-anki:stopped")
            .unwrap()
            .as_deref(),
        Some("0")
    );
}

#[test]
fn prepare_instance_atomic_lands_the_baseline_and_its_approvals_together() {
    let mut store = Store::open_in_memory().unwrap();
    // `instances.app_id` has a foreign key onto `apps`.
    store.upsert_app_revision(&revision("sha256:1")).unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    let fp = "sha256:3333333333333333333333333333333333333333333333333333333333333333";
    let record = InstanceRecord {
        instance_id: instance.clone(),
        app_id: app_id(),
        app_revision_id: None,
        manifest_toml: "[instance]\nid = \"mote-to-anki\"\n".to_owned(),
        consistency: ConsistencyPolicy::Optimistic,
        applied_at_micros: 7,
    };
    let baseline = systemw_store::InstanceCapabilitiesRecord {
        instance_id: instance.clone(),
        fingerprint: fp.to_owned(),
        capabilities_json: "{}".to_owned(),
        updated_at_micros: 7,
    };
    let approvals = vec![CapabilityApprovalRecord {
        instance_id: instance.clone(),
        app_id: app_id(),
        app_revision_id: None,
        capability_fingerprint: fp.to_owned(),
        approved_by: "owner".to_owned(),
        approved_at_micros: 7,
    }];

    store
        .prepare_instance_atomic(
            &record,
            &baseline,
            &approvals,
            "instance:mote-to-anki:stopped",
        )
        .unwrap();

    assert_eq!(store.load_instance(&instance).unwrap(), Some(record));
    assert_eq!(
        store
            .load_instance_capabilities(&instance)
            .unwrap()
            .unwrap()
            .fingerprint,
        fp
    );
    assert_eq!(
        store.load_capability_approvals(&instance).unwrap(),
        approvals
    );
    // A prepared target is staged stopped until activation.
    assert_eq!(
        store
            .get_setting("instance:mote-to-anki:stopped")
            .unwrap()
            .as_deref(),
        Some("1")
    );
}

#[test]
fn an_implicit_approval_never_overwrites_an_explicit_one() {
    let store = Store::open_in_memory().unwrap();
    let instance = InstanceId::parse("mote-to-anki").unwrap();
    let fp = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let approval = |approved_by: &str| CapabilityApprovalRecord {
        instance_id: instance.clone(),
        app_id: app_id(),
        app_revision_id: None,
        capability_fingerprint: fp.to_owned(),
        approved_by: approved_by.to_owned(),
        approved_at_micros: 10,
    };

    store
        .record_capability_approval(&approval("owner"))
        .unwrap();
    // A no-op re-apply records the implicit marker without erasing the owner.
    store
        .ensure_capability_approval(&approval("implicit:no-new-capabilities"))
        .unwrap();
    let approvals = store.load_capability_approvals(&instance).unwrap();
    assert_eq!(approvals.len(), 1);
    assert_eq!(approvals[0].approved_by, "owner");

    // With no prior approval the implicit marker is recorded.
    let other = InstanceId::parse("other").unwrap();
    store
        .ensure_capability_approval(&CapabilityApprovalRecord {
            instance_id: other.clone(),
            ..approval("implicit:no-new-capabilities")
        })
        .unwrap();
    let approvals = store.load_capability_approvals(&other).unwrap();
    assert_eq!(approvals.len(), 1);
    assert_eq!(approvals[0].approved_by, "implicit:no-new-capabilities");
}
