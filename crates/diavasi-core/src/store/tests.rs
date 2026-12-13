//! Store CRUD, durability, and crash-injection recovery tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::time::Duration;

use proptest::prelude::*;

use crate::core::{
    BatchId, ConsumerId, ConsumptionMode, CoreError, GroupConfig, GroupId, GroupLifecycle,
    OrderingValue, SourceBoundary,
};
use crate::store::crash::{CrashAction, CrashPoint};
use crate::store::crypto::{StoreKey, open_secret, seal_secret};
use crate::store::durable::DurableGroup;
use crate::store::error::StoreError;
use crate::store::redb::RedbStore;
use crate::store::trait_::StateStore;
use crate::store::types::{ConnectionRecord, GroupRecord};

fn cfg(id: &str, total: u64, buf: usize, batch: usize) -> GroupConfig {
    GroupConfig {
        group_id: GroupId::new(id).unwrap(),
        total_records: total,
        payload_size: 8,
        max_buffer_records: buf,
        max_buffer_bytes: 1024 * 1024,
        batch_max_records: batch,
        batch_timeout: Duration::from_secs(60),
    }
}

fn temp_store() -> (tempfile::TempDir, Arc<RedbStore>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("diavasi.redb");
    let store = Arc::new(RedbStore::create(&path).unwrap());
    (dir, store)
}

fn reopen(dir: &tempfile::TempDir) -> Arc<RedbStore> {
    let path = dir.path().join("diavasi.redb");
    Arc::new(RedbStore::open(&path).unwrap())
}

fn drain_all<S: StateStore>(g: &mut DurableGroup<S>, consumer: &ConsumerId) {
    let mut idle = 0u32;
    loop {
        let _ = g.poll_fetch().unwrap();
        match g.assign_batch(consumer) {
            Ok(batch) => {
                idle = 0;
                g.ack(batch.id).unwrap();
            }
            Err(StoreError::Core(CoreError::NoWork)) => {
                idle += 1;
                if g.engine().buffer_len() == 0 && g.engine().inflight_len() == 0 {
                    let n = g.poll_fetch().unwrap();
                    if n == 0 {
                        break;
                    }
                }
                assert!(idle < 100, "drain stuck");
            }
            Err(e) => panic!("{e}"),
        }
    }
}

fn abort_at(point: CrashPoint) -> crate::store::CrashHook {
    Arc::new(move |p| {
        if p == point {
            CrashAction::Abort
        } else {
            CrashAction::Continue
        }
    })
}

#[test]
fn schema_open_reopen_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("diavasi.redb");
    {
        let store = RedbStore::create(&path).unwrap();
        assert_eq!(store.schema_version(), 5);
    }
    let store = RedbStore::open(&path).unwrap();
    assert_eq!(store.schema_version(), 5);
    assert!(store.list_groups().unwrap().is_empty());
}

#[test]
fn connection_crud_secrets_sealed() {
    let (dir, store) = temp_store();
    let key = StoreKey::generate();
    let sealed = seal_secret(&key, b"super-secret-password").unwrap();
    let conn = ConnectionRecord {
        id: "c1".into(),
        kind: "synthetic".into(),
        config_json: serde_json::json!({"host": "localhost"}),
        sealed_secret: sealed,
    };
    store.put_connection(&conn).unwrap();
    let got = store.get_connection("c1").unwrap().unwrap();
    assert_eq!(got.kind, "synthetic");
    assert_ne!(got.sealed_secret.ciphertext, b"super-secret-password");
    let plain = open_secret(&key, &got.sealed_secret).unwrap();
    assert_eq!(plain, b"super-secret-password");

    drop(store);
    let bytes = std::fs::read(dir.path().join("diavasi.redb")).unwrap();
    let needle = b"super-secret-password";
    assert!(
        !bytes.windows(needle.len()).any(|w| w == needle),
        "plaintext password found in DB file"
    );

    let store = reopen(&dir);
    assert_eq!(store.list_connections().unwrap().len(), 1);
    store.delete_connection("c1").unwrap();
    assert!(store.get_connection("c1").unwrap().is_none());
}

#[test]
fn group_and_checkpoint_round_trip() {
    let (_dir, store) = temp_store();
    let config = cfg("g1", 10, 4, 2);
    let group = GroupRecord {
        config: config.clone(),
        lifecycle: crate::core::GroupLifecycle::Stopped,
        next_batch_id: 1,
        ordering_contract: "synthetic-u64".into(),
        connection_id: None,
        source_spec: None,
        run: None,
    };
    store.put_group(&group).unwrap();
    let cursor = Some(OrderingValue::single_u64(4));
    store.commit_checkpoint(&config.group_id, &cursor).unwrap();
    let loaded = store.get_group(&config.group_id).unwrap().unwrap();
    assert_eq!(loaded.config.total_records, 10);
    assert_eq!(store.load_checkpoint(&config.group_id).unwrap(), cursor);
}

#[test]
fn ack_advances_durable_cursor() {
    let (dir, store) = temp_store();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("g1", 6, 10, 2), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    assert_eq!(g.poll_fetch().unwrap(), 6);
    let b1 = g.assign_batch(&c).unwrap();
    g.ack(b1.id).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(2)));
    let gid = g.group_id().clone();
    drop(g);
    drop(store);

    let store = reopen(&dir);
    let g = DurableGroup::open(store, &gid).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(2)));
}

#[test]
fn crash_before_txn_commit_keeps_previous_cursor() {
    let (dir, store) = temp_store();
    let mut g = DurableGroup::create(Arc::clone(&store), cfg("g1", 8, 10, 2), "synthetic-u64")
        .unwrap()
        .with_crash_hook(abort_at(CrashPoint::BeforeTxnCommit));
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    assert_eq!(g.poll_fetch().unwrap(), 8);
    let b1 = g.assign_batch(&c).unwrap();
    let err = g.ack(b1.id).unwrap_err();
    assert!(matches!(
        err,
        StoreError::SimulatedCrash(CrashPoint::BeforeTxnCommit)
    ));
    let gid = g.group_id().clone();
    drop(g);
    drop(store);

    let store = reopen(&dir);
    let mut g = DurableGroup::open(store, &gid).unwrap();
    assert_eq!(g.committed_cursor(), &None);
    g.join_consumer(c.clone()).unwrap();
    drain_all(&mut g, &c);
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(8)));
}

#[test]
fn crash_after_txn_commit_keeps_new_cursor() {
    let (dir, store) = temp_store();
    let mut g = DurableGroup::create(Arc::clone(&store), cfg("g1", 8, 10, 2), "synthetic-u64")
        .unwrap()
        .with_crash_hook(abort_at(CrashPoint::AfterTxnCommit));
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    assert_eq!(g.poll_fetch().unwrap(), 8);
    let b1 = g.assign_batch(&c).unwrap();
    let err = g.ack(b1.id).unwrap_err();
    assert!(matches!(
        err,
        StoreError::SimulatedCrash(CrashPoint::AfterTxnCommit)
    ));
    let gid = g.group_id().clone();
    drop(g);
    drop(store);

    let store = reopen(&dir);
    let mut g = DurableGroup::open(store, &gid).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(2)));
    g.join_consumer(c.clone()).unwrap();
    drain_all(&mut g, &c);
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(8)));
}

#[test]
fn each_crash_point_allows_safe_resume() {
    let points = [
        CrashPoint::AfterDeliver,
        CrashPoint::AfterAckApplied,
        CrashPoint::BeforeCheckpointCompute,
        CrashPoint::BeforeTxnBegin,
        CrashPoint::BeforeTxnCommit,
        CrashPoint::AfterTxnCommit,
        CrashPoint::AfterAckResponse,
    ];
    for point in points {
        let (dir, store) = temp_store();
        let gid = GroupId::new(format!("g-{point:?}")).unwrap();
        let mut config = cfg(gid.as_str(), 10, 10, 2);
        config.group_id = gid.clone();
        let mut g = DurableGroup::create(Arc::clone(&store), config, "synthetic-u64")
            .unwrap()
            .with_crash_hook(abort_at(point));
        g.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        g.join_consumer(c.clone()).unwrap();
        let _ = g.poll_fetch().unwrap();

        match point {
            CrashPoint::AfterDeliver => {
                let err = g.assign_batch(&c).unwrap_err();
                assert!(matches!(
                    err,
                    StoreError::SimulatedCrash(CrashPoint::AfterDeliver)
                ));
            }
            CrashPoint::AfterAckResponse => {
                let b = g.assign_batch(&c).unwrap();
                let err = g.ack(b.id).unwrap_err();
                assert!(matches!(
                    err,
                    StoreError::SimulatedCrash(CrashPoint::AfterAckResponse)
                ));
                // Cursor already durable when response hook fires after successful commit.
                assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(2)));
            }
            CrashPoint::AfterTxnCommit => {
                let b = g.assign_batch(&c).unwrap();
                let err = g.ack(b.id).unwrap_err();
                assert!(matches!(
                    err,
                    StoreError::SimulatedCrash(CrashPoint::AfterTxnCommit)
                ));
            }
            p => {
                let b = g.assign_batch(&c).unwrap();
                let err = g.ack(b.id).unwrap_err();
                assert!(
                    matches!(err, StoreError::SimulatedCrash(pt) if pt == p),
                    "point={point:?} err={err:?}"
                );
            }
        }

        drop(g);
        drop(store);
        let store = reopen(&dir);
        let mut g = DurableGroup::open(store, &gid).unwrap();
        g.join_consumer(c.clone()).unwrap();
        drain_all(&mut g, &c);
        assert_eq!(
            g.committed_cursor(),
            &Some(OrderingValue::single_u64(10)),
            "failed to drain after crash at {point:?}"
        );
    }
}

#[test]
fn restart_soak_no_omissions() {
    let (dir, _initial) = temp_store();
    let total = 40u64;
    let gid = GroupId::new("soak").unwrap();
    let path = dir.path().join("diavasi.redb");
    // Recreate cleanly via existing file from temp_store.
    drop(_initial);
    let store = Arc::new(RedbStore::create(&path).unwrap());

    let crash_count = Arc::new(AtomicUsize::new(0));
    let make_hook = |counter: Arc<AtomicUsize>| -> crate::store::CrashHook {
        Arc::new(move |p| {
            if p == CrashPoint::BeforeTxnCommit {
                let n = counter.fetch_add(1, AtomicOrdering::SeqCst);
                if n < 8 && n % 2 == 0 {
                    return CrashAction::Abort;
                }
            }
            CrashAction::Continue
        })
    };

    let mut g = DurableGroup::create(
        Arc::clone(&store),
        cfg("soak", total, 8, 3),
        "synthetic-u64",
    )
    .unwrap()
    .with_crash_hook(make_hook(Arc::clone(&crash_count)));
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();

    let mut seen_keys = std::collections::BTreeSet::new();
    let mut steps = 0usize;
    drop(store);

    loop {
        steps += 1;
        assert!(steps < 1_000, "soak did not finish");
        let _ = g.poll_fetch().unwrap();
        match g.assign_batch(&c) {
            Ok(batch) => {
                for r in &batch.records {
                    if let [crate::core::OrderingAtom::U64(v)] = r.ordering.atoms() {
                        seen_keys.insert(*v);
                    }
                }
                let id = batch.id;
                match g.ack(id) {
                    Ok(_) => {}
                    Err(StoreError::SimulatedCrash(_)) => {
                        drop(g);
                        let store = reopen(&dir);
                        let durable = store.load_checkpoint(&gid).unwrap();
                        g = DurableGroup::open(store, &gid)
                            .unwrap()
                            .with_crash_hook(make_hook(Arc::clone(&crash_count)));
                        assert!(
                            g.committed_cursor() == &durable,
                            "recovered cursor mismatch"
                        );
                        g.join_consumer(c.clone()).unwrap();
                    }
                    Err(e) => panic!("{e}"),
                }
            }
            Err(StoreError::Core(CoreError::NoWork)) => {
                if g.engine().buffer_len() == 0 && g.engine().inflight_len() == 0 {
                    let n = g.poll_fetch().unwrap();
                    if n == 0 {
                        break;
                    }
                }
            }
            Err(e) => panic!("{e}"),
        }
        if g.committed_cursor() == &Some(OrderingValue::single_u64(total)) {
            break;
        }
    }

    assert_eq!(
        g.committed_cursor(),
        &Some(OrderingValue::single_u64(total))
    );
    for k in 1..=total {
        assert!(
            seen_keys.contains(&k),
            "key {k} never appeared in an assigned batch (at-least-once accounting)"
        );
    }
}

#[test]
fn out_of_order_ack_only_persists_contiguous() {
    let (_dir, store) = temp_store();
    let mut g = DurableGroup::create(store, cfg("g1", 6, 10, 2), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    assert_eq!(g.poll_fetch().unwrap(), 6);
    let b1 = g.assign_batch(&c).unwrap();
    let b2 = g.assign_batch(&c).unwrap();
    let b3 = g.assign_batch(&c).unwrap();
    g.ack(b2.id).unwrap();
    g.ack(b3.id).unwrap();
    assert_eq!(g.committed_cursor(), &None);
    g.ack(b1.id).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(6)));
}

#[test]
fn duplicate_ack_noop() {
    let (_dir, store) = temp_store();
    let mut g = DurableGroup::create(store, cfg("g1", 2, 10, 2), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    let _ = g.poll_fetch().unwrap();
    let b = g.assign_batch(&c).unwrap();
    g.ack(b.id).unwrap();
    let committed = g.committed_cursor().clone();
    g.ack(b.id).unwrap();
    g.ack(BatchId::from_u64(999)).unwrap();
    assert_eq!(g.committed_cursor(), &committed);
}

#[test]
fn list_connections_and_groups_sorted() {
    let (_dir, store) = temp_store();
    let key = StoreKey::generate();
    for id in ["z-conn", "a-conn", "m-conn"] {
        store
            .put_connection(&ConnectionRecord {
                id: id.into(),
                kind: "synthetic".into(),
                config_json: serde_json::json!({}),
                sealed_secret: seal_secret(&key, b"x").unwrap(),
            })
            .unwrap();
    }
    let ids: Vec<_> = store
        .list_connections()
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(ids, vec!["a-conn", "m-conn", "z-conn"]);

    for id in ["g-z", "g-a", "g-m"] {
        let mut config = cfg(id, 1, 1, 1);
        config.group_id = GroupId::new(id).unwrap();
        store
            .put_group(&GroupRecord {
                config,
                lifecycle: crate::core::GroupLifecycle::Stopped,
                next_batch_id: 1,
                ordering_contract: "synthetic-u64".into(),
                connection_id: None,
                source_spec: None,
                run: None,
            })
            .unwrap();
    }
    let gids: Vec<_> = store
        .list_groups()
        .unwrap()
        .into_iter()
        .map(|g| g.group_id().as_str().to_string())
        .collect();
    assert_eq!(gids, vec!["g-a", "g-m", "g-z"]);
}

#[test]
fn missing_gets_and_delete_group_clears_checkpoint() {
    let (_dir, store) = temp_store();
    assert!(store.get_connection("missing").unwrap().is_none());
    let gid = GroupId::new("gone").unwrap();
    assert!(store.get_group(&gid).unwrap().is_none());
    assert_eq!(store.load_checkpoint(&gid).unwrap(), None);

    let config = cfg("gone", 3, 2, 1);
    store
        .put_group(&GroupRecord {
            config: config.clone(),
            lifecycle: crate::core::GroupLifecycle::Stopped,
            next_batch_id: 1,
            ordering_contract: "synthetic-u64".into(),
            connection_id: None,
            source_spec: None,
            run: None,
        })
        .unwrap();
    store
        .commit_checkpoint(&gid, &Some(OrderingValue::single_u64(2)))
        .unwrap();
    assert!(store.load_checkpoint(&gid).unwrap().is_some());
    store.delete_group(&gid).unwrap();
    assert!(store.get_group(&gid).unwrap().is_none());
    assert_eq!(store.load_checkpoint(&gid).unwrap(), None);
}

#[test]
fn commit_progress_updates_group_and_cursor_atomically() {
    let (_dir, store) = temp_store();
    let config = cfg("g1", 5, 2, 1);
    let mut group = GroupRecord {
        config: config.clone(),
        lifecycle: crate::core::GroupLifecycle::Running,
        next_batch_id: 1,
        ordering_contract: "synthetic-u64".into(),
        connection_id: None,
        source_spec: None,
        run: None,
    };
    store.put_group(&group).unwrap();
    group.next_batch_id = 9;
    group.lifecycle = crate::core::GroupLifecycle::Draining;
    let cursor = Some(OrderingValue::single_u64(3));
    store.commit_progress(&group, &cursor, &cursor).unwrap();
    let loaded = store.get_group(&config.group_id).unwrap().unwrap();
    assert_eq!(loaded.next_batch_id, 9);
    assert_eq!(loaded.lifecycle, crate::core::GroupLifecycle::Draining);
    assert_eq!(store.load_checkpoint(&config.group_id).unwrap(), cursor);
}

#[test]
fn connection_and_group_overwrite() {
    let (_dir, store) = temp_store();
    let key = StoreKey::generate();
    let mut conn = ConnectionRecord {
        id: "c1".into(),
        kind: "synthetic".into(),
        config_json: serde_json::json!({"n": 1}),
        sealed_secret: seal_secret(&key, b"a").unwrap(),
    };
    store.put_connection(&conn).unwrap();
    conn.config_json = serde_json::json!({"n": 2});
    conn.kind = "postgres".into();
    store.put_connection(&conn).unwrap();
    let got = store.get_connection("c1").unwrap().unwrap();
    assert_eq!(got.kind, "postgres");
    assert_eq!(got.config_json["n"], 2);

    let mut group = GroupRecord {
        config: cfg("g1", 1, 1, 1),
        lifecycle: crate::core::GroupLifecycle::Stopped,
        next_batch_id: 1,
        ordering_contract: "v1".into(),
        connection_id: None,
        source_spec: None,
        run: None,
    };
    store.put_group(&group).unwrap();
    group.ordering_contract = "v2".into();
    store.put_group(&group).unwrap();
    assert_eq!(
        store
            .get_group(&group.config.group_id)
            .unwrap()
            .unwrap()
            .ordering_contract,
        "v2"
    );
}

#[test]
fn schema_version_too_new_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("diavasi.redb");
    {
        let store = RedbStore::create(&path).unwrap();
        drop(store);
    }
    // Bump schema_version past what this binary supports.
    {
        use ::redb::{Database, TableDefinition};
        const META: TableDefinition<'_, &str, u32> = TableDefinition::new("meta");
        let db = Database::open(&path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut meta = txn.open_table(META).unwrap();
            meta.insert("schema_version", 99u32).unwrap();
        }
        txn.commit().unwrap();
    }
    let err = match RedbStore::open(&path) {
        Err(e) => e,
        Ok(_) => panic!("expected schema version error"),
    };
    assert!(
        matches!(
            err,
            StoreError::SchemaVersion {
                found: 99,
                supported: 5
            }
        ),
        "{err:?}"
    );
}

#[test]
fn schema_version_too_old_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("diavasi.redb");
    {
        let _ = RedbStore::create(&path).unwrap();
    }
    {
        use ::redb::{Database, TableDefinition};
        const META: TableDefinition<'_, &str, u32> = TableDefinition::new("meta");
        let db = Database::open(&path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut meta = txn.open_table(META).unwrap();
            meta.insert("schema_version", 0u32).unwrap();
        }
        txn.commit().unwrap();
    }
    let err = match RedbStore::open(&path) {
        Err(e) => e,
        Ok(_) => panic!("expected schema version error"),
    };
    assert!(
        matches!(
            err,
            StoreError::SchemaVersion {
                found: 0,
                supported: 5
            }
        ),
        "{err:?}"
    );
}

#[test]
fn schema_v1_migrates_to_v2_preserving_cursor() {
    use crate::core::{ConsumptionMode, GuaranteeProvenance, SourceBoundary};
    use crate::store::types::CheckpointRecord;
    use ::redb::{Database, TableDefinition};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("diavasi.redb");
    {
        let _ = RedbStore::create(&path).unwrap();
    }
    // Downgrade to v1 and strip run metadata to simulate a legacy store.
    {
        const META: TableDefinition<'_, &str, u32> = TableDefinition::new("meta");
        const GROUPS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("groups");
        const CHECKPOINTS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("checkpoints");
        let db = Database::open(&path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut meta = txn.open_table(META).unwrap();
            meta.insert("schema_version", 1u32).unwrap();
            let mut groups = txn.open_table(GROUPS).unwrap();
            let group = GroupRecord {
                config: cfg("legacy-g", 10, 8, 2),
                lifecycle: crate::core::GroupLifecycle::Stopped,
                next_batch_id: 4,
                ordering_contract: "synthetic-u64".into(),
                connection_id: None,
                source_spec: None,
                run: None,
            };
            let bytes = serde_json::to_vec(&group).unwrap();
            groups.insert("legacy-g", bytes.as_slice()).unwrap();
            let mut checkpoints = txn.open_table(CHECKPOINTS).unwrap();
            let cursor = Some(OrderingValue::single_u64(3));
            let ck = CheckpointRecord {
                cursor: cursor.clone(),
                discovery_frontier: None,
            };
            let ck_bytes = serde_json::to_vec(&ck).unwrap();
            checkpoints.insert("legacy-g", ck_bytes.as_slice()).unwrap();
        }
        txn.commit().unwrap();
    }
    let store = RedbStore::open(&path).unwrap();
    assert_eq!(store.schema_version(), 5);
    let group = store
        .get_group(&GroupId::new("legacy-g").unwrap())
        .unwrap()
        .unwrap();
    let run = group.run.expect("migration fills run");
    assert_eq!(run.mode, ConsumptionMode::BestEffort);
    assert_eq!(run.provenance, GuaranteeProvenance::OperatorAsserted);
    assert!(matches!(run.boundary, SourceBoundary::None));
    let cursor = store
        .load_checkpoint(&GroupId::new("legacy-g").unwrap())
        .unwrap();
    assert_eq!(cursor, Some(OrderingValue::single_u64(3)));
    // Restart without progress loss.
    let g = DurableGroup::open(Arc::new(store), &GroupId::new("legacy-g").unwrap()).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(3)));
    assert_eq!(g.engine().lifecycle(), crate::core::GroupLifecycle::Running);
}

#[test]
fn open_missing_group_errors() {
    let (_dir, store) = temp_store();
    let err = match DurableGroup::open(store, &GroupId::new("nope").unwrap()) {
        Err(e) => e,
        Ok(_) => panic!("expected GroupNotFound"),
    };
    assert!(matches!(err, StoreError::GroupNotFound(_)));
}

#[test]
fn snapshot_to_store_persists_progress_without_ack_path() {
    let (dir, store) = temp_store();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("g1", 10, 10, 2), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    assert_eq!(g.poll_fetch().unwrap(), 10);
    let b = g.assign_batch(&c).unwrap();
    // Advance in memory via engine_mut, then snapshot (controlled shutdown path).
    g.engine_mut().ack(b.id).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(2)));
    g.snapshot_to_store().unwrap();
    let gid = g.group_id().clone();
    let next_batch = g.engine().snapshot().next_batch_id;
    drop(g);
    drop(store);

    let store = reopen(&dir);
    let g = DurableGroup::open(store, &gid).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(2)));
    assert_eq!(g.engine().snapshot().next_batch_id, next_batch);
}

#[test]
fn next_batch_id_survives_ack_persist_and_reopen() {
    let (dir, store) = temp_store();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("g1", 6, 10, 2), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    let _ = g.poll_fetch().unwrap();
    let b1 = g.assign_batch(&c).unwrap();
    let b2 = g.assign_batch(&c).unwrap();
    assert_eq!(b1.id.as_u64(), 1);
    assert_eq!(b2.id.as_u64(), 2);
    g.ack(b1.id).unwrap();
    let gid = g.group_id().clone();
    drop(g);
    drop(store);

    let store = reopen(&dir);
    let mut g = DurableGroup::open(store, &gid).unwrap();
    g.join_consumer(c.clone()).unwrap();
    let _ = g.poll_fetch().unwrap();
    let b3 = g.assign_batch(&c).unwrap();
    // Recovered next_batch_id must not reuse 1/2.
    assert!(b3.id.as_u64() >= 3, "reused batch id {}", b3.id);
    assert_ne!(
        b1.attempt_id >> 32,
        b3.attempt_id >> 32,
        "a restart must fence the previous attempt id"
    );
    assert_eq!(
        g.ack_attempt(b1.id, Some(b1.attempt_id)).unwrap(),
        crate::core::AckOutcome::Stale
    );
}

#[test]
fn tick_timeout_requeues_then_completes_durably() {
    let (dir, store) = temp_store();
    let mut config = cfg("g1", 4, 10, 2);
    config.batch_timeout = Duration::from_millis(1);
    let mut g = DurableGroup::create(Arc::clone(&store), config, "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    let _ = g.poll_fetch().unwrap();
    let b = g.assign_batch(&c).unwrap();
    let later = std::time::Instant::now() + Duration::from_secs(1);
    assert_eq!(g.tick(later).unwrap(), 1);
    assert_eq!(g.engine().inflight_len(), 0);
    // Re-assign and ack to durable completion.
    let b2 = g.assign_batch(&c).unwrap();
    assert_eq!(b2.records[0].ordering, b.records[0].ordering);
    g.ack(b2.id).unwrap();
    let gid = g.group_id().clone();
    drop(g);
    drop(store);
    let g = DurableGroup::open(reopen(&dir), &gid).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(2)));
}

#[test]
fn set_crash_hook_can_be_cleared() {
    let (_dir, store) = temp_store();
    let mut g = DurableGroup::create(Arc::clone(&store), cfg("g1", 4, 4, 2), "synthetic-u64")
        .unwrap()
        .with_crash_hook(abort_at(CrashPoint::AfterAckApplied));
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    let _ = g.poll_fetch().unwrap();
    let b = g.assign_batch(&c).unwrap();
    assert!(g.ack(b.id).is_err());
    // The hook aborted after the engine applied the ack and before the write.
    let gid = GroupId::new("g1").unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(2)));
    assert_eq!(store.load_checkpoint(&gid).unwrap(), None);
    g.set_crash_hook(crate::store::no_crash());
    drain_all(&mut g, &c);
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(4)));
}

/// B8: creating a group whose id already exists must fail and must not reset
/// the existing group's committed cursor.
#[test]
fn regress_b08_create_rejects_an_existing_group_and_keeps_its_cursor() {
    let (_dir, store) = temp_store();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("g1", 10, 10, 2), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    let batch = g.assign_batch(&c).unwrap();
    g.ack(batch.id).unwrap();
    let gid = GroupId::new("g1").unwrap();
    let before = store.load_checkpoint(&gid).unwrap();
    assert_eq!(before, Some(OrderingValue::single_u64(2)));

    let again = DurableGroup::create(Arc::clone(&store), cfg("g1", 10, 10, 2), "synthetic-u64");
    assert!(again.is_err(), "second create of g1 succeeded");
    assert_eq!(store.load_checkpoint(&gid).unwrap(), before);
}

/// B9: progress committed after the group was deleted must not bring the
/// group record back.
#[test]
fn regress_b09_commit_after_delete_does_not_resurrect_the_group() {
    let (_dir, store) = temp_store();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("g1", 10, 10, 2), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c1").unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    let batch = g.assign_batch(&c).unwrap();
    let gid = GroupId::new("g1").unwrap();
    store.delete_group(&gid).unwrap();

    let result = g.ack(batch.id);
    assert!(
        result.is_err(),
        "ack committed progress for a deleted group"
    );
    assert!(store.get_group(&gid).unwrap().is_none(), "group came back");
}

/// G8: a backup holds every connection, group, and checkpoint, opens as a
/// store, and refuses to overwrite a file.
#[test]
fn backup_copies_everything_and_never_overwrites() {
    let (dir, store) = temp_store();
    let key = StoreKey::generate();
    store
        .put_connection(&ConnectionRecord {
            id: "c1".into(),
            kind: "postgres".into(),
            config_json: serde_json::json!({"host": "db"}),
            sealed_secret: seal_secret(&key, b"pw").unwrap(),
        })
        .unwrap();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("g1", 4, 4, 2), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    let batch = g.assign_batch(&c).unwrap();
    g.ack(batch.id).unwrap();

    let path = dir.path().join("backup.redb");
    let summary = store.backup_to(&path).unwrap();
    assert_eq!((summary.connections, summary.groups), (1, 1));
    let copy = RedbStore::open(&path).unwrap();
    let gid = GroupId::new("g1").unwrap();
    assert_eq!(
        copy.load_checkpoint(&gid).unwrap(),
        Some(OrderingValue::single_u64(2))
    );
    let conn = copy.get_connection("c1").unwrap().unwrap();
    assert_eq!(open_secret(&key, &conn.sealed_secret).unwrap(), b"pw");
    assert!(store.backup_to(&path).is_err(), "backup overwrote a file");
}

#[test]
fn group_record_run_or_legacy_defaults() {
    let synthetic = GroupRecord {
        config: cfg("legacy-syn", 1, 1, 1),
        lifecycle: GroupLifecycle::Stopped,
        next_batch_id: 1,
        ordering_contract: "synthetic-u64".into(),
        connection_id: None,
        source_spec: None,
        run: None,
    };
    let syn_run = synthetic.run_or_legacy();
    assert_eq!(syn_run.mode, ConsumptionMode::BestEffort);
    assert_eq!(syn_run.boundary, SourceBoundary::None);
    assert!(syn_run.run_id.starts_with("legacy-"));

    let connected = GroupRecord {
        connection_id: Some("pg".into()),
        source_spec: Some(serde_json::json!({"table": "t"})),
        ..synthetic
    };
    let conn_run = connected.run_or_legacy();
    assert_eq!(conn_run.mode, ConsumptionMode::BestEffort);
    assert_ne!(conn_run.fingerprint, syn_run.fingerprint);
}

#[test]
fn store_error_from_redb_variants() {
    let _: StoreError = redb::DatabaseError::DatabaseAlreadyOpen.into();
    let _: StoreError = redb::TransactionError::Storage(redb::StorageError::PreviousIo).into();
    let _: StoreError = redb::TableError::TableDoesNotExist("t".into()).into();
    let _: StoreError = redb::StorageError::PreviousIo.into();
    let _: StoreError = redb::CommitError::Storage(redb::StorageError::PreviousIo).into();
}

#[test]
fn crash_point_display_and_trait_defaults() {
    assert_eq!(CrashPoint::BeforeTxnCommit.to_string(), "BeforeTxnCommit");

    struct DefaultsOnly;
    impl StateStore for DefaultsOnly {
        fn schema_version(&self) -> u32 {
            2
        }
        fn put_connection(&self, _: &ConnectionRecord) -> Result<(), StoreError> {
            Ok(())
        }
        fn get_connection(&self, _: &str) -> Result<Option<ConnectionRecord>, StoreError> {
            Ok(None)
        }
        fn list_connections(&self) -> Result<Vec<ConnectionRecord>, StoreError> {
            Ok(vec![])
        }
        fn delete_connection(&self, _: &str) -> Result<(), StoreError> {
            Ok(())
        }
        fn put_group(&self, _: &GroupRecord) -> Result<(), StoreError> {
            Ok(())
        }
        fn insert_group(
            &self,
            _: &GroupRecord,
            _: &crate::core::LogicalCursor,
        ) -> Result<(), StoreError> {
            Ok(())
        }
        fn get_group(&self, _: &GroupId) -> Result<Option<GroupRecord>, StoreError> {
            Ok(None)
        }
        fn list_groups(&self) -> Result<Vec<GroupRecord>, StoreError> {
            Ok(vec![])
        }
        fn delete_group(&self, _: &GroupId) -> Result<(), StoreError> {
            Ok(())
        }
        fn load_checkpoint(&self, _: &GroupId) -> Result<crate::core::LogicalCursor, StoreError> {
            Ok(Some(OrderingValue::single_u64(3)))
        }
        fn commit_checkpoint(
            &self,
            _: &GroupId,
            _: &crate::core::LogicalCursor,
        ) -> Result<(), StoreError> {
            Ok(())
        }
        fn commit_progress(
            &self,
            _: &GroupRecord,
            _: &crate::core::LogicalCursor,
            _: &crate::core::LogicalCursor,
        ) -> Result<(), StoreError> {
            Ok(())
        }
    }

    let store = DefaultsOnly;
    let gid = GroupId::new("g").unwrap();
    assert_eq!(
        store.load_discovery_frontier(&gid).unwrap(),
        Some(OrderingValue::single_u64(3))
    );
    let group = GroupRecord {
        config: cfg("g", 1, 1, 1),
        lifecycle: GroupLifecycle::Stopped,
        next_batch_id: 1,
        ordering_contract: "synthetic-u64".into(),
        connection_id: None,
        source_spec: None,
        run: None,
    };
    let cursor = Some(OrderingValue::single_u64(1));
    store
        .commit_progress_with_hook(&group, &cursor, &cursor, &|| Ok(()))
        .unwrap();
}

#[test]
fn schema3_identity_quarantine_and_redrive() {
    use crate::core::{
        IdentityLedgerEntry, IdentityLedgerState, QuarantineEntry, QuarantineReason, identity_key,
    };
    let (_dir, store) = temp_store();
    let gid = GroupId::new("q").unwrap();
    let config = cfg("q", 4, 4, 1);
    let mut g = DurableGroup::create(Arc::clone(&store), config, "synthetic-u64").unwrap();
    g.start().unwrap();
    g.engine_mut().set_max_delivery_attempts(1);
    let worker = ConsumerId::new("w").unwrap();
    g.join_consumer(worker.clone()).unwrap();
    g.poll_fetch().unwrap();
    let batch = g.assign_batch(&worker).unwrap();
    let outcome = g.nack_attempt(batch.id, None, true, "poison").unwrap();
    assert!(matches!(
        outcome,
        crate::core::NackOutcome::Quarantine { .. }
    ));
    let listed = store.list_quarantine(&gid).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].reason, QuarantineReason::PoisonNack);
    assert_eq!(listed[0].history.len(), 1);
    assert_eq!(
        listed[0].history[0].outcome,
        crate::core::AttemptOutcome::Poison
    );
    assert_eq!(listed[0].history[0].reason.as_deref(), Some("poison"));
    let key = listed[0].identity.clone();
    let ledger = store.get_identity_ledger(&gid, &key).unwrap().unwrap();
    assert_eq!(ledger.state, IdentityLedgerState::Quarantined);

    assert!(g.redrive(&identity_key(&key)).unwrap());
    assert!(store.list_quarantine(&gid).unwrap().is_empty());
    let ledger = store.get_identity_ledger(&gid, &key).unwrap().unwrap();
    assert_eq!(ledger.state, IdentityLedgerState::Scheduled);
    assert_eq!(ledger.attempts, 0);
    assert!(!g.redrive(&identity_key(&key)).unwrap());
    let again = g.assign_batch(&worker).unwrap();
    assert_eq!(again.records[0].ordering, OrderingValue::single_u64(1));
    assert!(matches!(
        g.ack(again.id).unwrap(),
        crate::core::AckOutcome::Applied
    ));
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(1)));
    assert_eq!(store.count_identity_ledger(&gid).unwrap(), 1);

    // Direct ledger/epoch CRUD.
    let epoch = crate::core::ReconcileEpoch {
        epoch_id: 1,
        window_hi: Some(OrderingValue::single_u64(4)),
        window_lo: Some(OrderingValue::single_u64(1)),
        continuation: None,
        completed: true,
        rediscovered: 2,
        late_beyond_window: 1,
        bands: Vec::new(),
        dropped_bands: 0,
        ledger_rows: 0,
        quota_exhausted: false,
        source_missing: 0,
        snapshot_frontier: None,
        started_ms: None,
        finished_ms: None,
        scanned: 0,
    };
    store.put_reconcile_epoch(&gid, &epoch).unwrap();
    assert_eq!(
        store
            .get_reconcile_epoch(&gid)
            .unwrap()
            .unwrap()
            .rediscovered,
        2
    );
    let entry = IdentityLedgerEntry {
        identity: OrderingValue::single_u64(99),
        first_seen_epoch: 1,
        last_seen_epoch: 1,
        state: IdentityLedgerState::Scheduled,
        attempts: 1,
    };
    store.put_identity_ledger(&gid, &entry).unwrap();
    assert_eq!(store.count_identity_ledger(&gid).unwrap(), 2);
    let q = QuarantineEntry {
        identity: entry.identity.clone(),
        reason: QuarantineReason::MaxAttempts,
        attempts: 3,
        quarantined_at_ms: 1,
        note: None,
        history: Vec::new(),
    };
    store.put_quarantine(&gid, &q).unwrap();
    store.delete_quarantine(&gid, &q.identity).unwrap();
    assert!(store.list_quarantine(&gid).unwrap().is_empty());
}

#[test]
fn reconcile_ledger_quota_stops_scheduling() {
    use crate::core::{
        ConsumptionMode, GuaranteeProvenance, ReconcilePolicy, ReconcileScanPage, RunMeta,
        RunOutcome, SourceBoundary,
    };
    use bytes::Bytes;
    let (_dir, store) = temp_store();
    let config = cfg("quota", 0, 32, 4);
    let run = RunMeta {
        run_id: "r1".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy {
            lookback_keys: 100,
            ledger_quota: 1,
            ..ReconcilePolicy::default()
        }),
    };
    let mut g = DurableGroup::create_with_run(
        Arc::clone(&store),
        config,
        "synthetic-u64",
        None,
        None,
        Some(run),
    )
    .unwrap();
    g.start().unwrap();
    g.apply_reconcile_policy_to_engine();
    // Seed epoch so apply_reconcile_page has a home.
    store
        .put_reconcile_epoch(
            &GroupId::new("quota").unwrap(),
            &crate::core::ReconcileEpoch {
                epoch_id: 1,
                window_hi: Some(OrderingValue::single_u64(10)),
                window_lo: Some(OrderingValue::single_u64(1)),
                continuation: None,
                completed: false,
                rediscovered: 0,
                late_beyond_window: 0,
                bands: Vec::new(),
                dropped_bands: 0,
                ledger_rows: 0,
                quota_exhausted: false,
                source_missing: 0,
                snapshot_frontier: None,
                started_ms: None,
                finished_ms: None,
                scanned: 0,
            },
        )
        .unwrap();
    let page = ReconcileScanPage {
        records: vec![
            crate::core::Record {
                ordering: OrderingValue::single_u64(1),
                payload: Bytes::from_static(b"a"),
            },
            crate::core::Record {
                ordering: OrderingValue::single_u64(2),
                payload: Bytes::from_static(b"b"),
            },
        ],
        continuation: None,
        window_complete: true,
        below_window_hint: 0,
        band_counts: Vec::new(),
    };
    let (accepted, late) = g.apply_reconcile_page(page).unwrap();
    assert_eq!(accepted, 1, "ledger_quota=1 must stop after one schedule");
    assert_eq!(late, 0);
}

#[test]
fn reconcile_example_in_window_keys_are_scheduled() {
    use crate::core::{
        ConsumptionMode, GuaranteeProvenance, ReconcilePolicy, ReconcileScanPage, RunMeta,
        RunOutcome, SourceBoundary, lookback_window,
    };
    use bytes::Bytes;
    let (_dir, store) = temp_store();
    let config = cfg("prop", 0, 64, 8);
    let run = RunMeta {
        run_id: "r2".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy::default()),
    };
    let mut g = DurableGroup::create_with_run(
        Arc::clone(&store),
        config,
        "synthetic-u64",
        None,
        None,
        Some(run),
    )
    .unwrap();
    g.start().unwrap();
    let frontier = OrderingValue::single_u64(10);
    let (lo, hi) = lookback_window(&frontier, 5).unwrap();
    assert_eq!(lo, OrderingValue::single_u64(6));
    assert_eq!(hi, frontier);
    store
        .put_reconcile_epoch(
            &GroupId::new("prop").unwrap(),
            &crate::core::ReconcileEpoch {
                epoch_id: 1,
                ..Default::default()
            },
        )
        .unwrap();
    let mut records = Vec::new();
    for id in 6..=10u64 {
        records.push(crate::core::Record {
            ordering: OrderingValue::single_u64(id),
            payload: Bytes::from_static(b"x"),
        });
    }
    let (accepted, _) = g
        .apply_reconcile_page(ReconcileScanPage {
            records,
            continuation: None,
            window_complete: true,
            below_window_hint: 0,
            band_counts: Vec::new(),
        })
        .unwrap();
    assert_eq!(accepted, 5, "all in-window unseen keys scheduled");
    let epoch = g.reconcile_epoch().unwrap().unwrap();
    assert_eq!(epoch.late_beyond_window, 0);
    assert!(epoch.completed);
}

#[test]
fn band_recount_reports_only_new_rows() {
    use crate::core::{
        BandCount, ConsumptionMode, GuaranteeProvenance, ReconcilePolicy, ReconcileScanPage,
        Record, RunMeta, RunOutcome,
    };
    use bytes::Bytes;
    let (_dir, store) = temp_store();
    let run = RunMeta {
        run_id: "band".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy {
            lookback_keys: 2,
            ..ReconcilePolicy::default()
        }),
    };
    let mut g = DurableGroup::create_with_run(
        Arc::clone(&store),
        cfg("band", 0, 32, 4),
        "synthetic-u64",
        None,
        None,
        Some(run),
    )
    .unwrap();
    g.start().unwrap();
    let row = |id| Record {
        ordering: OrderingValue::single_u64(id),
        payload: Bytes::from_static(b"x"),
    };
    g.engine_mut().ingest(vec![row(11), row(12)]).unwrap();
    assert!(
        g.prepare_reconcile_scan()
            .unwrap()
            .unwrap()
            .bands
            .is_empty()
    );
    g.apply_reconcile_page(ReconcileScanPage {
        records: vec![],
        continuation: None,
        window_complete: true,
        below_window_hint: 0,
        band_counts: vec![],
    })
    .unwrap();
    g.engine_mut().ingest(vec![row(20), row(21)]).unwrap();
    let prepared = g.prepare_reconcile_scan().unwrap().unwrap();
    assert_eq!(prepared.bands.len(), 1);
    let (lo, hi) = prepared.bands[0].clone();
    let page = |count| ReconcileScanPage {
        records: vec![],
        continuation: None,
        window_complete: true,
        below_window_hint: 0,
        band_counts: vec![BandCount {
            lo: lo.clone(),
            hi: hi.clone(),
            count,
        }],
    };
    let (_, late) = g.apply_reconcile_page(page(2)).unwrap();
    assert_eq!(late, 0, "first count is the baseline");
    let (_, late) = g.apply_reconcile_page(page(3)).unwrap();
    assert_eq!(late, 1);
    assert_eq!(g.reconcile_epoch().unwrap().unwrap().late_beyond_window, 1);
}

#[test]
fn snapshot_domain_scans_the_whole_set_without_a_frontier() {
    use crate::core::{
        ConsumptionMode, GuaranteeProvenance, OrderingAtom, ReconcileDomain, ReconcilePolicy,
        ReconcileScanPage, Record, RunMeta, RunOutcome,
    };
    use bytes::Bytes;
    let (_dir, store) = temp_store();
    let run = RunMeta {
        run_id: "snap".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy {
            domain: Some(ReconcileDomain::Snapshot),
            ..ReconcilePolicy::default()
        }),
    };
    let mut group = DurableGroup::create_with_run(
        Arc::clone(&store),
        cfg("snap", 0, 32, 4),
        "s3",
        None,
        None,
        Some(run),
    )
    .unwrap();
    group.start().unwrap();
    assert!(group.engine().fetched_cursor().is_none());
    let prepared = group.prepare_reconcile_scan().unwrap().unwrap();
    assert!(prepared.window_lo.is_none() && prepared.window_hi.is_none());
    let key = |name: &[u8]| OrderingValue::new(vec![OrderingAtom::Bytes(name.to_vec())]).unwrap();
    let row = |name: &[u8]| Record {
        ordering: key(name),
        payload: Bytes::from_static(br#"{"k":1}"#),
    };
    // No forward frontier yet: keys ahead of it must not be scheduled.
    let (accepted, _) = group
        .apply_reconcile_page(ReconcileScanPage {
            records: vec![row(b"a"), row(b"b")],
            continuation: None,
            window_complete: false,
            below_window_hint: 0,
            band_counts: vec![],
        })
        .unwrap();
    assert_eq!(accepted, 0);
    group.engine_mut().ingest(vec![row(b"b")]).unwrap();
    let (accepted, _) = group
        .apply_reconcile_page(ReconcileScanPage {
            records: vec![row(b"a"), row(b"b"), row(b"c")],
            continuation: None,
            window_complete: true,
            below_window_hint: 0,
            band_counts: vec![],
        })
        .unwrap();
    assert_eq!(
        accepted, 1,
        "only `a` is new; `b` is already buffered; `c` is ahead"
    );
    assert_eq!(group.reconcile_epoch().unwrap().unwrap().source_missing, 0);
}

#[test]
fn snapshot_does_not_redeliver_keys_ahead_of_the_frontier() {
    use crate::core::{
        ConsumptionMode, GuaranteeProvenance, ReconcileDomain, ReconcilePolicy, ReconcileScanPage,
        Record, RunMeta, RunOutcome,
    };
    use bytes::Bytes;
    use std::collections::HashMap;
    let (_dir, store) = temp_store();
    let run = RunMeta {
        run_id: "snapdup".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy {
            domain: Some(ReconcileDomain::Snapshot),
            ..ReconcilePolicy::default()
        }),
    };
    let mut g = DurableGroup::create_with_run(
        Arc::clone(&store),
        cfg("snapdup", 8, 4, 1),
        "s3",
        None,
        None,
        Some(run),
    )
    .unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    let mut seen: HashMap<OrderingValue, u32> = HashMap::new();
    let mut consume = |g: &mut DurableGroup<RedbStore>| {
        while let Ok(batch) = g.assign_batch(&c) {
            for record in &batch.records {
                *seen.entry(record.ordering.clone()).or_default() += 1;
            }
            g.ack(batch.id).unwrap();
        }
    };
    g.poll_fetch().unwrap();
    consume(&mut g);
    g.persist_progress().unwrap();
    g.prepare_reconcile_scan().unwrap().unwrap();
    let page: Vec<Record> = (1..=8u64)
        .map(|k| Record {
            ordering: OrderingValue::single_u64(k),
            payload: Bytes::from_static(b"x"),
        })
        .collect();
    g.apply_reconcile_page(ReconcileScanPage {
        records: page,
        continuation: None,
        window_complete: true,
        below_window_hint: 0,
        band_counts: vec![],
    })
    .unwrap();
    consume(&mut g);
    for _ in 0..4 {
        g.poll_fetch().unwrap();
        consume(&mut g);
    }
    let dupes: Vec<_> = seen
        .iter()
        .filter(|(_, n)| **n > 1)
        .map(|(k, _)| k.clone())
        .collect();
    assert!(dupes.is_empty(), "delivered more than once: {dupes:?}");
    assert!(seen.contains_key(&OrderingValue::single_u64(8)));
}

#[test]
fn snapshot_delivers_an_overwrite_at_the_frontier_once() {
    use crate::core::{
        ConsumptionMode, GuaranteeProvenance, OrderingAtom, ReconcileDomain, ReconcilePolicy,
        ReconcileScanPage, Record, RunMeta, RunOutcome,
    };
    use bytes::Bytes;
    let (_dir, store) = temp_store();
    let run = RunMeta {
        run_id: "over".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy {
            domain: Some(ReconcileDomain::Snapshot),
            ..ReconcilePolicy::default()
        }),
    };
    let mut g = DurableGroup::create_with_run(
        Arc::clone(&store),
        cfg("over", 0, 8, 1),
        "s3",
        None,
        None,
        Some(run),
    )
    .unwrap();
    g.start().unwrap();
    let version = |tag: &str| {
        OrderingValue::new(vec![
            OrderingAtom::Bytes(b"X".to_vec()),
            OrderingAtom::Bytes(tag.as_bytes().to_vec()),
        ])
        .unwrap()
    };
    let record = |tag: &str| Record {
        ordering: version(tag),
        payload: Bytes::from_static(b"x"),
    };
    g.engine_mut().ingest(vec![record("1")]).unwrap();
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    let batch = g.assign_batch(&c).unwrap();
    g.ack(batch.id).unwrap();
    g.prepare_reconcile_scan().unwrap().unwrap();
    let (accepted, _) = g
        .apply_reconcile_page(ReconcileScanPage {
            records: vec![record("1"), record("2")],
            continuation: None,
            window_complete: true,
            below_window_hint: 0,
            band_counts: vec![],
        })
        .unwrap();
    assert_eq!(
        accepted, 1,
        "the new version of the frontier key is delivered once"
    );
    let batch = g.assign_batch(&c).unwrap();
    assert_eq!(batch.records[0].ordering, version("2"));
}

#[test]
fn snapshot_prune_keeps_rows_above_the_frontier() {
    use crate::core::{
        ConsumptionMode, GuaranteeProvenance, IdentityLedgerEntry, IdentityLedgerState,
        OrderingAtom, ReconcileDomain, ReconcilePolicy, ReconcileScanPage, Record, RunMeta,
        RunOutcome,
    };
    use bytes::Bytes;
    let (_dir, store) = temp_store();
    let gid = GroupId::new("prune").unwrap();
    let run = RunMeta {
        run_id: "prune".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy {
            domain: Some(ReconcileDomain::Snapshot),
            ..ReconcilePolicy::default()
        }),
    };
    let mut g = DurableGroup::create_with_run(
        Arc::clone(&store),
        cfg("prune", 0, 8, 1),
        "s3",
        None,
        None,
        Some(run),
    )
    .unwrap();
    g.start().unwrap();
    let key = |name: &[u8]| OrderingValue::new(vec![OrderingAtom::Bytes(name.to_vec())]).unwrap();
    g.engine_mut()
        .ingest(vec![Record {
            ordering: key(b"b"),
            payload: Bytes::from_static(b"b"),
        }])
        .unwrap();
    for name in [b"a".as_slice(), b"c".as_slice()] {
        store
            .put_identity_ledger(
                &gid,
                &IdentityLedgerEntry {
                    identity: key(name),
                    first_seen_epoch: 0,
                    last_seen_epoch: 0,
                    state: IdentityLedgerState::Acknowledged,
                    attempts: 1,
                },
            )
            .unwrap();
    }
    g.prepare_reconcile_scan().unwrap().unwrap();
    g.apply_reconcile_page(ReconcileScanPage {
        records: vec![
            Record {
                ordering: key(b"a"),
                payload: Bytes::from_static(b"a"),
            },
            Record {
                ordering: key(b"b"),
                payload: Bytes::from_static(b"b"),
            },
            Record {
                ordering: key(b"c"),
                payload: Bytes::from_static(b"c"),
            },
        ],
        continuation: None,
        window_complete: true,
        below_window_hint: 0,
        band_counts: vec![],
    })
    .unwrap();
    assert!(
        store
            .get_identity_ledger(&gid, &key(b"a"))
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .get_identity_ledger(&gid, &key(b"c"))
            .unwrap()
            .is_some()
    );
}

#[test]
fn quarantine_checkpoint_crash_leaves_neither() {
    let (dir, store) = temp_store();
    let gid = GroupId::new("qcrash").unwrap();
    let mut g = DurableGroup::create(Arc::clone(&store), cfg("qcrash", 3, 10, 1), "synthetic-u64")
        .unwrap()
        .with_crash_hook(abort_at(CrashPoint::BeforeTxnCommit));
    g.start().unwrap();
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    let batch = g.assign_batch(&c).unwrap();
    let err = g.nack_attempt(batch.id, None, true, "poison").unwrap_err();
    assert!(matches!(
        err,
        StoreError::SimulatedCrash(CrashPoint::BeforeTxnCommit)
    ));
    drop(g);
    drop(store);
    let store = reopen(&dir);
    assert!(store.list_quarantine(&gid).unwrap().is_empty());
    assert_eq!(store.load_checkpoint(&gid).unwrap(), None);
}

#[test]
fn restart_skips_quarantined_key() {
    let (dir, store) = temp_store();
    let gid = GroupId::new("qskip").unwrap();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("qskip", 3, 10, 1), "synthetic-u64").unwrap();
    g.start().unwrap();
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    let batch = g.assign_batch(&c).unwrap();
    g.nack_attempt(batch.id, None, true, "poison").unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(1)));
    drop(g);
    drop(store);
    let store = reopen(&dir);
    assert_eq!(store.list_quarantine(&gid).unwrap().len(), 1);
    let mut g = DurableGroup::open(Arc::clone(&store), &gid).unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    let next = g.assign_batch(&c).unwrap();
    assert_eq!(next.records[0].ordering, OrderingValue::single_u64(2));
}

#[test]
fn crash_after_ledger_schedule_replays_on_open() {
    use crate::core::{ReconcileScanPage, Record};
    use bytes::Bytes;
    let (dir, store) = temp_store();
    let gid = GroupId::new("replay").unwrap();
    let mut g = DurableGroup::create(
        Arc::clone(&store),
        cfg("replay", 100, 128, 10),
        "synthetic-u64",
    )
    .unwrap()
    .with_crash_hook(abort_at(CrashPoint::AfterLedgerSchedule));
    g.start().unwrap();
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    assert_eq!(g.poll_fetch().unwrap(), 100);
    while g.engine().buffer_len() > 0 || g.engine().inflight_len() > 0 {
        let batch = g.assign_batch(&c).unwrap();
        g.ack(batch.id).unwrap();
    }
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(100)));
    let err = g
        .apply_reconcile_page(ReconcileScanPage {
            records: vec![Record {
                ordering: OrderingValue::single_u64(15),
                payload: Bytes::from_static(b"late"),
            }],
            continuation: None,
            window_complete: true,
            below_window_hint: 0,
            band_counts: Vec::new(),
        })
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::SimulatedCrash(CrashPoint::AfterLedgerSchedule)
    ));
    let key = OrderingValue::single_u64(15);
    let row = store.get_identity_ledger(&gid, &key).unwrap().unwrap();
    assert_eq!(row.state, crate::core::IdentityLedgerState::Scheduled);
    drop(g);
    drop(store);
    let store = reopen(&dir);
    let mut g = DurableGroup::open(store, &gid).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(100)));
    g.join_consumer(c.clone()).unwrap();
    let batch = g.assign_batch(&c).unwrap();
    assert_eq!(batch.records[0].ordering, OrderingValue::single_u64(15));
    g.ack(batch.id).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(100)));
}

#[test]
fn redrive_resets_attempt_budget_and_replays() {
    let (_dir, store) = temp_store();
    let gid = GroupId::new("rd").unwrap();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("rd", 2, 8, 1), "synthetic-u64").unwrap();
    g.start().unwrap();
    g.engine_mut().set_max_delivery_attempts(3);
    g.engine_mut().set_retry_backoff(0, 1);
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    for _ in 0..3 {
        let batch = g.assign_batch(&c).unwrap();
        let _ = g.nack_attempt(batch.id, None, false, "").unwrap();
    }
    assert_eq!(store.list_quarantine(&gid).unwrap().len(), 1);
    let key = store.list_quarantine(&gid).unwrap()[0].identity.clone();
    assert!(
        g.redrive_with(&crate::core::identity_key(&key), true, "api")
            .unwrap()
            .redriven
    );
    assert_eq!(store.list_quarantine(&gid).unwrap().len(), 1);
    assert!(g.redrive(&crate::core::identity_key(&key)).unwrap());
    assert!(store.list_quarantine(&gid).unwrap().is_empty());
    let batch = g.assign_batch(&c).unwrap();
    assert_eq!(batch.records[0].ordering, OrderingValue::single_u64(1));
    assert!(matches!(
        g.nack_attempt(batch.id, None, false, "").unwrap(),
        crate::core::NackOutcome::Requeued { attempts: 1 }
    ));
    let batch = g.assign_batch(&c).unwrap();
    assert_eq!(batch.records[0].ordering, OrderingValue::single_u64(1));
    let cursor = g.committed_cursor().clone();
    assert!(matches!(
        g.ack(batch.id).unwrap(),
        crate::core::AckOutcome::Applied
    ));
    assert_eq!(g.committed_cursor(), &cursor);
}

#[test]
fn lease_timeout_persists_lease_expired_and_restart_skips() {
    use crate::core::{AttemptOutcome, QuarantineReason};
    let (dir, store) = temp_store();
    let gid = GroupId::new("lease").unwrap();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("lease", 1, 8, 1), "synthetic-u64").unwrap();
    g.start().unwrap();
    g.engine_mut().set_max_delivery_attempts(1);
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    let _batch = g.assign_batch(&c).unwrap();
    g.tick(std::time::Instant::now() + Duration::from_secs(120))
        .unwrap();
    let rows = store.list_quarantine(&gid).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].reason, QuarantineReason::LeaseExpired);
    assert_eq!(rows[0].history.len(), 1);
    assert_eq!(rows[0].history[0].outcome, AttemptOutcome::LeaseExpired);
    drop(g);
    drop(store);
    let store = reopen(&dir);
    let mut g = DurableGroup::open(store, &gid).unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    assert!(matches!(
        g.assign_batch(&c).unwrap_err(),
        StoreError::Core(crate::core::CoreError::NoWork)
    ));
}

#[test]
fn redrive_outside_the_source_requests_an_exact_fetch() {
    use crate::core::{IdentityLedgerState, QuarantineEntry, QuarantineReason, identity_key};
    let (_dir, store) = temp_store();
    let gid = GroupId::new("out").unwrap();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("out", 2, 8, 1), "synthetic-u64").unwrap();
    let key = OrderingValue::single_u64(99);
    store
        .put_quarantine(
            &gid,
            &QuarantineEntry {
                identity: key.clone(),
                reason: QuarantineReason::MaxAttempts,
                attempts: 4,
                quarantined_at_ms: 1,
                note: None,
                history: Vec::new(),
            },
        )
        .unwrap();
    let apply = g.redrive_with(&identity_key(&key), false, "store").unwrap();
    assert!(apply.redriven);
    assert_eq!(apply.fetch, Some(OrderingValue::single_u64(99)));
    let row = store.get_identity_ledger(&gid, &key).unwrap().unwrap();
    assert_eq!(row.state, IdentityLedgerState::Scheduled);
    assert_eq!(row.attempts, 0);
    // Quarantine stays until fetch_exact injects the record or records a miss.
    assert_eq!(store.list_quarantine(&gid).unwrap().len(), 1);
    assert_eq!(store.list_redrive_pending(&gid).unwrap().len(), 1);
}

#[test]
fn schema_v2_migrates_to_v3_preserving_cursor() {
    use crate::core::{GuaranteeProvenance, RunMeta, RunOutcome};
    use crate::store::types::CheckpointRecord;
    use ::redb::{Database, TableDefinition};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("diavasi.redb");
    {
        let _ = RedbStore::create(&path).unwrap();
    }
    {
        const META: TableDefinition<'_, &str, u32> = TableDefinition::new("meta");
        const GROUPS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("groups");
        const CHECKPOINTS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("checkpoints");
        let db = Database::open(&path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut meta = txn.open_table(META).unwrap();
            meta.insert("schema_version", 2u32).unwrap();
            let mut groups = txn.open_table(GROUPS).unwrap();
            let group = GroupRecord {
                config: cfg("v2g", 10, 8, 2),
                lifecycle: crate::core::GroupLifecycle::Stopped,
                next_batch_id: 4,
                ordering_contract: "synthetic-u64".into(),
                connection_id: None,
                source_spec: None,
                run: Some(RunMeta {
                    run_id: "kept".into(),
                    mode: ConsumptionMode::Monotonic,
                    provenance: GuaranteeProvenance::OperatorAsserted,
                    boundary: SourceBoundary::None,
                    fingerprint: "fp".into(),
                    outcome: RunOutcome::Active,
                    reconcile: None,
                }),
            };
            let bytes = serde_json::to_vec(&group).unwrap();
            groups.insert("v2g", bytes.as_slice()).unwrap();
            let mut checkpoints = txn.open_table(CHECKPOINTS).unwrap();
            let ck = CheckpointRecord {
                cursor: Some(OrderingValue::single_u64(7)),
                discovery_frontier: None,
            };
            let ck_bytes = serde_json::to_vec(&ck).unwrap();
            checkpoints.insert("v2g", ck_bytes.as_slice()).unwrap();
        }
        txn.commit().unwrap();
    }
    let store = RedbStore::open(&path).unwrap();
    assert_eq!(store.schema_version(), 5);
    let gid = GroupId::new("v2g").unwrap();
    let group = store.get_group(&gid).unwrap().unwrap();
    let run = group.run.expect("v2 run is kept");
    assert_eq!(run.mode, ConsumptionMode::Monotonic);
    assert_eq!(run.run_id, "kept");
    assert_eq!(
        store.load_checkpoint(&gid).unwrap(),
        Some(OrderingValue::single_u64(7))
    );
    let g = DurableGroup::open(Arc::new(store), &gid).unwrap();
    assert_eq!(g.committed_cursor(), &Some(OrderingValue::single_u64(7)));
    drop(g);

    // Tables already exist and the header is still v2: opening again finishes
    // the same migration. Table creation and the version bump commit together,
    // so a killed migration stays at schema 2 until the next open.
    {
        const META: TableDefinition<'_, &str, u32> = TableDefinition::new("meta");
        let db = Database::open(&path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut meta = txn.open_table(META).unwrap();
            meta.insert("schema_version", 2u32).unwrap();
        }
        txn.commit().unwrap();
    }
    let store = RedbStore::open(&path).unwrap();
    assert_eq!(store.schema_version(), 5);
    assert_eq!(
        store.load_checkpoint(&gid).unwrap(),
        Some(OrderingValue::single_u64(7))
    );
    store
        .put_identity_ledger(
            &gid,
            &crate::core::IdentityLedgerEntry {
                identity: OrderingValue::single_u64(7),
                first_seen_epoch: 1,
                last_seen_epoch: 1,
                state: crate::core::IdentityLedgerState::Acknowledged,
                attempts: 1,
            },
        )
        .unwrap();
    assert_eq!(store.count_identity_ledger(&gid).unwrap(), 1);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    #[test]
    fn late_band_positive_recount_only(baseline in 0u64..6, extra in 0u64..5) {
        use crate::core::{
            BandCount, ConsumptionMode, GuaranteeProvenance, ReconcilePolicy, ReconcileScanPage,
            Record, RunMeta, RunOutcome,
        };
        use bytes::Bytes;
        let (_dir, store) = temp_store();
        let run = RunMeta {
            run_id: "lp".into(),
            mode: ConsumptionMode::Reconciled,
            provenance: GuaranteeProvenance::RuntimeValidated,
            boundary: SourceBoundary::None,
            fingerprint: "fp".into(),
            outcome: RunOutcome::Active,
            reconcile: Some(ReconcilePolicy {
                lookback_keys: 2,
                ..ReconcilePolicy::default()
            }),
        };
        let mut g = DurableGroup::create_with_run(
            Arc::clone(&store),
            cfg("lp", 0, 32, 4),
            "synthetic-u64",
            None,
            None,
            Some(run),
        )
        .unwrap();
        g.start().unwrap();
        let row = |id| Record {
            ordering: OrderingValue::single_u64(id),
            payload: Bytes::from_static(b"x"),
        };
        g.engine_mut().ingest(vec![row(11), row(12)]).unwrap();
        prop_assert!(
            g.prepare_reconcile_scan()
                .unwrap()
                .unwrap()
                .bands
                .is_empty()
        );
        g.apply_reconcile_page(ReconcileScanPage {
            records: vec![],
            continuation: None,
            window_complete: true,
            below_window_hint: 0,
            band_counts: vec![],
        })
        .unwrap();
        g.engine_mut().ingest(vec![row(20), row(21)]).unwrap();
        let prepared = g.prepare_reconcile_scan().unwrap().unwrap();
        prop_assert_eq!(prepared.bands.len(), 1);
        let (lo, hi) = prepared.bands[0].clone();
        let page = |count| ReconcileScanPage {
            records: vec![],
            continuation: None,
            window_complete: true,
            below_window_hint: 0,
            band_counts: vec![BandCount {
                lo: lo.clone(),
                hi: hi.clone(),
                count,
            }],
        };
        let (_, late) = g.apply_reconcile_page(page(baseline)).unwrap();
        prop_assert_eq!(late, 0);
        let (_, late) = g.apply_reconcile_page(page(baseline + extra)).unwrap();
        prop_assert_eq!(late, extra);
        let (_, late) = g.apply_reconcile_page(page(0)).unwrap();
        prop_assert_eq!(late, 0);
        prop_assert_eq!(
            g.reconcile_epoch().unwrap().unwrap().late_beyond_window,
            extra
        );
    }
}

#[test]
fn source_missing_is_evidence_inside_the_scanned_span() {
    use crate::core::{
        ConsumptionMode, GuaranteeProvenance, IdentityLedgerEntry, IdentityLedgerState,
        ReconcileEpoch, ReconcilePolicy, ReconcileScanPage, Record, RunMeta, RunOutcome,
        SourceBoundary,
    };
    use bytes::Bytes;
    let (_dir, store) = temp_store();
    let gid = GroupId::new("miss").unwrap();
    let run = RunMeta {
        run_id: "r".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy {
            lookback_keys: 10,
            ..ReconcilePolicy::default()
        }),
    };
    let mut g = DurableGroup::create_with_run(
        Arc::clone(&store),
        cfg("miss", 0, 32, 4),
        "synthetic-u64",
        None,
        None,
        Some(run),
    )
    .unwrap();
    g.start().unwrap();
    store
        .put_reconcile_epoch(
            &gid,
            &ReconcileEpoch {
                epoch_id: 1,
                window_lo: Some(OrderingValue::single_u64(1)),
                window_hi: Some(OrderingValue::single_u64(10)),
                continuation: None,
                completed: false,
                ..ReconcileEpoch::default()
            },
        )
        .unwrap();
    for (id, state) in [
        (2, IdentityLedgerState::Scheduled),
        (5, IdentityLedgerState::Acknowledged),
        (99, IdentityLedgerState::Scheduled),
    ] {
        store
            .put_identity_ledger(
                &gid,
                &IdentityLedgerEntry {
                    identity: OrderingValue::single_u64(id),
                    first_seen_epoch: 1,
                    last_seen_epoch: 1,
                    state,
                    attempts: 1,
                },
            )
            .unwrap();
    }
    g.apply_reconcile_page(ReconcileScanPage {
        records: vec![
            Record {
                ordering: OrderingValue::single_u64(1),
                payload: Bytes::from_static(b"a"),
            },
            Record {
                ordering: OrderingValue::single_u64(10),
                payload: Bytes::from_static(b"b"),
            },
        ],
        continuation: None,
        window_complete: true,
        below_window_hint: 0,
        band_counts: Vec::new(),
    })
    .unwrap();
    let epoch = g.reconcile_epoch().unwrap().unwrap();
    assert_eq!(epoch.source_missing, 2);
    for id in [2, 5] {
        let row = store
            .get_identity_ledger(&gid, &OrderingValue::single_u64(id))
            .unwrap()
            .unwrap();
        assert_eq!(row.state, IdentityLedgerState::SourceMissing);
    }
    let outside = store
        .get_identity_ledger(&gid, &OrderingValue::single_u64(99))
        .unwrap()
        .unwrap();
    assert_eq!(outside.state, IdentityLedgerState::Scheduled);
    assert!(store.list_quarantine(&gid).unwrap().is_empty());
}

#[test]
fn stopped_redrive_writes_pending_and_start_clears_it() {
    use crate::core::{IdentityLedgerState, identity_key};
    let (_dir, store) = temp_store();
    let gid = GroupId::new("pend").unwrap();
    let mut g =
        DurableGroup::create(Arc::clone(&store), cfg("pend", 2, 8, 1), "synthetic-u64").unwrap();
    g.start().unwrap();
    g.engine_mut().set_max_delivery_attempts(1);
    let c = ConsumerId::new("c").unwrap();
    g.join_consumer(c.clone()).unwrap();
    g.poll_fetch().unwrap();
    let batch = g.assign_batch(&c).unwrap();
    g.nack_attempt(batch.id, None, true, "poison").unwrap();
    drop(g);
    let identity = OrderingValue::single_u64(1);
    assert!(
        DurableGroup::queue_stopped_redrive(
            store.as_ref(),
            &gid,
            &identity_key(&identity),
            true,
            "api"
        )
        .unwrap()
    );
    assert_eq!(store.list_quarantine(&gid).unwrap().len(), 1);
    assert!(
        DurableGroup::queue_stopped_redrive(
            store.as_ref(),
            &gid,
            &identity_key(&identity),
            false,
            "api"
        )
        .unwrap()
    );
    assert!(store.list_quarantine(&gid).unwrap().is_empty());
    assert_eq!(store.list_redrive_pending(&gid).unwrap().len(), 1);
    let row = store.get_identity_ledger(&gid, &identity).unwrap().unwrap();
    assert_eq!(row.state, IdentityLedgerState::Scheduled);
    assert_eq!(row.attempts, 0);
    let mut g = DurableGroup::open(Arc::clone(&store), &gid).unwrap();
    g.clear_redrive_pending().unwrap();
    assert!(store.list_redrive_pending(&gid).unwrap().is_empty());
    g.join_consumer(c.clone()).unwrap();
    let batch = g.assign_batch(&c).unwrap();
    assert_eq!(batch.records[0].ordering, identity);
}

/// Schema version and whether `identity_ledger` exists. One open: a second
/// `Database::open` in this process fails while the first file lock is held.
fn v2_file_facts(path: &std::path::Path) -> (u32, bool) {
    use ::redb::{Database, TableDefinition};
    const META: TableDefinition<'_, &str, u32> = TableDefinition::new("meta");
    const LEDGER: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("identity_ledger");
    let db = Database::open(path).unwrap();
    let txn = db.begin_read().unwrap();
    let version = {
        let meta = txn.open_table(META).unwrap();
        let guard = meta.get("schema_version").unwrap().unwrap();
        guard.value()
    };
    let ledger = match txn.open_table(LEDGER) {
        Ok(_) => true,
        Err(::redb::TableError::TableDoesNotExist(_)) => false,
        Err(err) => panic!("{err}"),
    };
    drop(txn);
    drop(db);
    (version, ledger)
}

fn git_output(workspace: &std::path::Path, args: &[std::ffi::OsString]) -> std::process::Output {
    std::process::Command::new("git")
        .args(args)
        .current_dir(workspace)
        .output()
        .unwrap_or_else(|err| panic!("git {args:?}: {err}"))
}

/// A GitHub Actions checkout is shallow and has no tags. Fetch `tag` when
/// this clone does not already have it.
///
/// The v0.14 and v0.15 probes run in parallel. A shallow fetch takes
/// `.git/shallow.lock`, so the two fetches have to take turns.
fn ensure_tag_worktree(workspace: &std::path::Path, src: &std::path::Path, tag: &str) {
    static GIT: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _git = GIT.lock().unwrap_or_else(|err| err.into_inner());
    if src.join("Cargo.toml").is_file() {
        return;
    }
    // A leftover directory from an interrupted checkout has no Cargo.toml.
    // `git worktree add` refuses a non-empty path.
    if src.exists() {
        let _ = git_output(
            workspace,
            &[
                "worktree".into(),
                "remove".into(),
                "--force".into(),
                src.as_os_str().to_os_string(),
            ],
        );
        if src.exists() {
            std::fs::remove_dir_all(src).unwrap_or_else(|err| {
                panic!("removing {}: {err}", src.display());
            });
        }
        let _ = git_output(workspace, &["worktree".into(), "prune".into()]);
    }
    let have = git_output(
        workspace,
        &[
            "rev-parse".into(),
            "--verify".into(),
            "--quiet".into(),
            format!("{tag}^{{commit}}").into(),
        ],
    );
    if !have.status.success() {
        let fetch = git_output(
            workspace,
            &[
                "fetch".into(),
                "--depth".into(),
                "1".into(),
                "origin".into(),
                format!("refs/tags/{tag}:refs/tags/{tag}").into(),
            ],
        );
        assert!(
            fetch.status.success(),
            "git fetch origin tag {tag} failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&fetch.stdout),
            String::from_utf8_lossy(&fetch.stderr)
        );
    }
    let add = git_output(
        workspace,
        &[
            "worktree".into(),
            "add".into(),
            "--detach".into(),
            src.as_os_str().to_os_string(),
            tag.into(),
        ],
    );
    assert!(
        add.status.success(),
        "git worktree add {tag} failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&add.stdout),
        String::from_utf8_lossy(&add.stderr)
    );
}

fn v014_probe() -> std::path::PathBuf {
    use std::process::Command;
    use std::sync::OnceLock;
    static BIN: OnceLock<std::path::PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let src = std::env::temp_dir().join("diavasi-v0.14.0-src");
        ensure_tag_worktree(workspace, &src, "v0.14.0");
        let example = src.join("crates/diavasi-core/examples/v014_probe.rs");
        std::fs::create_dir_all(example.parent().unwrap()).unwrap();
        std::fs::write(&example, include_str!("../../tests/fixtures/v014_probe.rs")).unwrap();
        let build = Command::new("cargo")
            .args(["build", "-p", "diavasi-core", "--example", "v014_probe"])
            .current_dir(&src)
            .env("RUSTUP_TOOLCHAIN", "1.97.1")
            .output()
            .expect("cargo build v0.14 probe");
        assert!(
            build.status.success(),
            "v0.14 probe build failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&build.stdout),
            String::from_utf8_lossy(&build.stderr)
        );
        let bin = src.join("target/debug/examples/v014_probe");
        assert!(bin.is_file(), "missing {}", bin.display());
        bin
    })
    .clone()
}

fn run_probe(cmd: &str, path: &std::path::Path) -> std::process::Output {
    std::process::Command::new(v014_probe())
        .arg(cmd)
        .arg(path)
        .output()
        .expect("run v0.14 probe")
}

/// A store written by the v0.14.0 library migrates to schema 4
/// with its cursor and run kept. A crash after the new tables are opened and
/// before `schema_version` is written leaves schema 2, which that same v0.14
/// binary still opens. The v0.14 binary refuses a schema 4 file.
#[test]
fn v014_binary_migrates_and_fails_closed_on_schema_3() {
    use crate::core::{ConsumptionMode, RunOutcome};
    use crate::store::arm_migration_crash;
    let probe_dir = tempfile::tempdir().unwrap();
    let v2_path = probe_dir.path().join("from-v014.redb");
    let wrote = run_probe("write-v2", &v2_path);
    assert!(
        wrote.status.success(),
        "write-v2\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&wrote.stdout),
        String::from_utf8_lossy(&wrote.stderr)
    );
    assert_eq!(v2_file_facts(&v2_path), (2, false));

    arm_migration_crash();
    let interrupted = match RedbStore::open(&v2_path) {
        Err(err) => err,
        Ok(_) => panic!("expected the migration to abort before commit"),
    };
    assert!(
        matches!(
            interrupted,
            StoreError::SimulatedCrash(crate::store::CrashPoint::BeforeTxnCommit)
        ),
        "{interrupted:?}"
    );
    assert_eq!(
        v2_file_facts(&v2_path),
        (2, false),
        "an uncommitted migration must not leave the new tables"
    );
    let still_v2 = run_probe("open", &v2_path);
    assert!(
        still_v2.status.success(),
        "v0.14 should still open the interrupted file\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&still_v2.stdout),
        String::from_utf8_lossy(&still_v2.stderr)
    );
    assert!(
        String::from_utf8_lossy(&still_v2.stdout).contains("opened schema 2"),
        "{}",
        String::from_utf8_lossy(&still_v2.stdout)
    );

    let store = RedbStore::open(&v2_path).unwrap();
    let gid = GroupId::new("v2g").unwrap();
    assert_eq!(store.schema_version(), 5);
    assert_eq!(store.count_identity_ledger(&gid).unwrap(), 0);
    let group = store.get_group(&gid).unwrap().unwrap();
    let run = group.run.expect("v0.14 run meta");
    assert_eq!(run.run_id, "legacy-v2g");
    assert_eq!(run.mode, ConsumptionMode::BestEffort);
    assert_eq!(run.outcome, RunOutcome::Active);
    assert!(run.reconcile.is_none());
    assert_eq!(
        store.load_checkpoint(&gid).unwrap(),
        Some(OrderingValue::single_u64(7))
    );
    assert_eq!(group.next_batch_id, 8);
    let opened = DurableGroup::open(Arc::new(store), &gid).unwrap();
    assert_eq!(
        opened.committed_cursor(),
        &Some(OrderingValue::single_u64(7))
    );
    drop(opened);

    let schema3 = probe_dir.path().join("schema3.redb");
    drop(RedbStore::create(&schema3).unwrap());
    let refused = run_probe("open", &schema3);
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    let err = String::from_utf8_lossy(&refused.stderr);
    assert!(
        err.contains("schema version mismatch: found 5, supported 2"),
        "{err}"
    );
}

fn v015_probe() -> std::path::PathBuf {
    use std::process::Command;
    use std::sync::OnceLock;
    static BIN: OnceLock<std::path::PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let src = std::env::temp_dir().join("diavasi-v0.15.0-src");
        ensure_tag_worktree(workspace, &src, "v0.15.0");
        let example = src.join("crates/diavasi-core/examples/v015_probe.rs");
        std::fs::create_dir_all(example.parent().unwrap()).unwrap();
        std::fs::write(&example, include_str!("../../tests/fixtures/v015_probe.rs")).unwrap();
        let build = Command::new("cargo")
            .args(["build", "-p", "diavasi-core", "--example", "v015_probe"])
            .current_dir(&src)
            .env("RUSTUP_TOOLCHAIN", "1.97.1")
            .output()
            .expect("cargo build v0.15 probe");
        assert!(
            build.status.success(),
            "v0.15 probe build failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&build.stdout),
            String::from_utf8_lossy(&build.stderr)
        );
        let bin = src.join("target/debug/examples/v015_probe");
        assert!(bin.is_file(), "missing {}", bin.display());
        bin
    })
    .clone()
}

fn v016_probe() -> std::path::PathBuf {
    use std::process::Command;
    use std::sync::OnceLock;
    static BIN: OnceLock<std::path::PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let src = std::env::temp_dir().join("diavasi-v0.16.0-src");
        ensure_tag_worktree(workspace, &src, "v0.16.0");
        let example = src.join("crates/diavasi-core/examples/v016_probe.rs");
        std::fs::create_dir_all(example.parent().unwrap()).unwrap();
        std::fs::write(&example, include_str!("../../tests/fixtures/v016_probe.rs")).unwrap();
        let build = Command::new("cargo")
            .args(["build", "-p", "diavasi-core", "--example", "v016_probe"])
            .current_dir(&src)
            .env("RUSTUP_TOOLCHAIN", "1.97.1")
            .output()
            .expect("cargo build v0.16 probe");
        assert!(
            build.status.success(),
            "v0.16 probe build failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&build.stdout),
            String::from_utf8_lossy(&build.stderr)
        );
        let bin = src.join("target/debug/examples/v016_probe");
        assert!(bin.is_file(), "missing {}", bin.display());
        bin
    })
    .clone()
}

fn run_v016(cmd: &str, path: &std::path::Path) -> std::process::Output {
    std::process::Command::new(v016_probe())
        .arg(cmd)
        .arg(path)
        .output()
        .expect("run v0.16 probe")
}

/// A store written by tag v0.16.0 migrates to schema 5. The epoch is seeded
/// into history with its times absent. A crash before the version write leaves
/// schema 4. The v0.16.0 binary refuses schema 5. A store that never
/// reconciled gains the empty history table and nothing else.
#[test]
fn v016_binary_migrates_and_fails_closed_on_schema_5() {
    use crate::store::arm_migration_crash;
    let probe_dir = tempfile::tempdir().unwrap();
    let path = probe_dir.path().join("from-v016.redb");
    let wrote = run_v016("write", &path);
    assert!(
        wrote.status.success(),
        "write\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&wrote.stdout),
        String::from_utf8_lossy(&wrote.stderr)
    );
    assert_eq!(v2_file_facts(&path).0, 4);

    arm_migration_crash();
    let interrupted = match RedbStore::open(&path) {
        Err(err) => err,
        Ok(_) => panic!("expected the migration to abort before commit"),
    };
    assert!(
        matches!(interrupted, StoreError::SimulatedCrash(_)),
        "{interrupted:?}"
    );
    assert_eq!(v2_file_facts(&path).0, 4);
    let still = run_v016("open", &path);
    assert!(
        still.status.success(),
        "v0.16 should still open the interrupted file\n{}",
        String::from_utf8_lossy(&still.stderr)
    );

    let store = RedbStore::open(&path).unwrap();
    let gid = GroupId::new("v16g").unwrap();
    assert_eq!(store.schema_version(), 5);
    let epoch = store.get_reconcile_epoch(&gid).unwrap().unwrap();
    assert_eq!(epoch.epoch_id, 3);
    assert!(epoch.started_ms.is_none());
    let (history, _) = store.list_reconcile_history(&gid, None, 10, false).unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].epoch_id, 3);
    assert!(history[0].started_ms.is_none());
    assert_eq!(history[0].rediscovered, 2);
    drop(store);

    let plain_path = probe_dir.path().join("plain.redb");
    let plain = run_v016("write-plain", &plain_path);
    assert!(
        plain.status.success(),
        "{}",
        String::from_utf8_lossy(&plain.stderr)
    );
    let plain_store = RedbStore::open(&plain_path).unwrap();
    assert_eq!(plain_store.schema_version(), 5);
    let gid = GroupId::new("v16g").unwrap();
    assert!(plain_store.get_reconcile_epoch(&gid).unwrap().is_none());
    assert!(
        plain_store
            .list_reconcile_history(&gid, None, 10, false)
            .unwrap()
            .0
            .is_empty()
    );
    drop(plain_store);

    let schema5 = probe_dir.path().join("schema5.redb");
    drop(RedbStore::create(&schema5).unwrap());
    let refused = run_v016("open", &schema5);
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    let err = String::from_utf8_lossy(&refused.stderr);
    assert!(
        err.contains("schema version mismatch: found 5, supported 4"),
        "{err}"
    );
}

fn run_v015(cmd: &str, path: &std::path::Path) -> std::process::Output {
    std::process::Command::new(v015_probe())
        .arg(cmd)
        .arg(path)
        .output()
        .expect("run v0.15 probe")
}

/// A store written by tag v0.15.0 migrates to schema 4. Ledger, quarantine,
/// and epoch fields survive. A crash before the version write leaves schema 3.
/// The v0.15.0 binary refuses schema 4.
#[test]
fn v015_binary_migrates_and_fails_closed_on_schema_4() {
    use crate::core::{IdentityLedgerState, QuarantineReason};
    use crate::store::arm_migration_crash;
    let probe_dir = tempfile::tempdir().unwrap();
    let path = probe_dir.path().join("from-v015.redb");
    let wrote = run_v015("write", &path);
    assert!(
        wrote.status.success(),
        "write\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&wrote.stdout),
        String::from_utf8_lossy(&wrote.stderr)
    );
    assert_eq!(v2_file_facts(&path).0, 3);

    arm_migration_crash();
    let interrupted = match RedbStore::open(&path) {
        Err(err) => err,
        Ok(_) => panic!("expected the migration to abort before commit"),
    };
    assert!(
        matches!(
            interrupted,
            StoreError::SimulatedCrash(crate::store::CrashPoint::BeforeTxnCommit)
        ),
        "{interrupted:?}"
    );
    assert_eq!(
        v2_file_facts(&path).0,
        3,
        "an uncommitted migration stays on schema 3"
    );
    let still = run_v015("open", &path);
    assert!(
        still.status.success(),
        "v0.15 should still open the interrupted file\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&still.stdout),
        String::from_utf8_lossy(&still.stderr)
    );

    let store = RedbStore::open(&path).unwrap();
    let gid = GroupId::new("v15g").unwrap();
    assert_eq!(store.schema_version(), 5);
    assert_eq!(
        store.load_checkpoint(&gid).unwrap(),
        Some(OrderingValue::single_u64(4))
    );
    let ledger = store
        .get_identity_ledger(&gid, &OrderingValue::single_u64(9))
        .unwrap()
        .expect("ledger row");
    assert_eq!(ledger.first_seen_epoch, 1);
    assert_eq!(ledger.last_seen_epoch, 2);
    assert_eq!(ledger.state, IdentityLedgerState::Acknowledged);
    assert_eq!(ledger.attempts, 1);
    let quarantine = store.list_quarantine(&gid).unwrap();
    assert_eq!(quarantine.len(), 1);
    assert_eq!(quarantine[0].identity, OrderingValue::single_u64(3));
    assert_eq!(quarantine[0].reason, QuarantineReason::PoisonNack);
    assert_eq!(quarantine[0].attempts, 2);
    assert_eq!(quarantine[0].quarantined_at_ms, 42);
    assert_eq!(quarantine[0].note.as_deref(), Some("probe"));
    assert!(quarantine[0].history.is_empty());
    let epoch = store.get_reconcile_epoch(&gid).unwrap().unwrap();
    assert_eq!(epoch.epoch_id, 2);
    assert_eq!(epoch.window_lo, Some(OrderingValue::single_u64(6)));
    assert_eq!(epoch.window_hi, Some(OrderingValue::single_u64(10)));
    assert_eq!(epoch.continuation, Some(OrderingValue::single_u64(8)));
    assert!(!epoch.completed);
    assert_eq!(epoch.rediscovered, 1);
    assert_eq!(epoch.late_beyond_window, 2);
    assert_eq!(epoch.ledger_rows, 0);
    drop(store);

    let schema4 = probe_dir.path().join("schema4.redb");
    drop(RedbStore::create(&schema4).unwrap());
    let refused = run_v015("open", &schema4);
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    let err = String::from_utf8_lossy(&refused.stderr);
    assert!(
        err.contains("schema version mismatch: found 5, supported 3"),
        "{err}"
    );
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RefBand {
    lo: u64,
    hi: u64,
    count: Option<u64>,
    epochs_left: u32,
}

struct RefModel {
    table: std::collections::BTreeSet<u64>,
    bands: Vec<RefBand>,
    window_lo: Option<u64>,
    epoch_id: u64,
    late: u64,
    dropped: u64,
    watch: u32,
}

impl RefModel {
    fn on_new_epoch(&mut self, new_lo: u64) {
        let mut kept = Vec::new();
        for mut band in self.bands.drain(..) {
            if band.epochs_left <= 1 {
                self.dropped = self.dropped.saturating_add(1);
            } else {
                band.epochs_left -= 1;
                kept.push(band);
            }
        }
        self.bands = kept;
        if let Some(old) = self.window_lo {
            if old < new_lo {
                self.bands.push(RefBand {
                    lo: old,
                    hi: new_lo,
                    count: None,
                    epochs_left: self.watch,
                });
            }
        }
        self.window_lo = Some(new_lo);
    }

    fn apply_counts(&mut self) -> u64 {
        let mut delta = 0u64;
        for band in &mut self.bands {
            let count = self.table.range(band.lo..band.hi).count() as u64;
            if let Some(previous) = band.count {
                if count > previous {
                    delta = delta.saturating_add(count - previous);
                }
            }
            band.count = Some(count);
        }
        self.late = self.late.saturating_add(delta);
        delta
    }
}

fn key_u64(value: &OrderingValue) -> Option<u64> {
    match value.atoms() {
        [crate::core::OrderingAtom::U64(id)] => Some(*id),
        _ => None,
    }
}

fn note_cursor(
    group: &DurableGroup<RedbStore>,
    last: &mut Option<OrderingValue>,
) -> Result<(), TestCaseError> {
    let current = group.committed_cursor().clone();
    if let (Some(prev), Some(current)) = (last.as_ref(), current.as_ref()) {
        prop_assert!(current >= prev, "committed moved backward");
    }
    if current.is_some() {
        *last = current;
    }
    Ok(())
}

fn remember_delivered(batch: &crate::core::Batch, delivered: &mut std::collections::BTreeSet<u64>) {
    for record in &batch.records {
        if let Some(id) = key_u64(&record.ordering) {
            if id >= 1 {
                delivered.insert(id);
            }
        }
    }
}

/// One completed reconcile epoch. Band counts come from `model.table`.
fn scan_epoch(
    group: &mut DurableGroup<RedbStore>,
    model: &mut RefModel,
    extra: Vec<crate::core::Record>,
) -> Result<bool, TestCaseError> {
    use crate::core::{BandCount, ReconcileScanPage};
    let before = model.epoch_id;
    let prepared = group.prepare_reconcile_scan().unwrap();
    if prepared.is_none() {
        return Ok(false);
    }
    let epoch = group.reconcile_epoch().unwrap().unwrap();
    if epoch.epoch_id != before {
        let lo = key_u64(epoch.window_lo.as_ref().unwrap()).unwrap();
        model.on_new_epoch(lo);
        model.epoch_id = epoch.epoch_id;
    }
    let got: Vec<_> = epoch
        .bands
        .iter()
        .map(|band| {
            (
                key_u64(&band.lo).unwrap(),
                key_u64(&band.hi).unwrap(),
                band.count,
                band.epochs_left,
            )
        })
        .collect();
    let want: Vec<_> = model
        .bands
        .iter()
        .map(|band| (band.lo, band.hi, band.count, band.epochs_left))
        .collect();
    prop_assert_eq!(got, want);
    prop_assert_eq!(epoch.dropped_bands, model.dropped);
    let delta = model.apply_counts();
    let counts: Vec<BandCount> = model
        .bands
        .iter()
        .map(|band| BandCount {
            lo: OrderingValue::single_u64(band.lo),
            hi: OrderingValue::single_u64(band.hi),
            count: band.count.unwrap(),
        })
        .collect();
    let (_accepted, late) = group
        .apply_reconcile_page(ReconcileScanPage {
            records: extra,
            continuation: None,
            window_complete: true,
            below_window_hint: 0,
            band_counts: counts,
        })
        .unwrap();
    prop_assert_eq!(late, delta);
    let epoch = group.reconcile_epoch().unwrap().unwrap();
    prop_assert_eq!(epoch.late_beyond_window, model.late);
    prop_assert_eq!(epoch.dropped_bands, model.dropped);
    Ok(true)
}

fn ack_one(
    group: &mut DurableGroup<RedbStore>,
    consumer: &ConsumerId,
    delivered: &mut std::collections::BTreeSet<u64>,
) -> bool {
    match group.assign_batch(consumer) {
        Ok(batch) => {
            remember_delivered(&batch, delivered);
            group.ack(batch.id).unwrap();
            true
        }
        Err(StoreError::Core(CoreError::NoWork)) => false,
        Err(err) => panic!("{err}"),
    }
}

/// Insert one row into a watched band and recount it before the band expires.
fn report_one_late_key(
    group: &mut DurableGroup<RedbStore>,
    model: &mut RefModel,
    consumer: &ConsumerId,
    delivered: &mut std::collections::BTreeSet<u64>,
    last: &mut Option<OrderingValue>,
    total: u64,
) -> Result<bool, TestCaseError> {
    for _ in 0..(total as usize + 8) {
        if group.engine().fetched_cursor().is_none() && group.poll_fetch().unwrap() == 0 {
            let _ = ack_one(group, consumer, delivered);
            let _ = group.tick(std::time::Instant::now() + Duration::from_secs(120));
        }
        if let Some((lo, hi)) = model.bands.iter().find_map(|band| {
            if band.count.is_some() && band.epochs_left >= 2 {
                Some((band.lo, band.hi))
            } else {
                None
            }
        }) {
            if let Some(key) = (lo..hi).find(|key| !model.table.contains(key)) {
                model.table.insert(key);
                let before = model.late;
                if !scan_epoch(group, model, Vec::new())? {
                    model.table.remove(&key);
                    continue;
                }
                prop_assert_eq!(model.late, before + 1);
                prop_assert!(
                    model
                        .bands
                        .iter()
                        .any(|band| band.lo == lo && band.hi == hi),
                    "late key {key} was recounted after its band expired"
                );
                note_cursor(group, last)?;
                return Ok(true);
            }
        }
        if group.poll_fetch().unwrap() == 0 {
            let _ = ack_one(group, consumer, delivered);
            let _ = group.tick(std::time::Instant::now() + Duration::from_secs(120));
        }
        let _ = scan_epoch(group, model, Vec::new())?;
        note_cursor(group, last)?;
    }
    Ok(false)
}

#[derive(Debug, Clone)]
enum ModelStep {
    Fetch,
    Ack,
    Nack,
    Timeout,
    Crash,
    Late,
}

fn arb_model_step() -> impl Strategy<Value = ModelStep> {
    prop_oneof![
        Just(ModelStep::Fetch),
        Just(ModelStep::Ack),
        Just(ModelStep::Nack),
        Just(ModelStep::Timeout),
        Just(ModelStep::Crash),
        Just(ModelStep::Late),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    /// Reference model for review T-3. Forward keys `1..=total` are delivered,
    /// the committed cursor never decreases, and a row inserted into a watched
    /// band is reported on the next recount while that band is still inside
    /// `late_watch_epochs`.
    #[test]
    fn reconcile_reference_model_reports_late_keys_within_watch(
        total in 6u64..12,
        lookback in 2u64..5,
        watch in 2u32..5,
        steps in prop::collection::vec(arb_model_step(), 6..18),
    ) {
        use crate::core::{
            ConsumptionMode, GuaranteeProvenance, ReconcilePolicy, Record, RunMeta, RunOutcome,
        };
        use bytes::Bytes;
        let (dir, mut store) = temp_store();
        let run = RunMeta {
            run_id: "ref".into(),
            mode: ConsumptionMode::Reconciled,
            provenance: GuaranteeProvenance::RuntimeValidated,
            boundary: SourceBoundary::None,
            fingerprint: "fp".into(),
            outcome: RunOutcome::Active,
            reconcile: Some(ReconcilePolicy {
                lookback_keys: lookback,
                late_watch_epochs: watch,
                ..ReconcilePolicy::default()
            }),
        };
        let mut group = DurableGroup::create_with_run(
            Arc::clone(&store),
            cfg("ref", total, 8, 1),
            "synthetic-u64",
            None,
            None,
            Some(run),
        )
        .unwrap();
        group.start().unwrap();
        group.engine_mut().set_retry_backoff(0, 1);
        group.engine_mut().set_max_delivery_attempts(1_000);
        let consumer = ConsumerId::new("c").unwrap();
        group.join_consumer(consumer.clone()).unwrap();
        let mut model = RefModel {
            table: std::collections::BTreeSet::new(),
            bands: Vec::new(),
            window_lo: None,
            epoch_id: 0,
            late: 0,
            dropped: 0,
            watch,
        };
        let mut delivered = std::collections::BTreeSet::new();
        let mut last_committed = None;

        // Frontier 1 with lookback >= 2 keeps key 0 inside the window.
        group
            .engine_mut()
            .ingest(vec![Record {
                ordering: OrderingValue::single_u64(1),
                payload: Bytes::from_static(b"f"),
            }])
            .unwrap();
        let scanned = scan_epoch(
            &mut group,
            &mut model,
            vec![Record {
                ordering: OrderingValue::single_u64(0),
                payload: Bytes::from_static(b"in"),
            }],
        )?;
        prop_assert!(scanned);
        let batch = group.assign_batch(&consumer).unwrap();
        prop_assert_eq!(
            &batch.records[0].ordering,
            &OrderingValue::single_u64(0)
        );
        group.ack(batch.id).unwrap();
        prop_assert!(group.committed_cursor().is_none());

        for step in steps {
            match step {
                ModelStep::Fetch => {
                    let _ = group.poll_fetch().unwrap();
                }
                ModelStep::Ack => {
                    let _ = ack_one(&mut group, &consumer, &mut delivered);
                }
                ModelStep::Nack => {
                    if let Ok(batch) = group.assign_batch(&consumer) {
                        remember_delivered(&batch, &mut delivered);
                        group.nack_attempt(batch.id, None, false, "retry").unwrap();
                    }
                }
                ModelStep::Timeout => {
                    group
                        .tick(std::time::Instant::now() + Duration::from_secs(120))
                        .unwrap();
                }
                ModelStep::Crash => {
                    let committed = group.committed_cursor().clone();
                    let gid = group.group_id().clone();
                    drop(group);
                    drop(store);
                    store = reopen(&dir);
                    group = DurableGroup::open(Arc::clone(&store), &gid).unwrap();
                    group.engine_mut().set_retry_backoff(0, 1);
                    group.engine_mut().set_max_delivery_attempts(1_000);
                    group.join_consumer(consumer.clone()).unwrap();
                    prop_assert_eq!(group.committed_cursor(), &committed);
                }
                ModelStep::Late => {
                    let _ = report_one_late_key(
                        &mut group,
                        &mut model,
                        &consumer,
                        &mut delivered,
                        &mut last_committed,
                        total,
                    )?;
                }
            }
            note_cursor(&group, &mut last_committed)?;
        }

        let reported = report_one_late_key(
            &mut group,
            &mut model,
            &consumer,
            &mut delivered,
            &mut last_committed,
            total,
        )?;
        prop_assert!(
            model.late >= 1,
            "late keys were not reported inside late_watch_epochs (chase succeeded: {reported})"
        );

        for _ in 0..(total * 6 + 8) {
            let _ = group.poll_fetch().unwrap();
            let _ = group.tick(std::time::Instant::now() + Duration::from_secs(120));
            if !ack_one(&mut group, &consumer, &mut delivered)
                && group.engine().buffer_len() == 0
                && group.engine().inflight_len() == 0
                && group.poll_fetch().unwrap() == 0
            {
                break;
            }
            note_cursor(&group, &mut last_committed)?;
        }
        for id in 1..=total {
            prop_assert!(delivered.contains(&id), "key {id} was never delivered");
        }
        prop_assert_eq!(
            group.committed_cursor(),
            &Some(OrderingValue::single_u64(total))
        );
    }
}

fn blank_epoch(id: u64) -> crate::core::ReconcileEpoch {
    crate::core::ReconcileEpoch {
        epoch_id: id,
        window_hi: None,
        window_lo: None,
        continuation: None,
        completed: false,
        rediscovered: id,
        late_beyond_window: 0,
        bands: Vec::new(),
        dropped_bands: 0,
        ledger_rows: 0,
        quota_exhausted: false,
        source_missing: 0,
        snapshot_frontier: None,
        started_ms: None,
        finished_ms: None,
        scanned: 0,
    }
}

#[test]
fn epoch_history_is_capped_and_shares_the_epoch_transaction() {
    use crate::store::arm_epoch_crash;
    let (_dir, store) = temp_store();
    let gid = GroupId::new("hist").unwrap();
    let mut epoch = blank_epoch(1);
    epoch.scanned = 7;
    epoch.started_ms = Some(10);
    store.put_reconcile_epoch(&gid, &epoch).unwrap();
    let first = store
        .list_reconcile_history(&gid, None, 50, false)
        .unwrap()
        .0;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].started_ms, Some(10));
    store.put_reconcile_epoch(&gid, &blank_epoch(1)).unwrap();
    let again = store.get_reconcile_epoch(&gid).unwrap().unwrap();
    assert_eq!(again.started_ms, None);
    assert_eq!(again.scanned, 0);
    assert_eq!(
        store
            .list_reconcile_history(&gid, None, 50, false)
            .unwrap()
            .0
            .len(),
        1
    );

    arm_epoch_crash();
    let crashed = store
        .put_reconcile_epoch(&gid, &blank_epoch(2))
        .unwrap_err();
    assert!(
        matches!(crashed, StoreError::SimulatedCrash(_)),
        "{crashed:?}"
    );
    assert_eq!(
        store.get_reconcile_epoch(&gid).unwrap().unwrap().epoch_id,
        1
    );
    assert_eq!(
        store
            .list_reconcile_history(&gid, None, 50, false)
            .unwrap()
            .0
            .len(),
        1
    );

    for id in 2..=51 {
        store.put_reconcile_epoch(&gid, &blank_epoch(id)).unwrap();
    }
    let (history, _) = store
        .list_reconcile_history(&gid, None, 100, false)
        .unwrap();
    assert_eq!(history.len(), 50);
    assert_eq!(history[0].epoch_id, 2);
    assert_eq!(history.last().unwrap().epoch_id, 51);
}

#[test]
fn quarantine_count_does_not_decode_and_pages_opaque_keys() {
    use crate::core::{OrderingAtom, QuarantineEntry, QuarantineReason};
    let (_dir, store) = temp_store();
    let gid = GroupId::new("q").unwrap();
    let nul = OrderingValue::new(vec![OrderingAtom::Bytes(b"a\0b".to_vec())]).unwrap();
    let other = OrderingValue::single_u64(2);
    for identity in [nul.clone(), other] {
        store
            .put_quarantine(
                &gid,
                &QuarantineEntry {
                    identity,
                    reason: QuarantineReason::PoisonNack,
                    attempts: 1,
                    quarantined_at_ms: 1,
                    note: None,
                    history: Vec::new(),
                },
            )
            .unwrap();
    }
    assert_eq!(store.count_quarantine(&gid).unwrap(), 2);
    assert_eq!(store.list_quarantine(&gid).unwrap().len(), 2);
    let (page, next) = store.list_quarantine_page(&gid, None, Some(1)).unwrap();
    assert_eq!(page.len(), 1);
    let next = next.expect("another row");
    assert!(next.contains('\0') || page[0].identity == nul || next.len() > 1);
    let (rest, done) = store
        .list_quarantine_page(&gid, Some(&next), Some(1))
        .unwrap();
    assert_eq!(rest.len(), 1);
    assert!(done.is_none());
    let (all, no_cursor) = store.list_quarantine_page(&gid, None, None).unwrap();
    assert_eq!(all.len(), 2);
    assert!(no_cursor.is_none());

    store
        .insert_quarantine_raw(&format!("{}\0corrupt", gid.as_str()), b"not-json")
        .unwrap();
    assert_eq!(store.count_quarantine(&gid).unwrap(), 3);
    assert!(store.list_quarantine_page(&gid, None, Some(10)).is_err());
}

#[test]
fn a_quarantine_page_stops_after_the_limit_and_survives_a_deleted_cursor() {
    use crate::core::{QuarantineEntry, QuarantineReason};
    use crate::store::take_page_decodes;
    let (_dir, store) = temp_store();
    let gid = GroupId::new("page").unwrap();
    DurableGroup::create(Arc::clone(&store), cfg("page", 1, 8, 1), "synthetic-u64").unwrap();
    for n in 0..30u64 {
        store
            .put_quarantine(
                &gid,
                &QuarantineEntry {
                    identity: OrderingValue::single_u64(n),
                    reason: QuarantineReason::MaxAttempts,
                    attempts: 1,
                    quarantined_at_ms: n,
                    note: None,
                    history: Vec::new(),
                },
            )
            .unwrap();
    }
    let _ = take_page_decodes();
    let (page, next) = store.list_quarantine_page(&gid, None, Some(10)).unwrap();
    assert_eq!(page.len(), 10);
    assert!(take_page_decodes() <= 11);
    let cursor = next.expect("more rows");
    store
        .delete_quarantine(&gid, &page.last().unwrap().identity)
        .unwrap();
    let (rest, _) = store
        .list_quarantine_page(&gid, Some(&cursor), Some(10))
        .unwrap();
    assert!(!rest.is_empty());
    assert!(
        rest.iter()
            .all(|row| row.identity != page.last().unwrap().identity)
    );
}
