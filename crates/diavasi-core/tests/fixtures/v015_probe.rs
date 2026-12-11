//! Built inside a v0.15.0 worktree. Not compiled with the current crate.
//!
//! `write <path>` creates a schema 3 store: a reconciled group whose cursor
//! is 4, an open epoch, one ledger row, and one quarantine row.
//! `open <path>` prints the schema version, or exits 2 with the store error.

use std::sync::Arc;
use std::time::Duration;

use diavasi::core::{
    identity_key, ConsumerId, ConsumptionMode, GroupConfig, GroupId, GuaranteeProvenance,
    IdentityLedgerEntry, IdentityLedgerState, OrderingValue, QuarantineEntry, QuarantineReason,
    ReconcileEpoch, ReconcilePolicy, RunMeta, RunOutcome, SourceBoundary,
};
use diavasi::store::{DurableGroup, RedbStore, StateStore};

fn main() {
    let mut args = std::env::args().skip(1);
    let cmd = args.next().expect("command");
    let path = args.next().expect("path");
    match cmd.as_str() {
        "write" => write(&path),
        "open" => open(&path),
        other => panic!("unknown command {other}"),
    }
}

fn write(path: &str) {
    let store = Arc::new(RedbStore::create(path).expect("create schema 3 store"));
    assert_eq!(store.schema_version(), 3);
    let gid = GroupId::new("v15g").unwrap();
    let run = RunMeta {
        run_id: "v15".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy::default()),
    };
    let mut group = DurableGroup::create_with_run(
        Arc::clone(&store),
        GroupConfig {
            group_id: gid.clone(),
            total_records: 10,
            payload_size: 4,
            max_buffer_records: 8,
            max_buffer_bytes: 1024 * 1024,
            batch_max_records: 1,
            batch_timeout: Duration::from_secs(60),
        },
        "synthetic-u64",
        None,
        None,
        Some(run),
    )
    .expect("create group");
    group.start().unwrap();
    let consumer = ConsumerId::new("c1").unwrap();
    group.join_consumer(consumer.clone()).unwrap();
    let target = Some(OrderingValue::single_u64(4));
    for _ in 0..30 {
        if group.committed_cursor() == &target {
            break;
        }
        group.poll_fetch().unwrap();
        let batch = group.assign_batch(&consumer).unwrap();
        group.ack(batch.id).unwrap();
    }
    assert_eq!(group.committed_cursor(), &target, "v0.15 cursor did not reach 4");
    store
        .put_identity_ledger(
            &gid,
            &IdentityLedgerEntry {
                identity_json: identity_key(&OrderingValue::single_u64(9)),
                first_seen_epoch: 1,
                last_seen_epoch: 2,
                state: IdentityLedgerState::Acknowledged,
                attempts: 1,
            },
        )
        .unwrap();
    store
        .put_quarantine(
            &gid,
            &QuarantineEntry {
                identity_json: identity_key(&OrderingValue::single_u64(3)),
                reason: QuarantineReason::PoisonNack,
                attempts: 2,
                quarantined_at_ms: 42,
                note: Some("probe".into()),
            },
        )
        .unwrap();
    store
        .put_reconcile_epoch(
            &gid,
            &ReconcileEpoch {
                epoch_id: 2,
                window_hi_json: Some(identity_key(&OrderingValue::single_u64(10))),
                window_lo_json: Some(identity_key(&OrderingValue::single_u64(6))),
                continuation_json: Some(identity_key(&OrderingValue::single_u64(8))),
                completed: false,
                rediscovered: 1,
                late_beyond_window: 2,
            },
        )
        .unwrap();
    println!("wrote schema 3 cursor 4");
}

fn open(path: &str) {
    match RedbStore::open(path) {
        Ok(store) => {
            println!("opened schema {}", store.schema_version());
        }
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    }
}
