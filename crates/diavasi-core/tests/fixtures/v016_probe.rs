//! Built inside a v0.16.0 worktree. Not compiled with the current crate.
//!
//! `write <path>` creates a schema 4 store with one reconcile epoch.
//! `write-plain <path>` creates a schema 4 store that never reconciled.
//! `open <path>` prints the schema version, or exits 2 with the store error.

use std::sync::Arc;

use diavasi::core::{
    ConsumptionMode, GroupConfig, GroupId, GuaranteeProvenance, OrderingValue, ReconcileEpoch,
    ReconcilePolicy, RunMeta, RunOutcome, SourceBoundary,
};
use diavasi::store::{DurableGroup, RedbStore, StateStore};
use std::time::Duration;

fn main() {
    let mut args = std::env::args().skip(1);
    let cmd = args.next().expect("command");
    let path = args.next().expect("path");
    match cmd.as_str() {
        "write" => write(&path, true),
        "write-plain" => write(&path, false),
        "open" => open(&path),
        other => panic!("unknown command {other}"),
    }
}

fn write(path: &str, epoch: bool) {
    let store = Arc::new(RedbStore::create(path).expect("create schema 4 store"));
    assert_eq!(store.schema_version(), 4);
    let gid = GroupId::new("v16g").unwrap();
    let run = RunMeta {
        run_id: "v16".into(),
        mode: ConsumptionMode::Reconciled,
        provenance: GuaranteeProvenance::RuntimeValidated,
        boundary: SourceBoundary::None,
        fingerprint: "fp".into(),
        outcome: RunOutcome::Active,
        reconcile: Some(ReconcilePolicy::default()),
    };
    DurableGroup::create_with_run(
        Arc::clone(&store),
        GroupConfig {
            group_id: gid.clone(),
            total_records: 4,
            payload_size: 4,
            max_buffer_records: 8,
            max_buffer_bytes: 1024,
            batch_max_records: 1,
            batch_timeout: Duration::from_secs(60),
        },
        "synthetic-u64",
        None,
        None,
        Some(run),
    )
    .expect("create group");
    if epoch {
        store
            .put_reconcile_epoch(
                &gid,
                &ReconcileEpoch {
                    epoch_id: 3,
                    window_hi: Some(OrderingValue::single_u64(10)),
                    window_lo: Some(OrderingValue::single_u64(1)),
                    continuation: None,
                    completed: false,
                    rediscovered: 2,
                    late_beyond_window: 0,
                    bands: Vec::new(),
                    dropped_bands: 0,
                    ledger_rows: 0,
                    quota_exhausted: false,
                    source_missing: 0,
                    snapshot_frontier: None,
                },
            )
            .unwrap();
    }
    println!("wrote schema 4");
}

fn open(path: &str) {
    match RedbStore::open(path) {
        Ok(store) => println!("opened schema {}", store.schema_version()),
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    }
}
