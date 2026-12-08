//! Built inside a v0.14.0 worktree. Not compiled with the v0.15 crate.
//!
//! `write-v2 <path>` creates a schema 2 store, acks seven synthetic records,
//! and leaves the committed cursor at 7.
//! `open <path>` prints the schema version, or exits 2 with the store error.

use std::sync::Arc;
use std::time::Duration;

use diavasi::core::{ConsumerId, GroupConfig, GroupId, OrderingValue};
use diavasi::store::{DurableGroup, RedbStore, StateStore};

fn main() {
    let mut args = std::env::args().skip(1);
    let cmd = args.next().expect("command");
    let path = args.next().expect("path");
    match cmd.as_str() {
        "write-v2" => write_v2(&path),
        "open" => open(&path),
        other => panic!("unknown command {other}"),
    }
}

fn write_v2(path: &str) {
    let store = Arc::new(RedbStore::create(path).expect("create schema 2 store"));
    let mut group = DurableGroup::create(
        Arc::clone(&store),
        GroupConfig {
            group_id: GroupId::new("v2g").unwrap(),
            total_records: 10,
            payload_size: 8,
            max_buffer_records: 8,
            max_buffer_bytes: 1024 * 1024,
            batch_max_records: 1,
            batch_timeout: Duration::from_secs(60),
        },
        "synthetic-u64",
    )
    .expect("create group");
    group.start().unwrap();
    let consumer = ConsumerId::new("c1").unwrap();
    group.join_consumer(consumer.clone()).unwrap();
    let target = Some(OrderingValue::single_u64(7));
    for _ in 0..20 {
        if group.committed_cursor() == &target {
            break;
        }
        group.poll_fetch().unwrap();
        let batch = group
            .assign_batch(&consumer)
            .unwrap_or_else(|err| panic!("{err}"));
        group.ack(batch.id).unwrap();
    }
    assert_eq!(
        group.committed_cursor(),
        &target,
        "v0.14 cursor did not reach 7"
    );
    println!("wrote schema {} cursor 7", store.schema_version());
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
