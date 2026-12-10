//! Manifest and list benchmarks for object and file sources.
//!
//! Not part of `./scripts/check.sh`. One JSON object per mode on stdout.
//!
//! Manifest mode writes one million JSONL entries and reads them through a
//! file source and a durable group. List mode uses an in-memory bucket of
//! `--list-objects` keys (default 2_000). Uploading a million objects is not
//! this bench.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use diavasi::core::{AckOutcome, ConsumerId, CoreError, GroupConfig, GroupId, RecordSource};
use diavasi::observe::Observe;
use diavasi::runtime::SourceOpen;
use diavasi::store::{ConnectionRecord, DurableGroup, RedbStore, SealedSecret, StoreError};
use diavasi_adapter_object::{FileSource, ObjectSource};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sha2::{Digest, Sha256};
use sysinfo::{Pid, ProcessesToUpdate, System};

const MANIFEST_ENTRIES: u64 = 1_000_000;
const PAGE: usize = 1_000;

#[tokio::main]
async fn main() {
    let list_objects = std::env::args()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(2_000u64);
    if let Err(err) = run(list_objects).await {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

async fn run(list_objects: u64) -> Result<(), String> {
    let entries = std::env::var("DIAVASI_MANIFEST_ENTRIES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(MANIFEST_ENTRIES);
    let manifest = manifest_bench(entries).await?;
    println!("{manifest}");
    let list = list_bench(list_objects).await?;
    println!("{list}");
    Ok(())
}

async fn manifest_bench(entries: u64) -> Result<String, String> {
    let dir = tempfile_dir("diavasi-manifest-bench")?;
    let path = dir.join("m.jsonl");
    let sha = write_manifest(&path, entries)?;
    let observe = Observe::new();
    let spec = serde_json::json!({
        "root_id": "bench",
        "mode": "manifest",
        "manifest": {"path": "m.jsonl", "sha256": sha, "format": "jsonl"}
    });
    let mut source = FileSource::open(SourceOpen {
        connection: connection("file", serde_json::json!({"root": dir})),
        source_spec: spec,
        secret: Vec::new(),
        group_id: "bench-manifest".into(),
        metrics: Some(observe.object_metrics()),
    })
    .await?;
    let store = RedbStore::create(dir.join("meta.redb")).map_err(|err| err.to_string())?;
    let report = drive(
        "manifest",
        "file",
        entries,
        &mut source,
        store,
        &observe,
        "bench-manifest",
    )
    .await?;
    let _ = std::fs::remove_dir_all(&dir);
    Ok(report)
}

async fn list_bench(objects: u64) -> Result<String, String> {
    let memory = InMemory::new();
    for index in 0..objects {
        let key = format!("o/{index:07}");
        memory
            .put(
                &Path::from(key.as_str()),
                bytes::Bytes::from_static(b"x").into(),
            )
            .await
            .map_err(|err| err.to_string())?;
    }
    let observe = Observe::new();
    let spec = serde_json::json!({
        "bucket": "mem",
        "prefix": "o/",
        "mode": "list"
    });
    let store: Arc<dyn ObjectStore> = Arc::new(memory);
    let mut source = ObjectSource::from_store(
        store,
        diavasi_adapter_object::S3Spec::parse(&spec)?,
        "s3".into(),
        None,
        "bench-list".into(),
        Some(observe.object_metrics()),
    );
    let dir = tempfile_dir("diavasi-list-bench")?;
    let redb = RedbStore::create(dir.join("meta.redb")).map_err(|err| err.to_string())?;
    let report = drive(
        "list",
        "s3",
        objects,
        &mut source,
        redb,
        &observe,
        "bench-list",
    )
    .await?;
    let _ = std::fs::remove_dir_all(&dir);
    Ok(report)
}

async fn drive(
    mode: &str,
    adapter: &str,
    expected: u64,
    source: &mut dyn RecordSource,
    store: RedbStore,
    observe: &Observe,
    group: &str,
) -> Result<String, String> {
    let store = Arc::new(store);
    let mut durable = DurableGroup::create(
        Arc::clone(&store),
        GroupConfig {
            group_id: GroupId::new(group).map_err(|err| err.to_string())?,
            total_records: 1,
            payload_size: 1,
            max_buffer_records: PAGE,
            max_buffer_bytes: 32 * 1024 * 1024,
            batch_max_records: PAGE,
            batch_timeout: std::time::Duration::from_secs(30),
        },
        mode,
    )
    .map_err(|err| err.to_string())?;
    durable.start().map_err(|err| err.to_string())?;
    let consumer = ConsumerId::new("bench").map_err(|err| err.to_string())?;
    durable
        .join_consumer(consumer.clone())
        .map_err(|err| err.to_string())?;
    let started = Instant::now();
    let mut peak = rss();
    let mut cursor = None;
    let mut records = 0u64;
    let mut source_requests = 0u64;
    let mut checkpoint_writes = 0u64;
    loop {
        source_requests += 1;
        let page = source
            .fetch_after(&cursor, PAGE)
            .await
            .map_err(|err| err.to_string())?;
        if page.is_empty() {
            break;
        }
        let count = page.len();
        cursor = Some(
            page.last()
                .ok_or("empty page has no cursor")?
                .ordering
                .clone(),
        );
        let accepted = durable
            .engine_mut()
            .ingest(page)
            .map_err(|err| err.to_string())?;
        if accepted != count {
            return Err(format!("ingested {accepted} of {count}"));
        }
        records += count as u64;
        loop {
            match durable.assign_batch(&consumer) {
                Ok(batch) => match durable.ack(batch.id).map_err(|err| err.to_string())? {
                    AckOutcome::Applied => checkpoint_writes += 1,
                    AckOutcome::Stale => {}
                },
                Err(StoreError::Core(CoreError::NoWork)) => break,
                Err(err) => return Err(err.to_string()),
            }
        }
        peak = peak.max(rss());
    }
    if records != expected {
        return Err(format!("{mode} delivered {records}, expected {expected}"));
    }
    let elapsed = started.elapsed();
    let per_s = if elapsed.as_secs_f64() == 0.0 {
        0.0
    } else {
        records as f64 / elapsed.as_secs_f64()
    };
    let text = observe.render(0, &[]);
    let list_calls = counter(&text, "diavasi_object_list_calls_total", group, adapter);
    Ok(serde_json::json!({
        "mode": mode,
        "entries": expected,
        "page": PAGE,
        "source_requests": source_requests,
        "list_calls": list_calls,
        "records": records,
        "checkpoint_writes": checkpoint_writes,
        "records_per_s": per_s,
        "rss_bytes": peak,
        "elapsed_ms": elapsed.as_millis(),
    })
    .to_string())
}

fn counter(text: &str, name: &str, group: &str, adapter: &str) -> u64 {
    let group = format!("group_id=\"{group}\"");
    let adapter = format!("adapter=\"{adapter}\"");
    text.lines()
        .find(|line| line.starts_with(name) && line.contains(&group) && line.contains(&adapter))
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|value| value.parse().ok())
        .unwrap_or(0)
}

fn write_manifest(path: &std::path::Path, entries: u64) -> Result<String, String> {
    let file = File::create(path).map_err(|err| err.to_string())?;
    let mut writer = BufWriter::new(file);
    let mut hasher = Sha256::new();
    let header = b"{\"schema\":\"diavasi.manifest.v1\",\"namespace\":\"bench\",\"manifest_id\":\"m\",\"sealed\":true}\n";
    writer.write_all(header).map_err(|err| err.to_string())?;
    hasher.update(header);
    for index in 0..entries {
        let line = format!(
            "{{\"identity\":\"k/{index:07}\",\"key\":\"k/{index:07}\",\"version\":\"1\"}}\n"
        );
        writer
            .write_all(line.as_bytes())
            .map_err(|err| err.to_string())?;
        hasher.update(line.as_bytes());
    }
    writer.flush().map_err(|err| err.to_string())?;
    Ok(format!("{:x}", hasher.finalize()))
}

fn connection(kind: &str, config: serde_json::Value) -> ConnectionRecord {
    ConnectionRecord {
        id: "bench".into(),
        kind: kind.into(),
        config_json: config,
        sealed_secret: SealedSecret {
            nonce: vec![0; 12],
            ciphertext: Vec::new(),
        },
    }
}

fn tempfile_dir(prefix: &str) -> Result<PathBuf, String> {
    let dir = std::env::temp_dir().join(format!("{prefix}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).map_err(|err| err.to_string())?;
    Ok(dir)
}

fn rss() -> u64 {
    let mut system = System::new();
    let pid = Pid::from_u32(std::process::id());
    system.refresh_processes(ProcessesToUpdate::Some(&[pid]), true);
    system
        .process(pid)
        .map(|process| process.memory())
        .unwrap_or(0)
}
