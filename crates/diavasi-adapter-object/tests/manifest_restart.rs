//! A sealed file manifest, crashed after the checkpoint commit, then resumed
//! by the supervisor. `AfterTxnCommit` is the post-checkpoint point.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use diavasi::control::{ConnectionCreateRequest, ControlService, GroupCreateRequest};
use diavasi::core::{ConsumerId, ConsumptionMode, GroupId};
use diavasi::runtime::RuntimeError;
use diavasi::store::{CrashAction, CrashPoint, RedbStore, StoreKey};
use diavasi_adapter_object::{FileFactory, decode_envelope, sha256_hex};

#[tokio::test]
async fn restart_after_checkpoint_resumes_the_manifest() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["a", "b", "c"] {
        std::fs::write(dir.path().join(name), name).unwrap();
    }
    let manifest = serde_json::json!({
        "schema": "diavasi.manifest.v1",
        "namespace": "docs",
        "manifest_id": "m",
        "sealed": true,
        "entries": [
            {"identity": "a", "key": "a", "version": "1"},
            {"identity": "b", "key": "b", "version": "1"},
            {"identity": "c", "key": "c", "version": "1"}
        ]
    });
    let raw = serde_json::to_vec(&manifest).unwrap();
    std::fs::write(dir.path().join("manifest.json"), &raw).unwrap();
    let sha = sha256_hex(&raw);

    let store = Arc::new(RedbStore::create(dir.path().join("meta.redb")).unwrap());
    let service = ControlService::new(Arc::clone(&store), StoreKey::generate(), "127.0.0.1:0");
    service.install_source_factory(Arc::new(FileFactory)).await;
    service
        .create_connection(ConnectionCreateRequest {
            id: "files".into(),
            kind: "file".into(),
            config_json: serde_json::json!({"root": dir.path().to_str().unwrap()}),
            secret: String::new(),
        })
        .unwrap();
    service
        .create_group(GroupCreateRequest {
            group_id: "docs".into(),
            total_records: 0,
            payload_size: 0,
            max_buffer_records: 8,
            max_buffer_bytes: 1024 * 1024,
            batch_max_records: 1,
            batch_timeout_ms: 5_000,
            ordering_contract: "file".into(),
            connection_id: Some("files".into()),
            source_spec: Some(serde_json::json!({
                "root_id": "docs",
                "mode": "manifest",
                "manifest": {"path": "manifest.json", "sha256": sha}
            })),
            consumption_mode: Some(ConsumptionMode::Sealed),
            source_boundary: None,
            reconcile: None,
        })
        .await
        .unwrap();

    let fired = Arc::new(AtomicBool::new(false));
    {
        let fired = Arc::clone(&fired);
        service
            .supervisor()
            .lock()
            .await
            .set_crash_hook(Arc::new(move |point| {
                if point == CrashPoint::AfterTxnCommit && !fired.swap(true, Ordering::SeqCst) {
                    CrashAction::Abort
                } else {
                    CrashAction::Continue
                }
            }));
    }

    service.start_group("docs").await.unwrap();
    let gid = GroupId::new("docs").unwrap();
    let handle = service
        .supervisor()
        .lock()
        .await
        .get_handle(&gid)
        .expect("group is running");
    let worker = ConsumerId::new("w").unwrap();
    handle.join(worker.clone()).await.unwrap();
    let batch = handle
        .assign_wait(&worker, Duration::from_secs(5))
        .await
        .expect("first manifest record");
    assert_eq!(decode_envelope(&batch.records[0].payload).unwrap().key, "a");
    let err = handle.ack(batch.id).await.unwrap_err();
    assert!(
        matches!(err, RuntimeError::CheckpointFailed(ref text) if text.contains("AfterTxnCommit")),
        "{err}"
    );
    assert!(fired.load(Ordering::SeqCst));

    service.pause_group("docs").await.unwrap();
    service
        .supervisor()
        .lock()
        .await
        .set_crash_hook(diavasi::store::no_crash());
    service.start_group("docs").await.unwrap();
    let handle = service
        .supervisor()
        .lock()
        .await
        .get_handle(&gid)
        .expect("group resumed");
    let worker = ConsumerId::new("w2").unwrap();
    handle.join(worker.clone()).await.unwrap();
    let batch = handle
        .assign_wait(&worker, Duration::from_secs(5))
        .await
        .expect("record after the checkpoint");
    assert_eq!(
        decode_envelope(&batch.records[0].payload).unwrap().key,
        "b",
        "the committed record is not delivered again"
    );
}
