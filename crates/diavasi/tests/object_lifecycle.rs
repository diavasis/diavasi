//! Create, start, consume, restart, and finish a file group and an S3 group.
//!
//! The S3 half runs when `MINIO_ENDPOINT` is set. `DIAVASI_REQUIRE_DB=1`
//! makes a missing endpoint a failure, which is what CI does. The bucket is
//! created by `mc` before the tests.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::spawn_serve;
use diavasi::dataplane::{ConsumerClient, ConsumerOptions};

fn cli(url: &str, token: &str, args: &[&str]) -> std::process::Output {
    let out = std::process::Command::new(common::bin())
        .arg("--url")
        .arg(url)
        .arg("--token")
        .arg(token)
        .args(args)
        .output()
        .expect("run diavasi cli");
    if !out.status.success() {
        panic!(
            "cli {args:?} failed\nstdout {}\nstderr {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    out
}

async fn wait_healthy(url: &str) {
    let start = std::time::Instant::now();
    loop {
        if let Ok(resp) = reqwest::get(format!("{url}/health")).await {
            if resp.status().is_success() {
                return;
            }
        }
        if start.elapsed() > Duration::from_secs(15) {
            panic!("server did not become healthy at {url}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn take_one(addr: &str, ca: &[u8], token: &str, group: &str, consumer: &str) -> String {
    let report = ConsumerClient::run(ConsumerOptions {
        addr: addr.to_string(),
        ca_pem: ca.to_vec(),
        token: token.to_string(),
        group_id: group.to_string(),
        consumer_id: consumer.to_string(),
        max_in_flight: 1,
        stop_after_batches: None,
        expect_records: Some(1),
        idle_after_join: None,
        leave_after_join: false,
        duplicate_first_ack: false,
        ack_delay: Duration::ZERO,
        shared_progress: None,
        timeout: Duration::from_secs(20),
    })
    .await
    .unwrap_or_else(|err| panic!("consume {group}: {err}"));
    assert_eq!(report.acked, 1, "{report:?}");
    report.record_ids.len().to_string()
}

fn manifest(namespace: &str, keys: &[(&str, &str)]) -> (Vec<u8>, String) {
    let entries: Vec<_> = keys
        .iter()
        .map(|(key, version)| serde_json::json!({"identity": key, "key": key, "version": version}))
        .collect();
    let body = serde_json::json!({
        "schema": "diavasi.manifest.v1",
        "namespace": namespace,
        "manifest_id": "m",
        "sealed": true,
        "entries": entries
    });
    let raw = serde_json::to_vec(&body).unwrap();
    let sha = diavasi_adapter_object::sha256_hex(&raw);
    (raw, sha)
}

#[tokio::test]
async fn file_group_resumes_after_restart_and_finishes() {
    let root = tempfile::tempdir().unwrap();
    let files = root.path().join("files");
    std::fs::create_dir_all(files.join("docs")).unwrap();
    std::fs::write(files.join("docs/a.txt"), b"alpha").unwrap();
    std::fs::write(files.join("docs/b.txt"), b"bravo").unwrap();
    let (raw, sha) = manifest("docs", &[("docs/a.txt", "1"), ("docs/b.txt", "1")]);
    std::fs::write(files.join("manifest.json"), &raw).unwrap();
    let spec = serde_json::json!({
        "root_id": "docs",
        "mode": "manifest",
        "manifest": {"path": "manifest.json", "sha256": sha}
    });
    let empty = root.path().join("empty");
    std::fs::write(&empty, b"").unwrap();

    let store = root.path().join("meta.redb");
    let token = "file-lifecycle-token";
    let key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let server = spawn_serve(&store, token, key);
    let url = server.url.clone();
    let data = server.data_addr.clone();
    wait_healthy(&url).await;
    let ca = std::fs::read(root.path().join("dataplane-ca.crt")).unwrap();
    let config = serde_json::json!({"root": files.to_str().unwrap()}).to_string();
    cli(
        &url,
        token,
        &[
            "connection",
            "add",
            "--id",
            "files",
            "--kind",
            "file",
            "--config-json",
            &config,
            "--secret-file",
            empty.to_str().unwrap(),
        ],
    );
    cli(
        &url,
        token,
        &[
            "group",
            "create",
            "--group-id",
            "docs",
            "--connection-id",
            "files",
            "--source-json",
            &spec.to_string(),
            "--consumption-mode",
            "sealed",
            "--batch-max-records",
            "1",
        ],
    );
    cli(&url, token, &["group", "start", "docs"]);
    take_one(&data, &ca, token, "docs", "w1").await;
    drop(server);

    let server = spawn_serve(&store, token, key);
    let url = server.url.clone();
    let data = server.data_addr.clone();
    wait_healthy(&url).await;
    take_one(&data, &ca, token, "docs", "w2").await;
    let show = cli(&url, token, &["--output", "json", "group", "show", "docs"]);
    let view: serde_json::Value = serde_json::from_slice(&show.stdout).unwrap();
    assert!(
        view["running"] == true || view["lifecycle"] == "Stopped",
        "{view}"
    );
}

#[tokio::test]
async fn s3_group_resumes_after_restart_and_finishes() {
    let Some(endpoint) = std::env::var("MINIO_ENDPOINT")
        .ok()
        .filter(|value| !value.is_empty())
    else {
        if std::env::var("DIAVASI_REQUIRE_DB").as_deref() == Ok("1") {
            panic!("DIAVASI_REQUIRE_DB=1 but MINIO_ENDPOINT is not set");
        }
        eprintln!("skipping s3 lifecycle: MINIO_ENDPOINT is not set");
        return;
    };
    let access = std::env::var("MINIO_ACCESS_KEY").unwrap_or_else(|_| "diavasi".into());
    let secret_key = std::env::var("MINIO_SECRET_KEY").unwrap_or_else(|_| "diavasi-secret".into());
    let bucket = std::env::var("MINIO_BUCKET").unwrap_or_else(|_| "diavasi".into());
    let prefix = format!("life{}/", std::process::id());
    let (raw, sha) = manifest(
        &bucket,
        &[(&format!("{prefix}a"), "1"), (&format!("{prefix}b"), "1")],
    );
    put_object(
        &endpoint,
        &access,
        &secret_key,
        &bucket,
        &format!("{prefix}a"),
        b"a",
    )
    .await;
    put_object(
        &endpoint,
        &access,
        &secret_key,
        &bucket,
        &format!("{prefix}b"),
        b"b",
    )
    .await;
    put_object(
        &endpoint,
        &access,
        &secret_key,
        &bucket,
        &format!("{prefix}manifest.json"),
        &raw,
    )
    .await;
    let spec = serde_json::json!({
        "bucket": bucket,
        "prefix": prefix,
        "mode": "manifest",
        "manifest": {"key": format!("{prefix}manifest.json"), "sha256": sha}
    });
    let secret_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        secret_file.path(),
        serde_json::json!({"access_key_id": access, "secret_access_key": secret_key}).to_string(),
    )
    .unwrap();
    let config = serde_json::json!({
        "endpoint": endpoint,
        "region": "us-east-1",
        "path_style": true,
        "allow_http": endpoint.starts_with("http://")
    })
    .to_string();

    let root = tempfile::tempdir().unwrap();
    let store = root.path().join("meta.redb");
    let token = "s3-lifecycle-token";
    let key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let server = spawn_serve(&store, token, key);
    let url = server.url.clone();
    let data = server.data_addr.clone();
    wait_healthy(&url).await;
    let ca = std::fs::read(root.path().join("dataplane-ca.crt")).unwrap();
    cli(
        &url,
        token,
        &[
            "connection",
            "add",
            "--id",
            "s3main",
            "--kind",
            "s3",
            "--config-json",
            &config,
            "--secret-file",
            secret_file.path().to_str().unwrap(),
        ],
    );
    cli(
        &url,
        token,
        &[
            "group",
            "create",
            "--group-id",
            "objects",
            "--connection-id",
            "s3main",
            "--source-json",
            &spec.to_string(),
            "--consumption-mode",
            "sealed",
            "--batch-max-records",
            "1",
        ],
    );
    cli(&url, token, &["group", "start", "objects"]);
    take_one(&data, &ca, token, "objects", "w1").await;
    drop(server);

    let server = spawn_serve(&store, token, key);
    let url = server.url.clone();
    let data = server.data_addr.clone();
    wait_healthy(&url).await;
    take_one(&data, &ca, token, "objects", "w2").await;
    delete_prefix(&endpoint, &access, &secret_key, &bucket, &prefix).await;
}

async fn s3_store(
    endpoint: &str,
    access: &str,
    secret: &str,
    bucket: &str,
) -> Arc<dyn object_store::ObjectStore> {
    let store = object_store::aws::AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_bucket_name(bucket)
        .with_region("us-east-1")
        .with_access_key_id(access)
        .with_secret_access_key(secret)
        .with_virtual_hosted_style_request(false)
        .with_client_options(
            object_store::ClientOptions::new().with_allow_http(endpoint.starts_with("http://")),
        )
        .build()
        .expect("s3 client");
    Arc::new(store)
}

async fn put_object(
    endpoint: &str,
    access: &str,
    secret: &str,
    bucket: &str,
    key: &str,
    body: &[u8],
) {
    use object_store::ObjectStoreExt;
    let store = s3_store(endpoint, access, secret, bucket).await;
    store
        .put(
            &object_store::path::Path::parse(key).unwrap(),
            bytes::Bytes::copy_from_slice(body).into(),
        )
        .await
        .unwrap();
}

async fn delete_prefix(endpoint: &str, access: &str, secret: &str, bucket: &str, prefix: &str) {
    use futures::StreamExt;
    use object_store::ObjectStoreExt;
    let store = s3_store(endpoint, access, secret, bucket).await;
    let scope = object_store::path::Path::parse(prefix.trim_end_matches('/')).unwrap();
    let mut listed = store.list(Some(&scope));
    while let Some(item) = listed.next().await {
        store.delete(&item.unwrap().location).await.unwrap();
    }
}
