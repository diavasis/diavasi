//! Put a small sealed-manifest fixture into MinIO.
//!
//! Prints one JSON object: the manifest key, its sha256, and the first
//! object's ETag. The tutorial overwrites that object to force a mismatch.

use object_store::ObjectStoreExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use serde_json::json;

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("object_seed: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let endpoint = std::env::var("MINIO_ENDPOINT")?;
    let bucket = std::env::var("MINIO_BUCKET").unwrap_or_else(|_| "diavasi".into());
    let access = std::env::var("MINIO_ACCESS_KEY")?;
    let secret = std::env::var("MINIO_SECRET_KEY")?;
    let allow_http = endpoint.starts_with("http://");
    let mut builder = AmazonS3Builder::new()
        .with_bucket_name(&bucket)
        .with_region("us-east-1")
        .with_endpoint(&endpoint)
        .with_access_key_id(&access)
        .with_secret_access_key(&secret)
        .with_virtual_hosted_style_request(false)
        .with_allow_http(allow_http);
    if let Ok(ca) = std::env::var("MINIO_CA_PEM") {
        let pem = std::fs::read(ca)?;
        let options = object_store::ClientOptions::new().with_root_certificate(
            object_store::Certificate::from_pem(&pem).map_err(|err| err.to_string())?,
        );
        builder = builder.with_client_options(options);
    }
    let store = builder.build()?;
    if let Ok(key) = std::env::var("MINIO_PUT_KEY") {
        let body = std::env::var("MINIO_PUT_BODY").unwrap_or_default();
        store
            .put(&Path::from(key.as_str()), body.into_bytes().into())
            .await?;
        println!("{{\"put\":{}}}", serde_json::to_string(&key)?);
        return Ok(());
    }
    store
        .put(&Path::from("docs/a.txt"), "alpha".as_bytes().into())
        .await?;
    store
        .put(&Path::from("docs/b.txt"), "bravo".as_bytes().into())
        .await?;
    let meta_a = store.head(&Path::from("docs/a.txt")).await?;
    let meta_b = store.head(&Path::from("docs/b.txt")).await?;
    let etag = meta_a.e_tag.clone().unwrap_or_default();
    let etag_b = meta_b.e_tag.clone().unwrap_or_default();
    let manifest = json!({
        "schema": "diavasi.manifest.v1",
        "namespace": bucket,
        "manifest_id": "docs",
        "sealed": true,
        "entries": [
            {"identity": "a", "key": "docs/a.txt", "etag": etag, "checksum": diavasi_adapter_object::sha256_hex(b"alpha")},
            {"identity": "b", "key": "docs/b.txt", "etag": etag_b, "checksum": diavasi_adapter_object::sha256_hex(b"bravo")}
        ]
    });
    let body = serde_json::to_vec(&manifest)?;
    let digest = diavasi_adapter_object::sha256_hex(&body);
    store.put(&Path::from("manifest.json"), body.into()).await?;
    println!(
        "{}",
        json!({"manifest": "manifest.json", "sha256": digest, "etag": etag, "bucket": bucket})
    );
    Ok(())
}
