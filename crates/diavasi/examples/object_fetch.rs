//! Worker for object and file references.
//!
//! Decodes the envelope, optionally fetches the bytes (conditional GET or a
//! confined file open), and acks only after that work returns. A missing
//! object or a failed validator is a poison NACK with reason `missing` or
//! `version_mismatch`. The server never downloads the body.
//!
//! ```text
//! DIAVASI_DATA_ADDR=127.0.0.1:18781
//! DIAVASI_CA=/tmp/stage16/dataplane-ca.crt
//! DIAVASI_TOKEN=...
//! DIAVASI_GROUP=objects
//! DIAVASI_CONSUMER=worker-1
//! DIAVASI_FETCH=1
//! DIAVASI_S3_CONFIG={"endpoint":"https://127.0.0.1:9443","region":"us-east-1","path_style":true,"allow_http":false,"ca_pem":"/tmp/ca.pem"}
//! DIAVASI_S3_SECRET={"access_key_id":"...","secret_access_key":"..."}
//! DIAVASI_FILE_ROOT=/absolute/root
//! DIAVASI_EXPECT=1
//! ```

use std::time::Duration;

use diavasi::dataplane::pb::data_plane_client::DataPlaneClient;
use diavasi::dataplane::pb::envelope::Body;
use diavasi::dataplane::{
    PROTOCOL_VERSION, ack, flow_control, hello, join_group, leave, nack_poison,
};
use diavasi_adapter_object::{decode_envelope, get_object_bytes, read_confined, sha256_hex};
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};

#[tokio::main]
async fn main() {
    let started = tokio::time::Instant::now();
    loop {
        match run().await {
            Ok(()) => return,
            Err(err)
                if err.to_string().contains("not running")
                    && started.elapsed() < std::time::Duration::from_secs(20) =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(err) => {
                eprintln!("object_fetch: {err}");
                std::process::exit(1);
            }
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let addr = env("DIAVASI_DATA_ADDR")?;
    let ca_path = env("DIAVASI_CA")?;
    let token = env("DIAVASI_TOKEN")?;
    let group_id = env("DIAVASI_GROUP")?;
    let consumer_id = env("DIAVASI_CONSUMER")?;
    let fetch = std::env::var("DIAVASI_FETCH").ok().as_deref() == Some("1");
    let expect: usize = std::env::var("DIAVASI_EXPECT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let idle = Duration::from_millis(2_000);
    let timeout = Duration::from_secs(45);

    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let ca = std::fs::read(&ca_path)?;
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(ca))
        .domain_name("localhost");
    let channel = Channel::from_shared(format!("https://{addr}"))?
        .tls_config(tls)?
        .connect()
        .await?;
    let mut client = DataPlaneClient::new(channel);
    let (tx, rx) = mpsc::channel(16);
    tx.send(hello(PROTOCOL_VERSION)).await?;
    let mut request = Request::new(ReceiverStream::new(rx));
    let mut header = MetadataValue::try_from(format!("Bearer {token}"))?;
    header.set_sensitive(true);
    request.metadata_mut().insert("authorization", header);
    let mut inbound = client.consume(request).await?.into_inner();

    let mut seen = 0usize;
    let started = tokio::time::Instant::now();
    let mut last_record = started;
    loop {
        if expect > 0 && seen >= expect && last_record.elapsed() >= Duration::from_millis(400) {
            let _ = tx.send(leave()).await;
            break;
        }
        if started.elapsed() >= timeout {
            return Err(format!("timed out after {seen} records, expected {expect}").into());
        }
        if expect == 0 && last_record.elapsed() >= idle {
            let _ = tx.send(leave()).await;
            break;
        }
        let wait = Duration::from_millis(200);
        let env = match tokio::time::timeout(wait, inbound.next()).await {
            Ok(Some(Ok(env))) => env,
            Ok(Some(Err(err))) => {
                if expect > 0 && seen >= expect {
                    return Ok(());
                }
                return Err(err.into());
            }
            Ok(None) => break,
            Err(_) => continue,
        };
        match env.body {
            Some(Body::HelloAck(_)) => {
                tx.send(join_group(&group_id, &consumer_id)).await?;
            }
            Some(Body::Joined(_)) => {
                tx.send(flow_control(1)).await?;
            }
            Some(Body::RecordBatch(batch)) => {
                let mut nack_reason: Option<&'static str> = None;
                for record in &batch.records {
                    match work(&record.payload, fetch).await {
                        Ok(key) => println!("ack {key}"),
                        Err(reason) => {
                            println!("nack {reason}");
                            nack_reason = Some(reason);
                        }
                    }
                }
                if let Some(reason) = nack_reason {
                    tx.send(nack_poison(batch.batch_id, batch.attempt_id, reason))
                        .await?;
                } else {
                    tx.send(ack(batch.batch_id)).await?;
                }
                seen += batch.records.len();
                last_record = tokio::time::Instant::now();
            }
            Some(Body::Heartbeat(_)) => {}
            Some(Body::Error(err)) => {
                if expect > 0 && seen >= expect {
                    return Ok(());
                }
                return Err(format!("protocol error {}: {}", err.code, err.message).into());
            }
            Some(_) | None => {}
        }
    }
    if expect > 0 && seen < expect {
        return Err(format!("stream ended after {seen} records, expected {expect}").into());
    }
    Ok(())
}

async fn work(payload: &[u8], fetch: bool) -> Result<String, &'static str> {
    let envelope = decode_envelope(payload).map_err(|_| "missing")?;
    if !fetch {
        return Ok(envelope.key);
    }
    match &envelope.retrieval {
        diavasi_adapter_object::Retrieval::Object { bucket, .. } => {
            let config = std::env::var("DIAVASI_S3_CONFIG").map_err(|_| "missing")?;
            let secret = std::env::var("DIAVASI_S3_SECRET").unwrap_or_default();
            let config: serde_json::Value = serde_json::from_str(&config).map_err(|_| "missing")?;
            let version_is_id = std::env::var("DIAVASI_VERSION_IS_ID").ok().as_deref() == Some("1");
            let token = envelope
                .version
                .as_deref()
                .filter(|value| !value.is_empty());
            get_object_bytes(
                &config,
                secret.as_bytes(),
                bucket,
                &envelope.key,
                token.filter(|_| version_is_id),
                token.filter(|_| !version_is_id),
                1024 * 1024,
            )
            .await
            .map_err(|err| {
                if err.starts_with("missing") {
                    "missing"
                } else {
                    "version_mismatch"
                }
            })?;
        }
        diavasi_adapter_object::Retrieval::File { path, .. } => {
            let root = std::env::var("DIAVASI_FILE_ROOT").map_err(|_| "missing")?;
            let bytes = read_confined(std::path::Path::new(&root), path).map_err(|_| "missing")?;
            if let Some(checksum) = &envelope.checksum {
                let got = sha256_hex(&bytes);
                if !got.eq_ignore_ascii_case(checksum) {
                    return Err("version_mismatch");
                }
            }
        }
    }
    Ok(envelope.key)
}

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}
