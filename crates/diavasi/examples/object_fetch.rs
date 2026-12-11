//! Worker for object and file references.
//!
//! Decodes the envelope, optionally fetches the bytes (conditional GET or a
//! confined file open), and acks only after that work returns. A missing
//! object or a failed validator is a poison NACK with reason `missing` or
//! `version_mismatch`. Any other fetch error is a requeue NACK. A payload
//! that does not decode is a poison NACK with reason `decode`. The server
//! never downloads the body.
//!
//! The data plane NACKs a batch. The stage 16 tutorial sets `batch_max_records`
//! to 1, so that batch is the one record. `DIAVASI_MAX_OBJECT_BYTES` caps a
//! streamed object (default 64 MiB). A cap miss is a requeue, not a poison.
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
    PROTOCOL_VERSION, ack, flow_control, hello, join_group, leave, nack, nack_poison,
};
use diavasi_adapter_object::{ObjectClient, decode_envelope, read_confined, sha256_hex};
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
                if err
                    .downcast_ref::<ProtocolError>()
                    .is_some_and(|err| err.code == diavasi::dataplane::NOT_RUNNING)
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

    let max_bytes = max_object_bytes();
    let mut client: Option<(String, ObjectClient)> = None;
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
                let mut poison: Option<&'static str> = None;
                let mut retry = false;
                for record in &batch.records {
                    match work(&record.payload, fetch, max_bytes, &mut client).await {
                        Work::Ack(key) => println!("ack {key}"),
                        Work::Poison(reason) => {
                            println!("nack {reason}");
                            poison = Some(reason);
                        }
                        Work::Retry(reason) => {
                            println!("nack {reason}");
                            retry = true;
                        }
                    }
                }
                if let Some(reason) = poison {
                    tx.send(nack_poison(batch.batch_id, batch.attempt_id, reason))
                        .await?;
                } else if retry {
                    tx.send(nack(batch.batch_id)).await?;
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
                return Err(Box::new(ProtocolError {
                    code: err.code,
                    message: err.message,
                }));
            }
            Some(_) | None => {}
        }
    }
    if expect > 0 && seen < expect {
        return Err(format!("stream ended after {seen} records, expected {expect}").into());
    }
    Ok(())
}

#[derive(Debug)]
struct ProtocolError {
    code: u32,
    message: String,
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "protocol error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for ProtocolError {}

enum Work {
    Ack(String),
    Poison(&'static str),
    Retry(&'static str),
}

async fn work(
    payload: &[u8],
    fetch: bool,
    max_bytes: u64,
    client: &mut Option<(String, ObjectClient)>,
) -> Work {
    let envelope = match decode_envelope(payload) {
        Ok(envelope) => envelope,
        Err(_) => return Work::Poison("decode"),
    };
    if !fetch {
        return Work::Ack(envelope.key);
    }
    match &envelope.retrieval {
        diavasi_adapter_object::Retrieval::Object { bucket, .. } => {
            let Ok(config) = std::env::var("DIAVASI_S3_CONFIG") else {
                return Work::Retry("config");
            };
            let secret = std::env::var("DIAVASI_S3_SECRET").unwrap_or_default();
            let Ok(config) = serde_json::from_str::<serde_json::Value>(&config) else {
                return Work::Retry("config");
            };
            let version_is_id = std::env::var("DIAVASI_VERSION_IS_ID").ok().as_deref() == Some("1");
            let token = envelope
                .version
                .as_deref()
                .filter(|value| !value.is_empty());
            let reuse = client.as_ref().is_some_and(|(have, _)| have == bucket);
            if !reuse {
                match ObjectClient::open(&config, secret.as_bytes(), bucket) {
                    Ok(opened) => *client = Some((bucket.clone(), opened)),
                    Err(_) => return Work::Retry("config"),
                }
            }
            let Some((_, store)) = client.as_ref() else {
                return Work::Retry("config");
            };
            match store
                .sha256_hex(
                    &envelope.key,
                    token.filter(|_| version_is_id),
                    token.filter(|_| !version_is_id),
                    max_bytes,
                )
                .await
            {
                Ok(got) => {
                    if let Some(checksum) = &envelope.checksum {
                        if !got.eq_ignore_ascii_case(checksum) {
                            return Work::Poison("version_mismatch");
                        }
                    }
                }
                Err(err) if err.starts_with("missing") => return Work::Poison("missing"),
                Err(err) if err.starts_with("version_mismatch") => {
                    return Work::Poison("version_mismatch");
                }
                Err(_) => return Work::Retry("fetch"),
            }
        }
        diavasi_adapter_object::Retrieval::File { path, .. } => {
            let Ok(root) = std::env::var("DIAVASI_FILE_ROOT") else {
                return Work::Retry("config");
            };
            let bytes = match read_confined(std::path::Path::new(&root), path) {
                Ok(bytes) => bytes,
                Err(err) if err.contains("not found") || err.contains("errno:2:") => {
                    return Work::Poison("missing");
                }
                Err(_) => return Work::Retry("fetch"),
            };
            if let Some(checksum) = &envelope.checksum {
                let got = sha256_hex(&bytes);
                if !got.eq_ignore_ascii_case(checksum) {
                    return Work::Poison("version_mismatch");
                }
            }
        }
    }
    Work::Ack(envelope.key)
}

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}

fn max_object_bytes() -> u64 {
    std::env::var("DIAVASI_MAX_OBJECT_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64 * 1024 * 1024)
}
