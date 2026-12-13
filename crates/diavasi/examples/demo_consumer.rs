//! Long-running data-plane consumer for the console demo.
//!
//! Joins one group, optionally poison-nacks the first few batches, then acks.
//! A dropped stream reconnects until an ack limit or an idle exit says the
//! work is finished.

use std::time::Duration;

use diavasi::dataplane::pb::data_plane_client::DataPlaneClient;
use diavasi::dataplane::pb::envelope::Body;
use diavasi::dataplane::{
    PROTOCOL_VERSION, ack, flow_control, hello, join_group, leave, nack_poison,
};
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    if let Err(err) = run().await {
        eprintln!("demo-consumer: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let addr = env("DIAVASI_DATA_ADDR")?;
    let ca = std::fs::read(env("DIAVASI_CA")?)?;
    let token = env("DIAVASI_TOKEN")?;
    let group_id = env("DIAVASI_GROUP")?;
    let consumer_id = env("DIAVASI_CONSUMER")?;
    let delay = Duration::from_millis(var_u64("DIAVASI_ACK_DELAY_MS", 20));
    let max_in_flight = var_u64("DIAVASI_MAX_IN_FLIGHT", 4).max(1) as u32;
    let hold = Duration::from_secs(var_u64("DIAVASI_HOLD_AFTER_BATCH_SECS", 0));
    let mut poison_left = var_u64("DIAVASI_POISON_COUNT", 0);
    let ack_limit = var_u64("DIAVASI_ACK_LIMIT", 0);
    let mut seen_batch = false;
    let idle = Duration::from_secs(var_u64("DIAVASI_EXIT_WHEN_IDLE_SECS", 0));
    let mut acked = 0u64;

    eprintln!("demo-consumer: {consumer_id} joining {group_id} at {addr}");
    loop {
        match session(
            &addr,
            &ca,
            &token,
            &group_id,
            &consumer_id,
            delay,
            max_in_flight,
            hold,
            &mut poison_left,
            &mut acked,
            ack_limit,
            idle,
            &mut seen_batch,
        )
        .await
        {
            Ok(true) => {
                eprintln!("demo-consumer: {consumer_id} finished {group_id} after {acked} acks");
                return Ok(());
            }
            Ok(false) => {
                eprintln!("demo-consumer: {consumer_id} stream ended, reconnecting");
            }
            Err(err) => {
                eprintln!("demo-consumer: {consumer_id} {err}, reconnecting");
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn session(
    addr: &str,
    ca: &[u8],
    token: &str,
    group_id: &str,
    consumer_id: &str,
    delay: Duration,
    max_in_flight: u32,
    hold: Duration,
    poison_left: &mut u64,
    acked: &mut u64,
    ack_limit: u64,
    idle: Duration,
    seen_batch: &mut bool,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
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

    loop {
        let incoming = if idle.is_zero() {
            inbound.next().await
        } else {
            match tokio::time::timeout(idle, inbound.next()).await {
                Ok(frame) => frame,
                Err(_) => {
                    if *seen_batch {
                        let _ = tx.send(leave()).await;
                        return Ok(true);
                    }
                    continue;
                }
            }
        };
        let Some(env) = incoming.transpose()? else {
            return Ok(false);
        };
        match env.body {
            Some(Body::HelloAck(_)) => {
                tx.send(join_group(group_id, consumer_id)).await?;
            }
            Some(Body::Joined(_)) => {
                tx.send(flow_control(max_in_flight)).await?;
            }
            Some(Body::RecordBatch(batch)) => {
                *seen_batch = true;
                // Stay joined without acking so a sealed group fills its buffer,
                // then leave. The unacked batch returns to the buffer.
                if !hold.is_zero() {
                    tokio::time::sleep(hold).await;
                    let _ = tx.send(leave()).await;
                    return Ok(true);
                }
                if *poison_left > 0 {
                    *poison_left -= 1;
                    eprintln!(
                        "demo-consumer: {consumer_id} poison batch {} ({poison_left} left)",
                        batch.batch_id
                    );
                    tx.send(nack_poison(batch.batch_id, batch.attempt_id, "poison"))
                        .await?;
                } else {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    tx.send(ack(batch.batch_id)).await?;
                    *acked += 1;
                    if ack_limit > 0 && *acked >= ack_limit {
                        let _ = tx.send(leave()).await;
                        return Ok(true);
                    }
                }
            }
            Some(Body::Heartbeat(_)) => {}
            Some(Body::Error(err)) => {
                return Err(format!("protocol {}: {}", err.code, err.message).into());
            }
            other => return Err(format!("unexpected frame: {other:?}").into()),
        }
    }
}

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is required"))
}

fn var_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}
