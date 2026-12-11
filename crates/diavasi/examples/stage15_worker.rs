//! Stage 15 tutorial worker.
//!
//! Joins one group, poison-NACKs a batch whose record id is divisible by 7,
//! and acks every other batch after inserting an effects row. The insert uses
//! the ordering key, so a replay does not add a second row.
//!
//! ```text
//! DIAVASI_DATA_ADDR=127.0.0.1:18771
//! DIAVASI_CA=/tmp/stage15/dataplane-ca.crt
//! DIAVASI_TOKEN=...
//! DIAVASI_GROUP=orders-rec
//! DIAVASI_CONSUMER=worker-1
//! DATABASE_URL=postgres://diavasi:diavasi@127.0.0.1:5433/diavasi
//! DIAVASI_EFFECTS_SCHEMA=stage15
//! DIAVASI_EFFECTS_TABLE=effects
//! DIAVASI_EXPECT=11,12          # exit after these ids have been seen
//! DIAVASI_POISON=1              # 0 acks every id, including multiples of 7
//! DIAVASI_IDLE_MS=2000
//! DIAVASI_TIMEOUT_SECS=30
//! ```

use std::collections::HashSet;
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
    if let Err(err) = run().await {
        eprintln!("stage15_worker: {err:?}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let addr = env("DIAVASI_DATA_ADDR")?;
    let ca_path = env("DIAVASI_CA")?;
    let token = env("DIAVASI_TOKEN")?;
    let group_id = env("DIAVASI_GROUP")?;
    let consumer_id = env("DIAVASI_CONSUMER")?;
    let database_url = env("DATABASE_URL")?;
    let schema = env("DIAVASI_EFFECTS_SCHEMA")?;
    let table = env("DIAVASI_EFFECTS_TABLE")?;
    let poison = std::env::var("DIAVASI_POISON").unwrap_or_else(|_| "1".into()) != "0";
    let idle = Duration::from_millis(
        std::env::var("DIAVASI_IDLE_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2_000),
    );
    let timeout = Duration::from_secs(
        std::env::var("DIAVASI_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(30),
    );
    let expect: HashSet<u64> = std::env::var("DIAVASI_EXPECT")
        .unwrap_or_default()
        .split(',')
        .filter(|part| !part.is_empty())
        .map(|part| {
            part.parse::<u64>()
                .map_err(|err| format!("DIAVASI_EXPECT: {err}"))
        })
        .collect::<Result<_, _>>()?;

    let insert_sql = format!(
        "INSERT INTO {}.{} (idempotency_key, total) VALUES ($1, $2) ON CONFLICT (idempotency_key) DO NOTHING",
        quote_ident(&schema)?,
        quote_ident(&table)?,
    );
    let (pg, conn) =
        tokio_postgres::connect(&pg_config(&database_url)?, tokio_postgres::NoTls).await?;
    tokio::spawn(async move {
        if let Err(err) = conn.await {
            eprintln!("stage15_worker: postgres connection closed: {err}");
        }
    });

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

    let mut seen = HashSet::new();
    let started = tokio::time::Instant::now();
    let mut last_record = started;
    loop {
        // Stay up briefly after the last ack so the server applies it before
        // the process exits and the batch returns to the buffer.
        if !expect.is_empty()
            && expect.is_subset(&seen)
            && last_record.elapsed() >= Duration::from_millis(400)
        {
            let _ = tx.send(leave()).await;
            break;
        }
        if started.elapsed() >= timeout {
            return Err(format!("timed out, saw {seen:?}, expected {expect:?}").into());
        }
        // Heartbeats must not keep an idle probe alive. Silence means the
        // identity we are watching was not delivered.
        if expect.is_empty() && last_record.elapsed() >= idle {
            let _ = tx.send(leave()).await;
            break;
        }
        let wait = idle
            .saturating_sub(last_record.elapsed())
            .min(timeout.saturating_sub(started.elapsed()))
            .max(Duration::from_millis(50));
        let env = match tokio::time::timeout(wait, inbound.next()).await {
            Ok(Some(Ok(env))) => env,
            Ok(Some(Err(err))) => return Err(err.into()),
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
                if batch.records.len() != 1 {
                    return Err(format!(
                        "expected one record per batch, got {}",
                        batch.records.len()
                    )
                    .into());
                }
                let record = &batch.records[0];
                let id = record.record_id;
                let key = i64::try_from(id)
                    .map_err(|_| format!("record id {id} does not fit in int8"))?;
                let total = i32::try_from(payload_total(&record.payload).unwrap_or(key))
                    .map_err(|_| format!("total for record {id} does not fit in int4"))?;
                if poison && id != 0 && id % 7 == 0 {
                    tx.send(nack_poison(batch.batch_id, batch.attempt_id, "poison"))
                        .await?;
                    println!("seen {id} poison");
                } else {
                    pg.execute(&insert_sql, &[&key, &total]).await?;
                    tx.send(ack(batch.batch_id)).await?;
                    println!("seen {id} ack");
                }
                seen.insert(id);
                last_record = tokio::time::Instant::now();
            }
            Some(Body::Heartbeat(_)) => {}
            Some(Body::Error(err)) => {
                return Err(format!("protocol error {}: {}", err.code, err.message).into());
            }
            Some(_) => {}
            None => {}
        }
    }
    if !expect.is_empty() && !expect.is_subset(&seen) {
        return Err(format!("stream ended, saw {seen:?}, expected {expect:?}").into());
    }
    Ok(())
}

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}

fn quote_ident(name: &str) -> Result<String, String> {
    if name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') && !name.is_empty() {
        Ok(format!("\"{name}\""))
    } else {
        Err(format!("refusing identifier {name}"))
    }
}

fn payload_total(payload: &[u8]) -> Option<i64> {
    let value: serde_json::Value = serde_json::from_slice(payload).ok()?;
    value.get("total")?.as_i64()
}

/// `postgres://user:password@host:port/dbname` into a libpq connection string.
fn pg_config(url: &str) -> Result<String, String> {
    let rest = url
        .strip_prefix("postgres://")
        .or_else(|| url.strip_prefix("postgresql://"))
        .ok_or("DATABASE_URL must start with postgres://")?;
    let (userinfo, host_and_db) = rest
        .split_once('@')
        .ok_or("DATABASE_URL is missing userinfo")?;
    let (user, password) = userinfo
        .split_once(':')
        .ok_or("DATABASE_URL is missing a password")?;
    let (hostport, dbname) = host_and_db
        .split_once('/')
        .ok_or("DATABASE_URL is missing a database")?;
    let dbname = dbname.split(['?', '#']).next().unwrap_or(dbname);
    let (host, port) = match hostport.split_once(':') {
        Some((host, port)) => (host, port),
        None => (hostport, "5432"),
    };
    if host.is_empty() || dbname.is_empty() || user.is_empty() {
        return Err("DATABASE_URL is incomplete".into());
    }
    Ok(format!(
        "host={host} port={port} user={user} password={password} dbname={dbname}"
    ))
}
