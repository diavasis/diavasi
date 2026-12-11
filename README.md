# Diavasi

[![ci](https://github.com/diavasis/diavasi/actions/workflows/ci.yml/badge.svg)](https://github.com/diavasis/diavasi/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/diavasi.svg)](https://crates.io/crates/diavasi)
[![docs.rs](https://docs.rs/diavasi-core/badge.svg)](https://docs.rs/diavasi-core)
[![rust](https://img.shields.io/badge/rust-1.85%2B-000000?logo=rust)](https://www.rust-lang.org)
[![license](https://img.shields.io/github/license/diavasis/diavasi)](https://github.com/diavasis/diavasi/blob/main/LICENSE)

Durable consumer groups for existing databases.

<img width="800" alt="diavasi_high_level_architecture" src="https://github.com/user-attachments/assets/672ea054-abf9-4415-81a7-ead11bb6d7c1" />



## What

Diavasi adds a durable, resumable, parallel consumer group on top of data you already store. Producers keep writing Postgres, MongoDB, Redis, Scylla, S3, or files. Diavasi reads that data in the order you declare, hands batches to your workers, and remembers a logical cursor in its own store. Delivery is at-least-once: when a batch is in doubt, Diavasi replays it.

```text
connection + query + ordering contract + consumer group
  -> durable, resumable, parallel-consumable stream
```

The control plane is HTTP. The `diavasi` executable hosts it (`diavasi serve`) and talks to it (`diavasi group`, `diavasi status`, `diavasi tui`). The data plane is a TLS gRPC stream, `DataPlane.Consume`. The server owns the cursor. A client acks by `batch_id` and stores nothing.


<img width="2720" height="1600" alt="diavasi_high_level_architecture" src="https://github.com/user-attachments/assets/2db23f9c-f62e-43fa-ac8c-dce340d02acc" />


## Why

A consumer group usually means copying the data into a log. Diavasi leaves the rows, documents, stream entries, partitions, and objects where they are, and adds the group on the side: shared progress, parallel consumers, and a resume point that survives a process restart.

## When, and when not

Use Diavasi to share one ordered read of an existing table, collection, stream, partition, bucket prefix, or directory across workers, and to resume that read after a crash.

Leave these jobs to other systems. They are the non-goals in [docs/architecture.md](docs/architecture.md):

- Ingestion, CDC, and replacing the database.
- Exactly-once delivery.
- Clustering and consensus.
- A stream processor or a Kafka-compatible API.

## Quick Start

Install the `diavasi` binary with one of the methods under [How to Run in Detail](#how-to-run-in-detail). The steps below use a synthetic group: eight records, no database.

### Run the server

```bash
mkdir -p /tmp/diavasi
export DIAVASI_API_TOKEN=dev-token
export DIAVASI_URL=http://127.0.0.1:7700

diavasi serve \
  --bind 127.0.0.1:7700 \
  --data-bind 127.0.0.1:7710 \
  --store /tmp/diavasi/meta.redb \
  --token "$DIAVASI_API_TOKEN"
```

The control plane listens on 7700. The data plane listens on 7710. The data-plane CA is written next to the store as `/tmp/diavasi/dataplane-ca.crt`. Leave this process running.

### Connect with the CLI

In another shell, with the same `DIAVASI_URL` and `DIAVASI_API_TOKEN`:

```bash
diavasi group create --group-id demo --total-records 8
diavasi group start demo
diavasi status
```

`diavasi status` lists the running group. The CLI talks to the HTTP control plane. It does not consume records.

### Connect with Python

```bash
pip install diavasi-client==0.1.0
```

```python
from diavasi_client import consume

for batch in consume(
    addr="127.0.0.1:7710",
    ca="/tmp/diavasi/dataplane-ca.crt",
    token="dev-token",
    group_id="demo",
    consumer_id="py1",
    expect_records=8,
):
    for record in batch.records:
        print(record.record_id, record.payload)
```

`consume` acks each batch. With `expect_records=8` it leaves after those eight records. The library is [diavasi-python](https://github.com/diavasis/diavasi-python) 0.1.0.

## How to Run in Detail

### Installation

Release `v0.16.0` installs one `diavasi` binary. `diavasi serve` and `diavasi test` run the server. `diavasi group`, `diavasi status`, `diavasi tui`, and the other HTTP commands talk to a server that is already running.

Homebrew, from [diavasis/homebrew-tap](https://github.com/diavasis/homebrew-tap). The formula checksum is the release `SHA256SUMS` entry, filled in when the tag is published.

```bash
brew install diavasis/tap/diavasi
```

mise. [packaging/mise/README.md](packaging/mise/README.md) shows a short name in `.tool-versions`.

```bash
mise use -g github:diavasis/diavasi@0.16.0
```

asdf, from [diavasis/asdf-diavasi](https://github.com/diavasis/asdf-diavasi).

```bash
asdf plugin add diavasi https://github.com/diavasis/asdf-diavasi.git
asdf install diavasi 0.16.0
```

The install script takes the latest tag, or `DIAVASI_VERSION=v0.16.0` for this release. It puts the binary in `~/.local/bin`.

```bash
curl -fsSL https://raw.githubusercontent.com/diavasis/diavasi/main/scripts/install.sh | sh
```

The published image is the same linux binary. It listens on 7700 and 7710 and expects `DIAVASI_API_TOKEN`.

```bash
docker run --rm -p 7700:7700 -p 7710:7710 \
  -e DIAVASI_API_TOKEN=secret \
  ghcr.io/diavasis/diavasi:0.16.0
```

From crates.io, after this version is published:

```bash
cargo install diavasi
```

From this repo, the toolchain is the stable channel in `rust-toolchain.toml`.

```bash
cargo build -p diavasi
export PATH="$PWD/target/debug:$PATH"
```

### Group lifecycle

`drain` delivers what the group has already read, reads nothing new, and stops the group when those records are acked. `pause` stops it at once; unacked batches are delivered again on the next start. SIGINT or SIGTERM stops the server cleanly: each group saves its progress, and groups that were running start again with the server.

```bash
diavasi group drain demo
diavasi group pause demo
diavasi group delete demo
diavasi checkpoint show demo
```

`--output json` prints machine-readable responses.

### `diavasi test`

`diavasi test` creates a table, collection, or stream named `diavasi_test_<pid>`, inserts rows, starts a temporary server, consumes them, and drops that object when it finishes (`--keep` leaves it). Compose does not preload data, so `-n` and `-b` choose the size.

```bash
diavasi test postgres -n 10000 -b 1024
diavasi test mongo -n 10000 -b 1024
diavasi test redis -n 10000 -b 1024
diavasi test scylla -n 10000 -b 1024
```

Postgres uses `DATABASE_URL` or `postgres://diavasi:diavasi@127.0.0.1:5433/diavasi`. MongoDB uses `MONGODB_URL`, Redis uses `REDIS_URL`, and ScyllaDB uses `SCYLLA_URL` or `127.0.0.1:9042`. The first Scylla start can take a minute.

### Monitoring

`GET /health` reports that the process is up. `GET /ready` reports that the store can be read. `GET /metrics` is Prometheus text. `diavasi status` lists running groups. `diavasi group diagnostics <id>` reports the committed cursor, the fetched cursor, buffer and in-flight records, ack and replay counters, and why the group last stopped.

`diavasi tui` is that same view, live. It needs `DIAVASI_URL` and `DIAVASI_API_TOKEN`.

```bash
diavasi tui
```

![Diavasi TUI with groups demo and trades. trades is selected and its diagnostics show a full buffer, lag 1024, and last stop paused.](docs/screenshots/diavasi-Screenshot-TUI.png)

`j` and `k` move between groups. `s` starts the selected group, `p` pauses it, `d` drains it, `r` refreshes, and `q` quits. Pane by pane: [docs/observability.md](docs/observability.md).

### One Compose command

Docker can start the server and one consumer together. The server creates the synthetic group `demo`. The Python container prints `record_ids 1 2 3 4 5 6 7 8` and exits. Compose then stops the server. The first build compiles the server and takes a few minutes.

```bash
docker compose -f clients/docker-compose.yml --profile python up --abort-on-container-exit
```

The same command works with `--profile elixir`, `rust`, `go`, `js`, `java`, `csharp`, or `c`.

## Configuring the Server

`diavasi serve` takes the bind addresses, the store path, and the API token. `--store-key` is required once the store holds a connection.

```bash
mkdir -p /tmp/diavasi
export DIAVASI_API_TOKEN=dev-token
export DIAVASI_STORE_KEY=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef

diavasi serve \
  --bind 127.0.0.1:7700 \
  --data-bind 127.0.0.1:7710 \
  --store /tmp/diavasi/meta.redb \
  --token "$DIAVASI_API_TOKEN" \
  --store-key "$DIAVASI_STORE_KEY"
```

| Flag | Environment | Role |
| --- | --- | --- |
| `--bind` | | Control plane. Default `127.0.0.1:7700`. |
| `--data-bind` | | Data plane, TLS gRPC. Default `127.0.0.1:7710`. |
| `--store` | | redb file. The data-plane CA is written next to it as `dataplane-ca.crt`. |
| `--token` | `DIAVASI_API_TOKEN` | Bearer token for `/v1` and for `DataPlane.Consume`. |
| `--store-key` | `DIAVASI_STORE_KEY` | 32-byte hex key for secrets in the store. Required once the store holds a connection. |
| `--tls-cert`, `--tls-key` | | Data-plane certificate and key. Both or neither. When omitted, a local CA and certificate are generated next to the store. |
| `--tls-san` | | Extra DNS name or IP for the generated data-plane certificate, besides `localhost` and `127.0.0.1`. Repeatable. |
| `--http-tls-cert`, `--http-tls-key` | | Control-plane certificate and key. Both or neither. When set, the control plane serves HTTPS. |
| `--checkpoint-interval-ms` | `DIAVASI_CHECKPOINT_INTERVAL_MS` | 0 writes each ack's checkpoint before answering it. A larger value writes at most once per interval; a crash can replay up to one interval of acked records. |

`GET /health` and `GET /ready` need no token. Every `/v1` route and `GET /metrics` require `Authorization: Bearer <token>`. Every route, body, and status code is in [docs/api.md](docs/api.md). Limits, security, restarts, and what to do when a group stops are in [docs/operations.md](docs/operations.md).

## Configuring backends

A group with no connection reads the synthetic source. A real source is a connection plus a `source_spec`. Create connects and checks the source. Point `DIAVASI_URL` and `DIAVASI_API_TOKEN` at the server from [Configuring the Server](#configuring-the-server), which must have been started with `--store-key`.

Database images, for when a group reads a real source, are in [docker-compose.yml](docker-compose.yml):

| Service | Image | Host port |
| --- | --- | --- |
| Postgres | `postgres:16-alpine` | 5433 |
| MongoDB | `mongo:7` | 27017 |
| Redis | `redis:7-alpine` | 6379 |
| ScyllaDB | `scylladb/scylla:2026.1` | 9042 |

Postgres is on 5433 so it does not collide with a local server on 5432. `./scripts/check.sh` starts Compose for you; for ad-hoc use, `docker compose up -d`.

`diavasi connection add` takes the secret from `--secret-file <path>`, `--secret-stdin`, or `DIAVASI_CONNECTION_SECRET`, which keep it out of the process list and shell history. `--secret <value>` still works. An empty secret is accepted for `s3` and `file`.

### PostgreSQL

```bash
diavasi connection add \
  --id pg \
  --kind postgres \
  --config-json '{"host":"127.0.0.1","port":5433,"dbname":"diavasi","user":"diavasi","sslmode":"disable"}' \
  --secret 'diavasi'

diavasi group create \
  --group-id events \
  --connection-id pg \
  --ordering-contract postgres-keyset \
  --source-json '{"table":"events","order_by":[{"column":"id","type":"int8"}],"payload":["body"]}'

diavasi group start events
```

Contract: [docs/adapters/postgresql.md](docs/adapters/postgresql.md). Walkthrough: [docs/tutorials/stage-06-postgres.md](docs/tutorials/stage-06-postgres.md).

### MongoDB

```bash
diavasi connection add \
  --id mongo \
  --kind mongodb \
  --config-json '{"host":"127.0.0.1","port":27017,"database":"app","tls":"disable"}' \
  --secret unused

diavasi group create \
  --group-id events \
  --connection-id mongo \
  --ordering-contract mongodb-find-keyset \
  --source-json '{"collection":"events","order_by":[{"field":"id","type":"int64","direction":"asc"}]}'
```

No `user` means the driver does not authenticate. The control plane still requires a non-empty secret, and that value is not sent to MongoDB. Contract: [docs/adapters/mongodb.md](docs/adapters/mongodb.md). Walkthrough: [docs/tutorials/stage-08-mongodb.md](docs/tutorials/stage-08-mongodb.md).

### Redis

```bash
diavasi connection add \
  --id redis \
  --kind redis \
  --config-json '{"host":"127.0.0.1","port":6379,"db":0,"tls":"disable"}' \
  --secret unused

diavasi group create \
  --group-id events \
  --connection-id redis \
  --ordering-contract redis-stream \
  --source-json '{"stream":"events"}'
```

Contract: [docs/adapters/redis.md](docs/adapters/redis.md). Walkthrough: [docs/tutorials/stage-09-redis.md](docs/tutorials/stage-09-redis.md).

### ScyllaDB

```bash
diavasi connection add \
  --id app-scylla \
  --kind scylla \
  --config-json '{"host":"127.0.0.1","port":9042,"keyspace":"app","tls":"disable"}' \
  --secret unused

diavasi group create \
  --group-id events \
  --connection-id app-scylla \
  --ordering-contract scylla-partition \
  --source-json '{"table":"events","partition":{"bucket":0},"columns":["body"]}'
```

Contract: [docs/adapters/scylla.md](docs/adapters/scylla.md). Walkthrough: [docs/tutorials/stage-10-scylla.md](docs/tutorials/stage-10-scylla.md).

### S3 and files

Kinds `s3` and `file` deliver a `diavasi.object.v1` reference. The server lists keys or walks a directory. The worker downloads or opens the bytes. `config_json` for S3 holds `endpoint`, `region`, `path_style`, `allow_http`, and an optional `ca_pem` path. The secret is `{"access_key_id","secret_access_key"}` or empty. A file connection's `config_json` is `{"root":"/data/docs"}`.

```bash
diavasi connection add --id s3main --kind s3 \
  --config-json '{"endpoint":"https://127.0.0.1:9000","region":"us-east-1","path_style":true,"allow_http":false}' \
  --secret-file ./minio-secret.json

diavasi connection add --id files --kind file \
  --config-json '{"root":"/data/docs"}' \
  --secret-file ./empty
```

The group `source_spec` chooses `list`, `manifest`, or `relist` for S3, and `walk`, `manifest`, or `rewalk` for files. Contract: [docs/adapters/object.md](docs/adapters/object.md). Walkthrough: [docs/tutorials/stage-16-object-consumption.md](docs/tutorials/stage-16-object-consumption.md).

## Using the clients

A consumer opens `DataPlane.Consume`, sends `Hello` version 1, joins a group, and yields batches. The caller acks by `batch_id`. The client stores no cursor and does not dedupe on `record_id`, because that field is 0 for Redis and for some Scylla keys. Dropping the stream is how unacked batches return. Reconnect with the same consumer id and the server replays them. If the old stream is still open, the new one takes it over: the old stream receives error 2 and closes.

Each snippet joins the Quick Start group: data plane `127.0.0.1:7710`, CA `/tmp/diavasi/dataplane-ca.crt`, token `dev-token`, group `demo`. The caller acks by `batch_id`. `expect_records` or Elixir `total: 8` leaves after the eight synthetic records. The Elixir example below acks each batch, then leaves. Repositories and Compose profiles are in [clients/README.md](clients/README.md).

### Python

[diavasi-python](https://github.com/diavasis/diavasi-python) 0.1.0. `pip install diavasi-client==0.1.0`.

```python
from diavasi_client import CallError, ProtocolError, consume

try:
    for batch in consume(
        addr="127.0.0.1:7710",
        ca="/tmp/diavasi/dataplane-ca.crt",
        token="dev-token",
        group_id="demo",
        consumer_id="python",
        expect_records=8,
    ):
        for record in batch.records:
            print(f"batch {batch.batch_id} record {record.record_id} ({len(record.payload)} bytes)")
except ProtocolError as err:
    print(f"protocol {err.code}: {err.message}")
except CallError as err:
    print(f"grpc {err.status}: {err.message}")
```

### Elixir

[diavasi-elixir](https://github.com/diavasis/diavasi-elixir) 0.1.0. `{:diavasi_client, "~> 0.1.0"}`.

```elixir
{:ok, pid} = Diavasi.Client.start_link(
  addr: "127.0.0.1:7710",
  ca: "/tmp/diavasi/dataplane-ca.crt",
  token: "dev-token",
  group: "demo",
  consumer: "elixir",
  max_in_flight: 1
)

pid
|> Diavasi.Client.stream()
|> Enum.each(fn batch ->
  IO.inspect(batch.batch_id)
  Diavasi.Client.ack(pid, batch.batch_id)
end)

Diavasi.Client.leave(pid)
```

### Rust

[diavasi-client](https://github.com/diavasis/diavasi-client) 0.1.0. This crate is the consumer, separate from the `diavasi` server binary.

```rust
let pem = std::fs::read("/tmp/diavasi/dataplane-ca.crt")?;
let mut opts = diavasi_client::Options::new(
    "127.0.0.1:7710",
    pem,
    "dev-token",
    "demo",
    "rust",
);
opts.expect_records = Some(8);
let report = diavasi_client::run(opts)?;
println!("{:?}", report.batch_ids);
```

### JavaScript

[diavasi-js](https://github.com/diavasis/diavasi-js) 0.1.0. `npm install @diavasi/client@0.1.0`.

```javascript
const { CallError, ProtocolError, consume } = require("@diavasi/client");

try {
  const report = await consume({
    addr: "127.0.0.1:7710",
    ca: "/tmp/diavasi/dataplane-ca.crt",
    token: "dev-token",
    groupId: "demo",
    consumerId: "js",
    expectRecords: 8,
    onBatch(batch) {
      for (const record of batch.records) {
        console.log(
          `batch ${batch.batchId} record ${record.recordId} (${record.payload.length} bytes)`,
        );
      }
    },
  });
  console.log(report.recordIds);
} catch (err) {
  if (err instanceof ProtocolError) {
    console.error(`protocol ${err.code}: ${err.message}`);
  } else if (err instanceof CallError) {
    console.error(`grpc ${err.status}: ${err.message}`);
  } else {
    throw err;
  }
}
```

### Java

[diavasi-java](https://github.com/diavasis/diavasi-java) 0.1.0. `implementation "io.github.diavasis:diavasi-client:0.1.0"`.

```java
import dev.diavasi.client.DiavasiClient;

var options = new DiavasiClient.Options();
options.addr = "127.0.0.1:7710";
options.ca = "/tmp/diavasi/dataplane-ca.crt";
options.token = "dev-token";
options.groupId = "demo";
options.consumerId = "java";
options.expectRecords = 8;
DiavasiClient.Report report = DiavasiClient.consume(options);
```

### Go

[diavasi-go](https://github.com/diavasis/diavasi-go) 0.1.0. `go get github.com/diavasis/diavasi-go@v0.1.0`.

```go
report, err := diavasi.Consume(context.Background(), diavasi.Options{
    Addr:          "127.0.0.1:7710",
    CAFile:        "/tmp/diavasi/dataplane-ca.crt",
    Token:         "dev-token",
    GroupID:       "demo",
    ConsumerID:    "go",
    ExpectRecords: 8,
})
```

### C#

[diavasi-dotnet](https://github.com/diavasis/diavasi-dotnet) 0.1.0. `dotnet add package Diavasi.Client --version 0.1.0`.

```csharp
using Diavasi.Client;

await foreach (var batch in DiavasiClient.BatchesAsync(new Options
{
    Addr = "127.0.0.1:7710",
    Ca = "/tmp/diavasi/dataplane-ca.crt",
    Token = "dev-token",
    GroupId = "demo",
    ConsumerId = "csharp",
    ExpectRecords = 8,
}))
{
    foreach (var record in batch.Records)
    {
        Console.WriteLine($"batch {batch.BatchId} record {record.RecordId} ({record.Payload.Length} bytes)");
    }
}
```

C is [diavasi-c](https://github.com/diavasis/diavasi-c) 0.1.0. Zig is [diavasi-zig](https://github.com/diavasis/diavasi-zig) 0.1.0, which calls the C library.

## FAQ

**Who stores the cursor?** The server, in the redb store. Clients ack batches. They do not checkpoint.

**What happens to a batch that was not acked?** The server keeps it. The next stream with the same consumer id receives it again.

**Why can `record_id` be 0?** Redis stream ids and some Scylla keys do not fit in one integer. Identity is the server's cursor, not `record_id`.

**What does a bad token return?** gRPC status `UNAUTHENTICATED` and the message `unauthorized`.

**What does a group that is not running return?** Protocol error 5. Codes 1 through 8 are in [ADR 0007](docs/adr/0007-protocol-v1.md). The client session is [ADR 0012](docs/adr/0012-client-sdks.md).

## Developing Diavasi

### Building

```bash
./scripts/check.sh
```

The script starts `docker compose up -d --wait` (Postgres on 5433, MongoDB, Redis, Scylla), then runs `cargo fmt`, `cargo clippy`, `cargo test`, `cargo deny`, and `cargo llvm-cov`. It keeps `DATABASE_URL`, `MONGODB_URL`, `REDIS_URL`, and `SCYLLA_URL` when those are already set, and otherwise uses the Compose URLs. Set `DIAVASI_SKIP_COMPOSE=1` only when you already have reachable databases and do not want Compose. Line coverage must stay at or above 80% for the workspace and for `diavasi-adapter-object`. The transport harness and the end-to-end bench are excluded from that number.

`clients/scripts/compat.sh` starts a synthetic group, clones the client repositories at `v0.1.0`, and runs each SDK. CI runs that suite in the `sdks` job. `check`, `coverage`, and `deny` do not install those toolchains. Push the client repositories before that job can succeed.

The C client image builds `diavasi_consume`, joins the synthetic group `demo`, and exits. Compose then stops the server. The first build compiles the server.

```bash
docker compose -f clients/docker-compose.yml --profile c up --abort-on-container-exit
```

### Architecture

[docs/architecture.md](docs/architecture.md) is the map of the running system: one process, one supervised runtime per group, a logical cursor in redb, and adapters that only implement `RecordSource`.

| Crate | Role |
| --- | --- |
| `diavasi-core` | Library (core, store, runtime, control plane, data plane) |
| `diavasi` | Executable: `serve`, `test`, and the admin commands, including `tui` |
| `diavasi-adapter-postgres` | PostgreSQL keyset source |
| `diavasi-adapter-mongodb` | MongoDB find keyset source |
| `diavasi-adapter-redis` | Redis Streams source |
| `diavasi-adapter-scylla` | ScyllaDB partition and token-scan source |
| `diavasi-adapter-object` | S3 and confined file sources |

Stage tutorials and reviews live under [docs/](docs/).

### Road map

| Release/Stage | Focus | Status |
| --- | --- | --- |
| v0.0.0 | Workspace/CI + data-plane transport bake-off | Done |
| v0.1.0 | In-memory consumer-group domain | Done |
| v0.2.0 | Durable metadata store (redb) | Done |
| v0.3.0 | Supervised per-group Tokio runtime | Done |
| v0.4.0 | HTTP control plane + CLI | Done |
| v0.5.0 | Protocol v1 data plane (TLS gRPC, auth, backpressure) | Done |
| v0.5.0/Demo | Livebook: server, synthetic group, Python and Elixir clients ([notebook](https://github.com/diavasis/diavasi-elixir/blob/main/notebooks/demo.livemd)) | Done |
| v0.6.0 | PostgreSQL adapter. After it lands, Docker Compose replaces the synthetic source | Done |
| v0.7.0 | End-to-end Postgres benchmarks / resource model | Done |
| v0.8.0 | MongoDB adapter. Object `_id` or a declared sort; resume is a `find` keyset | Done |
| v0.9.0 | Redis adapter. Stream id order; resume is `XGROUP SETID` plus `XREADGROUP` | Done |
| v0.10.0 | ScyllaDB adapter. One partition in clustering order, or an explicit token scan. Resume is the logical key | Done |
| v0.11.0 | Thin SDKs (Elixir, Rust, Python, Go, JavaScript, Java, C#, C) | Done |
| v0.12.0 | Metrics, soak, operator diagnostics, and a ratatui client of the HTTP API (`diavasi tui`) | Done |
| v0.13.0 | One `diavasi` executable for the server and the admin commands. Library crate `diavasi-core`. Install from GitHub Releases, Homebrew, mise, asdf, and `ghcr.io/diavasis/diavasi` | Done |
| v0.14.0 | Consumption correctness: sealed / monotonic / best_effort contracts, finite runs, schema migration ([ADR 0014](docs/adr/0014-consumption-contracts.md)) | Shipped |
| v0.15.0 | Reconciliation and recovery: Postgres key-domain lookback, identity ledger, NACK/quarantine/redrive ([ADR 0015](docs/adr/0015-reconciliation-and-recovery.md)) | Shipped |
| v0.15.1 | Not released. The schema 4 migration from tag v0.15.0 is the v0.16.0 upgrade | Not tagged |
| v0.16.0 | Object and file references: S3/MinIO list, sealed manifest, prefix re-list, and a confined file root ([ADR 0016](docs/adr/0016-object-and-file-sources.md)) | Prepared |
| v0.17.0 | Read-only web console served by `diavasi serve --console`: groups, runs, cursors, reconcile epochs, quarantine | Planned |
| v0.18.0 | Adapter contract and conformance suite; ODBC adapter for SQL Server, Oracle, Db2, Snowflake and other ODBC databases. Console shows adapter capabilities | Planned |
| v0.19.0 | Partitioned consumption: parallel readers over key ranges and manifest ranges. Console shows the partition plan, progress per partition, and skew | Planned |
| v0.20.0 | Analytical snapshots: Iceberg file references, sealed DuckDB, and warehouse snapshot reads through ODBC. Console shows snapshot boundaries and lineage | Planned |
| v0.21.0 | Production operations: backup and restore, active/passive failover, scoped control-plane tokens, store retention. Console actions (pause, resume, redrive) with the operate token and an audit log | Planned |
| v0.22.0 | Couchbase adapter: KV range scans by vBucket, SQL++ keyset fallback | Planned |
| v0.23.0 | InfluxDB 3 adapter: time-range reads over Flight SQL, with late-arrival reconciliation | Planned |
| v0.24.0 | 1.0 release candidate: frozen public surface, SDK parity, benchmark suite, reference deployments | Planned |
| v1.0.0 | v0.24.0 after a soak period and sign-off, with no new features | Planned |
| After 1.0 | Optional Tauri 2 desktop wrapper of the web console | Planned |

## License

Apache-2.0
