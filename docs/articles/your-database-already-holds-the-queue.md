# Your database already holds the queue

A common design puts a message queue in front of a database. RabbitMQ, an IBM MQ or TIBCO bus, NATS or Kafka takes the incoming records, and consumers write them to the database. Over time the design grows into a pipeline. A consumer takes a message off the queue, stores it raw, enriches it, saves the enriched version, publishes it to a second queue, and a later consumer processes it and updates the row again.

This article looks at why teams build that, what it costs, and how Diavasi gives the same worker model without a second copy of the data.

## Why teams reach for the queue

Consuming from a queue is the easiest way most developers know to process records in parallel. The broker supplies four things:

- **Scaling.** Start more consumers and the broker spreads messages across them.
- **Retries.** A message that is not acknowledged comes back.
- **Backpressure.** The queue absorbs a burst, so the database does not have to.
- **Decoupling.** The producing and consuming teams agree on a message format and nothing else.

Getting the same from a database means writing a cursor that survives restarts, leases so two workers do not take the same rows, retry and poison handling, and crash recovery. That is real work, and most teams are right not to write it for each project. So the queue looks cheap.

## The pipeline that grows

```mermaid
flowchart LR
  P[Producer] -->|publish| Q1[(raw queue)]
  Q1 --> C1[Consumer 1]
  C1 -->|write raw| DB[(Database)]
  C1 -->|write enriched| DB
  C1 -->|publish| Q2[(enriched queue)]
  Q2 --> C2[Consumer 2]
  C2 -->|update| DB
  C2 -->|publish| Q3[(next queue)]
```

Each consumer writes to the database and publishes to the next queue. Those are two systems, and no transaction spans both. Every arrow pair out of a consumer is a dual write: the row can be written and the publish lost, or the publish sent and the row write rolled back.

## Where the reconciliation work comes from

Once a record lives in both a queue and a database, the questions start:

- Why is it not in the database?
- Are you sure it reached the queue?
- Did the consumer drop it, or is it stuck in a dead-letter queue?
- Was it processed twice?

```mermaid
sequenceDiagram
  participant C as Consumer
  participant DB as Database
  participant Q as Next queue
  C->>DB: INSERT enriched row
  DB-->>C: commit
  C-xQ: publish fails (broker restart)
  Note over C: crash before retry
  Note over DB,Q: row exists, message does not
  Note over Q: downstream never sees the record
```

Neither system can answer "has every record been processed?" The queue only knows what is in flight. The database only knows what was written. Teams answer it with reconciliation jobs that compare row counts, scan for rows stuck in an intermediate status, and replay from logs.

Replay has its own limit. A queue keeps messages for its retention period. When a bug is found after that, the only complete copy of the records is the database, and the fix is a backfill script that reads the database anyway.

The usual remedies add machinery rather than remove it. A transactional outbox writes the outgoing message to a table in the same transaction as the row, and a relay publishes it. Change data capture tools such as Debezium read the database's change log and publish from it. Both work. Both treat the database as the reliable record and the queue as a copy of it.

## The same pipeline without the copy

Diavasi starts from that conclusion. The records stay in the database. A consumer group is a durable cursor over a table (or a collection, a stream, an object prefix), and Diavasi hands its records to workers as leased batches.

```mermaid
flowchart LR
  P[Producer] -->|INSERT| T1[(raw table)]
  T1 --> G1[Group: enrich]
  G1 --> W1[Workers]
  W1 -->|INSERT| T2[(enriched table)]
  T2 --> G2[Group: process]
  G2 --> W2[Workers]
  W2 -->|UPDATE| T2
  T2 --> G3[Group: search index]
  G3 --> W3[Workers]
```

Each stage writes once, to the database. The next stage is a consumer group over the table that stage wrote. There is no publish step to lose, because there is nothing to publish.

The worker side keeps what the queue offered:

- Workers in Rust, Python, Go, Java, C#, JavaScript, Elixir or C join a group and receive leased batches.
- They acknowledge a batch, or NACK a record as retryable or as poison.
- A worker that disconnects or lets its lease time out has its unacknowledged batches delivered to another worker.
- Backpressure is a bounded buffer per group. Diavasi stops reading the source when workers fall behind.
- Two groups over one table are independent. The search index can be rebuilt from the start without touching the enrichment group.

## What answers the reconciliation questions

The questions from earlier now have one place to look.

| Question | Where the answer is |
|---|---|
| Is it in the database? | It is only ever in the database. |
| How far has this stage got? | The group's committed cursor, stored durably. |
| Was this record seen and acknowledged? | The identity ledger, in reconciled mode. |
| What failed, and why? | Quarantine, with attempts and reasons, and the audit of each redrive. |
| Can we re-process everything? | Create a new group over the same table. It reads from the start, independently of the existing group. Replay is not bounded by a retention period. |

Each intermediate table can also be queried with SQL. "How many records are enriched but not yet processed" is a query, not an investigation across two systems.

## What it asks in return

Diavasi needs to read each source in a defined order, so it can resume after the last record it handed out. That is the source's mutation contract, and the table's owner has to keep it:

- An increasing key: an identity column, a sequence, a timestamp, a stream id, a manifest position.
- Rows that appear behind the cursor are a known hazard. A transaction can take sequence value 15, commit after 20 and 21 were read, and be missed. Diavasi names this explicitly. `best_effort` accepts the gap. `sealed` reads a fixed, finished set. `reconciled` rescans a lookback window behind the cursor and delivers what it finds late. See [Reliable delivery is not reliable discovery](reliable-delivery-is-not-reliable-discovery.md).

It is not exactly-once. Delivery is at least once, and a worker that writes side effects must be idempotent. A broker-based pipeline has the same requirement; it is simply less visible there.

## Latency

Under load, throughput follows the workers. Each group reads ahead into a bounded buffer and reads again only when workers have freed space, so a busy pipeline runs as fast as its workers and the source sees reads in proportion to the work done.

Latency after a quiet period is different. A worker waiting for records does not tell Diavasi anything new is in the source, and neither does the database. Diavasi reads the source, so new records are found when it next reads. While a group has work, it reads every 5 ms. When the source has nothing new, the wait doubles after each empty read, up to 1 second by default, so an idle group queries its database about once a second instead of two hundred times. The first record after a quiet period can therefore wait up to about a second. A lower ceiling gives lower latency at the cost of more queries against the source.

Records that commit behind the cursor wait for the next reconcile scan, every 5 seconds by default, and only in reconciled mode.

A broker pushes a message to a waiting consumer as soon as it is published, so its latency after a quiet period is lower. If the business needs records within tens of milliseconds of a commit, every time, use a broker or change data capture.

## When a queue is still the right tool

- **Events with no home in a database:** telemetry fan-in, clickstreams, messages between organisations, commands between services.
- **Strict low latency** after idle periods, as above.
- **A source you cannot read in order** and cannot change: no usable key, rows updated in place with no version.

For records that already land in a database, are processed in stages, and must be accounted for, the queue in front of the database is a second copy that someone has to keep in step. Diavasi keeps one copy and gives the workers what they came to the queue for.
