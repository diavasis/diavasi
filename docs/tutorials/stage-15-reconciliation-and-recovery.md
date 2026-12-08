# Stage 15: Reconciliation and recovery

Opt-in `reconciled` discovery, plus delivery attempts, quarantine, and redrive. Companion: [ADR 0015](../adr/0015-reconciliation-and-recovery.md).

CI runs this walkthrough as [`scripts/stage-15-tutorial.sh`](../../scripts/stage-15-tutorial.sh) against `DATABASE_URL` (Compose Postgres locally, the integration-job service on GitHub). The commands below are that script. It uses schema `stage15` and lookback 2. The scan interval is 60 seconds. The script calls `diavasi group reconcile` for the baseline and the recount. A short interval would spend `late_watch_epochs` on the background ticker before the held transaction commits, and the late row would not be counted.

```bash
export DATABASE_URL=postgres://diavasi:diavasi@127.0.0.1:5433/diavasi
./scripts/stage-15-tutorial.sh
```

## What you get

- Postgres, with a unique integer or `timestamptz` order column, or a synthetic group: a bounded lookback behind the discovery frontier.
- An identity ledger and reconcile epochs in store schema 3.
- NACK with attempt fencing. Exhaustion or poison writes a durable quarantine row. Control-plane redrive schedules that identity again.
- No broker, no exactly-once claim, and no silent upgrade of a v0.14 checkpoint into reconciled history.

## Postgres table

The script creates `stage15.orders` and `stage15.effects`, seeds ids 1 through 12, and drops the schema when it exits.

```sql
CREATE TABLE stage15.orders (
  id bigint PRIMARY KEY,
  total int NOT NULL
);
INSERT INTO stage15.orders (id, total)
SELECT g, g * 10 FROM generate_series(1, 12) AS g;
```

`config_json` uses `dbname`, not `database`. The password is the connection secret, not a field of that JSON. The server needs `DIAVASI_STORE_KEY` (64 hex characters) before it will store that secret. The script sets one when the variable is empty.

```bash
diavasi connection add --id pg-main --kind postgres \
  --config-json '{"host":"127.0.0.1","port":5433,"dbname":"diavasi","user":"diavasi"}' \
  --secret-file ./pg.password
diavasi group create \
  --group-id orders-rec \
  --connection-id pg-main \
  --source-json '{"table":"stage15.orders","order_by":[{"column":"id","type":"int8"}],"payload":["id","total"]}' \
  --consumption-mode reconciled \
  --lookback-keys 2 \
  --scan-interval-ms 60000 \
  --batch-max-records 1 \
  --batch-timeout-ms 5000
diavasi group start orders-rec
```

`--scan-interval-ms` is optional. Omitting it leaves the default of 5000. The minimum is 100. A lookback of N keys is not a time bound. A `timestamptz` column needs `lookback_ms` on the reconcile policy instead of a key count. Composite, text, bytea, and uuid order keys are rejected.

## Window

With `lookback_keys` 2 and a frontier of 12, the window is the inclusive range `[11, 12]`. When the frontier moves to 21, the window becomes `[20, 21]`. The band that left, `[11, 20)`, is counted. The first count is a baseline. A later recount that is higher adds the difference to `late_beyond_window`. That counter is cumulative. A lower recount does not subtract. The band is dropped after `late_watch_epochs` (default 10).

A row inserted at 15 after the window has moved to `[20, 21]` is not delivered. It can increase `late_beyond_window` by 1 when band `[11, 20)` is recounted.

## Late commit

Under `best_effort`, a commit that becomes visible behind the frontier is omitted. Under `reconciled`, the next lookback page can schedule an identity that is still inside the window. That schedule writes a `Scheduled` ledger row before the record enters the buffer. A restart replays `Scheduled` and `Delivering` rows. Rediscovery acks do not move the committed cursor.

The script holds id 15 uncommitted while the frontier moves:

1. One session takes `pg_advisory_lock(15015)` and sleeps.
2. A second session inserts `(15, 150)` and then blocks on the same lock, so the insert stays uncommitted.
3. A third statement inserts `(20, 200)` and `(21, 210)`. Those rows are visible.
4. A worker acks 20 and 21. Id 21 is divisible by 7, so this consumer does not use the poison rule. Poisoning it would quarantine 21 before the window moved.
5. `diavasi group reconcile orders-rec` runs until the epoch is two past that point and `late_beyond_window` is still 0. That is the baseline count of band `[11, 20)`. The script stops there. Further scans would spend the band's `late_watch_epochs`.
6. The lock holder exits. The blocked session commits 15.
7. The next recount increases `late_beyond_window`. A worker that sits on the stream does not see 15, and `stage15.effects` has no row for it.

## Failing worker

The worker is `crates/diavasi/examples/stage15_worker.rs`. It joins the group over the data plane. With `DIAVASI_POISON=1` (the default) it poison-NACKs a one-record batch whose id is divisible by 7, and otherwise inserts an effects row and acks. On ids 1 through 12 that is only id 7. `attempt_id` 0 on an ack means the current lease. A poison NACK sends the batch's `attempt_id`.

A retryable NACK requeues with the group's backoff until `max_delivery_attempts`. Poison, or a lease that times out at that cap, writes a quarantine row in the same transaction as the cursor move past that key. A finite run can finish as `completed_with_exceptions`.

The application owns idempotency. The worker inserts with the ordering key, and the script runs the same statement again for key 11. The row count stays 1.

```sql
INSERT INTO stage15.effects (idempotency_key, total)
VALUES (11, 110)
ON CONFLICT (idempotency_key) DO NOTHING;
```

## Quarantine and redrive

A Postgres `int8` key is an `I64`, not a `U64`. After the poison NACK, `diavasi group quarantine orders-rec` lists one row: identity `[{"I64":7}]`, reason `poison_nack`.

```bash
diavasi group quarantine orders-rec
diavasi group redrive orders-rec --identity '[{"I64":7}]'
```

Redrive clears the quarantine row, resets the attempt budget, writes an audit row, and schedules the identity again. It does not rewind the committed cursor. The script then runs the worker with `DIAVASI_POISON=0`, which acks 7 and writes it once. A second redrive of the same key returns `redriven: false`. A synthetic group uses `[{"U64":42}]`.

## Limits

- A row that commits outside the watched bands is not delivered, and it is not counted after those bands are dropped.
- Updates and deletes are not merged. A ledger identity that a completed page walks past and does not return is marked `source_missing`. That is evidence, not a quarantine trigger. A row created and deleted between two scans, never written to the ledger, can still be missed.
- Leases in memory are dropped on process restart. Replay is the committed cursor plus ledger rows in `Scheduled` or `Delivering`.
