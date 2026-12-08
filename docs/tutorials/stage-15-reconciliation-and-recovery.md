# Stage 15: Reconciliation and recovery

Opt-in `reconciled` discovery, plus delivery attempts, quarantine, and redrive. Companion: [ADR 0015](../adr/0015-reconciliation-and-recovery.md).

This walkthrough matches the CLI and the HTTP API. It has not been executed against a live Postgres in this tree. Treat the commands as the procedure, and check `diavasi group diagnostics` after each step.

## What you get

- Postgres, with a unique integer or `timestamptz` order column, or a synthetic group: a bounded lookback behind the discovery frontier.
- An identity ledger and reconcile epochs in store schema 3.
- NACK with attempt fencing. Exhaustion or poison writes a durable quarantine row. Control-plane redrive schedules that identity again.
- No broker, no exactly-once claim, and no silent upgrade of a v0.14 checkpoint into reconciled history.

## Postgres table

```sql
CREATE TABLE app.orders (
  id bigint PRIMARY KEY,
  total int NOT NULL
);
INSERT INTO app.orders (id, total) VALUES (1, 10), (2, 20);
```

```bash
diavasi connection add --id pg-main --kind postgres \
  --config-json '{"host":"127.0.0.1","port":5432,"user":"app","database":"app"}' \
  --secret-file ./pg.password
diavasi group create \
  --group-id orders-rec \
  --connection-id pg-main \
  --source-json '{"table":"app.orders","order_by":[{"column":"id","type":"int8"}],"payload":["id","total"]}' \
  --consumption-mode reconciled \
  --lookback-keys 1000
diavasi group start orders-rec
```

A lookback of N keys is not a time bound. A `timestamptz` column needs `lookback_ms` on the reconcile policy instead of a key count. Composite, text, bytea, and uuid order keys are rejected.

## Window

With `lookback_keys` 2 and a frontier of 12, the window is the inclusive range `[11, 12]`. When the frontier moves to 21, the window becomes `[20, 21]`. The band that left, `[11, 20)`, is counted. The first count is a baseline. A later recount that is higher adds the difference to `late_beyond_window`. That counter is cumulative. A lower recount does not subtract. The band is dropped after `late_watch_epochs` (default 10).

A row inserted at 15 after the window has moved to `[20, 21]` is not delivered. It can increase `late_beyond_window` by 1 when band `[11, 20)` is recounted.

## Late commit

Under `best_effort`, a commit that becomes visible behind the frontier is omitted. Under `reconciled`, the next lookback page can schedule an identity that is still inside the window. That schedule writes a `Scheduled` ledger row before the record enters the buffer. A restart replays `Scheduled` and `Delivering` rows. Rediscovery acks do not move the committed cursor.

To see it: begin a transaction, insert a key inside the current window, let the group advance past that key, then commit. After `diavasi group reconcile orders-rec`, diagnostics should show the identity scheduled, not a rewind of `committed_cursor`.

## Failing worker

Clients send `Nack`. `attempt_id` 0 means the current lease. A retryable NACK requeues with the group's backoff until `max_delivery_attempts`. Poison, or a lease that times out at that cap, writes a quarantine row in the same transaction as the cursor move past that key. A finite run can finish as `completed_with_exceptions`.

The application owns idempotency. A worker that inserts into an effects table should use the ordering key:

```sql
INSERT INTO app.effects (idempotency_key, total)
VALUES (42, 20)
ON CONFLICT (idempotency_key) DO NOTHING;
```

## Quarantine and redrive

A Postgres `int8` key is an `I64`, not a `U64`.

```bash
diavasi group quarantine orders-rec
diavasi group redrive orders-rec --identity '[{"I64":42}]'
diavasi group reconcile orders-rec
```

Redrive clears the quarantine row, resets the attempt budget, writes an audit row, and schedules the identity again. It does not rewind the committed cursor. A second redrive of the same key returns `redriven: false`. A synthetic group uses `[{"U64":42}]`.

## Limits

- A row that commits outside the watched bands is not delivered, and it is not counted after those bands are dropped.
- Updates and deletes are not merged. A row that vanishes is not written as `source_missing`.
- Leases in memory are dropped on process restart. Replay is the committed cursor plus ledger rows in `Scheduled` or `Delivering`.
