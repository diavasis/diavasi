# Reliable delivery is not reliable discovery

Diavasi v0.15 separates two problems that operators often collapse into one.

**Delivery** is whether an assigned batch reaches a worker and is acked, nacked, timed out, or quarantined. Soft leases, attempt ids, and redrive close that loop. They do not promise exactly-once side effects.

**Discovery** is whether the source ever presented the identity to the group. A keyset `fetch_after` only sees what is visible ahead of the frontier. A Postgres row that commits behind that frontier was never discovered. Retrying the worker does not find it.

v0.14 named the gap (`best_effort`, `monotonic`, and `sealed`) and reserved `reconciled`. v0.15 adds a bounded lookback: scan a window behind the frontier, record identities in a ledger, and inject unseen ones into the buffer without moving the committed cursor backward.

## A late commit

```mermaid
sequenceDiagram
  participant P as Postgres
  participant D as Diavasi
  participant W as Worker
  P->>D: rows 11, 12 visible
  D->>W: deliver 11, 12
  W->>D: ack
  Note over P: BEGIN; INSERT 15; not committed
  P->>D: rows 20, 21 visible
  D->>W: deliver 20, 21
  Note over D: window moves from [11,12] to [20,21]
  P->>P: COMMIT 15
  D->>D: recount band [11,20): 2 becomes 3
  Note over D: late_beyond_window += 1; 15 is not delivered
```

With `lookback_keys` 2, frontier 12 keeps the inclusive window `[11, 12]`. Span is `lookback_keys - 1`. Frontier 21 moves the window to `[20, 21]`. The band that left is the half-open range `[11, 20)`. The first count of that band is a baseline and adds nothing. A later count of 3 against a baseline of 2 adds 1 to `late_beyond_window`. A count that falls, because of a delete, does not subtract. The band is dropped after `late_watch_epochs` completed epochs (default 10). Anything older than the dropped bands is invisible.

A timestamp key uses `lookback_ms`, converted to microseconds, instead of a key count. Composite keys, text, bytea, and uuid are rejected at create.

## What reconciled mode guarantees

- An identity inside the current window that the scan sees is written to the ledger as `Scheduled` before it enters the buffer. A crash after that write replays it on open.
- Acking a rediscovered identity does not move the committed cursor backward.
- Quarantine of a forward key and the cursor move past that key commit in one store transaction.
- Redrive clears the quarantine row, resets the attempt budget, and writes an audit row. It does not rewind the cursor.

## What it does not guarantee

- A row outside the watched bands is not delivered.
- Deletes in a band can hide inserts, because only a higher recount is reported.
- A row created and deleted between two scans can be missed if it never reached the ledger. A ledger identity that a completed page walks past and does not return is marked `SourceMissing`. That is evidence, not a quarantine trigger.
- Delivery is at least once. The worker needs its own idempotency key:

```sql
INSERT INTO effects (idempotency_key, payload)
VALUES ($1, $2)
ON CONFLICT (idempotency_key) DO NOTHING;
```

NACK is the worker's signal. `attempt_id` 0 still means the current lease, so an older client keeps working. A poison NACK, or a lease that expires at `max_delivery_attempts`, quarantines the identity. `GET /v1/groups/{id}/quarantine` lists it. Redrive puts it back on the schedule.

## Cost

Each scheduled or quarantined identity is a store row. Acknowledged rows below the completed window and at or below the committed cursor are pruned. `Scheduled` rows are kept so replay still works. `ledger_quota` stops new schedules; `on_quota` either reports that or pauses the group.

Each reconcile epoch reads the lookback window in pages and runs one `COUNT` per watched band, with no row cap. That is extra source load on top of the forward keyset read. Assign and ack are the same path as before, plus a ledger update when the group is reconciled. This repository does not publish timings for that overhead. [The measurement plan](../bench/stage-15.md) lists what to record: ledger bytes per 10k identities, queries per minute, and assign latency, on a `--release` build.

See [ADR 0015](../adr/0015-reconciliation-and-recovery.md) and the [stage-15 tutorial](../tutorials/stage-15-reconciliation-and-recovery.md).
