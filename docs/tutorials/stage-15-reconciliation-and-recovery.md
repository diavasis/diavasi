# Stage 15: Reconciliation and recovery

Opt-in `reconciled` discovery plus delivery attempts, quarantine, and redrive. Companion: [ADR 0015](../adr/0015-reconciliation-and-recovery.md).

## What you get

- Postgres (unique order prefix) or synthetic: bounded **key-domain** lookback behind the discovery frontier.
- Identity ledger + reconcile epochs in store schema 3.
- NACK with attempt fencing; exhaustion or poison → durable quarantine; control-plane redrive.
- No broker, no exactly-once claims, no silent upgrade of a v0.14 checkpoint into reconciled history.

## Create a reconciled group

```bash
diavasi group create \
  --group-id orders-rec \
  --connection-id pg-main \
  --source-json '{"table":"app.orders","order_by":[{"column":"id","type":"int8"}],"payload":["id","total"]}' \
  --consumption-mode reconciled \
  --lookback-keys 1000
diavasi group start orders-rec
```

A lookback of N keys is not a time SLA. Rows that appear outside the window are reported (`late_beyond_window`), not discovered.

## Late visibility

Under `best_effort`, a late commit behind the frontier is omitted. Under `reconciled`, the next lookback page can rediscover in-window identities and schedule them without moving `fetched_cursor` backward. Contiguous commit for the forward stream is unchanged; rediscovery acks do not rewind the committed cursor.

## Failing worker, NACK, quarantine

Clients may send `Nack` with optional `attempt_id` (0 = legacy). Retryable NACKs requeue with backoff until `max_delivery_attempts`; poison or exhaustion writes a quarantine row. Finite runs may finish as `completed_with_exceptions` when only quarantine remains.

Use an application idempotency key on the business side: Diavasi is at-least-once for rediscovered and redelivered work.

## Redrive

```bash
diavasi group quarantine orders-rec
diavasi group redrive orders-rec --identity '[{"U64":42}]'
diavasi group reconcile orders-rec
```

Redrive clears quarantine and marks the identity eligible for the next lookback. It never rewinds the committed cursor.

## Honest limits

- Outside-window late rows stay undiscovered until the frontier and lookback cover them.
- Updates/deletes are not merged; disappearance vs ledger is `source_missing` evidence only.
- Inflight leases remain memory-only across process restart; restart replays from committed + ledger-scheduled work.
