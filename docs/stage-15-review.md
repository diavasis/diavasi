# Stage 15 review: reconciliation and recovery

**Status:** complete for v0.15.0. Stop for review before Stage 16 (S3).

## Delivered

- ADR 0015; README roadmap row for v0.15 = reconciliation and recovery (S3 remains later)
- `ConsumptionMode::Reconciled` for Postgres (unique order prefix) and synthetic sealed rescan; others still reject
- Store schema version 3: identity ledger, reconcile epochs, quarantine; v2→v3 migrator; unknown schema fail-closed
- `RecordSource::reconcile_scan` + runtime fair forward/reconcile scheduler; ledger-before-schedule; no cursor regress
- Delivery FSM: `attempt_id` fencing, NACK, backoff, durable quarantine, `completed_with_exceptions`, control-plane redrive
- APIs/CLI/metrics for reconcile, quarantine, rediscoveries, late-beyond-window
- Tutorial, article, API/adapter/CHANGELOG updates; workspace `0.15.0`

## Guarantees verified

- Schema open/migrate to 3; too-old / too-new fail closed
- Synthetic reconciled create accepted; redis/mongo/scylla capability still reject
- Attempt fencing: stale ACK/NACK no-op; poison and max-attempts quarantine; NACK backoff when policy sets `retry_backoff_ms`
- Rediscovery does not move `fetched_cursor`; ack of behind-committed rediscovery does not rewind committed
- Durable quarantine + redrive clears row and re-arms ledger for next lookback
- Ledger quota stops further schedules; in-window property schedules all unseen keys
- Postgres: in-window rediscovery; outside-window not discovered + `late_beyond_window` hint (needs `DATABASE_URL`)

## Intentionally not in Stage 15

- S3 adapter
- Full-payload replica / broker
- Exactly-once semantics or wall-clock lateness SLAs
- Latest-value merge for updates/deletes
- Silent reinterpretation of v0.14 checkpoints as reconciled history
- Publishing crates or git tags (explicit ask later)

## Quality gate

```bash
./scripts/check.sh
```

## Benchmark note

See [docs/bench/stage-15.md](bench/stage-15.md). Reconcile adds query amplification and ledger growth; record assign p99 on/off on the same hardware before quoting numbers.
