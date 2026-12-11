# Stage 15 reconcile overhead — measurement plan

Not measured in this tree. The table below is the plan, not a result. Run it on your hardware with a `--release` build before quoting a number.

## What moves

| Path | Cost shape |
|------|------------|
| Identity ledger / quarantine rows | One Redb put per scheduled or quarantined identity; disk growth ≈ O(unique identities in window × epochs retained) |
| `reconcile_scan` | Extra keyset `SELECT` pages over `[window_lo, window_hi]`, plus one uncapped `COUNT` per watched band `[lo, hi)` |
| Assign / ack hot path | Unchanged except optional attempt fencing fields and, when reconciled, a ledger upsert on applied ack |
| NACK / timeout retry | Optional delayed requeue (`retry_backoff_ms`); default best_effort stays immediate |

## Suggested measurement

1. Same synthetic or Postgres group config twice: `best_effort` vs `reconciled` with `lookback_keys=1000`, `scan_interval_ms=5000`.
2. Record: ledger table size after N epochs, source queries per minute (adapter logs / Postgres `pg_stat_statements`), p99 assign latency from `diavasi_group_ack_latency_seconds` / a local harness.
3. Publish the table only with hardware, build profile (`--release`), and config listed.

## Placeholder results

| Scenario | Result |
|----------|--------|
| Reconcile on vs off, assign p99 | *not recorded in-tree yet — run locally* |
| Ledger growth per 10k rediscoveries | *not recorded in-tree yet — run locally* |
| Band recount | Not recorded. One uncapped `COUNT` per watched band, kept for `late_watch_epochs` (default 10) |

Do not invent wins against an untuned baseline.
