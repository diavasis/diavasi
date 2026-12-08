# Stage 15 reconcile overhead

Measured as an honest local note for v0.15. Numbers are wall-clock on one machine/config; they are not a marketing claim. Re-run on your hardware before quoting them.

## What moves

| Path | Cost shape |
|------|------------|
| Identity ledger / quarantine rows | One Redb put per scheduled or quarantined identity; disk growth ≈ O(unique identities in window × epochs retained) |
| `reconcile_scan` | Extra keyset `SELECT` pages over `[window_lo, window_hi]` plus a bounded below-window `COUNT` (≤1000) when a window completes |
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
| Below-window probe | Cap 1000 rows; constant extra query per completed epoch |

Do not invent wins against an untuned baseline.
