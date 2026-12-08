# Changelog

## 0.15.0 — Reconciliation and recovery

- `ConsumptionMode::Reconciled` enabled for a single integer or `timestamptz` key. Synthetic uses the same integer lookback as a test source. Composite, text, bytea, and uuid keys are rejected. Redis/Scylla/Mongo still reject reconciled mode.
- Store schema version 3: identity ledger, reconcile epochs, durable quarantine; v1/v2→v3 migrator; unknown schema fail-closed. v0.14 groups stay best-effort until a new reconciled run.
- Postgres and synthetic sources gain a bounded lookback scan (`reconcile_scan`) behind the discovery frontier. Late rows are a positive recount of a band that left the window, kept for `late_watch_epochs`. Deletes in that band can hide inserts.
- Delivery: `attempt_id` fencing on batches, ACK, and NACK. NACK is enabled, with backoff and then quarantine. A finite run can finish `completed_with_exceptions` when only quarantine remains. Control-plane redrive audits the action and does not move the committed cursor.
- APIs: `POST /v1/groups/{id}/reconcile`, `GET .../quarantine`, `POST .../quarantine/redrive`. Diagnostics expose quarantine, ledger, and epoch fields. The CLI mirrors them.
- Metrics: rediscoveries, late-beyond-window, late band delta, reconcile lag, scans, retries, lease expiries, stale attempts, ledger size, quarantine gauge, and ledger-quota exhaustion.
- Docs: ADR 0015, stage-15 tutorial, article *Reliable delivery is not reliable discovery*. The stage-15 bench note is a measurement plan. The release is in review, not tagged.
- CLI: `group create --scan-interval-ms` sets the reconcile scan period (default 5000, minimum 100). `./scripts/stage-15-tutorial.sh` runs the stage-15 walkthrough against `DATABASE_URL`.

### Rust API

Additive on the data plane, since server 0.15.0:

- `Nack` is a real frame. `reason` is at most 64 bytes of `[a-z0-9_.-]`. `NackClass` is `unspecified`, `retryable`, `poison`, or `retry_after`. `poison: true` still quarantines.
- `Renew` is envelope field 13. A mismatched `attempt_id` does not extend the lease.
- `attempt_id` 0 on ACK and NACK still means "the current lease".

`ReconcilePolicy` adds `lookback_ms`, `late_watch_epochs` (default 10), `domain`, `on_quota`, and `retry_after_cap_ms`. The run fingerprint hashes `lookback_keys`, `lookback_ms`, and `domain` only.

### Schema 3

Opening a schema 1 or 2 store migrates it in one transaction. Committed cursors stay. Existing groups are not marked reconciled. A v0.14 binary refuses a schema 3 file because the version is newer than it supports. There is no downgrade. Before the first 0.15 open, copy the store with `diavasi store backup <path>` (or `RedbStore::backup_to`). To roll back, stop the server and start 0.14 with `--store` pointing at that copy and the same store key.

## 0.14.0 — Consumption correctness

- Named consumption modes: `best_effort`, `monotonic`, `sealed`; `reconciled` rejected until a later release.
- Group create/status/checkpoint expose mode, provenance, source boundary, run fingerprint, run outcome, and discovery frontier.
- Finite runs auto-exhaust and complete when discovery is empty and in-flight work drains.
- Store schema version 2 with v1→v2 migrator preserving committed cursors; legacy groups labeled continuous best-effort.
- Fingerprint mismatch and snapshot boundary drift fail closed on open.
- Metrics: contract validation failures and run completions.
- Docs: ADR 0014, stage-14 tutorial/review, article *Ordered is not consumable*.

## 0.13.0

- Prior release baseline for this changelog entry.
