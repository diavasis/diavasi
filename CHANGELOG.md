# Changelog

## 0.15.0 — Reconciliation and recovery

- `ConsumptionMode::Reconciled` enabled for a single integer or `timestamptz` key. Synthetic uses the same integer lookback as a test source. Composite, text, bytea, and uuid keys are rejected. Redis/Scylla/Mongo still reject reconciled mode.
- Store schema version 3: identity ledger, reconcile epochs, durable quarantine; v1/v2→v3 migrator; unknown schema fail-closed. v0.14 groups stay best-effort until a new reconciled run.
- Postgres/synthetic `reconcile_scan` uses a bounded lookback. Late rows are a positive recount of a band that left the window, kept for `late_watch_epochs`. Deletes in that band can hide inserts.
- Delivery: `attempt_id` fencing on batches/ACK/NACK; NACK enabled with backoff then quarantine; `completed_with_exceptions` when only quarantine remains; control-plane redrive.
- APIs: `POST /v1/groups/{id}/reconcile`, `GET .../quarantine`, `POST .../quarantine/redrive`; diagnostics expose quarantine/ledger/epoch fields; CLI mirrors them.
- Metrics: rediscoveries, late-beyond-window, quarantine gauge.
- Docs: ADR 0015, stage-15 tutorial/review/bench note, article *Reliable delivery is not reliable discovery*; install/packaging examples point at `0.15.0`.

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
