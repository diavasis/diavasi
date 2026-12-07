# Changelog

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
