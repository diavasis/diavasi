# ADR 0015: Reconciliation and recovery

## Status

Accepted in v0.15.0.

## Context

v0.14 named consumption modes (`best_effort` / `monotonic` / `sealed`) and proved that a keyset cursor cannot discover records that become visible behind the discovery frontier (Postgres late-visibility fixture). `reconciled` was reserved and rejected. Delivery was soft-lease only: `batch_timeout` requeue, no NACK, no attempt fencing, no quarantine.

Operators need an opt-in path that rediscovers late-visible inserts inside a **documented bound**, and a formal recovery path when workers fail, without introducing a broker or claiming exactly-once side effects.

**Baseline:** commit `d4fc6a9`, workspace `0.14.0`, store schema version 2.

## Decision

### Strategies considered

| Strategy | Source load | Identity cost | Failures | Verdict |
|----------|-------------|---------------|----------|---------|
| Overlap / window lookback on order key | Bounded periodic scans behind frontier | Ledger of keys seen | Outside window invisible | **Selected** for Postgres |
| Periodic full table scan | High | Large ledger | Contiguous continuous tables impractical | Sealed audit only |
| Authoritative manifests | Needs producer infra | Low if trusted | Manifest lag | Deferred |
| Source watermarks / CDC | Native feed required | Medium | Not available on all adapters | Deferred |
| Explicit producer sealing | Operator process | Low | Human error | Already covered by `sealed` |

### Lateness clock

Lateness is measured in the **validated order-key domain**, not wall clock. Integer keys use `lookback_keys`. A `timestamptz` key uses `lookback_ms`. Composite keys, `text`, `bytea`, and `uuid` are rejected. When the window advances, rows in the band that left the window are counted and recounted for `late_watch_epochs`. A higher recount is `late_beyond_window`. Deletes in that band can hide inserts. Rows older than the watched bands are not detected.

### Identity and version

- **Identity** = ordering atoms (record key). Not a payload hash.
- v0.15 supports **immutable insert discovery** only.
- Disappearance vs ledger → `source_missing` evidence. No latest-value merge. No guarantee for create-and-delete between scans.

### First adapter

**Postgres** when catalog proves a unique `order_by` prefix and a reconcile policy is present. Synthetic uses the same integer lookback as a test source; its rows are not late, so a rescan does not prove lateness. Redis and Scylla do not offer `reconciled` in v0.15.

### Durable reconciliation

- Dual cursor unchanged: forward `discovery_frontier` never regresses; committed cursor never regresses.
- SCHEMA 3 adds identity ledger, reconcile epochs/continuations, quarantine ledger. Store references/identity, not full payloads by default.
- Never mark an identity seen before it is durably scheduled for delivery (crash between discover and schedule must rediscover).
- Rediscoveries inject into the delivery buffer without moving the forward frontier.
- v0.14 checkpoints are **not** reinterpreted as reconciled history. Coverage requires a new `reconciled` run (fingerprint) or an explicit baseline reconcile epoch.

### Delivery FSM

States: eligible → leased → acknowledged | retry scheduled → quarantined → resolved (redrive).

- Soft lease remains `batch_timeout`; optional wire `lease_deadline_unix_ms` / `attempt_id`.
- Activate reserved proto `Nack` with optional reason and attempt fencing.
- Stale ACK/NACK for an old `attempt_id` is a no-op.
- Bounded exponential backoff with jitter; max attempts then durable quarantine.
- Finite runs may end `completed_with_exceptions` when only quarantine remains.
- Redrive is an audited control-plane action; never rewinds the committed cursor.
- Client idempotency keys are application responsibility; Diavasi does not claim exactly-once external side effects.

### Compatibility

- Additive protobuf fields only. ACK-only clients remain valid.
- External SDK NACK helpers may lag; document the version boundary.

## Consequences

- Create may accept `consumption_mode: reconciled` when capabilities and policy validate.
- New control routes for reconcile initiation, quarantine list, and redrive.
- Metrics for lag, rediscoveries, late-beyond-window, stale attempts, quarantine size.
- Roadmap: v0.15 ships reconciliation + recovery; S3 remains later.
