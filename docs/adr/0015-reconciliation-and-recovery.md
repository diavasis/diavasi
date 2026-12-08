# ADR 0015: Reconciliation and recovery

## Status

In review for v0.15.0. Not tagged.

## Context

v0.14 named consumption modes (`best_effort` / `monotonic` / `sealed`) and proved that a keyset cursor cannot discover records that become visible behind the discovery frontier (Postgres late-visibility fixture). `reconciled` was reserved and rejected. Delivery was soft-lease only: `batch_timeout` requeue, no NACK, no attempt fencing, no quarantine.

Operators need an opt-in path that rediscovers late-visible inserts inside a **documented bound**, and a formal recovery path when workers fail, without introducing a broker or claiming exactly-once side effects.

**Baseline:** commit `d4fc6a9`, workspace `0.14.0`, store schema version 2.

## Decision

### Strategies considered

| Strategy | Source load | Identity cost | Failures | Verdict |
|----------|-------------|---------------|----------|---------|
| Overlap / window lookback on order key | Bounded periodic scans behind frontier | Ledger of keys seen | Outside window invisible | **Selected** for Postgres |
| Periodic full table scan | High | Large ledger | Rescanning a growing table is O(table) per epoch | Sealed audit only |
| Authoritative manifests | Needs producer infra | Low if trusted | Manifest lag | Deferred |
| Source watermarks / CDC | Native feed required | Medium | Not available on all adapters | Deferred |
| Explicit producer sealing | Operator process | Low | Human error | Already covered by `sealed` |

### Lateness clock

Lateness is measured in the **validated order-key domain**, not wall clock. Integer keys use `lookback_keys`. A `timestamptz` key uses `lookback_ms`. Composite keys, `text`, `bytea`, and `uuid` are rejected. When the window advances, rows in the band that left the window are counted and recounted for `late_watch_epochs`. A higher recount is `late_beyond_window`. Deletes in that band can hide inserts. Rows older than the watched bands are not detected.

### Identity and version

- **Identity** is the ordering atoms (the record key), not a payload hash.
- v0.15 supports **immutable insert discovery** only.
- A ledger identity that a completed page walks past and does not return is marked `SourceMissing`. That count is evidence. It does not quarantine the row. Deleting a row after it was acknowledged is normal. A row created and deleted between two scans, never written to the ledger, can still be missed. Deletes in a watched band can hide inserts.

### First adapter

**Postgres** when catalog proves a unique `order_by` prefix and a reconcile policy is present. Synthetic uses the same integer lookback as a test source; its rows are not late, so a rescan does not prove lateness. Redis and Scylla do not offer `reconciled` in v0.15.

### Durable reconciliation

- Dual cursor unchanged: forward `discovery_frontier` never regresses; committed cursor never regresses.
- Schema 3 adds an identity ledger, reconcile epochs and continuations, a quarantine table, a redrive audit table, a `redrive_pending` table, and a per-group lease epoch. Record keys in those rows are `OrderingValue`s. The redb key is `identity_key` of that value. The store keeps identity keys, not payloads. The table list is in `crates/diavasi-core/src/store/redb/keys.rs`.
- Never mark an identity seen before it is durably scheduled for delivery (crash between discover and schedule must rediscover).
- Rediscoveries inject into the delivery buffer without moving the forward frontier.
- v0.14 checkpoints are **not** reinterpreted as reconciled history. Coverage requires a new `reconciled` run (fingerprint) or an explicit baseline reconcile epoch.

### Delivery

| From | Event | To |
| --- | --- | --- |
| eligible | assign | leased |
| leased | ack | acknowledged |
| leased | retryable NACK or lease timeout under the attempt cap | retry scheduled, then eligible |
| leased | poison, attempt cap, or lease timeout at the cap | quarantined |
| quarantined | redrive | scheduled again, with a fresh attempt budget |

- The soft lease remains `batch_timeout`. `lease_deadline_unix_ms` on the wire is approximate. `attempt_id` fences the lease. `attempt_id` 0 accepts the current lease.
- `Nack` carries an optional reason and an attempt id. A reason that is not empty must be at most 64 bytes of `[a-z0-9_.-]`.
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
- Metrics, labeled by `group_id` and `adapter` unless noted: reconcile lag, reconcile scans, retries, lease expiries, stale attempts, ledger size, late band delta, rediscoveries, and late-beyond-window (`group_id` only). Quarantine size and ledger-quota exhaustion are `group_id` only.
- v0.15 is in review. S3 remains later.
