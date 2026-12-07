# Reliable delivery is not reliable discovery

Diavasi v0.15 separates two problems that operators often collapse into one.

**Delivery** is whether an assigned batch reaches a worker and is acked, nacked, timed out, or quarantined. Soft leases, attempt ids, and redrive close that loop without promising exactly-once.

**Discovery** is whether the source ever presented the identity to the consumer group. A keyset `fetch_after` only sees what is visible *ahead* of the frontier. A late-committing Postgres row behind that frontier is not a delivery failure — it was never discovered.

v0.14 named the gap (`best_effort` vs `monotonic` / `sealed`) and reserved `reconciled`. v0.15 implements a bounded answer: look back a configurable number of keys behind the discovery frontier, record identities in a ledger, and inject unseen ones into the delivery path without regressing cursors. Outside that window, metrics tell you something was late; the system does not pretend it was consumed.

That honesty matters. A lookback of N keys is not a latency SLO. Quarantine is not success. Redrive does not rewrite history. Clients still need idempotency keys. Direct-source architecture stays: no broker, no full-payload replica, no silent upgrade of a v0.14 checkpoint into reconciled coverage.

See [ADR 0015](../adr/0015-reconciliation-and-recovery.md) and the [stage-15 tutorial](../tutorials/stage-15-reconciliation-and-recovery.md).
