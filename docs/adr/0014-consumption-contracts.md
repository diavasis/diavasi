# ADR 0014: Consumption contracts

## Status

Accepted in v0.14.0. Superseded for `reconciled` by [ADR 0015](0015-reconciliation-and-recovery.md) (v0.15.0); the mode inventory and other contracts below remain in force.

## Context

Through v0.13.0 Diavasi delivers at-least-once batches from a contiguous committed cursor (ADR 0002). Adapters declare query/resume shape (ADRs 0008–0011), but the control plane only stores a free-text `ordering_contract` label. Operators could not ask for, or read back, an explicit consumption guarantee. Polling after a keyset cursor cannot discover records that become visible behind that cursor. This release makes those limits named and testable before new adapters arrive.

**Baseline:** commit `12845e6`, workspace `0.13.0`, store schema version 1 (no migrator).

## Decision

### Terms

| Term | Meaning |
|------|---------|
| Source identity | Connection kind + connection id + canonical `source_spec` |
| Record identity | Source-native key (or collision-resistant encoding of key atoms); not a payload hash |
| Logical cursor | Existing `LogicalCursor` / `OrderingValue` |
| Discovery frontier | Furthest successfully fetched and ingested position (may lead committed) |
| Committed checkpoint | Contiguous acked prefix; durable progress |
| Delivery attempt | One assignment of a batch to a consumer |
| Run | One group's consumption identity: fingerprint of source + mode + boundary |
| Source boundary | Finite end (synthetic total, sealed max key, snapshot id) or none (continuous) |

### Modes

- **`best_effort`:** discovery may omit eligible records that become visible behind the frontier (late commits, non-unique order with `acknowledge_unsafe`, stream trim). Default for legacy groups.
- **`monotonic`:** under a validated source contract, no newly eligible record appears behind the committed discovery frontier. Requires uniqueness proven by catalog checks and forbids `acknowledge_unsafe`.
- **`sealed`:** a stable immutable finite boundary; completeness is relative to that boundary only.
- **`reconciled`:** reserved in v0.14 (create rejected, never silently downgraded). Implemented in v0.15 per [ADR 0015](0015-reconciliation-and-recovery.md).

### Capability layers

Guarantees are tagged with provenance: `adapter_supported`, `operator_asserted`, or `runtime_validated`. An assertion is not proof. Status exposes effective mode and provenance.

### Adapter inventory (v0.13 behavior)

| Adapter | Order | Identity | Visibility risk | Modes offered in v0.14 |
|---------|-------|----------|-----------------|------------------------|
| synthetic | `1..=total_records` | u64 id | None (in-memory) | sealed (finite), monotonic, best_effort |
| postgres | declared `order_by` ASC keyset | order columns | Concurrent inserts behind max key; non-unique order | best_effort default; monotonic if unique index prefix and not `acknowledge_unsafe`; sealed if explicit boundary in spec |
| mongodb | `order_by` / `_id` keyset | order fields | Same class as Postgres | same as postgres |
| redis | stream id via **XRANGE** (not XREADGROUP) | ms-seq pair | Trim past cursor → contract failure | best_effort only |
| scylla | partition clustering or token scan | clustering / token atoms | Ring/visibility assumptions; not a DB snapshot | best_effort default; monotonic only with documented unique clustering; sealed only with explicit boundary |

### Finite runs

A finite boundary may exhaust discovery (empty fetch at end) while in-flight work remains. **Exhausted** means discovery is done; **completed** means exhausted and buffer + in-flight are empty. Completion is durable and idempotent. Continuous groups keep using start/pause/resume/drain.

### Invariants

1. Committed cursor never advances past a gap in acknowledged discovered work.
2. Crash recovery may duplicate; it must not discard eligible discovered work already past the committed cursor.
3. Completeness claims are conditional on the validated mode and boundary.
4. Stale or fingerprint-incompatible cursors fail closed.
5. Never silently reopen a sealed snapshot under a different boundary.

### Deferred

Gap-free backfill-and-follow (snapshot → live) is an ADR-only note until a source provides a proven handoff. Bounded reconciliation shipped in v0.15 ([ADR 0015](0015-reconciliation-and-recovery.md)).

### Persistence

Store schema moves to version 2 with a migrator that preserves committed cursors and fills defaults: continuous `best_effort` with `operator_asserted` provenance for legacy groups.

## Consequences

- Create validation can reject unsupported mode/boundary pairs with 400.
- Group status and checkpoint gain mode, provenance, frontier, run fingerprint, and run outcome fields.
- Roadmap: v0.14.0 is consumption correctness; S3 shifts later; reconciliation landed in v0.15 ([ADR 0015](0015-reconciliation-and-recovery.md)).
- Data-plane protobuf is unchanged; client SDKs remain compatible for consume.
