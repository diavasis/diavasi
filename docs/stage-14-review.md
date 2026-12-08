# Stage 14 review: consumption correctness

**Status:** complete for v0.14.0. Stage 15 (reconciliation and recovery) shipped afterward; see [stage-15 review](stage-15-review.md).

## Delivered

- ADR 0014 inventory and contracts; README roadmap row for v0.14 = consumption correctness (S3 deferred)
- Core types: `ConsumptionMode`, provenance, `SourceBoundary`, `RunMeta`, discovery frontier
- Create/open validation per adapter; `reconciled` rejected; fingerprint fail-closed on mutation / snapshot mismatch
- Finite exhaustion → durable `exhausted` then `completed` via drain path; continuous groups unchanged aside from labels
- Store schema version 2 with v1→v2 migrator preserving committed cursors
- Control-plane / CLI exposure of mode, provenance, frontier, fingerprint, run outcome
- Metrics: `diavasi_contract_validation_failures_total`, `diavasi_group_run_completions_total`
- Tutorial, article, API and adapter notes

## Guarantees verified

- Legacy groups deserialize as continuous `best_effort` with `operator_asserted` provenance
- Schema v1 open migrates to v2 without moving the committed cursor
- Unsupported newer schema and schema 0 are refused
- `reconciled` create is HTTP 400
- Fingerprint mutation prevents start (contract failure)
- Finite synthetic run reaches `run_outcome=completed` after full ack
- Property tests: committed never moves backward; fetched frontier never lags committed
- Postgres (when `DATABASE_URL` set): late-commit behind frontier is omitted under best_effort; monotonic + `acknowledge_unsafe` rejected

## Intentionally not in Stage 14

- Implementing `reconciled` / full reconciliation (done in v0.15; see [stage-15 review](stage-15-review.md))
- Gap-free backfill-and-follow across snapshot→live
- S3 adapter
- Exactly-once claims or silent upgrade of legacy groups to stronger labels
- Data-plane protobuf changes

## Quality gate

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all --all-features
cargo deny check
```

## Benchmark note

Contract metadata is a SHA-256 over kind + connection + source_spec + mode + boundary at create/open, plus a few optional JSON fields on status. On identical hardware/config the overhead is create-time hashing and small JSON growth — not on the hot fetch/ack path except frontier persistence alongside the existing checkpoint write. See `docs/bench/stage-14.md` for measured numbers when recorded.
