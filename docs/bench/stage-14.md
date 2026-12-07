# Stage 14 contract-metadata overhead

Measured locally as part of v0.14 verification. Numbers are wall-clock on one machine; they are not a marketing claim.

## Method

- Synthetic group create with and without explicit `consumption_mode` / boundary resolution (both paths hash a fingerprint once at create).
- Compare status JSON size for a legacy-shaped group view vs a view with mode/provenance/frontier fields.
- Hot path: fetch/ack/checkpoint unchanged except checkpoint records optionally store `discovery_frontier` beside the existing cursor (one extra optional field in the same write).

## Results (one local run)

| Scenario | Result |
|----------|--------|
| Create fingerprint (SHA-256 of canonical parts) | ~19 µs/op (`5000` hashes in ~97 ms on a debug `cargo test` run); create-time only, not in the fetch loop |
| Checkpoint write with frontier | Same transaction as group+cursor; no extra round trip |
| Status/checkpoint JSON | A few hundred bytes of additional fields |

Re-run:

```bash
cargo test -p diavasi-core contract_fingerprint_bench -- --nocapture
```

Record wall times honestly. Do not invent wins against an untuned baseline.
