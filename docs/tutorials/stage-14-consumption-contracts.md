# Tutorial: Stage 14 consumption contracts

This tutorial creates a finite sealed synthetic group, runs parallel consumers, interrupts and resumes, then inspects completion. Related: [ADR 0014](../adr/0014-consumption-contracts.md), [stage-14 review](../stage-14-review.md).

## 1. Start the server

```bash
cargo build -p diavasi
export PATH="$PWD/target/debug:$PATH"
mkdir -p /tmp/diavasi-s14
export DIAVASI_API_TOKEN=s14
diavasi serve --bind 127.0.0.1:7700 --data-bind 127.0.0.1:7710 \
  --store /tmp/diavasi-s14/state --token s14
```

## 2. Create a finite group with an explicit mode

```bash
export DIAVASI_URL=http://127.0.0.1:7700
export DIAVASI_API_TOKEN=s14

curl -fsS -X DELETE -H "Authorization: Bearer s14" \
  $DIAVASI_URL/v1/groups/sealed-demo || true

curl -fsS -H "Authorization: Bearer s14" -H 'content-type: application/json' \
  $DIAVASI_URL/v1/groups -d '{
  "group_id": "sealed-demo",
  "total_records": 40,
  "payload_size": 32,
  "max_buffer_records": 16,
  "max_buffer_bytes": 65536,
  "batch_max_records": 4,
  "batch_timeout_ms": 5000,
  "consumption_mode": "sealed"
}'
```

Confirm the response includes `consumption_mode`, `guarantee_provenance`, `source_boundary`, `run_fingerprint`, and `run_outcome`.

## 3. Start and consume with two workers

```bash
diavasi group start sealed-demo
diavasi group show sealed-demo
diavasi checkpoint show sealed-demo
```

Use any Stage 5 / Stage 11 client against the data plane (`127.0.0.1:7710`) with two consumer ids, or advance via the control plane helpers in tests. Ack every batch.

## 4. Interrupt and resume

While work remains:

```bash
diavasi group pause sealed-demo
diavasi group show sealed-demo   # run_outcome should be paused
diavasi group start sealed-demo # resumes; fingerprint must still match
```

## 5. Inspect completion

When discovery is empty and every discovered record is acked, the group drains and stops with `run_outcome=completed`:

```bash
diavasi group show sealed-demo
diavasi checkpoint show sealed-demo
```

`discovery_frontier` should meet or lead the durable cursor. A second start of a completed finite group is a new operator decision; do not mutate `source_spec` under the old fingerprint.

## 6. Rejected contracts

```bash
curl -s -H "Authorization: Bearer s14" -H 'content-type: application/json' \
  $DIAVASI_URL/v1/groups -d '{
  "group_id": "nope",
  "total_records": 4, "payload_size": 8,
  "max_buffer_records": 8, "max_buffer_bytes": 1024,
  "batch_max_records": 2, "batch_timeout_ms": 1000,
  "consumption_mode": "reconciled"
}'
```

On synthetic/Postgres this is accepted in v0.15 (see [stage-15](stage-15-reconciliation-and-recovery.md)). Redis/Scylla/Mongo still return HTTP 400.
