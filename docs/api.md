# HTTP API

The control plane listens on `--bind` (default `127.0.0.1:7700`), over HTTPS when the server has `--http-tls-cert` and `--http-tls-key`. Bodies are JSON. Every route except `/health` and `/ready` needs `Authorization: Bearer <token>`; a missing or wrong token is `401` with the body `unauthorized`. A request body over 88 KiB is `413`.

The examples use:

```bash
export DIAVASI_URL=http://127.0.0.1:7700
export AUTH="Authorization: Bearer $DIAVASI_API_TOKEN"
```

## Errors

A failed request returns a status and `{"error": "<message>"}`.

| Status | Meaning |
| --- | --- |
| 400 | Invalid input: a malformed id, a zero cap, a `batch_timeout_ms` under 100, a source spec the adapter rejects. |
| 404 | The group or connection does not exist. |
| 409 | The request conflicts with state: the id exists, the group is running (delete) or not running (drain), a second drain, a connection still in use, a temporary store key, a backup path that exists. |
| 503 | The group did not accept the command within 5 seconds. Retry. |
| 500 | Anything else. |

Ids of groups, connections, and consumers are 1 to 128 characters from `A-Z a-z 0-9 . _ - :`.

## Health and metrics

| Route | Auth | Returns |
| --- | --- | --- |
| `GET /health` | none | `200 ok` while the process runs. |
| `GET /ready` | none | `200 ok` when the store can be read, otherwise `503 not ready`. |
| `GET /metrics` | bearer | Prometheus text. See [observability.md](observability.md). |
| `GET /v1/status` | bearer | Version, schema version, running groups, bind address, `uptime_secs`, and `store_bytes`. |

```bash
curl -s -H "$AUTH" $DIAVASI_URL/v1/status
```

```json
{"version": "0.17.0", "schema_version": 5, "running_groups": ["orders"], "bind": "127.0.0.1:7700", "uptime_secs": 12, "store_bytes": 4096}
```

## Connections

A connection holds how to reach a database. The secret is sealed with the store key and never returned.

| Route | Returns |
| --- | --- |
| `POST /v1/connections` | The connection. `409` when the id exists or the server runs with a temporary store key. |
| `GET /v1/connections` | Every connection, sorted by id. |
| `GET /v1/connections/{id}` | One connection. |
| `DELETE /v1/connections/{id}` | `200` with an empty body. `409` while a group uses it. |

```bash
curl -s -H "$AUTH" -H 'content-type: application/json' $DIAVASI_URL/v1/connections -d '{
  "id": "pg-main", "kind": "postgres",
  "config_json": {"host": "db.internal", "port": 5432, "dbname": "app", "user": "diavasi", "sslmode": "require"},
  "secret": "s3cret"}'
```

```json
{"id": "pg-main", "kind": "postgres",
 "config_json": {"host": "db.internal", "port": 5432, "dbname": "app", "user": "diavasi", "sslmode": "require"},
 "secret_sealed": true}
```

`kind` is `postgres`, `mongodb`, `redis`, or `scylla`. The `config_json` keys for each are in [docs/adapters](adapters/); an unknown key fails the first group that uses the connection, and the error names the key. `secret` is 1 byte to 16 KiB; `config_json` is at most 64 KiB.

## Groups

| Route | Returns |
| --- | --- |
| `POST /v1/groups` | The group, stopped. For an adapter group the source is checked first. |
| `GET /v1/groups` | Every group, sorted by id. The body stays a JSON array. |
| `GET /v1/summary/groups` | One page of operator rows. Query: `after`, `limit` (default 50, max 100), `q` (group id substring, case-insensitive), `attention` (`1`, `true`, or `yes`). Attention is a failed lifecycle or outcome, waiting for a consumer, a quarantine row, or a last error in the last 10 minutes. Attention sorts first, then the name. `running` counts matching running groups before paging. `delivered_per_sec` sums each matching group's 5-second rate, also before paging. The full list is computed at most once per unix second, and concurrent misses share one fill. |
| `GET /v1/groups/{id}` | One group. |
| `DELETE /v1/groups/{id}` | `200` with an empty body. `409` while running. Removes the checkpoint and the group's metrics. |
| `POST /v1/groups/{id}/start` | The group, running. Starting a running group is not an error. |
| `POST /v1/groups/{id}/resume` | Same as start. |
| `POST /v1/groups/{id}/pause` | The group, stopped. Progress is saved; unacked batches are delivered again on the next start. |
| `POST /v1/groups/{id}/drain` | The group, draining. It delivers what it has read, reads nothing new, refuses new consumers, and stops when every record is acked. `409` when not running or already draining. |
| `GET /v1/groups/{id}/consumers` | Joined consumer ids, plus `details` (connected since, in flight, acked, ack rate over 5 seconds, last ack). `consumers` stays a list of strings. |
| `GET /v1/groups/{id}/checkpoint` | The stored and live committed cursors. |
| `GET /v1/groups/{id}/diagnostics` | Position, lag, counters, rates over 5 and 60 seconds, the last source error, and `rows_left` when the run is sealed and finite. See [observability.md](observability.md). |
| `GET /v1/groups/{id}/metrics` | Current Prometheus samples for this group, at most 200. Not a time series. |

Create:

```bash
curl -s -H "$AUTH" -H 'content-type: application/json' $DIAVASI_URL/v1/groups -d '{
  "group_id": "orders",
  "max_buffer_records": 4096, "max_buffer_bytes": 8388608,
  "batch_max_records": 200, "batch_timeout_ms": 30000,
  "ordering_contract": "postgres-keyset",
  "connection_id": "pg-main",
  "source_spec": {"table": "app.orders", "order_by": [{"column": "id", "type": "int8"}], "payload": ["id", "total"]}}'
```

| Field | Rule |
| --- | --- |
| `group_id` | An id as above. |
| `total_records`, `payload_size` | Synthetic groups only (no `connection_id`): records `1..=total_records` of `payload_size` bytes. Optional, default `0`. A non-zero value on an adapter group is `400`. |
| `max_buffer_records`, `max_buffer_bytes` | At least 1. Read-ahead stops at either cap. |
| `batch_max_records` | 1 to `max_buffer_records`. A batch also stops before 4 MiB less 64 KiB of payload. |
| `batch_timeout_ms` | At least 100. A batch not acked in time is delivered again. |
| `ordering_contract` | Optional label, at most 1024 bytes. Stored and shown, not interpreted. Defaults to `synthetic-u64`, or to the connection's `kind`. |
| `connection_id`, `source_spec` | Both or neither. The spec keys depend on the adapter; an unknown key or a wrong type is `400`, with the key named. |
| `consumption_mode` | Optional: `best_effort` (default), `monotonic`, `sealed`, `reconciled`. `reconciled` requires adapter capability. Object and file sources only accept the pairs in [docs/adapters/object.md](adapters/object.md). |
| `reconcile` | Optional policy when mode is `reconciled`: `lookback_keys`, `scan_interval_ms`, `ledger_quota`, `max_delivery_attempts`, retry backoff fields. Defaults apply for omitted fields. |
| `source_boundary` | Optional finite boundary. Synthetic groups with `total_records` get a synthetic boundary. Sealed adapter groups need `sealed_max_key` / `sealed_snapshot_id` on `source_spec` or this field. |

A group as returned:

```json
{"group_id": "orders", "total_records": 0, "payload_size": 0,
 "max_buffer_records": 4096, "max_buffer_bytes": 8388608, "batch_max_records": 200,
 "batch_timeout_ms": 30000, "ordering_contract": "postgres-keyset",
 "connection_id": "pg-main", "lifecycle": "Running", "next_batch_id": 1532, "running": true,
 "consumption_mode": "best_effort", "guarantee_provenance": "operator_asserted",
 "capabilities": {"best_effort": true, "monotonic": true, "sealed": true, "reconciled": true, "source_mode": null},
 "source_boundary": {"kind": "none"}, "run_fingerprint": "…", "run_outcome": "active", "run_id": "…"}
```

`lifecycle` agrees with `running`; see [operations.md](operations.md#lifecycle). Consumption fields follow [ADR 0014](adr/0014-consumption-contracts.md) and [ADR 0015](adr/0015-reconciliation-and-recovery.md).

Checkpoint:

```json
{"group_id": "orders", "durable_cursor": [{"I64": 9001}], "live_cursor": [{"I64": 9001}],
 "discovery_frontier": [{"I64": 9420}], "consumption_mode": "best_effort", "run_fingerprint": "…"}
```

A cursor is `null` at the start of the stream, otherwise an array of tagged values in order-by order: `I64` for integers and timestamps (microseconds for Postgres, milliseconds for MongoDB dates), `U64` for synthetic ids and Redis stream id parts, `Bytes` for text and binary keys. `live_cursor` is `null` when the group is not running and can lead `durable_cursor` by one checkpoint interval. `discovery_frontier` is the furthest ingested discovery position (defaults to the durable cursor for legacy checkpoints).

## Reconciliation and quarantine

| Route | Returns |
| --- | --- |
| `POST /v1/groups/{id}/reconcile` | Queue one reconcile page on a running reconciled group. Body: `{"dry_run": false}`. |
| `GET /v1/groups/{id}/quarantine` | Quarantine rows. `after` is an opaque key. `limit` defaults to the full list (deprecated) and is at most 200. `next` is absent on the full list and on the last page. |
| `GET /v1/groups/{id}/reconcile/history` | Epoch summaries, oldest first, at most 50 kept. |
| `GET /v1/groups/{id}/redrive` | Redrive audit rows. No secrets. |
| `POST /v1/groups/{id}/quarantine/redrive` | Clear one quarantine row and schedule it again. |

`identity` is an ordering value, the same shape as a cursor. A synthetic id is `[{"U64":42}]`. A Postgres `int8` or `timestamptz` (microseconds) is `[{"I64":42}]`. A value that is not an ordering is `400`. `dry_run: true` reports whether the row is quarantined and writes nothing. A redrive of a stopped group is stored as `redrive_pending` and applied on the next start.

Statuses:

| Request | Status |
| --- | --- |
| Reconcile on a group that is not `reconciled` | `400` |
| Live reconcile while the group is stopped | `409` |
| Dry-run reconcile while stopped | `200`, `tick_requested` false |
| Live reconcile while running | `200`, `tick_requested` and `queued` true |
| Redrive of an identity that is not quarantined | `200`, `redriven` false |
| Unknown group | `404` |

```bash
curl -s -H "$AUTH" -H 'content-type: application/json' \
  $DIAVASI_URL/v1/groups/orders/quarantine/redrive \
  -d '{"identity":[{"I64":42}],"dry_run":false}'
```

```json
{"group_id": "orders", "identity": [{"I64": 42}], "redriven": true}
```

```json
{"group_id": "orders", "tick_requested": true, "queued": true}
```

Diagnostics also expose `quarantine_count`, `ledger_entries`, `reconcile_epoch_id`, `reconcile_rediscovered`, `late_beyond_window`, `dropped_bands`, `source_missing`, and `reconcile_state` (`active` or `quota_exhausted`) when present. `source_missing` counts ledger identities a reconcile page walked past and did not return. It is not a quarantine reason.

CLI: `diavasi group create --consumption-mode reconciled --lookback-keys 2 --scan-interval-ms 200`, `diavasi group reconcile`, `diavasi group quarantine`, `diavasi group redrive --identity '[{"I64":42}]' --dry-run`. `--scan-interval-ms` is the reconcile scan period. Omitting it leaves the default of 5000. The minimum is 100.

## Store backup

| Route | Returns |
| --- | --- |
| `POST /v1/store/backup` | Copies the store to a new file on the server host and returns what it copied. |

```bash
curl -s -H "$AUTH" -H 'content-type: application/json' $DIAVASI_URL/v1/store/backup \
  -d '{"path": "/var/backups/diavasi/meta-2026-09-27.redb"}'
```

```json
{"path": "/var/backups/diavasi/meta-2026-09-27.redb", "connections": 2, "groups": 5}
```

`path` must be absolute (`400`) and must not exist (`409`); the parent directory must exist. The copy is one consistent read of connections, groups, and checkpoints, taken while groups keep running. Secrets stay sealed with the store key, so the backup needs that key to be used.

## Console

`diavasi serve --console` serves a read-only HTML console on the same listener. The flag is off by default. `GET /console` and `GET /console/assets/*` need no token. `GET /console/fragments/*` needs the same bearer token as `/v1`. The console does not call POST, PUT, PATCH, or DELETE. `--bind` is not forced to loopback: a non-loopback address serves this read view to anyone who has the admin token. See [ADR 0017](adr/0017-read-only-web-console.md).

`GET /v1/status` adds `uptime_secs` and `store_bytes`. Older clients still decode the previous fields.

## Data plane

Consumers do not use HTTP. They open `DataPlane.Consume` on `--data-bind` with TLS and the same bearer token. The session is in [ADR 0007](adr/0007-protocol-v1.md) and the SDKs in [clients/README.md](../clients/README.md). Batches may carry `attempt_id` / lease deadline; clients may `Ack` or `Nack` with the same `attempt_id` (0 means legacy). See [ADR 0015](adr/0015-reconciliation-and-recovery.md).
