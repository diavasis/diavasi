# Operations

How a running server behaves, what its limits are, and what to do when a group stops.

## Lifecycle

`GET /v1/groups/{id}` reports `lifecycle` and `running`. They agree:

| `lifecycle` | `running` | Meaning |
| --- | --- | --- |
| `Stopped` | false | Created, paused, or drained. `group start` runs it. |
| `Running` | true | Reading the source, delivering, accepting acks and consumers. |
| `Draining` | true | Delivering what it already read. Reads nothing new and refuses new consumers. Becomes `Stopped` when every record is acked. |
| `Recovering` | false | Failed and waiting for its next restart. |
| `Failed` | false | Stopped by bad data. Not restarted; see below. |

The running group writes its lifecycle to the store. When the server starts, groups recorded as `Running` or `Draining` start again.

## Why a group stopped

`GET /v1/groups/{id}/diagnostics` reports `last_stop_reason` for the current process.

| Reason | What happened | What to do |
| --- | --- | --- |
| `paused` | `group pause`. | `group start` when wanted. |
| `drained` | A drain finished. | Nothing, or `group start`. |
| `shutdown` | The server stopped cleanly. | The group starts with the server. |
| `task aborted`, `task panicked` | The group task died. | The supervisor restarts it. A panic is a bug; report it with the logs. |
| A connection or timeout message | The source could not be reached (transient). | The supervisor restarts it with growing delays; fix the database or network. |
| A data message, such as a wrong type, an undecodable value, a record not after the cursor, or `trimmed past the committed cursor` | The data broke the source contract. The lifecycle is `Failed`, and `diavasi_group_contract_failures_total` goes up. | Fix the data or the `source_spec`, then `group start`. Restarting reads the same data and fails again. |

## Restarts

A group that fails with a transient error restarts from its committed cursor after 250 ms, then 500 ms, doubling to 30 s while it keeps failing. A group that ran for 60 s before failing starts over at 250 ms. There is no restart limit. `diavasi_group_restarts_total` counts successful restarts and `diavasi_group_recovery_failures_total` counts restarts that could not open the source. `group pause` cancels a pending restart.

## Shutdown and start

SIGINT or SIGTERM stops the HTTP and gRPC servers, and each running group saves its progress without changing its lifecycle. Consumers see their stream end; unacked batches are delivered again after the restart. At start, a group whose source cannot be opened yet goes onto the restart schedule instead of failing the server.

## Delivery and checkpoints

Delivery is at-least-once. A record can be delivered again after a crash, a pause, a batch timeout, or a consumer that drops its stream. Consumers must tolerate repeats.

By default an ack is answered after the committed cursor it produced is written. Acks that wait together share one write. `--checkpoint-interval-ms <n>` answers acks at once and writes at most every `n` ms; a crash then replays up to `n` ms of acked records in exchange for fewer writes.

## Limits

| Limit | Value |
| --- | --- |
| Id length and characters | 1 to 128, `A-Z a-z 0-9 . _ - :` |
| Request body | 88 KiB |
| Connection secret | 1 byte to 16 KiB |
| `config_json` | 64 KiB |
| `ordering_contract` | 1024 bytes |
| `batch_timeout_ms` | at least 100 |
| Batch payload | 4 MiB less 64 KiB, or one larger record alone |
| `max_in_flight` per stream | 1 to 1024, default 1 |
| Heartbeat | server sends every 5 s; closes a stream silent for 30 s |
| Idle wait for records | a consumer's request waits up to 1 s |
| Idle source reads | back off from 5 ms to 1 s while the source has nothing new |
| Command answer | 5 s, then `503` |

Consumers per group and groups per process are not capped.

## Security

- One bearer token protects `/v1`, `/metrics`, and the data plane. Anyone with it can create connections, read diagnostics, and consume every group.
- The control plane is plain HTTP unless `--http-tls-cert` and `--http-tls-key` are given; then it is HTTPS only. Without them, bind it to localhost or put a TLS proxy in front when it is reachable from other hosts. The bearer token travels in every request, so do not send it over plain HTTP across a network.
- The data plane is TLS. Without `--tls-cert` and `--tls-key`, the server generates a local CA (`dataplane-ca.crt`), a certificate for `localhost` and `127.0.0.1`, and a key readable only by its owner, next to the store. Clients trust `dataplane-ca.crt`. `--tls-san <name-or-ip>` (repeatable) adds names to a newly generated certificate, so remote clients can connect by that name; an existing certificate is reused as is, so delete `dataplane.crt` and `dataplane.key` to regenerate it with new names. Or use a certificate of your own.
- `diavasi connection add` takes the secret from `--secret-file <path>`, `--secret-stdin`, or `DIAVASI_CONNECTION_SECRET`, which keep it out of the process list and shell history. `--secret <value>` still works.
- Connection secrets are sealed with ChaCha20-Poly1305 under the store key. `config_json`, group definitions, and cursors are not encrypted.
- The store key is 32 bytes as 64 hex characters (`DIAVASI_STORE_KEY` or `--store-key`). The server refuses to start without it when the store holds a connection, and refuses a key that cannot open the stored secrets. There is no key rotation: to change the key, delete and recreate the connections.

## Backup and upgrade

The state is the store file (`--store`), the data-plane TLS files next to it, and the store key.

A running server copies its store with `diavasi store backup <absolute path>` (`POST /v1/store/backup`). The path is on the server host and must not exist. The copy is consistent and groups keep running while it is taken. To restore, stop the server and start it with `--store` pointing at the copy and the same store key.

Without the API, stop the server (SIGTERM) before copying the store file; redb allows one writer and a copy of a running store may be torn. Keep the key apart from the backup: without the key the connection secrets cannot be opened.

The store records a schema version. This tree writes schema version 4. Opening a schema 1 or 2 store migrates it in one transaction to 4 without moving committed cursors or reinterpreting groups as reconciled. Opening a store from tag `v0.15.0` (schema 3) rewrites identity ledger, quarantine, and reconcile epoch rows in that same kind of transaction, so the row key order matches the ordering value. A crash before the transaction commits leaves the old schema. Schema 0 and any version newer than this binary are refused. There is no downgrade. Take `diavasi store backup <path>` before the first open. A `v0.15.0` binary refuses schema 4. Start that binary on the copy if you need to roll back.

## Reconciled groups

A reconciled group scans a bounded window behind its frontier. Integer keys use `--lookback-keys`. A timestamp key needs `lookback_ms` on the policy. The identity ledger grows with keys inside that window. `ledger_quota` (default 1_000_000) stops new schedules. `on_quota: report` keeps the group running and sets `reconcile_state` to `quota_exhausted`. `on_quota: stop` pauses the group.

`diavasi group diagnostics <id>` shows `ledger_entries`, `quarantine_count`, `late_beyond_window`, and `dropped_bands`. `late_beyond_window` is the cumulative count of rows that appeared in a watched band after its first count. It is not a count of rows currently outside the window. Bands are kept for `late_watch_epochs` (default 10) and then dropped.

`diavasi group quarantine <id>` lists rows. A poison NACK, an attempt cap, or a lease that timed out at the cap writes one. `diavasi group redrive <id> --identity '<json>'` clears that row, resets the attempt budget, and schedules the key again. It does not move the committed cursor. Use the canonical key: `[{"I64":42}]` for Postgres `int8`, `[{"U64":42}]` for a synthetic id. `dry_run` is the HTTP body field; the CLI redrive always applies.

Back up the store before upgrading a process that will open a schema 2 or schema 3 file. Ledger and quarantine rows are not deleted by a pause. Prune removes acknowledged ledger rows that sit below the completed window and at or below the committed cursor. Scheduled and delivering rows are kept so a crash can replay them.

## Snapshot ledger

`relist` and `rewalk` use `ReconcileDomain::Snapshot`. Each epoch lists the whole prefix or root. The ledger keeps every identity at or below the snapshot frontier, which is the key of the forward cursor, not a later version of that key. Rows strictly below the frontier from an older epoch are pruned. Rows at the frontier stay, because a new version of the cursor key is still in scope. A large prefix grows the ledger toward `ledger_quota` (default 1_000_000). `on_quota: report` keeps the group running and sets `reconcile_state` to `quota_exhausted`. `on_quota: stop` pauses the group. Pause does not delete ledger rows. Backup the store before a long snapshot run if the prefix is large.

## Object quarantine

A worker NACK of `missing` or `version_mismatch` writes a quarantine row. The server does not fetch a newer object and call it the same record.

`version_mismatch` means the bytes or the validator changed after the envelope was assigned. Restoring the original bytes can make the validator match again. On MinIO, identical bytes restore a content-MD5 ETag. Then `diavasi group redrive <id> --identity '<json>'` schedules that identity again. The identity is the ledger value, not a display string. Redrive does not move the committed cursor. If the object is still different, the next exact read records `version_mismatch` and the quarantine row stays.

`missing` means the object or file was not there when the worker opened it. Put the object back, or restore the file, then redrive. If it is still missing, the exact read records `source_missing` and the quarantine row stays.

`diavasi group quarantine <id>` lists the rows. A redrive that has not been fetched yet leaves the row in place until the exact read injects the record or records the miss.
