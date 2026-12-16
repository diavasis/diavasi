# Changelog

## 0.17.0 — Read-only web console

Tagged as v0.17.0.

- `diavasi serve --console` serves an HTML console on the control-plane listener. The `console` feature is on by default in the `diavasi` binary and off by default in the library. The flag is off unless set. A binary built without the feature exits naming the feature. See [ADR 0017](docs/adr/0017-read-only-web-console.md). The pages are overview, groups, sources, and a group detail with progress, consumers, quarantine, reconcile history, and the redrive audit. Pause, resume, drain, and redrive stay CLI commands printed on the page. The console follows the system light or dark preference, and a header button switches it for the tab.
- The console is GET only. The shell is public and holds no group names. Fragments use the same bearer token as `/v1`. The token stays in page memory.
- `GET /v1/summary/groups` pages operator rows. It moved from `GET /v1/groups/summary` so a group id of `summary` stays a normal group. `GET /v1/groups` stays a JSON array. Each summary row includes `state`, the same badge the console and the TUI show. Consumer ids stay a string list, with a `details` array added. Diagnostics add rates, a redacted last error, and `rows_left` for a sealed finite run. `GET /v1/status` adds `uptime_secs` and `store_bytes`. Connection GET includes `groups`, the ids that read that connection.
- Quarantine accepts `after` and `limit`. Omitting `limit` still returns the full list and is deprecated. `GET /v1/groups/{id}/reconcile/history` and `GET /v1/groups/{id}/redrive` and `GET /v1/groups/{id}/metrics` are new. History and redrive are newest first unless `order=asc`. `diavasi group quarantine` pages 50 rows by default. `--limit 200` raises the page, and `next=` continues it.
- The TUI group list reads `GET /v1/summary/groups` and shows `state`.
- Library: `list_reconcile_history` and `list_redrive_audit` take `newest_first`. `samples` is crate-private. `Rates`, `LastError`, and `RowsLeftSample` stay re-exported. `GET /v1/groups/summary` is removed.
- Rates are a 60-slot ring sampled once a second. They are not durable. A restart returns zeros.
- `rows_left` for Postgres is refreshed by the runtime, default 30 seconds and never below 10, with a 5 second statement timeout. A timeout keeps the previous value.
- Schema is 5. A store from tagged 0.16.0 gains `started_ms`, `finished_ms`, and `scanned` on the current epoch and a `reconcile_epoch_history` table capped at 50. Migrated epochs have no times. A crash before the version write leaves schema 4. There is no downgrade. v0.16.0 refuses schema 5.
- `scripts/check.sh` requires 90% workspace line coverage. Benches, the demo consumer, and files named `tests.rs` are excluded, so a local cargo-llvm-cov 0.6 report matches CI. `diavasi-adapter-object` stays at 80%.

### Upgrade and rollback

Schema is 5. Opening a store from tag `v0.16.0` (schema 4) adds the epoch timing fields and creates `reconcile_epoch_history`. Copy the store with `diavasi store backup <path>` before the first open. A crash before the version write leaves schema 4. To roll back, stop the server and start the 0.16 binary on that copy. v0.16.0 refuses schema 5.

## 0.16.0 — Object and file references

Tagged as v0.16.0.

- Connection kinds `s3` and `file` (`diavasi-adapter-object`). The payload is a `diavasi.object.v1` reference envelope. The server does not download object bodies.
- Discovery modes: S3 `list`, `manifest`, and `relist`; files `walk`, `manifest`, and `rewalk`. `inventory` is rejected. Lexicographic order is not arrival order: monotonic mode requires `ordering: producer_monotonic` and is reported as operator-asserted. Directory buckets cannot use monotonic mode.
- `ReconcileDomain::Snapshot` lists the whole prefix or root. `lookback_keys` is not applied to byte keys. New identities go through the existing ledger.
- A sealed manifest's `sha256` is the run's snapshot boundary. A changed digest is a new run. A missing object or a failed ETag, version id, or digest stops the group instead of substituting newer bytes.
- Local files are confined with a directory file descriptor (`openat2` and `RESOLVE_BENEATH` on Linux when the syscall works; `O_NOFOLLOW` component walks elsewhere). A string prefix is not the confinement check.
- Metrics: `diavasi_object_source_errors_total`, list calls, listed keys, metadata bytes, and scan progress. Labels do not contain keys or paths.
- Group GET and `diavasi group show` include the resolved capabilities and `source_spec.mode`.
- A finite group does not fetch until a consumer has joined. The group would otherwise drain on an empty first page and then refuse the join. Diagnostics report `waiting_for_consumer` while that wait holds. Group GET does not.
- The S3 client is `object_store` 0.14.2. That closes the `quick-xml` advisories pinned by 0.11.2. Credential environment variables are an allowlist. `AWS_ENDPOINT` is not one of them. An empty connection secret is accepted for `s3` and `file` and rejected for every other kind.
- A file walk keeps its directory iterator across pages and checks the file type again before emitting a path, so a symlink swapped in between pages is not delivered.
- `scripts/check.sh` requires 80% line coverage on `diavasi-adapter-object` as well as on the workspace.
- `diavasi-object-bench` reads a one-million-entry JSONL manifest and lists an in-memory bucket. It is not part of `check.sh`.

### Rust API

- `SourceError` is `#[non_exhaustive]` and adds `Missing`, `VersionMismatch`, and `Throttled`. `Throttled` is retried. `Missing` and `VersionMismatch` stop the group.
- Group create and group view call `SourceFactory::capabilities`. `S3Factory` and `FileFactory` answer from the parsed spec. Other factories are unchanged.
- `SourceOpen` carries `group_id` and an optional `ObjectMetrics` handle.
- `ReconcileDomain::Snapshot` is the domain for object and file re-scans.
- `provenance_for` reports object and file monotonic groups as `OperatorAsserted`.
- `ObjectSource::from_store` and `S3Spec::parse` are public.

### Upgrade and rollback

Schema is 4. Opening a store from tag `v0.15.0` (schema 3) rewrites `identity_ledger`, `quarantine`, and `reconcile_epochs` in one transaction: `identity_json` and `window_*_json` become `OrderingValue` fields, new columns take their defaults, and ledger and quarantine rows are re-keyed so the key order matches the ordering value. `redrive_audit`, `redrive_pending`, and `lease_epoch` are created empty when they are missing. A crash before that transaction commits leaves schema 3. There is no downgrade. Copy the store with `diavasi store backup <path>` before the first open. To roll back, stop the server and start the 0.15 binary on that copy. A 0.15 binary refuses schema 4. `v0.15.1` is not tagged; this migration is the upgrade path from tag `v0.15.0`. The 0.15 binary does not know kinds `s3` and `file`.

## 0.15.0 — Reconciliation and recovery

- `ConsumptionMode::Reconciled` enabled for a single integer or `timestamptz` key. Synthetic uses the same integer lookback as a test source. Composite, text, bytea, and uuid keys are rejected. Redis/Scylla/Mongo still reject reconciled mode.
- Store schema version 3: identity ledger, reconcile epochs, durable quarantine; v1/v2→v3 migrator; unknown schema fail-closed. v0.14 groups stay best-effort until a new reconciled run.
- Postgres and synthetic sources gain a bounded lookback scan (`reconcile_scan`) behind the discovery frontier. Late rows are a positive recount of a band that left the window, kept for `late_watch_epochs`. Deletes in that band can hide inserts.
- Delivery: `attempt_id` fencing on batches, ACK, and NACK. NACK is enabled, with backoff and then quarantine. A finite run can finish `completed_with_exceptions` when only quarantine remains. Control-plane redrive audits the action and does not move the committed cursor.
- APIs: `POST /v1/groups/{id}/reconcile`, `GET .../quarantine`, `POST .../quarantine/redrive`. Diagnostics expose quarantine, ledger, and epoch fields. The CLI mirrors them.
- Metrics: rediscoveries, late-beyond-window, late band delta, reconcile lag, scans, retries, lease expiries, stale attempts, ledger size, quarantine gauge, and ledger-quota exhaustion.
- Docs: ADR 0015, stage-15 tutorial, article *Reliable delivery is not reliable discovery*. The stage-15 bench note is a measurement plan. The release is in review, not tagged.
- CLI: `group create --scan-interval-ms` sets the reconcile scan period (default 5000, minimum 100). `./scripts/stage-15-tutorial.sh` runs the stage-15 walkthrough against `DATABASE_URL`.

### Rust API

Additive on the data plane, since server 0.15.0:

- `Nack` is a real frame. `reason` is at most 64 bytes of `[a-z0-9_.-]`. `NackClass` is `unspecified`, `retryable`, `poison`, or `retry_after`. `poison: true` still quarantines.
- `Renew` is envelope field 13. A mismatched `attempt_id` does not extend the lease.
- `attempt_id` 0 on ACK and NACK still means "the current lease".

`ReconcilePolicy` adds `lookback_ms`, `late_watch_epochs` (default 10), `domain`, `on_quota`, and `retry_after_cap_ms`. The run fingerprint hashes `lookback_keys`, `lookback_ms`, and `domain` only.

### Schema 3

Opening a schema 1 or 2 store migrates it in one transaction. Committed cursors stay. Existing groups are not marked reconciled. A v0.14 binary refuses a schema 3 file because the version is newer than it supports. There is no downgrade. Before the first 0.15 open, copy the store with `diavasi store backup <path>` (or `RedbStore::backup_to`). To roll back, stop the server and start 0.14 with `--store` pointing at that copy and the same store key.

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
