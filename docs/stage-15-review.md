# Stage 15 review: reconciliation and recovery

**Status:** in review for v0.15.0. `./scripts/check.sh` passed on this host on 2026-12-08. Not tagged. Do not publish from this review.

## What this run checked

`./scripts/check.sh` (Compose Postgres, MongoDB, Redis, and Scylla; `DIAVASI_REQUIRE_DB=1`; toolchain 1.97.1) finished exit 0 in about 3 minutes 17 seconds.

| Step | Result |
|---|---|
| `cargo fmt --check` | pass |
| `cargo clippy --all-targets --all-features -D warnings` | pass |
| `cargo doc` with `-D warnings` | pass |
| `cargo test --all --all-features` | pass. First pass: diavasi binary 12, dataplane client 1, CLI lifecycle 3, MongoDB 29 (1 ignored), Postgres 38 (1 ignored), Redis 21, Scylla 22 (1 ignored), diavasi-core 191, doctests 36 plus 2 per adapter. |
| `cargo deny check` | advisories, bans, licenses, and sources ok |
| `cargo llvm-cov --fail-under-lines 85` | pass. A later run of the same script, after typed keys and `redrive_pending`, was lines 89.07% (22762, 2488 missed). A third run, after the v0.14 probe and the late-band property test, was lines 89.14% (23084, 2508 missed). The gate is lines. |

Postgres `tests::late_visibility_outside_window_not_discovered` then passed 20 consecutive runs against `postgres://diavasi:diavasi@127.0.0.1:5433/diavasi` (about 149 seconds, each run asserted `1 passed`).

`clients/scripts/compat.sh` against SDK tag v0.1.0, with asdf pins `ASDF_PYTHON_VERSION=3.12.9`, `ASDF_ELIXIR_VERSION=main-otp-28`, `ASDF_ERLANG_VERSION=28.3.1`, `ASDF_NODEJS_VERSION=25.2.1`, `ASDF_RUST_VERSION=1.97.1`, finished exit 0. Python, Elixir (15 tests, 42 doctests, 0 failures), Rust, Go, JavaScript, and C each consumed records 1..8. Java was skipped (`gradle` is not installed). C# was skipped (`dotnet` is not installed). The script clones `diavasi-zig` and does not run it. An unpinned run stops with asdf exit 126 inside the SDK directories, because their `.tool-versions` files clear the host selection. SDK 0.1.0 has no NACK helper. The notebooks point at the HTTP quarantine routes.

The coverage job in `.github/workflows/ci.yml` now passes `--fail-under-lines 85` on `cargo llvm-cov report`, matching `check.sh`. That job was not executed on GitHub from this machine.

`DATABASE_URL=postgres://diavasi:diavasi@127.0.0.1:5433/diavasi ./scripts/stage-15-tutorial.sh` passed on 2026-12-08, exit 0, in about 3 minutes 19 seconds including the debug build. The script printed `stage 15 tutorial ok (late_beyond_window=1, cursor 21 -> 21)`. The integration job in `.github/workflows/ci.yml` runs that script after the stage 7 smoke. That job was not executed on GitHub from this machine.

## Delivered

- Reconciled mode for a single integer key or a `timestamptz` column. Synthetic groups use the same integer lookback. Composite, text, bytea, and uuid order keys are rejected at create.
- Store schema 3: identity ledger, reconcile epochs (with late bands), quarantine, redrive audit, lease epoch. v1 and v2 migrate in one transaction and keep the cursor. A newer schema version fails closed (`schema_version_too_new_is_rejected`). A store written by the v0.14.0 library migrates with its cursor and run meta. A crash after the new tables are opened and before the version write leaves schema 2. The v0.14.0 `RedbStore::open` refuses a schema 3 file (`v014_binary_migrates_and_fails_closed_on_schema_3`).
- Rediscovery does not move the committed cursor. Quarantine is written with the checkpoint, and the cursor can pass the quarantined key. A NACK that does not fit the buffer leaves inflight. A lease timeout that does not fit stays leased until attempts are exhausted, then `QuarantineReason::LeaseExpired`.
- `Scheduled` ledger rows are written before inject and replayed on open for synthetic records. External identities are requested with `FetchRequest::Exact`.
- Late rows are a positive recount of a fixed half-open band, cumulative in `late_beyond_window`. The first count of a band is a baseline.
- Data-plane `Nack` (class plus `poison`) and `Renew` (envelope field 13). `attempt_id` 0 accepts the current lease. A non-zero lease epoch occupies the high 32 bits.
- Control and CLI routes for diagnostics, quarantine, redrive, and reconcile (`queued` when a live tick is waiting).

## Guarantees this run actually exercised

- Cursor monotonicity across a rediscovery ack, quarantine that does not block commit, NACK while the buffer is full, redrive attempt reset, crash after the ledger schedule, schema v2 to v3, lease-epoch fencing, gRPC NACK then poison quarantine, and the CLI quarantine/redrive/reconcile path. Those tests are in the 191 diavasi-core tests and the lifecycle suite above.
- Postgres in-window rediscovery and the outside-window case: key 15 is counted as late and is not delivered. Twenty consecutive passes.
- Legacy ACK with `attempt_id` 0, via the golden fixture and via the v0.1.0 SDKs that completed in `compat.sh`.
- `reconcile_reference_model_reports_late_keys_within_watch`: every forward key `1..=total` is delivered, the committed cursor never decreases, and a row inserted into a watched band increases `late_beyond_window` on the next recount while that band is still inside `late_watch_epochs`.

## Still open

- The ack path still reads the ledger once per record. The writes are batched with the checkpoint.
- `IdentityLedgerState::Delivering` is unused. `SourceMissing` is written when a reconcile page walks past a ledger identity and does not return it. That count is evidence. It does not quarantine the row.
- [docs/bench/stage-15.md](bench/stage-15.md) is a measurement plan. No p99 or amplification number was measured.
- SDK packages have no NACK helper. Java and C# were not run. Git history was not rewritten.

## Intentionally out of this release

- S3 adapter, a broker, a full-payload replica, exactly-once delivery, a wall-clock lateness SLA, and latest-value merge for updates and deletes.
- Publishing crates or git tags.

## Quality gate

```bash
./scripts/check.sh
```

Line coverage threshold is 85%, in `scripts/check.sh` and on the CI coverage report step.
