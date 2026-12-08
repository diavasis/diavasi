# Ordered is not consumable

A sorted keyset query is not a completeness proof. Diavasi v0.14 names that gap.

## Allocation vs visibility

Producers often allocate primary keys in order. Readers still only see committed rows. If transaction A allocates id `10`, transaction B commits id `11`, and a consumer advances past `11`, then A commits — a keyset scan from `11` never returns `10`. The table was ordered; the discovery was not complete.

That is not a Diavasi bug. It is the difference between **allocation order** and **visibility order**.

## Replay vs discovery

Diavasi already separates:

- **Committed checkpoint** — contiguous acked prefix; crash may redeliver, never skip an acked gap.
- **Discovery frontier** — furthest successfully fetched position; may lead the committed cursor.

Replay after a crash re-reads from the committed cursor. It cannot invent rows that became visible *behind* a frontier the consumer already passed.

## Modes

| Mode | Claim |
|------|--------|
| `best_effort` | New eligible rows may appear behind the frontier. Default for legacy groups. |
| `monotonic` | Under a validated uniqueness / producer contract, newly eligible rows do not appear behind the frontier. |
| `sealed` | Completeness is relative to an explicit finite boundary only. |
| `reconciled` | Bounded key-domain lookback (v0.15); see [reliable delivery is not reliable discovery](reliable-delivery-is-not-reliable-discovery.md). |

Status surfaces the **effective** mode and **provenance** (`adapter_supported`, `operator_asserted`, `runtime_validated`). An operator assertion is not proof.

## What Diavasi will not do silently

- Upgrade a legacy unlabeled group to `monotonic` or `sealed` without a new create.
- Reopen a sealed snapshot under a different snapshot id with the old checkpoint.
- Advertise Redis stream trim or unsafe non-unique orders as monotonic.

See [ADR 0014](../adr/0014-consumption-contracts.md) and the [stage-14 tutorial](../tutorials/stage-14-consumption-contracts.md).
