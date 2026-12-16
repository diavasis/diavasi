use ::redb::TableDefinition;

pub const SCHEMA_VERSION: u32 = 5;
pub const SCHEMA_VERSION_KEY: &str = "schema_version";

/// Schema 5 tables. Values that name a record key store an [`crate::core::OrderingValue`],
/// not a JSON string. The redb key is [`crate::core::identity_row_key`]: a hex
/// encoding that sorts like the value. v1 and v2 open into this layout in one
/// transaction. v3 (the tagged v0.15.0 row shape, and the unreleased fixes
/// branch that still said schema 3) is rewritten in that same transaction.
/// v4 (tag v0.16.0) gains `started_ms`, `finished_ms`, `scanned`, and
/// `reconcile_epoch_history`. A newer version fails closed. There is no downgrade.
///
/// | Table | Key | Value |
/// | --- | --- | --- |
/// | `meta` | `schema_version` | `u32` = 5 |
/// | `connections` | connection id | `ConnectionRecord` |
/// | `groups` | group id | `GroupRecord` |
/// | `checkpoints` | group id | `CheckpointRecord` |
/// | `identity_ledger` | `group\0identity_key` | `IdentityLedgerEntry` |
/// | `reconcile_epochs` | group id | `ReconcileEpoch` |
/// | `reconcile_epoch_history` | `group\0{epoch_id:020}` | `ReconcileEpochSummary` |
/// | `quarantine` | `group\0identity_key` | `QuarantineEntry` |
/// | `redrive_audit` | `group\0millis\0identity_key` | `RedriveAuditEntry` |
/// | `redrive_pending` | `group\0identity_key` | `RedrivePending` |
/// | `lease_epoch` | group id | `u64` |
pub const META: TableDefinition<'_, &str, u32> = TableDefinition::new("meta");
pub const CONNECTIONS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("connections");
pub const GROUPS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("groups");
pub const CHECKPOINTS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("checkpoints");
/// Composite key `group_id\0identity_key` → [`crate::core::IdentityLedgerEntry`].
pub const IDENTITY_LEDGER: TableDefinition<'_, &str, &[u8]> =
    TableDefinition::new("identity_ledger");
/// Key `group_id` → [`crate::core::ReconcileEpoch`].
pub const RECONCILE_EPOCHS: TableDefinition<'_, &str, &[u8]> =
    TableDefinition::new("reconcile_epochs");
/// Key `group_id\0{epoch_id:020}` → [`crate::core::ReconcileEpochSummary`].
/// The newest 50 epochs per group are kept. Schema 5.
pub const RECONCILE_EPOCH_HISTORY: TableDefinition<'_, &str, &[u8]> =
    TableDefinition::new("reconcile_epoch_history");
/// Composite key `group_id\0identity_key` → [`crate::core::QuarantineEntry`].
pub const QUARANTINE: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("quarantine");
/// Composite key `group_id\0millis\0identity_key` → [`crate::core::RedriveAuditEntry`].
pub const REDRIVE_AUDIT: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("redrive_audit");
/// Composite key `group_id\0identity_key` → [`crate::core::RedrivePending`].
/// Written when a stopped group is redriven. Drained on the next start.
pub const REDRIVE_PENDING: TableDefinition<'_, &str, &[u8]> =
    TableDefinition::new("redrive_pending");
/// Key `group_id` → lease epoch. Incremented on every open so attempt ids from a previous process are fenced.
pub const LEASE_EPOCH: TableDefinition<'_, &str, u64> = TableDefinition::new("lease_epoch");

/// Build a composite store key for per-identity rows.
///
/// `identity_key` is [`crate::core::identity_row_key`] of an [`crate::core::OrderingValue`].
pub fn composite_key(group_id: &str, identity_key: &str) -> String {
    format!("{group_id}\0{identity_key}")
}
