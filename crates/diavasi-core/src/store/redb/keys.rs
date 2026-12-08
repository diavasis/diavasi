use ::redb::TableDefinition;

pub const SCHEMA_VERSION: u32 = 3;
pub const SCHEMA_VERSION_KEY: &str = "schema_version";

pub const META: TableDefinition<'_, &str, u32> = TableDefinition::new("meta");
pub const CONNECTIONS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("connections");
pub const GROUPS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("groups");
pub const CHECKPOINTS: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("checkpoints");
/// Composite key `group_id\0identity_json` → IdentityLedgerEntry JSON.
pub const IDENTITY_LEDGER: TableDefinition<'_, &str, &[u8]> =
    TableDefinition::new("identity_ledger");
/// Key `group_id` → ReconcileEpoch JSON.
pub const RECONCILE_EPOCHS: TableDefinition<'_, &str, &[u8]> =
    TableDefinition::new("reconcile_epochs");
/// Composite key `group_id\0identity_json` → QuarantineEntry JSON.
pub const QUARANTINE: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("quarantine");
/// Composite key `group_id\0millis\0identity_json` → RedriveAuditEntry JSON.
pub const REDRIVE_AUDIT: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("redrive_audit");
/// Key `group_id` → lease epoch. Incremented on every open so attempt ids from a previous process are fenced.
pub const LEASE_EPOCH: TableDefinition<'_, &str, u64> = TableDefinition::new("lease_epoch");

/// Build a composite store key for per-identity rows.
pub fn composite_key(group_id: &str, identity_json: &str) -> String {
    format!("{group_id}\0{identity_json}")
}
