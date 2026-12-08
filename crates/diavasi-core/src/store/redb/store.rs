use std::path::Path;
use std::sync::Arc;

#[cfg(test)]
thread_local! {
    static CRASH_BEFORE_SCHEMA_VERSION: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// The next schema migration in this thread opens the v3 tables, then returns
/// before writing `schema_version`. The write transaction is dropped, so the
/// file stays on the old version. Used to test an interrupted migration.
#[cfg(test)]
pub(crate) fn arm_migration_crash() {
    CRASH_BEFORE_SCHEMA_VERSION.with(|flag| flag.set(true));
}

#[cfg(test)]
fn take_migration_crash() -> bool {
    CRASH_BEFORE_SCHEMA_VERSION.with(|flag| flag.replace(false))
}

use ::redb::{Database, ReadableTable};

use crate::core::{GroupId, LogicalCursor};
use crate::store::error::{StoreError, StoreResult};
use crate::store::trait_::StateStore;
use crate::store::types::{CheckpointRecord, ConnectionRecord, GroupRecord};

use crate::core::{
    IdentityLedgerEntry, OrderingValue, QuarantineEntry, ReconcileEpoch, RedriveAuditEntry,
    RedrivePending, identity_key,
};

use super::keys::{
    CHECKPOINTS, CONNECTIONS, GROUPS, IDENTITY_LEDGER, LEASE_EPOCH, META, QUARANTINE,
    RECONCILE_EPOCHS, REDRIVE_AUDIT, REDRIVE_PENDING, SCHEMA_VERSION, SCHEMA_VERSION_KEY,
    composite_key,
};

/// What [`RedbStore::backup_to`] copied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackupSummary {
    /// Connections copied.
    pub connections: usize,
    /// Groups copied, each with its checkpoint.
    pub groups: usize,
}

/// redb-backed [`StateStore`].
#[derive(Clone)]
pub struct RedbStore {
    db: Arc<Database>,
}

impl RedbStore {
    /// Create a store file at `path`. Fails when it cannot be created.
    pub fn create(path: impl AsRef<Path>) -> StoreResult<Self> {
        let db = Database::create(path.as_ref())?;
        let store = Self { db: Arc::new(db) };
        store.init_schema()?;
        Ok(store)
    }

    /// Open an existing store file. Fails on a schema version this build does not support.
    pub fn open(path: impl AsRef<Path>) -> StoreResult<Self> {
        let db = Database::open(path.as_ref())?;
        let store = Self { db: Arc::new(db) };
        store.check_or_init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> StoreResult<()> {
        let txn = self.db.begin_write()?;
        {
            let mut meta = txn.open_table(META)?;
            meta.insert(SCHEMA_VERSION_KEY, SCHEMA_VERSION)?;
            let _ = txn.open_table(CONNECTIONS)?;
            let _ = txn.open_table(GROUPS)?;
            let _ = txn.open_table(CHECKPOINTS)?;
            let _ = txn.open_table(IDENTITY_LEDGER)?;
            let _ = txn.open_table(RECONCILE_EPOCHS)?;
            let _ = txn.open_table(QUARANTINE)?;
            let _ = txn.open_table(REDRIVE_AUDIT)?;
            let _ = txn.open_table(REDRIVE_PENDING)?;
            let _ = txn.open_table(LEASE_EPOCH)?;
        }
        txn.commit()?;
        Ok(())
    }

    fn check_or_init_schema(&self) -> StoreResult<()> {
        let txn = self.db.begin_read()?;
        let meta = match txn.open_table(META) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => {
                drop(txn);
                return self.init_schema();
            }
            Err(e) => return Err(e.into()),
        };
        match meta.get(SCHEMA_VERSION_KEY)? {
            Some(v) => {
                let found = v.value();
                if found > SCHEMA_VERSION {
                    return Err(StoreError::SchemaVersion {
                        found,
                        supported: SCHEMA_VERSION,
                    });
                }
                if found < SCHEMA_VERSION {
                    drop(meta);
                    drop(txn);
                    return self.migrate_schema(found);
                }
            }
            None => {
                drop(meta);
                drop(txn);
                return self.init_schema();
            }
        }
        Ok(())
    }

    /// Tables for schema 3 are already open in the caller's write transaction.
    /// Returning here drops that transaction, so a crash between table creation
    /// and the version write leaves the previous schema version on disk.
    fn abort_migration_before_version_write() -> StoreResult<()> {
        #[cfg(test)]
        if take_migration_crash() {
            return Err(StoreError::SimulatedCrash(
                crate::store::CrashPoint::BeforeTxnCommit,
            ));
        }
        Ok(())
    }

    /// Migrate an older on-disk schema up to [`SCHEMA_VERSION`].
    fn migrate_schema(&self, from: u32) -> StoreResult<()> {
        if from > SCHEMA_VERSION {
            return Err(StoreError::SchemaVersion {
                found: from,
                supported: SCHEMA_VERSION,
            });
        }
        if from == SCHEMA_VERSION {
            return Ok(());
        }
        if from == 0 {
            return Err(StoreError::SchemaVersion {
                found: from,
                supported: SCHEMA_VERSION,
            });
        }
        // v1 -> v2: fill RunMeta defaults on groups; checkpoints keep cursor
        // (discovery_frontier defaults on decode).
        if from == 1 {
            let txn = self.db.begin_write()?;
            {
                let connections = txn.open_table(CONNECTIONS)?;
                let mut groups = txn.open_table(GROUPS)?;
                let keys: Vec<String> = groups
                    .iter()?
                    .map(|item| item.map(|(k, _)| k.value().to_string()))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut updates: Vec<(String, Vec<u8>)> = Vec::new();
                for key in keys {
                    let Some(v) = groups.get(key.as_str())? else {
                        continue;
                    };
                    let mut rec: GroupRecord = Self::decode(v.value())?;
                    if rec.run.is_none() {
                        let kind = match &rec.connection_id {
                            None => "synthetic".to_string(),
                            Some(cid) => match connections.get(cid.as_str())? {
                                Some(cv) => {
                                    let conn: ConnectionRecord = Self::decode(cv.value())?;
                                    conn.kind
                                }
                                None => "unknown".to_string(),
                            },
                        };
                        rec.run = Some(crate::core::RunMeta::legacy_best_effort(
                            rec.group_id().as_str(),
                            &kind,
                            rec.connection_id.as_deref(),
                            rec.source_spec.as_ref(),
                            crate::core::SourceBoundary::None,
                        ));
                        updates.push((key, Self::encode(&rec)?));
                    }
                }
                for (key, bytes) in updates {
                    groups.insert(key.as_str(), bytes.as_slice())?;
                }
                // Continue into v3 tables in the same transaction.
                let _ = txn.open_table(IDENTITY_LEDGER)?;
                let _ = txn.open_table(RECONCILE_EPOCHS)?;
                let _ = txn.open_table(QUARANTINE)?;
                let _ = txn.open_table(REDRIVE_AUDIT)?;
                let _ = txn.open_table(REDRIVE_PENDING)?;
                let _ = txn.open_table(LEASE_EPOCH)?;
                Self::abort_migration_before_version_write()?;
                let mut meta = txn.open_table(META)?;
                meta.insert(SCHEMA_VERSION_KEY, SCHEMA_VERSION)?;
            }
            txn.commit()?;
            return Ok(());
        }
        // v2 -> v3: create identity ledger / reconcile / quarantine tables.
        // Does not reinterpret existing groups as reconciled.
        if from == 2 {
            let txn = self.db.begin_write()?;
            {
                let _ = txn.open_table(IDENTITY_LEDGER)?;
                let _ = txn.open_table(RECONCILE_EPOCHS)?;
                let _ = txn.open_table(QUARANTINE)?;
                let _ = txn.open_table(REDRIVE_AUDIT)?;
                let _ = txn.open_table(REDRIVE_PENDING)?;
                let _ = txn.open_table(LEASE_EPOCH)?;
                Self::abort_migration_before_version_write()?;
                let mut meta = txn.open_table(META)?;
                meta.insert(SCHEMA_VERSION_KEY, SCHEMA_VERSION)?;
            }
            txn.commit()?;
            return Ok(());
        }
        Err(StoreError::SchemaVersion {
            found: from,
            supported: SCHEMA_VERSION,
        })
    }

    /// Write a consistent copy of the store to `path`, which must not exist.
    /// Everything is read in one read transaction, so the server keeps
    /// running and writing while the copy is made. The copy opens with
    /// [`RedbStore::open`] and needs the same store key for its secrets.
    ///
    /// ```
    /// use diavasi::store::{RedbStore, StateStore};
    /// let dir = tempfile::tempdir()?;
    /// let store = RedbStore::create(dir.path().join("meta.redb"))?;
    /// let summary = store.backup_to(dir.path().join("backup.redb"))?;
    /// assert_eq!(summary.groups, 0);
    /// let copy = RedbStore::open(dir.path().join("backup.redb"))?;
    /// assert!(copy.list_groups()?.is_empty());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn backup_to(&self, path: impl AsRef<Path>) -> StoreResult<BackupSummary> {
        let path = path.as_ref();
        if path.exists() {
            return Err(StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("{} already exists", path.display()),
            )));
        }
        let read = self.db.begin_read()?;
        let target = Database::create(path)?;
        let write = target.begin_write()?;
        let mut summary = BackupSummary::default();
        {
            let meta = read.open_table(META)?;
            let mut copy = write.open_table(META)?;
            for item in meta.iter()? {
                let (key, value) = item?;
                copy.insert(key.value(), value.value())?;
            }
            for (table, count) in [
                (CONNECTIONS, Some(&mut summary.connections)),
                (GROUPS, Some(&mut summary.groups)),
                (CHECKPOINTS, None),
                (IDENTITY_LEDGER, None),
                (RECONCILE_EPOCHS, None),
                (QUARANTINE, None),
            ] {
                let source = read.open_table(table)?;
                let mut copy = write.open_table(table)?;
                let mut rows = 0;
                for item in source.iter()? {
                    let (key, value) = item?;
                    copy.insert(key.value(), value.value())?;
                    rows += 1;
                }
                if let Some(count) = count {
                    *count = rows;
                }
            }
        }
        write.commit()?;
        Ok(summary)
    }

    fn encode<T: serde::Serialize>(value: &T) -> StoreResult<Vec<u8>> {
        Ok(serde_json::to_vec(value)?)
    }

    fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> StoreResult<T> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

impl StateStore for RedbStore {
    fn schema_version(&self) -> u32 {
        SCHEMA_VERSION
    }

    fn put_connection(&self, conn: &ConnectionRecord) -> StoreResult<()> {
        let bytes = Self::encode(conn)?;
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(CONNECTIONS)?;
            table.insert(conn.id.as_str(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn get_connection(&self, id: &str) -> StoreResult<Option<ConnectionRecord>> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(CONNECTIONS)?;
        match table.get(id)? {
            Some(v) => Ok(Some(Self::decode(v.value())?)),
            None => Ok(None),
        }
    }

    fn list_connections(&self) -> StoreResult<Vec<ConnectionRecord>> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(CONNECTIONS)?;
        let mut out: Vec<ConnectionRecord> = Vec::new();
        let iter = table.iter()?;
        for item in iter {
            let (_, v) = item?;
            out.push(Self::decode(v.value())?);
        }
        out.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(out)
    }

    fn delete_connection(&self, id: &str) -> StoreResult<()> {
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(CONNECTIONS)?;
            table.remove(id)?;
        }
        txn.commit()?;
        Ok(())
    }

    fn put_group(&self, group: &GroupRecord) -> StoreResult<()> {
        let bytes = Self::encode(group)?;
        let key = group.group_id().as_str();
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(GROUPS)?;
            table.insert(key, bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn insert_group(&self, group: &GroupRecord, cursor: &LogicalCursor) -> StoreResult<()> {
        let group_bytes = Self::encode(group)?;
        let checkpoint_bytes = Self::encode(&CheckpointRecord::new(cursor.clone()))?;
        let key = group.group_id().as_str();
        let txn = self.db.begin_write()?;
        {
            let mut groups = txn.open_table(GROUPS)?;
            if groups.get(key)?.is_some() {
                return Err(StoreError::GroupExists(key.to_string()));
            }
            groups.insert(key, group_bytes.as_slice())?;
            let mut checkpoints = txn.open_table(CHECKPOINTS)?;
            checkpoints.insert(key, checkpoint_bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn get_group(&self, id: &GroupId) -> StoreResult<Option<GroupRecord>> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(GROUPS)?;
        match table.get(id.as_str())? {
            Some(v) => Ok(Some(Self::decode(v.value())?)),
            None => Ok(None),
        }
    }

    fn list_groups(&self) -> StoreResult<Vec<GroupRecord>> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(GROUPS)?;
        let mut out: Vec<GroupRecord> = Vec::new();
        for item in table.iter()? {
            let (_, v) = item?;
            out.push(Self::decode(v.value())?);
        }
        out.sort_by(|a, b| a.group_id().as_str().cmp(b.group_id().as_str()));
        Ok(out)
    }

    fn delete_group(&self, id: &GroupId) -> StoreResult<()> {
        let prefix = format!("{}\0", id.as_str());
        let txn = self.db.begin_write()?;
        {
            let mut groups = txn.open_table(GROUPS)?;
            groups.remove(id.as_str())?;
            let mut checkpoints = txn.open_table(CHECKPOINTS)?;
            checkpoints.remove(id.as_str())?;
            let mut epochs = txn.open_table(RECONCILE_EPOCHS)?;
            epochs.remove(id.as_str())?;
            for table_def in [IDENTITY_LEDGER, QUARANTINE, REDRIVE_AUDIT, REDRIVE_PENDING] {
                let mut table = txn.open_table(table_def)?;
                let (start, end) = prefix_bounds(&prefix);
                let keys: Vec<String> = table
                    .range(start.as_str()..end.as_str())?
                    .filter_map(|item| item.ok().map(|(k, _)| k.value().to_string()))
                    .collect();
                for key in keys {
                    table.remove(key.as_str())?;
                }
            }
            let mut leases = txn.open_table(LEASE_EPOCH)?;
            leases.remove(id.as_str())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn load_checkpoint(&self, id: &GroupId) -> StoreResult<LogicalCursor> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(CHECKPOINTS)?;
        match table.get(id.as_str())? {
            Some(v) => {
                let rec: CheckpointRecord = Self::decode(v.value())?;
                Ok(rec.cursor)
            }
            None => Ok(None),
        }
    }

    fn load_discovery_frontier(&self, id: &GroupId) -> StoreResult<LogicalCursor> {
        let txn = self.db.begin_read()?;
        let table = txn.open_table(CHECKPOINTS)?;
        match table.get(id.as_str())? {
            Some(v) => {
                let rec: CheckpointRecord = Self::decode(v.value())?;
                Ok(rec.frontier())
            }
            None => Ok(None),
        }
    }

    fn commit_checkpoint(&self, id: &GroupId, cursor: &LogicalCursor) -> StoreResult<()> {
        let bytes = Self::encode(&CheckpointRecord::new(cursor.clone()))?;
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(CHECKPOINTS)?;
            table.insert(id.as_str(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn commit_progress(
        &self,
        group: &GroupRecord,
        cursor: &LogicalCursor,
        frontier: &LogicalCursor,
    ) -> StoreResult<()> {
        self.commit_progress_with_hook(group, cursor, frontier, &|| Ok(()))
    }

    fn commit_progress_with_hook(
        &self,
        group: &GroupRecord,
        cursor: &LogicalCursor,
        frontier: &LogicalCursor,
        before_commit: &dyn Fn() -> StoreResult<()>,
    ) -> StoreResult<()> {
        let group_bytes = Self::encode(group)?;
        let checkpoint_bytes = Self::encode(&CheckpointRecord::with_frontier(
            cursor.clone(),
            frontier.clone(),
        ))?;
        let key = group.group_id().as_str();
        let txn = self.db.begin_write()?;
        {
            let mut groups = txn.open_table(GROUPS)?;
            if groups.get(key)?.is_none() {
                return Err(StoreError::GroupNotFound(key.to_string()));
            }
            groups.insert(key, group_bytes.as_slice())?;
            let mut checkpoints = txn.open_table(CHECKPOINTS)?;
            checkpoints.insert(key, checkpoint_bytes.as_slice())?;
        }
        before_commit()?;
        txn.commit()?;
        Ok(())
    }

    fn put_identity_ledger(
        &self,
        group_id: &GroupId,
        entry: &IdentityLedgerEntry,
    ) -> StoreResult<()> {
        let key = composite_key(group_id.as_str(), &identity_key(&entry.identity));
        let bytes = Self::encode(entry)?;
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(IDENTITY_LEDGER)?;
            table.insert(key.as_str(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn get_identity_ledger(
        &self,
        group_id: &GroupId,
        identity: &OrderingValue,
    ) -> StoreResult<Option<IdentityLedgerEntry>> {
        let key = composite_key(group_id.as_str(), &identity_key(identity));
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(IDENTITY_LEDGER) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match table.get(key.as_str())? {
            Some(v) => Ok(Some(Self::decode(v.value())?)),
            None => Ok(None),
        }
    }

    fn count_identity_ledger(&self, group_id: &GroupId) -> StoreResult<u64> {
        let prefix = format!("{}\0", group_id.as_str());
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(IDENTITY_LEDGER) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(0),
            Err(e) => return Err(e.into()),
        };
        let (start, end) = prefix_bounds(&prefix);
        let mut n = 0u64;
        for item in table.range(start.as_str()..end.as_str())? {
            let _ = item?;
            n += 1;
        }
        Ok(n)
    }

    fn put_reconcile_epoch(&self, group_id: &GroupId, epoch: &ReconcileEpoch) -> StoreResult<()> {
        let bytes = Self::encode(epoch)?;
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(RECONCILE_EPOCHS)?;
            table.insert(group_id.as_str(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn get_reconcile_epoch(&self, group_id: &GroupId) -> StoreResult<Option<ReconcileEpoch>> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(RECONCILE_EPOCHS) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match table.get(group_id.as_str())? {
            Some(v) => Ok(Some(Self::decode(v.value())?)),
            None => Ok(None),
        }
    }

    fn put_quarantine(&self, group_id: &GroupId, entry: &QuarantineEntry) -> StoreResult<()> {
        let key = composite_key(group_id.as_str(), &identity_key(&entry.identity));
        let bytes = Self::encode(entry)?;
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(QUARANTINE)?;
            table.insert(key.as_str(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn delete_quarantine(&self, group_id: &GroupId, identity: &OrderingValue) -> StoreResult<()> {
        let key = composite_key(group_id.as_str(), &identity_key(identity));
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(QUARANTINE)?;
            table.remove(key.as_str())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn list_quarantine(&self, group_id: &GroupId) -> StoreResult<Vec<QuarantineEntry>> {
        let prefix = format!("{}\0", group_id.as_str());
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(QUARANTINE) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        let (start, end) = prefix_bounds(&prefix);
        let mut out = Vec::new();
        for item in table.range(start.as_str()..end.as_str())? {
            let (_, v) = item?;
            out.push(Self::decode(v.value())?);
        }
        out.sort_by(|a: &QuarantineEntry, b: &QuarantineEntry| a.identity.cmp(&b.identity));
        Ok(out)
    }

    fn list_identity_ledger(&self, group_id: &GroupId) -> StoreResult<Vec<IdentityLedgerEntry>> {
        let prefix = format!("{}\0", group_id.as_str());
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(IDENTITY_LEDGER) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        let (start, end) = prefix_bounds(&prefix);
        let mut out = Vec::new();
        for item in table.range(start.as_str()..end.as_str())? {
            let (_, v) = item?;
            out.push(Self::decode(v.value())?);
        }
        Ok(out)
    }

    fn delete_identity_ledger(
        &self,
        group_id: &GroupId,
        identity: &OrderingValue,
    ) -> StoreResult<()> {
        let key = composite_key(group_id.as_str(), &identity_key(identity));
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(IDENTITY_LEDGER)?;
            table.remove(key.as_str())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn load_lease_epoch(&self, group_id: &GroupId) -> StoreResult<u64> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(LEASE_EPOCH) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(0),
            Err(e) => return Err(e.into()),
        };
        Ok(table
            .get(group_id.as_str())?
            .map(|v| v.value())
            .unwrap_or(0))
    }

    fn store_lease_epoch(&self, group_id: &GroupId, epoch: u64) -> StoreResult<()> {
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(LEASE_EPOCH)?;
            table.insert(group_id.as_str(), epoch)?;
        }
        txn.commit()?;
        Ok(())
    }

    fn commit_progress_and_ledger(
        &self,
        group: &GroupRecord,
        cursor: &LogicalCursor,
        frontier: &LogicalCursor,
        ledger: &[IdentityLedgerEntry],
        before_commit: &dyn Fn() -> StoreResult<()>,
    ) -> StoreResult<()> {
        let group_bytes = Self::encode(group)?;
        let checkpoint_bytes = Self::encode(&CheckpointRecord::with_frontier(
            cursor.clone(),
            frontier.clone(),
        ))?;
        let key = group.group_id().as_str();
        let txn = self.db.begin_write()?;
        {
            let mut groups = txn.open_table(GROUPS)?;
            if groups.get(key)?.is_none() {
                return Err(StoreError::GroupNotFound(key.to_string()));
            }
            groups.insert(key, group_bytes.as_slice())?;
            let mut checkpoints = txn.open_table(CHECKPOINTS)?;
            checkpoints.insert(key, checkpoint_bytes.as_slice())?;
            if !ledger.is_empty() {
                let mut ledger_table = txn.open_table(IDENTITY_LEDGER)?;
                for entry in ledger {
                    let row_key = composite_key(key, &identity_key(&entry.identity));
                    let bytes = Self::encode(entry)?;
                    ledger_table.insert(row_key.as_str(), bytes.as_slice())?;
                }
            }
        }
        before_commit()?;
        txn.commit()?;
        Ok(())
    }

    fn put_identity_ledger_batch(
        &self,
        group_id: &GroupId,
        entries: &[IdentityLedgerEntry],
    ) -> StoreResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(IDENTITY_LEDGER)?;
            for entry in entries {
                let key = composite_key(group_id.as_str(), &identity_key(&entry.identity));
                let bytes = Self::encode(entry)?;
                table.insert(key.as_str(), bytes.as_slice())?;
            }
        }
        txn.commit()?;
        Ok(())
    }

    fn commit_quarantine_progress(
        &self,
        group: &GroupRecord,
        cursor: &LogicalCursor,
        frontier: &LogicalCursor,
        quarantine: &[QuarantineEntry],
        ledger: &[IdentityLedgerEntry],
        before_commit: &dyn Fn() -> StoreResult<()>,
    ) -> StoreResult<()> {
        let group_bytes = Self::encode(group)?;
        let checkpoint_bytes = Self::encode(&CheckpointRecord::with_frontier(
            cursor.clone(),
            frontier.clone(),
        ))?;
        let key = group.group_id().as_str();
        let txn = self.db.begin_write()?;
        {
            let mut groups = txn.open_table(GROUPS)?;
            if groups.get(key)?.is_none() {
                return Err(StoreError::GroupNotFound(key.to_string()));
            }
            groups.insert(key, group_bytes.as_slice())?;
            let mut checkpoints = txn.open_table(CHECKPOINTS)?;
            checkpoints.insert(key, checkpoint_bytes.as_slice())?;
            let mut quarantine_table = txn.open_table(QUARANTINE)?;
            for entry in quarantine {
                let row_key = composite_key(key, &identity_key(&entry.identity));
                let bytes = Self::encode(entry)?;
                quarantine_table.insert(row_key.as_str(), bytes.as_slice())?;
            }
            let mut ledger_table = txn.open_table(IDENTITY_LEDGER)?;
            for entry in ledger {
                let row_key = composite_key(key, &identity_key(&entry.identity));
                let bytes = Self::encode(entry)?;
                ledger_table.insert(row_key.as_str(), bytes.as_slice())?;
            }
        }
        before_commit()?;
        txn.commit()?;
        Ok(())
    }

    fn put_redrive_audit(&self, group_id: &GroupId, entry: &RedriveAuditEntry) -> StoreResult<()> {
        let key = format!(
            "{}\0{:020}\0{}",
            group_id.as_str(),
            entry.at_ms,
            identity_key(&entry.identity)
        );
        let bytes = Self::encode(entry)?;
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(REDRIVE_AUDIT)?;
            table.insert(key.as_str(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn put_redrive_pending(&self, group_id: &GroupId, entry: &RedrivePending) -> StoreResult<()> {
        let key = composite_key(group_id.as_str(), &identity_key(&entry.identity));
        let bytes = Self::encode(entry)?;
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(REDRIVE_PENDING)?;
            table.insert(key.as_str(), bytes.as_slice())?;
        }
        txn.commit()?;
        Ok(())
    }

    fn list_redrive_pending(&self, group_id: &GroupId) -> StoreResult<Vec<RedrivePending>> {
        let prefix = format!("{}\0", group_id.as_str());
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(REDRIVE_PENDING) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        let (start, end) = prefix_bounds(&prefix);
        let mut out = Vec::new();
        for item in table.range(start.as_str()..end.as_str())? {
            let (_, v) = item?;
            out.push(Self::decode(v.value())?);
        }
        Ok(out)
    }

    fn delete_redrive_pending(
        &self,
        group_id: &GroupId,
        identity: &OrderingValue,
    ) -> StoreResult<()> {
        let key = composite_key(group_id.as_str(), &identity_key(identity));
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(REDRIVE_PENDING)?;
            table.remove(key.as_str())?;
        }
        txn.commit()?;
        Ok(())
    }
}

/// Inclusive start and exclusive end for keys `{group}\0...`.
fn prefix_bounds(prefix: &str) -> (String, String) {
    let id = prefix.trim_end_matches('\0');
    (format!("{id}\0"), format!("{id}\u{1}"))
}
