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
    IdentityLedgerEntry, IdentityLedgerState, OrderingValue, QuarantineEntry, QuarantineReason,
    ReconcileEpoch, ReconcileEpochSummary, RedriveAuditEntry, RedrivePending, identity_row_key,
    parse_identity_key,
};

use super::keys::{
    CHECKPOINTS, CONNECTIONS, GROUPS, IDENTITY_LEDGER, LEASE_EPOCH, META, QUARANTINE,
    RECONCILE_EPOCH_HISTORY, RECONCILE_EPOCHS, REDRIVE_AUDIT, REDRIVE_PENDING, SCHEMA_VERSION,
    SCHEMA_VERSION_KEY, composite_key,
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
    path: std::path::PathBuf,
}

impl RedbStore {
    /// Create a store file at `path`. Fails when it cannot be created.
    pub fn create(path: impl AsRef<Path>) -> StoreResult<Self> {
        let db = Database::create(path.as_ref())?;
        let store = Self {
            db: Arc::new(db),
            path: path.as_ref().to_path_buf(),
        };
        store.init_schema()?;
        Ok(store)
    }

    /// Open an existing store file. Fails on a schema version this build does not support.
    pub fn open(path: impl AsRef<Path>) -> StoreResult<Self> {
        let db = Database::open(path.as_ref())?;
        let store = Self {
            db: Arc::new(db),
            path: path.as_ref().to_path_buf(),
        };
        store.check_or_init_schema()?;
        Ok(store)
    }

    /// Bytes in the store file. Zero when the file cannot be stated.
    pub fn file_bytes(&self) -> u64 {
        std::fs::metadata(&self.path)
            .map(|meta| meta.len())
            .unwrap_or(0)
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
            let _ = txn.open_table(RECONCILE_EPOCH_HISTORY)?;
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

    /// Tables for the migration are already open in the caller's write transaction.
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
                // Continue into the current tables in the same transaction.
                let _ = txn.open_table(IDENTITY_LEDGER)?;
                let _ = txn.open_table(RECONCILE_EPOCHS)?;
                let _ = txn.open_table(RECONCILE_EPOCH_HISTORY)?;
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
        // v2 -> current: create identity ledger / reconcile / quarantine tables.
        // Does not reinterpret existing groups as reconciled.
        if from == 2 {
            let txn = self.db.begin_write()?;
            {
                let _ = txn.open_table(IDENTITY_LEDGER)?;
                let _ = txn.open_table(RECONCILE_EPOCHS)?;
                let _ = txn.open_table(RECONCILE_EPOCH_HISTORY)?;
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
        // v3 -> v4 row shape, then schema 5 history, in migrate_v3_to_v4.
        // The unreleased fixes branch stored OrderingValue at schema 3, keyed
        // by JSON text that does not sort like the value. Both become the
        // schema 4 row shape, keyed by identity_row_key, in one transaction.
        if from == 3 {
            return self.migrate_v3_to_v4();
        }
        if from == 4 {
            return self.migrate_v4_to_v5();
        }
        Err(StoreError::SchemaVersion {
            found: from,
            supported: SCHEMA_VERSION,
        })
    }

    fn migrate_v3_to_v4(&self) -> StoreResult<()> {
        let txn = self.db.begin_write()?;
        {
            rewrite_composite(&txn, IDENTITY_LEDGER, decode_ledger_v3)?;
            rewrite_composite(&txn, QUARANTINE, decode_quarantine_v3)?;
            rewrite_epochs(&txn)?;
            rewrite_pending(&txn)?;
            rewrite_audit(&txn)?;
            let _ = txn.open_table(LEASE_EPOCH)?;
            seed_epoch_history(&txn)?;
            Self::abort_migration_before_version_write()?;
            let mut meta = txn.open_table(META)?;
            meta.insert(SCHEMA_VERSION_KEY, SCHEMA_VERSION)?;
        }
        txn.commit()?;
        Ok(())
    }

    /// Schema 4 (tag v0.16.0) to schema 5: epoch timing fields decode with
    /// defaults, and the current epoch is copied into history with times absent.
    fn migrate_v4_to_v5(&self) -> StoreResult<()> {
        let txn = self.db.begin_write()?;
        {
            seed_epoch_history(&txn)?;
            Self::abort_migration_before_version_write()?;
            let mut meta = txn.open_table(META)?;
            meta.insert(SCHEMA_VERSION_KEY, SCHEMA_VERSION)?;
        }
        txn.commit()?;
        Ok(())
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

    fn quarantine_keys(&self, group_id: &GroupId) -> StoreResult<Vec<(String, Vec<u8>)>> {
        let prefix = format!("{}\0", group_id.as_str());
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(QUARANTINE) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let (start, end) = prefix_bounds(&prefix);
        let mut keys = Vec::new();
        for item in table.range(start.as_str()..end.as_str())? {
            let (k, v) = item?;
            let key = k.value();
            let cursor = key
                .split_once('\0')
                .map(|(_, rest)| rest.to_string())
                .unwrap_or_else(|| key.to_string());
            keys.push((cursor, v.value().to_vec()));
        }
        Ok(keys)
    }

    /// Insert one quarantine value without encoding it. Tests use this to show
    /// that counting does not decode the value.
    #[cfg(test)]
    pub(crate) fn insert_quarantine_raw(&self, key: &str, bytes: &[u8]) -> StoreResult<()> {
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(QUARANTINE)?;
            table.insert(key, bytes)?;
        }
        txn.commit()?;
        Ok(())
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
        let key = composite_key(group_id.as_str(), &identity_row_key(&entry.identity));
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
        let key = composite_key(group_id.as_str(), &identity_row_key(identity));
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
        let now = crate::samples::system_now_ms();
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(RECONCILE_EPOCHS)?;
            let mut epoch = epoch.clone();
            if let Some(prev) = table.get(group_id.as_str())? {
                let prev: ReconcileEpoch = Self::decode(prev.value())?;
                if prev.epoch_id == epoch.epoch_id {
                    if epoch.started_ms.is_none() {
                        epoch.started_ms = prev.started_ms;
                    }
                    if epoch.finished_ms.is_none() {
                        epoch.finished_ms = prev.finished_ms;
                    }
                    if epoch.scanned == 0 {
                        epoch.scanned = prev.scanned;
                    }
                }
            }
            if epoch.started_ms.is_none() {
                epoch.started_ms = Some(now);
            }
            if epoch.completed && epoch.finished_ms.is_none() {
                epoch.finished_ms = Some(now);
            }
            let bytes = Self::encode(&epoch)?;
            table.insert(group_id.as_str(), bytes.as_slice())?;
            drop(table);
            let mut history = txn.open_table(RECONCILE_EPOCH_HISTORY)?;
            let summary = epoch_summary(&epoch);
            let key = history_key(group_id.as_str(), epoch.epoch_id);
            history.insert(key.as_str(), Self::encode(&summary)?.as_slice())?;
            trim_epoch_history(&mut history, group_id.as_str())?;
        }
        Self::abort_migration_before_version_write()?;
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
        let key = composite_key(group_id.as_str(), &identity_row_key(&entry.identity));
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
        let key = composite_key(group_id.as_str(), &identity_row_key(identity));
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

    fn count_quarantine(&self, group_id: &GroupId) -> StoreResult<u64> {
        let prefix = format!("{}\0", group_id.as_str());
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(QUARANTINE) {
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

    fn list_quarantine_page(
        &self,
        group_id: &GroupId,
        after: Option<&str>,
        limit: Option<usize>,
    ) -> StoreResult<(Vec<QuarantineEntry>, Option<String>)> {
        let keys = self.quarantine_keys(group_id)?;
        page_decoded(&keys, after, limit, Self::decode)
    }

    fn list_reconcile_history(
        &self,
        group_id: &GroupId,
        after: Option<&str>,
        limit: usize,
    ) -> StoreResult<(Vec<ReconcileEpochSummary>, Option<String>)> {
        let prefix = format!("{}\0", group_id.as_str());
        let (start, end) = prefix_bounds(&prefix);
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(RECONCILE_EPOCH_HISTORY) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok((Vec::new(), None)),
            Err(e) => return Err(e.into()),
        };
        let mut keys = Vec::new();
        for item in table.range(start.as_str()..end.as_str())? {
            let (k, _) = item?;
            keys.push(k.value().to_string());
        }
        drop(table);
        drop(txn);
        let txn = self.db.begin_read()?;
        let table = txn.open_table(RECONCILE_EPOCH_HISTORY)?;
        let suffix = |key: &str| key.split('\0').nth(1).unwrap_or(key).to_string();
        let mut chosen = Vec::new();
        let mut passed = after.is_none();
        for key in &keys {
            let cursor = suffix(key);
            if !passed {
                if after == Some(cursor.as_str()) {
                    passed = true;
                }
                continue;
            }
            let Some(value) = table.get(key.as_str())? else {
                continue;
            };
            chosen.push((
                cursor,
                Self::decode::<ReconcileEpochSummary>(value.value())?,
            ));
        }
        let limit = limit.max(1);
        let more = chosen.len() > limit;
        chosen.truncate(limit);
        let next = if more {
            chosen.last().map(|(cursor, _)| cursor.clone())
        } else {
            None
        };
        Ok((chosen.into_iter().map(|(_, row)| row).collect(), next))
    }

    fn list_redrive_audit(
        &self,
        group_id: &GroupId,
        after: Option<&str>,
        limit: usize,
    ) -> StoreResult<(Vec<RedriveAuditEntry>, Option<String>)> {
        let prefix = format!("{}\0", group_id.as_str());
        let (start, end) = prefix_bounds(&prefix);
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(REDRIVE_AUDIT) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok((Vec::new(), None)),
            Err(e) => return Err(e.into()),
        };
        let mut rows = Vec::new();
        for item in table.range(start.as_str()..end.as_str())? {
            let (k, v) = item?;
            let key = k.value();
            let cursor = key
                .split_once('\0')
                .map(|(_, rest)| rest.to_string())
                .unwrap_or_else(|| key.to_string());
            rows.push((cursor, v.value().to_vec()));
        }
        drop(table);
        let mut passed = after.is_none();
        let mut chosen = Vec::new();
        for (cursor, bytes) in rows {
            if !passed {
                if after == Some(cursor.as_str()) {
                    passed = true;
                }
                continue;
            }
            chosen.push((cursor, Self::decode::<RedriveAuditEntry>(&bytes)?));
        }
        let limit = limit.max(1);
        let more = chosen.len() > limit;
        chosen.truncate(limit);
        let next = if more {
            chosen.last().map(|(cursor, _)| cursor.clone())
        } else {
            None
        };
        Ok((chosen.into_iter().map(|(_, row)| row).collect(), next))
    }

    fn list_identity_ledger_span(
        &self,
        group_id: &GroupId,
        after: Option<&OrderingValue>,
        through: Option<&OrderingValue>,
    ) -> StoreResult<Vec<IdentityLedgerEntry>> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(IDENTITY_LEDGER) {
            Ok(t) => t,
            Err(::redb::TableError::TableDoesNotExist(_)) => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        let start = match after {
            Some(value) => format!("{}\0{}\0", group_id.as_str(), identity_row_key(value)),
            None => format!("{}\0", group_id.as_str()),
        };
        let end = match through {
            Some(value) => format!("{}\0{}\0", group_id.as_str(), identity_row_key(value)),
            None => {
                let id = group_id.as_str();
                format!("{id}\u{1}")
            }
        };
        let mut out = Vec::new();
        for item in table.range(start.as_str()..end.as_str())? {
            let (_, v) = item?;
            out.push(Self::decode(v.value())?);
        }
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
        let key = composite_key(group_id.as_str(), &identity_row_key(identity));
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
                    let row_key = composite_key(key, &identity_row_key(&entry.identity));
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
                let key = composite_key(group_id.as_str(), &identity_row_key(&entry.identity));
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
                let row_key = composite_key(key, &identity_row_key(&entry.identity));
                let bytes = Self::encode(entry)?;
                quarantine_table.insert(row_key.as_str(), bytes.as_slice())?;
            }
            let mut ledger_table = txn.open_table(IDENTITY_LEDGER)?;
            for entry in ledger {
                let row_key = composite_key(key, &identity_row_key(&entry.identity));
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
            identity_row_key(&entry.identity)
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
        let key = composite_key(group_id.as_str(), &identity_row_key(&entry.identity));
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
        let key = composite_key(group_id.as_str(), &identity_row_key(identity));
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(REDRIVE_PENDING)?;
            table.remove(key.as_str())?;
        }
        txn.commit()?;
        Ok(())
    }
}

const EPOCH_HISTORY_KEEP: usize = 50;

fn history_key(group: &str, epoch_id: u64) -> String {
    format!("{group}\0{epoch_id:020}")
}

fn epoch_summary(epoch: &ReconcileEpoch) -> ReconcileEpochSummary {
    let state = if epoch.quota_exhausted {
        "quota_exhausted"
    } else if epoch.completed {
        "completed"
    } else {
        "active"
    };
    let duration_ms = match (epoch.started_ms, epoch.finished_ms) {
        (Some(start), Some(end)) if end >= start => Some(end - start),
        _ => None,
    };
    ReconcileEpochSummary {
        epoch_id: epoch.epoch_id,
        started_ms: epoch.started_ms,
        finished_ms: epoch.finished_ms,
        state: state.to_string(),
        scanned: epoch.scanned,
        rediscovered: epoch.rediscovered,
        source_missing: epoch.source_missing,
        late_beyond_window: epoch.late_beyond_window,
        ledger_rows: epoch.ledger_rows,
        duration_ms,
    }
}

fn trim_epoch_history(table: &mut ::redb::Table<'_, &str, &[u8]>, group: &str) -> StoreResult<()> {
    let (start, end) = prefix_bounds(&format!("{group}\0"));
    let mut keys = Vec::new();
    for item in table.range(start.as_str()..end.as_str())? {
        let (key, _) = item?;
        keys.push(key.value().to_string());
    }
    let extra = keys.len().saturating_sub(EPOCH_HISTORY_KEEP);
    for key in keys.into_iter().take(extra) {
        table.remove(key.as_str())?;
    }
    Ok(())
}

fn seed_epoch_history(txn: &::redb::WriteTransaction) -> StoreResult<()> {
    let epochs = txn.open_table(RECONCILE_EPOCHS)?;
    let mut history = txn.open_table(RECONCILE_EPOCH_HISTORY)?;
    let mut rows = Vec::new();
    for item in epochs.iter()? {
        let (key, value) = item?;
        rows.push((key.value().to_string(), value.value().to_vec()));
    }
    for (group, bytes) in rows {
        let epoch: ReconcileEpoch = serde_json::from_slice(&bytes)?;
        let key = history_key(&group, epoch.epoch_id);
        if history.get(key.as_str())?.is_some() {
            continue;
        }
        let summary = epoch_summary(&epoch);
        history.insert(key.as_str(), serde_json::to_vec(&summary)?.as_slice())?;
    }
    Ok(())
}

fn page_decoded<T>(
    rows: &[(String, Vec<u8>)],
    after: Option<&str>,
    limit: Option<usize>,
    decode: impl Fn(&[u8]) -> StoreResult<T>,
) -> StoreResult<(Vec<T>, Option<String>)> {
    let mut passed = after.is_none();
    let mut chosen: Vec<(String, T)> = Vec::new();
    for (cursor, bytes) in rows {
        if !passed {
            if after == Some(cursor.as_str()) {
                passed = true;
            }
            continue;
        }
        chosen.push((cursor.clone(), decode(bytes)?));
        if limit.is_some_and(|limit| chosen.len() > limit) {
            break;
        }
    }
    let Some(limit) = limit else {
        return Ok((chosen.into_iter().map(|(_, row)| row).collect(), None));
    };
    let more = chosen.len() > limit;
    chosen.truncate(limit);
    let next = if more {
        chosen.last().map(|(cursor, _)| cursor.clone())
    } else {
        None
    };
    Ok((chosen.into_iter().map(|(_, row)| row).collect(), next))
}

/// Inclusive start and exclusive end for keys `{group}\0...`.
fn prefix_bounds(prefix: &str) -> (String, String) {
    let id = prefix.trim_end_matches('\0');
    (format!("{id}\0"), format!("{id}\u{1}"))
}

fn bad_row(msg: impl std::fmt::Display) -> StoreError {
    use serde::de::Error;
    StoreError::Serde(serde_json::Error::custom(msg.to_string()))
}

fn ordering_from_json(raw: &str) -> StoreResult<OrderingValue> {
    parse_identity_key(raw).ok_or_else(|| bad_row(format!("not an ordering value: {raw}")))
}

#[derive(serde::Deserialize)]
struct V015LedgerRow {
    identity_json: String,
    first_seen_epoch: u64,
    last_seen_epoch: u64,
    state: IdentityLedgerState,
    attempts: u32,
}

#[derive(serde::Deserialize)]
struct V015QuarantineRow {
    identity_json: String,
    reason: QuarantineReason,
    attempts: u32,
    quarantined_at_ms: u64,
    #[serde(default)]
    note: Option<String>,
}

#[derive(serde::Deserialize)]
struct V015EpochRow {
    epoch_id: u64,
    #[serde(default)]
    window_hi_json: Option<String>,
    #[serde(default)]
    window_lo_json: Option<String>,
    #[serde(default)]
    continuation_json: Option<String>,
    completed: bool,
    rediscovered: u64,
    late_beyond_window: u64,
}

fn decode_ledger_v3(bytes: &[u8]) -> StoreResult<(OrderingValue, Vec<u8>)> {
    let value: serde_json::Value = serde_json::from_slice(bytes)?;
    let entry = if value.get("identity_json").is_some() {
        let old: V015LedgerRow = serde_json::from_value(value)?;
        IdentityLedgerEntry {
            identity: ordering_from_json(&old.identity_json)?,
            first_seen_epoch: old.first_seen_epoch,
            last_seen_epoch: old.last_seen_epoch,
            state: old.state,
            attempts: old.attempts,
        }
    } else {
        serde_json::from_value(value)?
    };
    let encoded = serde_json::to_vec(&entry)?;
    Ok((entry.identity, encoded))
}

fn decode_quarantine_v3(bytes: &[u8]) -> StoreResult<(OrderingValue, Vec<u8>)> {
    let value: serde_json::Value = serde_json::from_slice(bytes)?;
    let entry = if value.get("identity_json").is_some() {
        let old: V015QuarantineRow = serde_json::from_value(value)?;
        QuarantineEntry {
            identity: ordering_from_json(&old.identity_json)?,
            reason: old.reason,
            attempts: old.attempts,
            quarantined_at_ms: old.quarantined_at_ms,
            note: old.note,
            history: Vec::new(),
        }
    } else {
        serde_json::from_value(value)?
    };
    let encoded = serde_json::to_vec(&entry)?;
    Ok((entry.identity, encoded))
}

type CompositeDecode = fn(&[u8]) -> StoreResult<(OrderingValue, Vec<u8>)>;

fn rewrite_composite(
    txn: &::redb::WriteTransaction,
    def: ::redb::TableDefinition<'_, &str, &[u8]>,
    decode: CompositeDecode,
) -> StoreResult<()> {
    let mut table = txn.open_table(def)?;
    let mut rows = Vec::new();
    for item in table.iter()? {
        let (key, value) = item?;
        rows.push((key.value().to_string(), value.value().to_vec()));
    }
    for (key, bytes) in rows {
        let (identity, encoded) = decode(&bytes)?;
        let (group, _) = key
            .split_once('\0')
            .ok_or_else(|| bad_row(format!("row key has no group: {key}")))?;
        let new_key = composite_key(group, &identity_row_key(&identity));
        if new_key != key {
            table.remove(key.as_str())?;
        }
        table.insert(new_key.as_str(), encoded.as_slice())?;
    }
    Ok(())
}

fn rewrite_epochs(txn: &::redb::WriteTransaction) -> StoreResult<()> {
    let mut table = txn.open_table(RECONCILE_EPOCHS)?;
    let mut rows = Vec::new();
    for item in table.iter()? {
        let (key, value) = item?;
        rows.push((key.value().to_string(), value.value().to_vec()));
    }
    for (key, bytes) in rows {
        let value: serde_json::Value = serde_json::from_slice(&bytes)?;
        let legacy = value.get("window_lo_json").is_some()
            || value.get("window_hi_json").is_some()
            || value.get("continuation_json").is_some()
            || (value.get("bands").is_none() && value.get("ledger_rows").is_none());
        let epoch = if legacy {
            let old: V015EpochRow = serde_json::from_value(value)?;
            ReconcileEpoch {
                epoch_id: old.epoch_id,
                window_hi: old
                    .window_hi_json
                    .as_deref()
                    .map(ordering_from_json)
                    .transpose()?,
                window_lo: old
                    .window_lo_json
                    .as_deref()
                    .map(ordering_from_json)
                    .transpose()?,
                continuation: old
                    .continuation_json
                    .as_deref()
                    .map(ordering_from_json)
                    .transpose()?,
                completed: old.completed,
                rediscovered: old.rediscovered,
                late_beyond_window: old.late_beyond_window,
                ..ReconcileEpoch::default()
            }
        } else {
            serde_json::from_value(value)?
        };
        let encoded = serde_json::to_vec(&epoch)?;
        table.insert(key.as_str(), encoded.as_slice())?;
    }
    Ok(())
}

fn rewrite_pending(txn: &::redb::WriteTransaction) -> StoreResult<()> {
    let mut table = txn.open_table(REDRIVE_PENDING)?;
    let mut rows = Vec::new();
    for item in table.iter()? {
        let (key, value) = item?;
        rows.push((key.value().to_string(), value.value().to_vec()));
    }
    for (key, bytes) in rows {
        let entry: RedrivePending = serde_json::from_slice(&bytes)?;
        let (group, _) = key
            .split_once('\0')
            .ok_or_else(|| bad_row(format!("pending key has no group: {key}")))?;
        let new_key = composite_key(group, &identity_row_key(&entry.identity));
        if new_key != key {
            table.remove(key.as_str())?;
        }
        table.insert(new_key.as_str(), bytes.as_slice())?;
    }
    Ok(())
}

fn rewrite_audit(txn: &::redb::WriteTransaction) -> StoreResult<()> {
    let mut table = txn.open_table(REDRIVE_AUDIT)?;
    let mut rows = Vec::new();
    for item in table.iter()? {
        let (key, value) = item?;
        rows.push((key.value().to_string(), value.value().to_vec()));
    }
    for (key, bytes) in rows {
        let entry: RedriveAuditEntry = serde_json::from_slice(&bytes)?;
        let (group, _) = key
            .split_once('\0')
            .ok_or_else(|| bad_row(format!("audit key has no group: {key}")))?;
        let new_key = format!(
            "{group}\0{:020}\0{}",
            entry.at_ms,
            identity_row_key(&entry.identity)
        );
        if new_key != key {
            table.remove(key.as_str())?;
        }
        table.insert(new_key.as_str(), bytes.as_slice())?;
    }
    Ok(())
}
