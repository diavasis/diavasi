use crate::core::{
    GroupId, IdentityLedgerEntry, LogicalCursor, QuarantineEntry, ReconcileEpoch, RedriveAuditEntry,
};

use super::error::StoreResult;
use super::types::{ConnectionRecord, GroupRecord};

/// Persistence for connections, groups, and committed cursors.
///
/// A successful return from [`Self::commit_progress`] or
/// [`Self::commit_checkpoint`] means the cursor is durable. Keys are group
/// and connection ids. [`RedbStore`](super::RedbStore) is the implementation
/// the server uses; a test can wrap it to count or fail writes.
pub trait StateStore: Send + Sync {
    /// The schema version this store writes.
    fn schema_version(&self) -> u32;

    /// Insert or replace a connection.
    fn put_connection(&self, conn: &ConnectionRecord) -> StoreResult<()>;
    /// The connection `id`, if stored.
    fn get_connection(&self, id: &str) -> StoreResult<Option<ConnectionRecord>>;
    /// Every connection, sorted by id.
    fn list_connections(&self) -> StoreResult<Vec<ConnectionRecord>>;
    /// Remove a connection. Removing a missing one is not an error.
    fn delete_connection(&self, id: &str) -> StoreResult<()>;

    /// Insert or replace a group record.
    fn put_group(&self, group: &GroupRecord) -> StoreResult<()>;

    /// Create a group and its checkpoint in one transaction. Fails with
    /// [`StoreError::GroupExists`](super::StoreError::GroupExists) when the id
    /// is taken, and then changes nothing.
    fn insert_group(&self, group: &GroupRecord, cursor: &LogicalCursor) -> StoreResult<()>;
    /// The group `id`, if stored.
    fn get_group(&self, id: &GroupId) -> StoreResult<Option<GroupRecord>>;
    /// Every group, sorted by id.
    fn list_groups(&self) -> StoreResult<Vec<GroupRecord>>;
    /// Remove a group and its checkpoint in one transaction.
    fn delete_group(&self, id: &GroupId) -> StoreResult<()>;

    /// The committed cursor of `id`. `None` at the start of the stream or for a missing group.
    fn load_checkpoint(&self, id: &GroupId) -> StoreResult<LogicalCursor>;

    /// Discovery frontier for `id`, defaulting to the committed cursor when absent.
    fn load_discovery_frontier(&self, id: &GroupId) -> StoreResult<LogicalCursor> {
        self.load_checkpoint(id)
    }

    /// Persist only the committed cursor (single write transaction).
    fn commit_checkpoint(&self, id: &GroupId, cursor: &LogicalCursor) -> StoreResult<()>;

    /// Atomically persist group metadata, committed cursor, and discovery frontier.
    /// Fails with [`StoreError::GroupNotFound`](super::StoreError::GroupNotFound) when
    /// the group was deleted, so a running group cannot recreate it.
    fn commit_progress(
        &self,
        group: &GroupRecord,
        cursor: &LogicalCursor,
        frontier: &LogicalCursor,
    ) -> StoreResult<()>;

    /// Like [`Self::commit_progress`], but invokes `before_commit` after staging writes
    /// and before the durability point (`txn.commit()`).
    fn commit_progress_with_hook(
        &self,
        group: &GroupRecord,
        cursor: &LogicalCursor,
        frontier: &LogicalCursor,
        before_commit: &dyn Fn() -> StoreResult<()>,
    ) -> StoreResult<()> {
        before_commit()?;
        self.commit_progress(group, cursor, frontier)
    }

    /// Upsert an identity ledger entry. Must succeed before delivery scheduling.
    fn put_identity_ledger(
        &self,
        group_id: &GroupId,
        entry: &IdentityLedgerEntry,
    ) -> StoreResult<()> {
        let _ = (group_id, entry);
        Ok(())
    }

    /// Load one identity ledger entry.
    fn get_identity_ledger(
        &self,
        group_id: &GroupId,
        identity: &crate::core::OrderingValue,
    ) -> StoreResult<Option<IdentityLedgerEntry>> {
        let _ = (group_id, identity);
        Ok(None)
    }

    /// Count ledger entries for a group (quota checks).
    fn count_identity_ledger(&self, group_id: &GroupId) -> StoreResult<u64> {
        let _ = group_id;
        Ok(0)
    }

    /// Persist reconcile epoch progress.
    fn put_reconcile_epoch(&self, group_id: &GroupId, epoch: &ReconcileEpoch) -> StoreResult<()> {
        let _ = (group_id, epoch);
        Ok(())
    }

    /// Load reconcile epoch progress.
    fn get_reconcile_epoch(&self, group_id: &GroupId) -> StoreResult<Option<ReconcileEpoch>> {
        let _ = group_id;
        Ok(None)
    }

    /// Epoch summaries, oldest first. `after` is the opaque epoch key from the
    /// previous page. The default has no history.
    fn list_reconcile_history(
        &self,
        group_id: &GroupId,
        after: Option<&str>,
        limit: usize,
    ) -> StoreResult<(Vec<crate::core::ReconcileEpochSummary>, Option<String>)> {
        let _ = (group_id, after, limit);
        Ok((Vec::new(), None))
    }

    /// Upsert a quarantine row.
    fn put_quarantine(&self, group_id: &GroupId, entry: &QuarantineEntry) -> StoreResult<()> {
        let _ = (group_id, entry);
        Ok(())
    }

    /// Quarantine rows in identity order, without decoding when the store can
    /// count keys. The default decodes the list.
    fn count_quarantine(&self, group_id: &GroupId) -> StoreResult<u64> {
        Ok(self.list_quarantine(group_id)?.len() as u64)
    }

    /// A page of quarantine rows. `after` is the opaque order key, exclusive.
    /// `limit == None` returns every row and no cursor, which is the v0.16 list.
    fn list_quarantine_page(
        &self,
        group_id: &GroupId,
        after: Option<&str>,
        limit: Option<usize>,
    ) -> StoreResult<(Vec<QuarantineEntry>, Option<String>)> {
        let all = self.list_quarantine(group_id)?;
        let mut passed = after.is_none();
        let mut chosen = Vec::new();
        for entry in all {
            let cursor = crate::core::identity_row_key(&entry.identity);
            if !passed {
                if after == Some(cursor.as_str()) {
                    passed = true;
                }
                continue;
            }
            chosen.push((cursor, entry));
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

    /// Redrive audit rows in time order. `after` is the opaque key suffix.
    fn list_redrive_audit(
        &self,
        group_id: &GroupId,
        after: Option<&str>,
        limit: usize,
    ) -> StoreResult<(Vec<crate::core::RedriveAuditEntry>, Option<String>)> {
        let _ = (group_id, after, limit);
        Ok((Vec::new(), None))
    }

    /// Remove a quarantine row (after redrive resolution).
    fn delete_quarantine(
        &self,
        group_id: &GroupId,
        identity: &crate::core::OrderingValue,
    ) -> StoreResult<()> {
        let _ = (group_id, identity);
        Ok(())
    }

    /// List quarantine rows for a group, sorted by identity.
    fn list_quarantine(&self, group_id: &GroupId) -> StoreResult<Vec<QuarantineEntry>> {
        let _ = group_id;
        Ok(vec![])
    }

    /// Ledger rows for one group.
    fn list_identity_ledger(&self, group_id: &GroupId) -> StoreResult<Vec<IdentityLedgerEntry>> {
        let _ = group_id;
        Ok(vec![])
    }

    /// Ledger rows in `(after, through]`. `None` is unbounded on that side.
    /// The default filters [`Self::list_identity_ledger`]. The redb store reads the
    /// order-preserving key range.
    fn list_identity_ledger_span(
        &self,
        group_id: &GroupId,
        after: Option<&crate::core::OrderingValue>,
        through: Option<&crate::core::OrderingValue>,
    ) -> StoreResult<Vec<IdentityLedgerEntry>> {
        let rows = self.list_identity_ledger(group_id)?;
        Ok(rows
            .into_iter()
            .filter(|entry| {
                let id = &entry.identity;
                after.is_none_or(|start| id > start) && through.is_none_or(|hi| id <= hi)
            })
            .collect())
    }

    /// Remove one ledger row.
    fn delete_identity_ledger(
        &self,
        group_id: &GroupId,
        identity: &crate::core::OrderingValue,
    ) -> StoreResult<()> {
        let _ = (group_id, identity);
        Ok(())
    }

    /// Lease epoch for attempt-id fencing. Zero when the group has never opened.
    fn load_lease_epoch(&self, group_id: &GroupId) -> StoreResult<u64> {
        let _ = group_id;
        Ok(0)
    }

    /// Persist the lease epoch.
    fn store_lease_epoch(&self, group_id: &GroupId, epoch: u64) -> StoreResult<()> {
        let _ = (group_id, epoch);
        Ok(())
    }

    /// Checkpoint and ledger rows in one transaction.
    fn commit_progress_and_ledger(
        &self,
        group: &GroupRecord,
        cursor: &LogicalCursor,
        frontier: &LogicalCursor,
        ledger: &[IdentityLedgerEntry],
        before_commit: &dyn Fn() -> StoreResult<()>,
    ) -> StoreResult<()> {
        self.commit_progress_with_hook(group, cursor, frontier, before_commit)?;
        self.put_identity_ledger_batch(group.group_id(), ledger)
    }

    /// Write ledger rows in one transaction. Default writes them one by one.
    fn put_identity_ledger_batch(
        &self,
        group_id: &GroupId,
        entries: &[IdentityLedgerEntry],
    ) -> StoreResult<()> {
        for entry in entries {
            self.put_identity_ledger(group_id, entry)?;
        }
        Ok(())
    }

    /// Quarantine rows, ledger updates, and the checkpoint in one transaction.
    ///
    /// The default writes each piece separately. [`RedbStore`](super::RedbStore)
    /// commits them together so a crash leaves both effects or neither.
    fn commit_quarantine_progress(
        &self,
        group: &GroupRecord,
        cursor: &LogicalCursor,
        frontier: &LogicalCursor,
        quarantine: &[QuarantineEntry],
        ledger: &[IdentityLedgerEntry],
        before_commit: &dyn Fn() -> StoreResult<()>,
    ) -> StoreResult<()> {
        let group_id = group.group_id();
        for entry in quarantine {
            self.put_quarantine(group_id, entry)?;
        }
        for entry in ledger {
            self.put_identity_ledger(group_id, entry)?;
        }
        self.commit_progress_with_hook(group, cursor, frontier, before_commit)
    }

    /// Append a redrive audit row.
    fn put_redrive_audit(&self, group_id: &GroupId, entry: &RedriveAuditEntry) -> StoreResult<()> {
        let _ = (group_id, entry);
        Ok(())
    }

    /// Queue a redrive that a stopped group will apply on start.
    fn put_redrive_pending(
        &self,
        group_id: &GroupId,
        entry: &crate::core::RedrivePending,
    ) -> StoreResult<()> {
        let _ = (group_id, entry);
        Ok(())
    }

    /// Pending redrives for a group.
    fn list_redrive_pending(
        &self,
        group_id: &GroupId,
    ) -> StoreResult<Vec<crate::core::RedrivePending>> {
        let _ = group_id;
        Ok(vec![])
    }

    /// Drop one pending redrive after the runtime has scheduled it.
    fn delete_redrive_pending(
        &self,
        group_id: &GroupId,
        identity: &crate::core::OrderingValue,
    ) -> StoreResult<()> {
        let _ = (group_id, identity);
        Ok(())
    }
}
