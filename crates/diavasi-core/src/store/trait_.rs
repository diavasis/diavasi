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

    /// Epoch summaries. `after` is an exclusive cursor. `newest_first` reads
    /// the high end of the range. The default has no history.
    fn list_reconcile_history(
        &self,
        group_id: &GroupId,
        after: Option<&str>,
        limit: usize,
        newest_first: bool,
    ) -> StoreResult<(Vec<crate::core::ReconcileEpochSummary>, Option<String>)> {
        let _ = (group_id, after, limit, newest_first);
        Ok((Vec::new(), None))
    }

    /// Upsert a quarantine row.
    fn put_quarantine(&self, group_id: &GroupId, entry: &QuarantineEntry) -> StoreResult<()> {
        let _ = (group_id, entry);
        Ok(())
    }

    /// Number of quarantine rows. Count the keys. Do not decode them.
    /// The default counts the full list.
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
        let mut chosen = Vec::new();
        for entry in all {
            let cursor = crate::core::identity_row_key(&entry.identity);
            if after.is_some_and(|cursor_after| cursor.as_str() <= cursor_after) {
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

    /// Redrive audit rows. `after` is an exclusive cursor. `newest_first`
    /// reads the high end of the range.
    fn list_redrive_audit(
        &self,
        group_id: &GroupId,
        after: Option<&str>,
        limit: usize,
        newest_first: bool,
    ) -> StoreResult<(Vec<crate::core::RedriveAuditEntry>, Option<String>)> {
        let _ = (group_id, after, limit, newest_first);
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::core::{
        GroupConfig, GroupId, GroupLifecycle, IdentityLedgerEntry, IdentityLedgerState,
        LogicalCursor, OrderingValue, QuarantineEntry, QuarantineReason, ReconcileEpoch,
        RedriveAuditEntry, RedrivePending, identity_row_key,
    };
    use crate::store::error::StoreError;
    use crate::store::types::{ConnectionRecord, GroupRecord};

    fn group() -> GroupRecord {
        GroupRecord {
            config: GroupConfig {
                group_id: GroupId::new("g").unwrap(),
                total_records: 1,
                payload_size: 1,
                max_buffer_records: 1,
                max_buffer_bytes: 1,
                batch_max_records: 1,
                batch_timeout: Duration::from_millis(100),
            },
            lifecycle: GroupLifecycle::Stopped,
            next_batch_id: 1,
            ordering_contract: "synthetic-u64".into(),
            connection_id: None,
            source_spec: None,
            run: None,
        }
    }

    fn key(n: u64) -> OrderingValue {
        OrderingValue::single_u64(n)
    }

    fn quarantine(n: u64) -> QuarantineEntry {
        QuarantineEntry {
            identity: key(n),
            reason: QuarantineReason::PoisonNack,
            attempts: 1,
            quarantined_at_ms: n,
            note: None,
            history: Vec::new(),
        }
    }

    fn ledger(n: u64) -> IdentityLedgerEntry {
        IdentityLedgerEntry {
            identity: key(n),
            first_seen_epoch: 1,
            last_seen_epoch: 1,
            state: IdentityLedgerState::Scheduled,
            attempts: 0,
        }
    }

    struct Defaults;

    impl StateStore for Defaults {
        fn schema_version(&self) -> u32 {
            5
        }
        fn put_connection(&self, _: &ConnectionRecord) -> StoreResult<()> {
            Ok(())
        }
        fn get_connection(&self, _: &str) -> StoreResult<Option<ConnectionRecord>> {
            Ok(None)
        }
        fn list_connections(&self) -> StoreResult<Vec<ConnectionRecord>> {
            Ok(Vec::new())
        }
        fn delete_connection(&self, _: &str) -> StoreResult<()> {
            Ok(())
        }
        fn put_group(&self, _: &GroupRecord) -> StoreResult<()> {
            Ok(())
        }
        fn insert_group(&self, _: &GroupRecord, _: &LogicalCursor) -> StoreResult<()> {
            Ok(())
        }
        fn get_group(&self, _: &GroupId) -> StoreResult<Option<GroupRecord>> {
            Ok(None)
        }
        fn list_groups(&self) -> StoreResult<Vec<GroupRecord>> {
            Ok(Vec::new())
        }
        fn delete_group(&self, _: &GroupId) -> StoreResult<()> {
            Ok(())
        }
        fn load_checkpoint(&self, _: &GroupId) -> StoreResult<LogicalCursor> {
            Ok(Some(key(9)))
        }
        fn commit_checkpoint(&self, _: &GroupId, _: &LogicalCursor) -> StoreResult<()> {
            Ok(())
        }
        fn commit_progress(
            &self,
            _: &GroupRecord,
            _: &LogicalCursor,
            _: &LogicalCursor,
        ) -> StoreResult<()> {
            Ok(())
        }
    }

    struct Rich {
        commits: AtomicU32,
    }

    impl StateStore for Rich {
        fn schema_version(&self) -> u32 {
            5
        }
        fn put_connection(&self, _: &ConnectionRecord) -> StoreResult<()> {
            Ok(())
        }
        fn get_connection(&self, _: &str) -> StoreResult<Option<ConnectionRecord>> {
            Ok(None)
        }
        fn list_connections(&self) -> StoreResult<Vec<ConnectionRecord>> {
            Ok(Vec::new())
        }
        fn delete_connection(&self, _: &str) -> StoreResult<()> {
            Ok(())
        }
        fn put_group(&self, _: &GroupRecord) -> StoreResult<()> {
            Ok(())
        }
        fn insert_group(&self, _: &GroupRecord, _: &LogicalCursor) -> StoreResult<()> {
            Ok(())
        }
        fn get_group(&self, _: &GroupId) -> StoreResult<Option<GroupRecord>> {
            Ok(None)
        }
        fn list_groups(&self) -> StoreResult<Vec<GroupRecord>> {
            Ok(Vec::new())
        }
        fn delete_group(&self, _: &GroupId) -> StoreResult<()> {
            Ok(())
        }
        fn load_checkpoint(&self, _: &GroupId) -> StoreResult<LogicalCursor> {
            Ok(None)
        }
        fn commit_checkpoint(&self, _: &GroupId, _: &LogicalCursor) -> StoreResult<()> {
            Ok(())
        }
        fn commit_progress(
            &self,
            _: &GroupRecord,
            _: &LogicalCursor,
            _: &LogicalCursor,
        ) -> StoreResult<()> {
            self.commits.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        fn list_quarantine(&self, _: &GroupId) -> StoreResult<Vec<QuarantineEntry>> {
            Ok(vec![quarantine(1), quarantine(2), quarantine(3)])
        }
        fn list_identity_ledger(&self, _: &GroupId) -> StoreResult<Vec<IdentityLedgerEntry>> {
            Ok(vec![ledger(1), ledger(2), ledger(3)])
        }
    }

    #[test]
    fn default_methods_are_empty_and_the_paging_defaults_filter() {
        let bare = Defaults;
        let gid = GroupId::new("g").unwrap();
        assert_eq!(bare.load_discovery_frontier(&gid).unwrap(), Some(key(9)));
        let record = group();
        let boom = || Err(StoreError::GroupNotFound("g".into()));
        assert!(
            bare.commit_progress_with_hook(&record, &None, &None, &boom)
                .is_err()
        );
        bare.commit_progress_with_hook(&record, &None, &None, &|| Ok(()))
            .unwrap();
        bare.put_identity_ledger(&gid, &ledger(1)).unwrap();
        assert!(bare.get_identity_ledger(&gid, &key(1)).unwrap().is_none());
        assert_eq!(bare.count_identity_ledger(&gid).unwrap(), 0);
        bare.put_reconcile_epoch(&gid, &ReconcileEpoch::default())
            .unwrap();
        assert!(bare.get_reconcile_epoch(&gid).unwrap().is_none());
        assert!(
            bare.list_reconcile_history(&gid, None, 10, false)
                .unwrap()
                .0
                .is_empty()
        );
        bare.put_quarantine(&gid, &quarantine(1)).unwrap();
        assert_eq!(bare.count_quarantine(&gid).unwrap(), 0);
        let (rows, next) = bare.list_quarantine_page(&gid, None, None).unwrap();
        assert!(rows.is_empty() && next.is_none());
        assert!(
            bare.list_redrive_audit(&gid, None, 10, false)
                .unwrap()
                .0
                .is_empty()
        );
        bare.delete_quarantine(&gid, &key(1)).unwrap();
        assert!(bare.list_identity_ledger(&gid).unwrap().is_empty());
        assert!(
            bare.list_identity_ledger_span(&gid, None, None)
                .unwrap()
                .is_empty()
        );
        bare.delete_identity_ledger(&gid, &key(1)).unwrap();
        assert_eq!(bare.load_lease_epoch(&gid).unwrap(), 0);
        bare.store_lease_epoch(&gid, 3).unwrap();
        bare.put_identity_ledger_batch(&gid, &[ledger(1)]).unwrap();
        bare.commit_progress_and_ledger(&record, &None, &None, &[ledger(1)], &|| Ok(()))
            .unwrap();
        bare.commit_quarantine_progress(
            &record,
            &None,
            &None,
            &[quarantine(1)],
            &[ledger(1)],
            &|| Ok(()),
        )
        .unwrap();
        bare.put_redrive_audit(
            &gid,
            &RedriveAuditEntry {
                identity: key(1),
                at_ms: 1,
                previous_reason: "poison_nack".into(),
                actor: "api".into(),
                result: "scheduled".into(),
            },
        )
        .unwrap();
        bare.put_redrive_pending(
            &gid,
            &RedrivePending {
                identity: key(1),
                actor: "api".into(),
                at_ms: 1,
            },
        )
        .unwrap();
        assert!(bare.list_redrive_pending(&gid).unwrap().is_empty());
        bare.delete_redrive_pending(&gid, &key(1)).unwrap();
        touch_required(&bare);

        let rich = Rich {
            commits: AtomicU32::new(0),
        };
        assert!(
            rich.commit_progress_with_hook(&record, &None, &None, &boom)
                .is_err()
        );
        assert_eq!(rich.commits.load(Ordering::Relaxed), 0);
        rich.commit_progress_and_ledger(&record, &None, &None, &[ledger(1), ledger(2)], &|| Ok(()))
            .unwrap();
        rich.commit_quarantine_progress(
            &record,
            &None,
            &None,
            &[quarantine(1), quarantine(2)],
            &[ledger(1)],
            &|| Ok(()),
        )
        .unwrap();
        assert_eq!(rich.commits.load(Ordering::Relaxed), 2);
        assert_eq!(rich.count_quarantine(&gid).unwrap(), 3);
        let (all, next) = rich.list_quarantine_page(&gid, None, None).unwrap();
        assert_eq!(all.len(), 3);
        assert!(next.is_none());
        let after = identity_row_key(&key(1));
        let (page, next) = rich
            .list_quarantine_page(&gid, Some(after.as_str()), Some(1))
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].identity, key(2));
        assert_eq!(next.as_deref(), Some(identity_row_key(&key(2)).as_str()));
        let (none, next) = rich
            .list_quarantine_page(&gid, Some("missing"), Some(10))
            .unwrap();
        assert!(none.is_empty() && next.is_none());
        let (page, next) = rich.list_quarantine_page(&gid, None, Some(10)).unwrap();
        assert_eq!(page.len(), 3);
        assert!(next.is_none());
        let span = rich
            .list_identity_ledger_span(&gid, Some(&key(1)), Some(&key(2)))
            .unwrap();
        assert_eq!(span.len(), 1);
        assert_eq!(span[0].identity, key(2));
        assert_eq!(
            rich.list_identity_ledger_span(&gid, None, None)
                .unwrap()
                .len(),
            3
        );
        assert!(
            rich.list_identity_ledger_span(&gid, None, Some(&key(0)))
                .unwrap()
                .is_empty()
        );
        touch_required(&rich);
    }

    fn touch_required(store: &impl StateStore) {
        let gid = GroupId::new("g").unwrap();
        let record = group();
        let conn = ConnectionRecord {
            id: "c".into(),
            kind: "test".into(),
            config_json: serde_json::json!({}),
            sealed_secret: crate::store::types::SealedSecret {
                nonce: Vec::new(),
                ciphertext: Vec::new(),
            },
        };
        assert_eq!(store.schema_version(), 5);
        store.put_connection(&conn).unwrap();
        assert!(store.get_connection("c").unwrap().is_none());
        assert!(store.list_connections().unwrap().is_empty());
        store.delete_connection("c").unwrap();
        store.put_group(&record).unwrap();
        store.insert_group(&record, &None).unwrap();
        assert!(store.get_group(&gid).unwrap().is_none());
        assert!(store.list_groups().unwrap().is_empty());
        store.delete_group(&gid).unwrap();
        let _ = store.load_checkpoint(&gid).unwrap();
        store.commit_checkpoint(&gid, &None).unwrap();
        store.commit_progress(&record, &None, &None).unwrap();
    }
}
