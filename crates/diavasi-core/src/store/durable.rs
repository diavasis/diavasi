use std::sync::Arc;
use std::time::Instant;

use crate::core::{
    AckOutcome, Batch, BatchId, ConsumerId, CoreError, CoreResult, GroupConfig, GroupEngine,
    GroupId, GroupSnapshot, IdentityLedgerEntry, IdentityLedgerState, LogicalCursor, NackOutcome,
    OrderingValue, QuarantineEntry, QuarantineReason, ReconcileEpoch, ReconcileScanPage,
    RedriveAuditEntry, RunMeta, identity_key, lookback_window, parse_identity_key,
};

use super::crash::{CrashHook, CrashPoint, check_crash, no_crash};
use super::error::{StoreError, StoreResult};
use super::trait_::StateStore;
use super::types::GroupRecord;

/// Result of [`DurableGroup::redrive_with`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedriveApply {
    /// True when the identity was quarantined (or would be, for a dry run).
    pub redriven: bool,
    /// An identity the engine could not build locally. The runtime loads it
    /// with `fetch_exact`.
    pub fetch: Option<OrderingValue>,
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A [`GroupEngine`] whose committed cursor is written to a [`StateStore`].
///
/// ```
/// use std::sync::Arc;
/// use std::time::Duration;
/// use diavasi::core::{ConsumerId, GroupConfig, GroupId, OrderingValue};
/// use diavasi::store::{DurableGroup, RedbStore, StateStore};
///
/// let dir = tempfile::tempdir()?;
/// let store = Arc::new(RedbStore::create(dir.path().join("meta.redb"))?);
/// let config = GroupConfig {
///     group_id: GroupId::new("orders")?,
///     total_records: 4,
///     payload_size: 8,
///     max_buffer_records: 4,
///     max_buffer_bytes: 1024,
///     batch_max_records: 2,
///     batch_timeout: Duration::from_secs(30),
/// };
/// let mut group = DurableGroup::create(Arc::clone(&store), config, "synthetic-u64")?;
/// group.start()?;
/// let worker = ConsumerId::new("w")?;
/// group.join_consumer(worker.clone())?;
/// group.poll_fetch()?;
/// let batch = group.assign_batch(&worker)?;
/// group.ack(batch.id)?; // durable when this returns
/// let stored = store.load_checkpoint(&GroupId::new("orders")?)?;
/// assert_eq!(stored, Some(OrderingValue::single_u64(2)));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct DurableGroup<S: StateStore> {
    engine: GroupEngine,
    store: Arc<S>,
    ordering_contract: String,
    connection_id: Option<String>,
    source_spec: Option<serde_json::Value>,
    run: RunMeta,
    crash: CrashHook,
    /// The committed cursor as last written to the store.
    persisted: LogicalCursor,
}

impl<S: StateStore> DurableGroup<S> {
    /// Create a new group and persist its definition + empty checkpoint.
    pub fn create(
        store: Arc<S>,
        config: GroupConfig,
        ordering_contract: impl Into<String>,
    ) -> StoreResult<Self> {
        Self::create_with_source(store, config, ordering_contract, None, None)
    }

    /// Create a group that may be bound to a connection and adapter source spec.
    pub fn create_with_source(
        store: Arc<S>,
        config: GroupConfig,
        ordering_contract: impl Into<String>,
        connection_id: Option<String>,
        source_spec: Option<serde_json::Value>,
    ) -> StoreResult<Self> {
        Self::create_with_run(
            store,
            config,
            ordering_contract,
            connection_id,
            source_spec,
            None,
        )
    }

    /// Create a group with explicit consumption run metadata.
    pub fn create_with_run(
        store: Arc<S>,
        config: GroupConfig,
        ordering_contract: impl Into<String>,
        connection_id: Option<String>,
        source_spec: Option<serde_json::Value>,
        run: Option<RunMeta>,
    ) -> StoreResult<Self> {
        let ordering_contract = ordering_contract.into();
        let engine = GroupEngine::new(config)?;
        let run = match run {
            Some(run) => run,
            None => {
                let kind = match &connection_id {
                    None => "synthetic".to_string(),
                    Some(cid) => store
                        .get_connection(cid)?
                        .map(|c| c.kind)
                        .unwrap_or_else(|| "unknown".into()),
                };
                // Direct DurableGroup::create paths stay continuous best-effort;
                // sealed finite boundaries come from validated control-plane creates.
                RunMeta::legacy_best_effort(
                    engine.config().group_id.as_str(),
                    &kind,
                    connection_id.as_deref(),
                    source_spec.as_ref(),
                    crate::core::SourceBoundary::None,
                )
            }
        };
        let group = GroupRecord {
            config: engine.config().clone(),
            lifecycle: engine.lifecycle(),
            next_batch_id: 1,
            ordering_contract: ordering_contract.clone(),
            connection_id: connection_id.clone(),
            source_spec: source_spec.clone(),
            run: Some(run.clone()),
        };
        store.insert_group(&group, &None)?;
        Ok(Self {
            engine,
            store,
            ordering_contract,
            connection_id,
            source_spec,
            run,
            crash: no_crash(),
            persisted: None,
        })
    }

    /// Open an existing group from the store and recover the engine.
    pub fn open(store: Arc<S>, group_id: &GroupId) -> StoreResult<Self> {
        let group = store
            .get_group(group_id)?
            .ok_or_else(|| StoreError::GroupNotFound(group_id.to_string()))?;
        let cursor = store.load_checkpoint(group_id)?;
        let persisted = cursor.clone();
        let snapshot = GroupSnapshot {
            config: group.config.clone(),
            lifecycle: group.lifecycle,
            committed_cursor: cursor,
            next_batch_id: group.next_batch_id,
        };
        let mut engine = GroupEngine::recover_from(snapshot)?;
        for entry in store.list_quarantine(group_id)? {
            if let Some(ordering) = parse_identity_key(&entry.identity_json) {
                engine.note_quarantined(ordering);
            }
        }
        let run = group.run_or_legacy();
        let mut opened = Self {
            engine,
            store,
            ordering_contract: group.ordering_contract,
            connection_id: group.connection_id,
            source_spec: group.source_spec,
            run,
            crash: no_crash(),
            persisted,
        };
        opened.replay_scheduled()?;
        Ok(opened)
    }

    /// Inject ledger `Scheduled` and `Delivering` rows the synthetic source can serve.
    ///
    /// External sources are replayed by `fetch_exact` once the runtime has the reader.
    pub fn replay_scheduled(&mut self) -> StoreResult<usize> {
        let entries = self.store.list_identity_ledger(self.group_id())?;
        let mut records = Vec::new();
        for entry in entries {
            if !matches!(
                entry.state,
                IdentityLedgerState::Scheduled | IdentityLedgerState::Delivering
            ) {
                continue;
            }
            let Some(ordering) = parse_identity_key(&entry.identity_json) else {
                continue;
            };
            if let Some(record) = self.engine.synthetic_record(&ordering) {
                records.push(record);
            }
        }
        if records.is_empty() {
            return Ok(0);
        }
        Ok(self.engine.ingest_rediscovery(records)?)
    }

    /// Consumption run metadata.
    pub fn run(&self) -> &RunMeta {
        &self.run
    }

    /// Replace run metadata (outcome transitions) and persist on next snapshot.
    pub fn set_run(&mut self, run: RunMeta) {
        self.run = run;
    }

    /// The same group with `hook` installed. See [`CrashHook`].
    pub fn with_crash_hook(mut self, hook: CrashHook) -> Self {
        self.crash = hook;
        self
    }

    /// Install `hook`. See [`CrashHook`].
    pub fn set_crash_hook(&mut self, hook: CrashHook) {
        self.crash = hook;
    }

    /// The engine.
    pub fn engine(&self) -> &GroupEngine {
        &self.engine
    }

    /// The engine, for changes that are not persisted by themselves.
    pub fn engine_mut(&mut self) -> &mut GroupEngine {
        &mut self.engine
    }

    /// The group id.
    pub fn group_id(&self) -> &GroupId {
        &self.engine.config().group_id
    }

    /// The committed cursor in memory. It can lead the stored one until [`Self::persist_progress`] runs.
    pub fn committed_cursor(&self) -> &LogicalCursor {
        self.engine.committed_cursor()
    }

    /// See [`GroupEngine::start`].
    pub fn start(&mut self) -> CoreResult<()> {
        self.engine.start()
    }

    /// See [`GroupEngine::join_consumer`].
    pub fn join_consumer(&mut self, id: ConsumerId) -> CoreResult<()> {
        self.engine.join_consumer(id)
    }

    /// See [`GroupEngine::leave_consumer`].
    pub fn leave_consumer(&mut self, id: &ConsumerId) -> CoreResult<()> {
        self.engine.leave_consumer(id)
    }

    /// See [`GroupEngine::drain`].
    pub fn drain(&mut self) -> CoreResult<()> {
        self.engine.drain()
    }

    /// See [`GroupEngine::list_consumers`].
    pub fn list_consumers(&self) -> Vec<ConsumerId> {
        self.engine.list_consumers()
    }

    /// See [`GroupEngine::poll_fetch`].
    pub fn poll_fetch(&mut self) -> CoreResult<usize> {
        self.engine.poll_fetch()
    }

    /// See [`GroupEngine::assign_batch`]. Calls the crash hook at [`CrashPoint::AfterDeliver`].
    pub fn assign_batch(&mut self, consumer_id: &ConsumerId) -> StoreResult<Batch> {
        let batch = self.engine.assign_batch(consumer_id)?;
        check_crash(&self.crash, CrashPoint::AfterDeliver)?;
        Ok(batch)
    }

    /// Ack a batch and persist the checkpoint when the committed cursor
    /// advances. Durable when this returns.
    pub fn ack(&mut self, batch_id: BatchId) -> StoreResult<AckOutcome> {
        self.ack_attempt(batch_id, None)
    }

    /// Ack with optional attempt fencing; persists when the cursor advances.
    pub fn ack_attempt(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
    ) -> StoreResult<AckOutcome> {
        let outcome = self.ack_attempt_in_memory(batch_id, attempt_id)?;
        self.persist_progress()?;
        check_crash(&self.crash, CrashPoint::AfterAckResponse)?;
        Ok(outcome)
    }

    /// Apply an ack to the engine without writing the store. Follow with
    /// [`Self::persist_progress`]; several acks can share one write.
    pub fn ack_in_memory(&mut self, batch_id: BatchId) -> StoreResult<AckOutcome> {
        self.ack_attempt_in_memory(batch_id, None)
    }

    /// Apply an ack with optional attempt fencing (no store write).
    pub fn ack_attempt_in_memory(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
    ) -> StoreResult<AckOutcome> {
        let orderings = self.engine.peek_inflight_orderings(batch_id);
        let outcome = self.engine.ack_attempt(batch_id, attempt_id)?;
        if outcome == AckOutcome::Applied
            && self.run.mode == crate::core::ConsumptionMode::Reconciled
        {
            if let Some(orderings) = orderings {
                let gid = self.group_id().clone();
                let epoch_id = self
                    .store
                    .get_reconcile_epoch(&gid)?
                    .map(|e| e.epoch_id)
                    .unwrap_or(0);
                for ordering in orderings {
                    let identity_json = identity_key(&ordering);
                    let existing = self.store.get_identity_ledger(&gid, &identity_json)?;
                    let entry = IdentityLedgerEntry {
                        identity_json,
                        first_seen_epoch: existing
                            .as_ref()
                            .map(|e| e.first_seen_epoch)
                            .unwrap_or(epoch_id),
                        last_seen_epoch: epoch_id,
                        state: IdentityLedgerState::Acknowledged,
                        attempts: existing.map(|e| e.attempts).unwrap_or(1),
                    };
                    self.store.put_identity_ledger(&gid, &entry)?;
                }
            }
        }
        check_crash(&self.crash, CrashPoint::AfterAckApplied)?;
        Ok(outcome)
    }

    /// Nack a batch: requeue or durable quarantine. Persists quarantine rows.
    pub fn nack_attempt(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
        poison: bool,
        reason: &str,
    ) -> StoreResult<NackOutcome> {
        let outcome = self.engine.nack_attempt(batch_id, attempt_id, poison)?;
        if let NackOutcome::Quarantine {
            attempts,
            orderings,
        } = &outcome
        {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let qreason = if poison {
                QuarantineReason::PoisonNack
            } else {
                QuarantineReason::MaxAttempts
            };
            let note = if reason.is_empty() {
                None
            } else {
                Some(reason.to_string())
            };
            let mut quarantine = Vec::with_capacity(orderings.len());
            let mut ledger = Vec::with_capacity(orderings.len());
            for ordering in orderings {
                let identity_json = identity_key(ordering);
                quarantine.push(QuarantineEntry {
                    identity_json: identity_json.clone(),
                    reason: qreason.clone(),
                    attempts: *attempts,
                    quarantined_at_ms: now_ms,
                    note: note.clone(),
                });
                ledger.push(IdentityLedgerEntry {
                    identity_json,
                    first_seen_epoch: 0,
                    last_seen_epoch: 0,
                    state: IdentityLedgerState::Quarantined,
                    attempts: *attempts,
                });
            }
            let cursor = self.engine.committed_cursor().clone();
            let frontier = self.engine.fetched_cursor().clone();
            let group = self.current_group_record();
            let crash = Arc::clone(&self.crash);
            self.store.commit_quarantine_progress(
                &group,
                &cursor,
                &frontier,
                &quarantine,
                &ledger,
                &|| check_crash(&crash, CrashPoint::BeforeTxnCommit),
            )?;
            self.persisted = cursor;
        }
        Ok(outcome)
    }

    /// List quarantine rows for this group.
    pub fn list_quarantine(&self) -> StoreResult<Vec<QuarantineEntry>> {
        self.store.list_quarantine(self.group_id())
    }

    /// Redrive a quarantined identity. Clears the row, resets the attempt
    /// budget, writes an audit row, and injects a synthetic record when this
    /// engine can serve it. External identities come back in `fetch` for
    /// `fetch_exact`. Never rewinds the committed cursor.
    pub fn redrive(&mut self, identity_json: &str) -> StoreResult<bool> {
        Ok(self.redrive_with(identity_json, false, "store")?.redriven)
    }

    /// See [`Self::redrive`]. `dry_run` reports whether the identity is
    /// quarantined and writes nothing.
    pub fn redrive_with(
        &mut self,
        identity_json: &str,
        dry_run: bool,
        actor: &str,
    ) -> StoreResult<RedriveApply> {
        let ordering = parse_identity_key(identity_json).ok_or_else(|| {
            StoreError::Core(CoreError::InvalidArgument(
                "identity_json is not an ordering value".into(),
            ))
        })?;
        let canonical = identity_key(&ordering);
        let gid = self.group_id().clone();
        let rows = self.store.list_quarantine(&gid)?;
        let Some(row) = rows
            .into_iter()
            .find(|entry| parse_identity_key(&entry.identity_json).as_ref() == Some(&ordering))
        else {
            return Ok(RedriveApply {
                redriven: false,
                fetch: None,
            });
        };
        if dry_run {
            let _ = (canonical, actor);
            return Ok(RedriveApply {
                redriven: true,
                fetch: None,
            });
        }
        self.store.delete_quarantine(&gid, &row.identity_json)?;
        self.store.put_identity_ledger(
            &gid,
            &IdentityLedgerEntry {
                identity_json: canonical.clone(),
                first_seen_epoch: 0,
                last_seen_epoch: 0,
                state: IdentityLedgerState::Scheduled,
                attempts: 0,
            },
        )?;
        self.store.put_redrive_audit(
            &gid,
            &RedriveAuditEntry {
                identity_json: canonical,
                at_ms: unix_ms(),
                previous_reason: format!("{:?}", row.reason),
                actor: actor.to_string(),
                result: "scheduled".into(),
            },
        )?;
        self.engine.forget_quarantine(&ordering);
        if let Some(record) = self.engine.synthetic_record(&ordering) {
            self.engine.ingest_rediscovery(vec![record])?;
            return Ok(RedriveApply {
                redriven: true,
                fetch: None,
            });
        }
        Ok(RedriveApply {
            redriven: true,
            fetch: Some(ordering),
        })
    }

    /// Scheduled or delivering identities this synthetic engine cannot serve.
    /// The runtime loads them with `fetch_exact`.
    pub fn external_scheduled(&self) -> StoreResult<Vec<OrderingValue>> {
        let entries = self.store.list_identity_ledger(self.group_id())?;
        let mut out = Vec::new();
        for entry in entries {
            if !matches!(
                entry.state,
                IdentityLedgerState::Scheduled | IdentityLedgerState::Delivering
            ) {
                continue;
            }
            let Some(ordering) = parse_identity_key(&entry.identity_json) else {
                continue;
            };
            if self.engine.synthetic_record(&ordering).is_none() {
                out.push(ordering);
            }
        }
        Ok(out)
    }

    /// Begin or continue a reconcile epoch. Returns window bounds and
    /// continuation when a scan page should run; `None` when reconcile is
    /// inactive for this group.
    pub fn prepare_reconcile_scan(
        &mut self,
    ) -> StoreResult<Option<(LogicalCursor, LogicalCursor, LogicalCursor, u64)>> {
        let Some(policy) = self.run.reconcile.clone() else {
            return Ok(None);
        };
        if self.run.mode != crate::core::ConsumptionMode::Reconciled {
            return Ok(None);
        }
        let frontier = self.engine.fetched_cursor().clone();
        let Some(frontier_hi) = frontier else {
            return Ok(None);
        };
        let gid = self.group_id().clone();
        let mut epoch = self.store.get_reconcile_epoch(&gid)?.unwrap_or_default();
        let resume = if !epoch.completed && epoch.epoch_id > 0 {
            match (
                epoch.window_lo_json.as_deref().and_then(parse_identity_key),
                epoch.window_hi_json.as_deref().and_then(parse_identity_key),
            ) {
                (Some(lo), Some(hi)) => Some((lo, hi)),
                _ => None,
            }
        } else {
            None
        };
        let (lo_ov, hi_ov) = if let Some(bounds) = resume {
            bounds
        } else {
            let Some((lo_ov, hi_ov)) = lookback_window(&frontier_hi, policy.lookback_keys) else {
                return Ok(None);
            };
            epoch.epoch_id = epoch.epoch_id.saturating_add(1);
            epoch.window_hi_json = Some(identity_key(&hi_ov));
            epoch.window_lo_json = Some(identity_key(&lo_ov));
            epoch.continuation_json = None;
            epoch.completed = false;
            epoch.rediscovered = 0;
            epoch.late_beyond_window = 0;
            self.store.put_reconcile_epoch(&gid, &epoch)?;
            (lo_ov, hi_ov)
        };
        let continuation: LogicalCursor = epoch
            .continuation_json
            .as_deref()
            .and_then(parse_identity_key);
        Ok(Some((
            Some(lo_ov),
            Some(hi_ov),
            continuation,
            policy.lookback_keys,
        )))
    }

    /// Apply one reconcile page. Ledger `Scheduled` rows are durable before
    /// the records enter the buffer, so a crash replays them on open.
    /// Returns how many records were newly scheduled into the buffer.
    pub fn apply_reconcile_page(&mut self, page: ReconcileScanPage) -> StoreResult<usize> {
        let gid = self.group_id().clone();
        let mut epoch = self.store.get_reconcile_epoch(&gid)?.unwrap_or_default();
        let ledger_count = self.store.count_identity_ledger(&gid)?;
        let quota = self
            .run
            .reconcile
            .as_ref()
            .map(|p| p.ledger_quota)
            .unwrap_or(u64::MAX);

        let mut entries = Vec::new();
        let mut records = Vec::new();
        for record in page.records {
            if ledger_count.saturating_add(entries.len() as u64) >= quota {
                break;
            }
            let key = identity_key(&record.ordering);
            let existing = self.store.get_identity_ledger(&gid, &key)?;
            // Only terminal ledger states skip; Scheduled/Delivering may
            // rediscover after a crash (at-least-once). Buffer/inflight dedupe
            // happens inside ingest_rediscovery.
            let skip = matches!(
                existing.as_ref().map(|e| e.state),
                Some(IdentityLedgerState::Acknowledged) | Some(IdentityLedgerState::Quarantined)
            );
            if skip {
                continue;
            }
            entries.push(IdentityLedgerEntry {
                identity_json: key,
                first_seen_epoch: existing
                    .as_ref()
                    .map(|e| e.first_seen_epoch)
                    .unwrap_or(epoch.epoch_id),
                last_seen_epoch: epoch.epoch_id,
                state: IdentityLedgerState::Scheduled,
                attempts: existing.map(|e| e.attempts.max(1)).unwrap_or(1),
            });
            records.push(record);
        }

        if !entries.is_empty() {
            self.store.put_identity_ledger_batch(&gid, &entries)?;
        }
        check_crash(&self.crash, CrashPoint::AfterLedgerSchedule)?;
        let accepted = self.engine.ingest_rediscovery(records)?;
        epoch.rediscovered = epoch.rediscovered.saturating_add(accepted as u64);
        if page.window_complete && page.below_window_hint > 0 {
            epoch.late_beyond_window = epoch
                .late_beyond_window
                .saturating_add(page.below_window_hint);
        }
        if let Some(cont) = page.continuation {
            epoch.continuation_json = Some(identity_key(&cont));
            epoch.completed = false;
        } else {
            epoch.continuation_json = None;
            epoch.completed = true;
        }
        self.store.put_reconcile_epoch(&gid, &epoch)?;
        Ok(accepted)
    }

    /// Record identities observed outside the lookback window (not discovered).
    pub fn note_late_beyond_window(&mut self, n: u64) -> StoreResult<()> {
        if n == 0 {
            return Ok(());
        }
        let gid = self.group_id().clone();
        let mut epoch = self.store.get_reconcile_epoch(&gid)?.unwrap_or_default();
        epoch.late_beyond_window = epoch.late_beyond_window.saturating_add(n);
        self.store.put_reconcile_epoch(&gid, &epoch)?;
        Ok(())
    }

    /// Current reconcile epoch, if any.
    pub fn reconcile_epoch(&self) -> StoreResult<Option<ReconcileEpoch>> {
        self.store.get_reconcile_epoch(self.group_id())
    }

    /// Apply max delivery attempts and retry backoff from reconcile policy.
    pub fn apply_reconcile_policy_to_engine(&mut self) {
        if let Some(policy) = &self.run.reconcile {
            self.engine
                .set_max_delivery_attempts(policy.max_delivery_attempts);
            self.engine
                .set_retry_backoff(policy.retry_backoff_ms, policy.retry_backoff_max_ms);
        }
    }

    /// True when the committed cursor moved since the last write.
    pub fn has_unpersisted_progress(&self) -> bool {
        self.engine.committed_cursor() != &self.persisted
    }

    /// Write the group record and committed cursor in one transaction when
    /// the cursor moved since the last write. Returns whether it wrote.
    pub fn persist_progress(&mut self) -> StoreResult<bool> {
        if !self.has_unpersisted_progress() {
            return Ok(false);
        }
        let cursor = self.engine.committed_cursor().clone();
        let frontier = self.engine.fetched_cursor().clone();
        check_crash(&self.crash, CrashPoint::BeforeCheckpointCompute)?;
        let group = self.current_group_record();
        check_crash(&self.crash, CrashPoint::BeforeTxnBegin)?;
        let crash = Arc::clone(&self.crash);
        self.store
            .commit_progress_with_hook(&group, &cursor, &frontier, &|| {
                check_crash(&crash, CrashPoint::BeforeTxnCommit)
            })?;
        self.persisted = cursor;
        check_crash(&self.crash, CrashPoint::AfterTxnCommit)?;
        Ok(true)
    }

    /// Persist current group record + committed cursor (lifecycle changes,
    /// pause, shutdown).
    pub fn snapshot_to_store(&mut self) -> StoreResult<()> {
        let group = self.current_group_record();
        let cursor = self.engine.committed_cursor().clone();
        let frontier = self.engine.fetched_cursor().clone();
        self.store.commit_progress(&group, &cursor, &frontier)?;
        self.persisted = cursor;
        Ok(())
    }

    fn current_group_record(&self) -> GroupRecord {
        let snap = self.engine.snapshot();
        GroupRecord {
            config: snap.config,
            lifecycle: snap.lifecycle,
            next_batch_id: snap.next_batch_id,
            ordering_contract: self.ordering_contract.clone(),
            connection_id: self.connection_id.clone(),
            source_spec: self.source_spec.clone(),
            run: Some(self.run.clone()),
        }
    }

    /// See [`GroupEngine::tick`].
    pub fn tick(&mut self, now: Instant) -> CoreResult<usize> {
        self.engine.tick(now)
    }
}
