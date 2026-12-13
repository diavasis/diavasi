use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use crate::core::{
    AckOutcome, Batch, BatchId, ConsumerId, CoreError, CoreResult, GroupConfig, GroupEngine,
    GroupId, GroupSnapshot, IdentityLedgerEntry, IdentityLedgerState, LogicalCursor, NackOutcome,
    OnQuota, OrderingValue, QuarantineEntry, QuarantineReason, ReconcileDomain, ReconcileEpoch,
    ReconcilePrepare, ReconcileScanPage, RedriveAuditEntry, RedrivePending, RenewOutcome, RunMeta,
    is_safe_nack_reason, lookback_for, parse_identity_key,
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

/// Snapshot scheduling compares the first atom with the forward frontier.
/// A missing frontier schedules nothing: those keys still belong to the
/// forward read.
fn snapshot_key_in_scope(ordering: &OrderingValue, frontier: &LogicalCursor) -> bool {
    let Some(frontier) = frontier else {
        return false;
    };
    match (ordering.atoms().first(), frontier.atoms().first()) {
        (Some(key), Some(frontier_key)) => key <= frontier_key,
        _ => false,
    }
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
    /// Ledger updates waiting for the next checkpoint transaction.
    pending_ledger: Vec<IdentityLedgerEntry>,
    /// How many of `pending_ledger` are new rows, for the O(1) counter.
    pending_ledger_inserts: u64,
    /// Set when `on_quota` is stop and the quota was just reached.
    quota_stop: bool,
    /// Set on the transition into quota exhaustion, for one metric sample.
    quota_just_exhausted: bool,
    /// Retries since the last [`Self::take_delivery_stats`] call.
    stat_retries: u64,
    /// Lease expiries since the last [`Self::take_delivery_stats`] call.
    stat_expiries: u64,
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
        let mut engine = GroupEngine::new(config)?;
        store.store_lease_epoch(&engine.config().group_id, 1)?;
        engine.set_lease_epoch(1);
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
            pending_ledger: Vec::new(),
            pending_ledger_inserts: 0,
            quota_stop: false,
            quota_just_exhausted: false,
            stat_retries: 0,
            stat_expiries: 0,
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
        let lease = store.load_lease_epoch(group_id)?.saturating_add(1).max(1);
        store.store_lease_epoch(group_id, lease)?;
        engine.set_lease_epoch(lease);
        for entry in store.list_quarantine(group_id)? {
            engine.note_quarantined(entry.identity);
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
            pending_ledger: Vec::new(),
            pending_ledger_inserts: 0,
            quota_stop: false,
            quota_just_exhausted: false,
            stat_retries: 0,
            stat_expiries: 0,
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
            let ordering = entry.identity;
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

    /// Ack with optional attempt fencing and persist the checkpoint and any
    /// queued ledger rows.
    ///
    /// # Errors
    ///
    /// A store error, or [`CoreError::NotRunning`](crate::core::CoreError::NotRunning)
    /// when the group is not dispatching. [`AckOutcome::Stale`] is `Ok`.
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

    /// Apply an ack with optional attempt fencing, without writing the store.
    ///
    /// Ledger updates are queued and written by [`Self::persist_progress`] in
    /// the same transaction as the checkpoint. Keys below the completed
    /// window are not given a new ledger row. Call [`Self::persist_progress`]
    /// before dropping the group, or the queued rows are lost.
    ///
    /// # Errors
    ///
    /// [`CoreError::NotRunning`](crate::core::CoreError::NotRunning) when the
    /// group is not dispatching, or a store error while reading the existing
    /// ledger row.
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
                let epoch = self.store.get_reconcile_epoch(&gid)?;
                let epoch_id = epoch.as_ref().map(|e| e.epoch_id).unwrap_or(0);
                let window_lo = epoch.as_ref().and_then(|e| e.window_lo.clone());
                for ordering in orderings {
                    let existing = self.store.get_identity_ledger(&gid, &ordering)?;
                    if existing.is_none() {
                        if let Some(lo) = &window_lo {
                            if &ordering < lo {
                                continue;
                            }
                        }
                        self.pending_ledger_inserts = self.pending_ledger_inserts.saturating_add(1);
                    }
                    self.pending_ledger.push(IdentityLedgerEntry {
                        identity: ordering,
                        first_seen_epoch: existing
                            .as_ref()
                            .map(|e| e.first_seen_epoch)
                            .unwrap_or(epoch_id),
                        last_seen_epoch: epoch_id,
                        state: IdentityLedgerState::Acknowledged,
                        attempts: existing.map(|e| e.attempts).unwrap_or(1),
                    });
                }
            }
        }
        check_crash(&self.crash, CrashPoint::AfterAckApplied)?;
        Ok(outcome)
    }

    /// Nack a batch: requeue, or quarantine and persist that row with the cursor.
    ///
    /// # Errors
    ///
    /// A store error from the quarantine transaction, or
    /// [`CoreError::NotRunning`](crate::core::CoreError::NotRunning).
    /// [`NackOutcome::Stale`] is `Ok` and writes nothing.
    pub fn nack_attempt(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
        poison: bool,
        reason: &str,
    ) -> StoreResult<NackOutcome> {
        self.nack_classified(batch_id, attempt_id, poison, reason, None)
    }

    /// See [`Self::nack_attempt`]. `retry_after_ms` is a client delay hint.
    pub fn nack_classified(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
        poison: bool,
        reason: &str,
        retry_after_ms: Option<u64>,
    ) -> StoreResult<NackOutcome> {
        if !is_safe_nack_reason(reason) {
            return Err(StoreError::Core(CoreError::InvalidArgument(
                "nack reason must be at most 64 bytes of [a-z0-9_.-]".into(),
            )));
        }
        let outcome =
            self.engine
                .nack_classified(batch_id, attempt_id, poison, reason, retry_after_ms)?;
        if matches!(outcome, NackOutcome::Requeued { .. }) {
            self.stat_retries = self.stat_retries.saturating_add(1);
        }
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
                quarantine.push(QuarantineEntry {
                    identity: ordering.clone(),
                    reason: qreason.clone(),
                    attempts: *attempts,
                    quarantined_at_ms: now_ms,
                    note: note.clone(),
                    history: self.engine.take_attempt_history(ordering),
                });
                ledger.push(IdentityLedgerEntry {
                    identity: ordering.clone(),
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
    ///
    /// # Errors
    ///
    /// A store error while reading the quarantine table.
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
                "identity is not an ordering value".into(),
            ))
        })?;
        let gid = self.group_id().clone();
        let rows = self.store.list_quarantine(&gid)?;
        let Some(row) = rows.into_iter().find(|entry| entry.identity == ordering) else {
            return Ok(RedriveApply {
                redriven: false,
                fetch: None,
            });
        };
        if dry_run {
            let _ = actor;
            return Ok(RedriveApply {
                redriven: true,
                fetch: None,
            });
        }
        let synthetic = self.engine.synthetic_record(&ordering);
        if synthetic.is_some() {
            self.store.delete_quarantine(&gid, &row.identity)?;
        } else {
            self.store.put_redrive_pending(
                &gid,
                &RedrivePending {
                    identity: ordering.clone(),
                    actor: actor.to_string(),
                    at_ms: unix_ms(),
                },
            )?;
        }
        self.store.put_identity_ledger(
            &gid,
            &IdentityLedgerEntry {
                identity: ordering.clone(),
                first_seen_epoch: 0,
                last_seen_epoch: 0,
                state: IdentityLedgerState::Scheduled,
                attempts: 0,
            },
        )?;
        self.store.put_redrive_audit(
            &gid,
            &RedriveAuditEntry {
                identity: ordering.clone(),
                at_ms: unix_ms(),
                previous_reason: format!("{:?}", row.reason),
                actor: actor.to_string(),
                result: "scheduled".into(),
            },
        )?;
        self.engine.forget_quarantine(&ordering);
        if let Some(record) = synthetic {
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

    /// Queue a redrive for a group that is not running. Writes the ledger
    /// `Scheduled` row, the audit row, and a `redrive_pending` row. The next
    /// start replays the ledger row and deletes the pending marker. Does not
    /// open an engine.
    pub fn queue_stopped_redrive(
        store: &S,
        group_id: &GroupId,
        identity_json: &str,
        dry_run: bool,
        actor: &str,
    ) -> StoreResult<bool> {
        let ordering = parse_identity_key(identity_json).ok_or_else(|| {
            StoreError::Core(CoreError::InvalidArgument(
                "identity is not an ordering value".into(),
            ))
        })?;
        let rows = store.list_quarantine(group_id)?;
        let Some(row) = rows.into_iter().find(|entry| entry.identity == ordering) else {
            return Ok(false);
        };
        if dry_run {
            let _ = actor;
            return Ok(true);
        }
        store.delete_quarantine(group_id, &ordering)?;
        store.put_identity_ledger(
            group_id,
            &IdentityLedgerEntry {
                identity: ordering.clone(),
                first_seen_epoch: 0,
                last_seen_epoch: 0,
                state: IdentityLedgerState::Scheduled,
                attempts: 0,
            },
        )?;
        store.put_redrive_audit(
            group_id,
            &RedriveAuditEntry {
                identity: ordering.clone(),
                at_ms: unix_ms(),
                previous_reason: format!("{:?}", row.reason),
                actor: actor.to_string(),
                result: "scheduled".into(),
            },
        )?;
        store.put_redrive_pending(
            group_id,
            &RedrivePending {
                identity: ordering,
                actor: actor.to_string(),
                at_ms: unix_ms(),
            },
        )?;
        Ok(true)
    }

    /// Pending redrives waiting for `fetch_exact`.
    pub fn list_redrive_pending(&self) -> StoreResult<Vec<RedrivePending>> {
        self.store.list_redrive_pending(self.group_id())
    }

    /// The exact fetch injected this identity. Drop its pending marker.
    /// Quarantine was already cleared when the redrive was accepted.
    pub fn note_exact_injected(&self, identity: &OrderingValue) -> StoreResult<()> {
        self.store.delete_quarantine(self.group_id(), identity)?;
        self.store.delete_redrive_pending(self.group_id(), identity)
    }

    /// Record that an exact fetch did not inject `identity`. The quarantine
    /// row stays. `result` is `source_missing` or `version_mismatch`.
    pub fn note_exact_miss(&mut self, identity: &OrderingValue, result: &str) -> StoreResult<()> {
        let gid = self.group_id().clone();
        self.store.put_identity_ledger(
            &gid,
            &IdentityLedgerEntry {
                identity: identity.clone(),
                first_seen_epoch: 0,
                last_seen_epoch: 0,
                state: IdentityLedgerState::SourceMissing,
                attempts: 0,
            },
        )?;
        self.store.put_redrive_audit(
            &gid,
            &RedriveAuditEntry {
                identity: identity.clone(),
                at_ms: unix_ms(),
                previous_reason: result.to_string(),
                actor: "fetch_exact".into(),
                result: result.to_string(),
            },
        )?;
        Ok(())
    }

    /// Drop pending redrive markers. Ledger `Scheduled` rows stay so open
    /// replays them.
    pub fn clear_redrive_pending(&self) -> StoreResult<()> {
        let rows = self.store.list_redrive_pending(self.group_id())?;
        for row in rows {
            self.store
                .delete_redrive_pending(self.group_id(), &row.identity)?;
        }
        Ok(())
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
            let ordering = entry.identity;
            if self.engine.synthetic_record(&ordering).is_none() {
                out.push(ordering);
            }
        }
        Ok(out)
    }

    /// Begin or continue a reconcile epoch. Returns window bounds and
    /// continuation when a scan page should run; `None` when reconcile is
    /// inactive, or the frontier is not a single integer key.
    ///
    /// # Errors
    ///
    /// A store error while reading or writing the epoch row.
    pub fn prepare_reconcile_scan(&mut self) -> StoreResult<Option<ReconcilePrepare>> {
        let Some(policy) = self.run.reconcile.clone() else {
            return Ok(None);
        };
        if self.run.mode != crate::core::ConsumptionMode::Reconciled {
            return Ok(None);
        }
        if policy.domain == Some(ReconcileDomain::Snapshot) {
            return self.prepare_snapshot_scan();
        }
        let frontier = self.engine.fetched_cursor().clone();
        let Some(frontier_hi) = frontier else {
            return Ok(None);
        };
        let gid = self.group_id().clone();
        let mut epoch = self.store.get_reconcile_epoch(&gid)?.unwrap_or_default();
        let resume = if !epoch.completed && epoch.epoch_id > 0 {
            match (epoch.window_lo.clone(), epoch.window_hi.clone()) {
                (Some(lo), Some(hi)) => Some((lo, hi)),
                _ => None,
            }
        } else {
            None
        };
        let (lo_ov, hi_ov) = if let Some(bounds) = resume {
            bounds
        } else {
            let Some((lo_ov, hi_ov)) = lookback_for(&frontier_hi, &policy) else {
                return Ok(None);
            };
            let old_lo = epoch.window_lo.clone();
            let mut kept = Vec::new();
            for mut band in epoch.bands.drain(..) {
                if band.epochs_left <= 1 {
                    epoch.dropped_bands = epoch.dropped_bands.saturating_add(1);
                } else {
                    band.epochs_left -= 1;
                    kept.push(band);
                }
            }
            epoch.bands = kept;
            if let Some(old_lo) = old_lo {
                if old_lo < lo_ov {
                    epoch.bands.push(crate::core::LateBand {
                        lo: old_lo,
                        hi: lo_ov.clone(),
                        count: None,
                        epochs_left: policy.late_watch_epochs.max(1),
                    });
                }
            }
            epoch.epoch_id = epoch.epoch_id.saturating_add(1);
            epoch.window_hi = Some(hi_ov.clone());
            epoch.window_lo = Some(lo_ov.clone());
            epoch.continuation = None;
            epoch.completed = false;
            epoch.rediscovered = 0;
            epoch.scanned = 0;
            epoch.started_ms = Some(crate::samples::system_now_ms());
            epoch.finished_ms = None;
            self.store.put_reconcile_epoch(&gid, &epoch)?;
            (lo_ov, hi_ov)
        };
        let continuation: LogicalCursor = epoch.continuation.clone();
        let bands = epoch
            .bands
            .iter()
            .map(|band| (band.lo.clone(), band.hi.clone()))
            .collect();
        Ok(Some(ReconcilePrepare {
            window_lo: Some(lo_ov),
            window_hi: Some(hi_ov),
            continuation,
            lookback_keys: policy.lookback_keys,
            bands,
        }))
    }

    /// One epoch lists the whole prefix or root. Window bounds stay unset so
    /// the scan is not a single-key byte lookback.
    fn prepare_snapshot_scan(&mut self) -> StoreResult<Option<ReconcilePrepare>> {
        let gid = self.group_id().clone();
        let mut epoch = self.store.get_reconcile_epoch(&gid)?.unwrap_or_default();
        let continuation = if !epoch.completed && epoch.epoch_id > 0 {
            epoch.continuation.clone()
        } else {
            epoch.epoch_id = epoch.epoch_id.saturating_add(1);
            epoch.window_lo = None;
            epoch.window_hi = None;
            epoch.continuation = None;
            epoch.completed = false;
            epoch.rediscovered = 0;
            epoch.scanned = 0;
            epoch.started_ms = Some(crate::samples::system_now_ms());
            epoch.finished_ms = None;
            epoch.bands.clear();
            self.store.put_reconcile_epoch(&gid, &epoch)?;
            None
        };
        Ok(Some(ReconcilePrepare {
            window_lo: None,
            window_hi: None,
            continuation,
            lookback_keys: 0,
            bands: Vec::new(),
        }))
    }

    /// Apply one reconcile page. Ledger `Scheduled` rows are durable before
    /// the records enter the buffer, so a crash replays them on open.
    ///
    /// Returns `(accepted, late_delta)`. `accepted` is how many records were
    /// newly scheduled into the buffer. `late_delta` is the positive band
    /// recount on this page, added to the cumulative `late_beyond_window`.
    ///
    /// # Errors
    ///
    /// A store error, or [`CoreError`](crate::core::CoreError) from the engine
    /// when the group is not running.
    pub fn apply_reconcile_page(&mut self, page: ReconcileScanPage) -> StoreResult<(usize, u64)> {
        let scanned_now = page.records.len() as u64;
        let gid = self.group_id().clone();
        let mut epoch = self.store.get_reconcile_epoch(&gid)?.unwrap_or_default();
        if epoch.ledger_rows == 0 {
            epoch.ledger_rows = self.store.count_identity_ledger(&gid)?;
        }
        let policy = self.run.reconcile.clone();
        let quota = policy.as_ref().map(|p| p.ledger_quota).unwrap_or(u64::MAX);
        let on_quota = policy.as_ref().map(|p| p.on_quota).unwrap_or_default();

        let returned: Vec<OrderingValue> = page
            .records
            .iter()
            .map(|record| record.ordering.clone())
            .collect();
        let scan_start = epoch.continuation.clone();
        let window_lo = epoch.window_lo.clone();
        let window_hi = epoch.window_hi.clone();
        let snapshot =
            policy.as_ref().and_then(|item| item.domain) == Some(ReconcileDomain::Snapshot);
        let mut entries = Vec::new();
        let mut records = Vec::new();
        let mut inserted = 0u64;
        let frontier = self.engine.fetched_cursor().clone();
        for record in page.records {
            if snapshot && !snapshot_key_in_scope(&record.ordering, &frontier) {
                continue;
            }
            if epoch.ledger_rows.saturating_add(inserted) >= quota {
                self.note_quota_exhausted(&mut epoch, on_quota);
                break;
            }
            let existing = self.store.get_identity_ledger(&gid, &record.ordering)?;
            // Only terminal ledger states skip; Scheduled/Delivering may
            // rediscover after a crash (at-least-once). Buffer/inflight dedupe
            // happens inside ingest_rediscovery. SourceMissing is rescheduled.
            let skip = matches!(
                existing.as_ref().map(|e| e.state),
                Some(IdentityLedgerState::Acknowledged) | Some(IdentityLedgerState::Quarantined)
            );
            if skip {
                continue;
            }
            if existing.is_none() {
                inserted = inserted.saturating_add(1);
            }
            let attempts =
                if existing.as_ref().map(|e| e.state) == Some(IdentityLedgerState::SourceMissing) {
                    1
                } else {
                    existing.as_ref().map(|e| e.attempts.max(1)).unwrap_or(1)
                };
            entries.push(IdentityLedgerEntry {
                identity: record.ordering.clone(),
                first_seen_epoch: existing
                    .as_ref()
                    .map(|e| e.first_seen_epoch)
                    .unwrap_or(epoch.epoch_id),
                last_seen_epoch: epoch.epoch_id,
                state: IdentityLedgerState::Scheduled,
                attempts,
            });
            records.push(record);
        }
        epoch.ledger_rows = epoch.ledger_rows.saturating_add(inserted);

        if !entries.is_empty() {
            self.store.put_identity_ledger_batch(&gid, &entries)?;
        }
        check_crash(&self.crash, CrashPoint::AfterLedgerSchedule)?;
        let accepted = self.engine.ingest_rediscovery(records)?;
        epoch.rediscovered = epoch.rediscovered.saturating_add(accepted as u64);
        epoch.scanned = epoch.scanned.saturating_add(scanned_now);
        let scan_hi = if page.window_complete && !snapshot {
            window_hi
        } else {
            returned.last().cloned()
        };
        let scan_this_page = if snapshot {
            page.window_complete || scan_hi.is_some()
        } else {
            scan_hi.is_some()
        };
        if scan_this_page {
            let through = if snapshot && page.window_complete {
                None
            } else {
                scan_hi.as_ref()
            };
            let ledger =
                self.store
                    .list_identity_ledger_span(&gid, scan_start.as_ref(), through)?;
            let returned_set: HashSet<&OrderingValue> = returned.iter().collect();
            let mut missing_rows = Vec::new();
            for entry in ledger {
                let id = &entry.identity;
                let in_span = if snapshot {
                    match (&scan_start, &scan_hi) {
                        (Some(start), Some(hi)) if !page.window_complete => id > start && id <= hi,
                        (Some(start), _) if page.window_complete => id > start,
                        (None, Some(hi)) if !page.window_complete => id <= hi,
                        (None, _) if page.window_complete => true,
                        _ => false,
                    }
                } else if let Some(hi) = &scan_hi {
                    match &scan_start {
                        Some(start) => id > start && id <= hi,
                        None => window_lo.as_ref().is_some_and(|lo| id >= lo) && id <= hi,
                    }
                } else {
                    false
                };
                if !in_span || returned_set.contains(id) {
                    continue;
                }
                if !matches!(
                    entry.state,
                    IdentityLedgerState::Scheduled
                        | IdentityLedgerState::Acknowledged
                        | IdentityLedgerState::Delivering
                ) {
                    continue;
                }
                epoch.source_missing = epoch.source_missing.saturating_add(1);
                missing_rows.push(IdentityLedgerEntry {
                    identity: id.clone(),
                    first_seen_epoch: entry.first_seen_epoch,
                    last_seen_epoch: epoch.epoch_id,
                    state: IdentityLedgerState::SourceMissing,
                    attempts: entry.attempts,
                });
            }
            if !missing_rows.is_empty() {
                self.store.put_identity_ledger_batch(&gid, &missing_rows)?;
            }
        }
        let mut late_delta = 0u64;
        for band_count in &page.band_counts {
            if let Some(band) = epoch
                .bands
                .iter_mut()
                .find(|band| band.lo == band_count.lo && band.hi == band_count.hi)
            {
                if let Some(previous) = band.count {
                    if band_count.count > previous {
                        late_delta = late_delta.saturating_add(band_count.count - previous);
                    }
                }
                band.count = Some(band_count.count);
            }
        }
        epoch.late_beyond_window = epoch.late_beyond_window.saturating_add(late_delta);
        if let Some(cont) = page.continuation {
            epoch.continuation = Some(cont);
            epoch.completed = false;
        } else {
            epoch.continuation = None;
            epoch.completed = true;
            if epoch.finished_ms.is_none() {
                epoch.finished_ms = Some(crate::samples::system_now_ms());
            }
        }
        if epoch.completed {
            if snapshot {
                if let Some(frontier) = self.engine.fetched_cursor().clone() {
                    epoch.snapshot_frontier = Some(frontier.clone());
                    let pruned = self.prune_snapshot(&frontier, epoch.epoch_id)?;
                    epoch.ledger_rows = epoch.ledger_rows.saturating_sub(pruned);
                }
            } else if let Some(lo) = epoch.window_lo.clone() {
                let pruned = self.prune_acknowledged_below(&lo)?;
                epoch.ledger_rows = epoch.ledger_rows.saturating_sub(pruned);
            }
        }
        self.store.put_reconcile_epoch(&gid, &epoch)?;
        Ok((accepted, late_delta))
    }

    fn note_quota_exhausted(&mut self, epoch: &mut ReconcileEpoch, on_quota: OnQuota) {
        if epoch.quota_exhausted {
            return;
        }
        epoch.quota_exhausted = true;
        self.quota_just_exhausted = true;
        tracing::warn!(
            group_id = %self.group_id(),
            quota = epoch.ledger_rows,
            "reconcile ledger quota exhausted"
        );
        if on_quota == OnQuota::Stop {
            self.quota_stop = true;
        }
    }

    /// True once, when this process first noticed the ledger quota was exhausted.
    pub fn take_quota_just_exhausted(&mut self) -> bool {
        let hit = self.quota_just_exhausted;
        self.quota_just_exhausted = false;
        hit
    }

    /// True once when policy says to pause the group because the quota was reached.
    pub fn take_quota_stop(&mut self) -> bool {
        let stop = self.quota_stop;
        self.quota_stop = false;
        stop
    }

    /// Delete acknowledged and source-missing rows from an older snapshot
    /// epoch when their key is at or below `frontier`. Rows above the frontier
    /// were not in the scan: a restart reads forward from the commit point,
    /// and an out-of-order ack above the frontier must stay.
    fn prune_snapshot(&mut self, frontier: &OrderingValue, epoch_id: u64) -> StoreResult<u64> {
        let Some(frontier_key) = frontier.atoms().first() else {
            return Ok(0);
        };
        let gid = self.group_id().clone();
        let entries = self.store.list_identity_ledger(&gid)?;
        let mut removed = 0u64;
        for entry in entries {
            if !matches!(
                entry.state,
                IdentityLedgerState::Acknowledged | IdentityLedgerState::SourceMissing
            ) {
                continue;
            }
            if entry.last_seen_epoch >= epoch_id {
                continue;
            }
            let Some(key) = entry.identity.atoms().first() else {
                continue;
            };
            if key <= frontier_key {
                self.store.delete_identity_ledger(&gid, &entry.identity)?;
                removed = removed.saturating_add(1);
            }
        }
        Ok(removed)
    }

    /// Delete acknowledged ledger rows that are below the window and at or
    /// below the committed cursor. Scheduled rows stay so a rediscovery can
    /// still be delivered.
    fn prune_acknowledged_below(&mut self, window_lo: &OrderingValue) -> StoreResult<u64> {
        let Some(committed) = self.engine.committed_cursor().clone() else {
            return Ok(0);
        };
        let gid = self.group_id().clone();
        let entries = self.store.list_identity_ledger(&gid)?;
        let mut removed = 0u64;
        for entry in entries {
            if entry.state != IdentityLedgerState::Acknowledged {
                continue;
            }
            let ordering = entry.identity;
            if ordering < *window_lo && ordering <= committed {
                self.store.delete_identity_ledger(&gid, &ordering)?;
                removed = removed.saturating_add(1);
            }
        }
        Ok(removed)
    }

    /// Current reconcile epoch, if any.
    ///
    /// # Errors
    ///
    /// A store error while reading the epoch row.
    pub fn reconcile_epoch(&self) -> StoreResult<Option<ReconcileEpoch>> {
        self.store.get_reconcile_epoch(self.group_id())
    }

    /// Copy attempt cap, backoff, and retry-after cap from the reconcile policy
    /// onto the engine. Does not write the store. A group with no policy is unchanged.
    pub fn apply_reconcile_policy_to_engine(&mut self) {
        if let Some(policy) = &self.run.reconcile {
            self.engine
                .set_max_delivery_attempts(policy.max_delivery_attempts);
            self.engine
                .set_retry_backoff(policy.retry_backoff_ms, policy.retry_backoff_max_ms);
            self.engine.set_retry_after_cap(policy.retry_after_cap_ms);
        }
    }

    /// True when the committed cursor moved since the last write.
    pub fn has_unpersisted_progress(&self) -> bool {
        self.engine.committed_cursor() != &self.persisted
    }

    /// True when a checkpoint or queued ledger rows still need a store write.
    pub fn needs_persist(&self) -> bool {
        self.has_unpersisted_progress() || !self.pending_ledger.is_empty()
    }

    /// Write the checkpoint and any queued ledger rows in one transaction.
    /// Returns whether it wrote.
    pub fn persist_progress(&mut self) -> StoreResult<bool> {
        let cursor_moved = self.has_unpersisted_progress();
        if !cursor_moved && self.pending_ledger.is_empty() {
            return Ok(false);
        }
        if cursor_moved {
            check_crash(&self.crash, CrashPoint::BeforeCheckpointCompute)?;
            check_crash(&self.crash, CrashPoint::BeforeTxnBegin)?;
        }
        let ledger = std::mem::take(&mut self.pending_ledger);
        let inserts = self.pending_ledger_inserts;
        self.pending_ledger_inserts = 0;
        let cursor = self.engine.committed_cursor().clone();
        let frontier = self.engine.fetched_cursor().clone();
        let write = if cursor_moved {
            let group = self.current_group_record();
            let crash = Arc::clone(&self.crash);
            self.store
                .commit_progress_and_ledger(&group, &cursor, &frontier, &ledger, &|| {
                    check_crash(&crash, CrashPoint::BeforeTxnCommit)
                })
        } else {
            self.store
                .put_identity_ledger_batch(self.group_id(), &ledger)
        };
        if let Err(err) = write {
            self.pending_ledger = ledger;
            self.pending_ledger_inserts = inserts;
            return Err(err);
        }
        if cursor_moved {
            self.persisted = cursor;
            check_crash(&self.crash, CrashPoint::AfterTxnCommit)?;
        }
        self.account_ledger_inserts(inserts)?;
        Ok(true)
    }

    fn account_ledger_inserts(&mut self, inserts: u64) -> StoreResult<()> {
        if inserts == 0 {
            return Ok(());
        }
        let gid = self.group_id().clone();
        let mut epoch = self.store.get_reconcile_epoch(&gid)?.unwrap_or_default();
        epoch.ledger_rows = epoch.ledger_rows.saturating_add(inserts);
        let quota = self
            .run
            .reconcile
            .as_ref()
            .map(|p| p.ledger_quota)
            .unwrap_or(u64::MAX);
        let on_quota = self
            .run
            .reconcile
            .as_ref()
            .map(|p| p.on_quota)
            .unwrap_or_default();
        if epoch.ledger_rows >= quota {
            self.note_quota_exhausted(&mut epoch, on_quota);
        }
        self.store.put_reconcile_epoch(&gid, &epoch)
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

    /// See [`GroupEngine::tick`]. Lease exhaustion is stored as
    /// [`QuarantineReason::LeaseExpired`] in the same transaction as the cursor.
    pub fn tick(&mut self, now: Instant) -> StoreResult<usize> {
        let outcome = self.engine.tick_outcome(now)?;
        self.stat_retries = self.stat_retries.saturating_add(outcome.requeued as u64);
        self.stat_expiries = self
            .stat_expiries
            .saturating_add(outcome.quarantine.len() as u64);
        if !outcome.quarantine.is_empty() {
            self.persist_lease_expired(&outcome.quarantine)?;
        }
        Ok(outcome.requeued)
    }

    /// Retries and lease expiries accumulated since the previous call.
    pub fn take_delivery_stats(&mut self) -> (u64, u64) {
        let stats = (self.stat_retries, self.stat_expiries);
        self.stat_retries = 0;
        self.stat_expiries = 0;
        stats
    }

    /// See [`GroupEngine::renew_lease`].
    pub fn renew_lease(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
    ) -> CoreResult<RenewOutcome> {
        self.engine.renew_lease(batch_id, attempt_id)
    }

    fn persist_lease_expired(&mut self, rows: &[(Vec<OrderingValue>, u32)]) -> StoreResult<()> {
        let now_ms = unix_ms();
        let mut quarantine = Vec::new();
        let mut ledger = Vec::new();
        for (orderings, attempts) in rows {
            for ordering in orderings {
                quarantine.push(QuarantineEntry {
                    identity: ordering.clone(),
                    reason: QuarantineReason::LeaseExpired,
                    attempts: *attempts,
                    quarantined_at_ms: now_ms,
                    note: None,
                    history: self.engine.take_attempt_history(ordering),
                });
                ledger.push(IdentityLedgerEntry {
                    identity: ordering.clone(),
                    first_seen_epoch: 0,
                    last_seen_epoch: 0,
                    state: IdentityLedgerState::Quarantined,
                    attempts: *attempts,
                });
            }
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
        Ok(())
    }
}
