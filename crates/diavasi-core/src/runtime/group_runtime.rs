use std::collections::VecDeque;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle};
use tracing::Instrument;

use crate::core::{
    AckOutcome, Batch, BatchId, ConsumerId, CoreError, LogicalCursor, OrderingValue, RecordSource,
    RunOutcome, SourceError,
};
use crate::observe::Observe;
use crate::store::{DurableGroup, StateStore, StoreError};

use super::command::{LiveSnapshot, RuntimeCommand};
use super::error::{RuntimeError, RuntimeResult};
use super::handle::GroupHandle;

pub const DEFAULT_COMMAND_CAPACITY: usize = 64;
/// Default [`GroupRuntimeConfig::fetch_interval`].
pub const DEFAULT_FETCH_INTERVAL: Duration = Duration::from_millis(5);
/// Default [`GroupRuntimeConfig::idle_fetch_max`].
pub const DEFAULT_IDLE_FETCH_MAX: Duration = Duration::from_secs(1);
pub const DEFAULT_TICK_INTERVAL: Duration = Duration::from_millis(25);

/// Timing and capacity of one group runtime.
#[derive(Debug, Clone)]
pub struct GroupRuntimeConfig {
    /// Commands the owner mailbox holds before senders wait.
    pub command_capacity: usize,
    /// How often the owner considers a fetch while the source is producing.
    pub fetch_interval: Duration,
    /// Longest wait between fetches while the source has nothing new. After
    /// each empty fetch the wait doubles, starting at `fetch_interval`. A
    /// fetch that returns records resets it.
    pub idle_fetch_max: Duration,
    /// How often timed-out batches are returned to the buffer.
    pub tick_interval: Duration,
    /// How often a sealed finite run may ask the source how many rows remain.
    /// Values below 10 seconds are raised to 10 seconds. The default is 30 seconds.
    pub rows_left_interval: Duration,
    /// Zero writes the checkpoint before each ack is answered; acks already
    /// waiting in the mailbox share that write. A positive interval answers
    /// acks at once and writes at most once per interval, on the timeout
    /// tick; a crash can then replay up to one interval of acked records.
    pub checkpoint_interval: Duration,
}

impl Default for GroupRuntimeConfig {
    fn default() -> Self {
        Self {
            command_capacity: DEFAULT_COMMAND_CAPACITY,
            fetch_interval: DEFAULT_FETCH_INTERVAL,
            idle_fetch_max: DEFAULT_IDLE_FETCH_MAX,
            tick_interval: DEFAULT_TICK_INTERVAL,
            checkpoint_interval: Duration::ZERO,
            rows_left_interval: Duration::from_secs(30),
        }
    }
}

/// Why a group task ended without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupExit {
    /// An operator pause. The store records `Stopped`.
    Paused,
    /// A drain finished: every fetched record was acked. The store records
    /// `Stopped`.
    Drained,
    /// The process is shutting down. The store keeps the lifecycle, so the
    /// group resumes when the server starts again.
    Shutdown,
}

pub struct SpawnedGroup {
    pub handle: GroupHandle,
    pub abort: AbortHandle,
    pub join: JoinHandle<RuntimeResult<GroupExit>>,
}

/// One read request from the owner to the fetch task.
enum FetchRequest {
    /// Forward discovery after the frontier.
    Forward { cursor: LogicalCursor, limit: usize },
    /// Bounded reconcile lookback page.
    Reconcile {
        window_lo: LogicalCursor,
        window_hi: LogicalCursor,
        continuation: LogicalCursor,
        limit: usize,
        bands: Vec<(OrderingValue, OrderingValue)>,
    },
    /// Load specific identities, including keys outside the lookback window.
    Exact { keys: Vec<OrderingValue> },
}

fn begin_reconcile<S: StateStore>(
    durable: &mut DurableGroup<S>,
    requests: &mpsc::Sender<FetchRequest>,
    group_label: &str,
) -> bool {
    let prepared = match durable.prepare_reconcile_scan() {
        Ok(v) => v,
        Err(err) => {
            tracing::warn!(group_id = %group_label, error = %err, "reconcile prepare failed");
            return false;
        }
    };
    let Some(prepared) = prepared else {
        return false;
    };
    let limit = durable.engine().buffer_free_records().clamp(1, 256);
    requests
        .try_send(FetchRequest::Reconcile {
            window_lo: prepared.window_lo,
            window_hi: prepared.window_hi,
            continuation: prepared.continuation,
            limit,
            bands: prepared.bands,
        })
        .is_ok()
}

/// When the next fetch may start. An empty read doubles the wait up to
/// `idle_max`. A read that returns records resets it.
struct FetchPacing {
    interval: Duration,
    idle_max: Duration,
    delay: Duration,
    not_before: Instant,
}

impl FetchPacing {
    fn new(config: &GroupRuntimeConfig) -> Self {
        Self {
            interval: config.fetch_interval,
            idle_max: config.idle_fetch_max.max(config.fetch_interval),
            delay: Duration::ZERO,
            not_before: Instant::now(),
        }
    }

    fn ready(&self, now: Instant) -> bool {
        now >= self.not_before
    }

    fn record(&mut self, empty: bool, now: Instant) {
        self.delay = if !empty {
            Duration::ZERO
        } else if self.delay.is_zero() {
            self.interval
        } else {
            self.delay.saturating_mul(2).min(self.idle_max)
        };
        self.not_before = now + self.delay;
    }
}

/// Spawn the owner task, the tickers, and, for an adapter source, the fetch
/// task. The owner is the only task that touches the engine and never waits
/// on source I/O: reads run in the fetch task and return as
/// [`RuntimeCommand::Fetched`].
pub fn spawn_group_runtime<S>(
    mut durable: DurableGroup<S>,
    config: GroupRuntimeConfig,
    source: Option<Box<dyn RecordSource>>,
    count_source: Option<Box<dyn RecordSource>>,
    observe: Observe,
    adapter: String,
) -> SpawnedGroup
where
    S: StateStore + 'static,
{
    let group_id = durable.group_id().clone();
    let group_label = group_id.as_str().to_string();
    observe.register_group(&group_label, &adapter);
    let (tx, mut rx) = mpsc::channel::<RuntimeCommand>(config.command_capacity);
    let handle = GroupHandle::new(group_id.clone(), tx.clone());

    let fetch_tick = spawn_ticker(tx.clone(), config.fetch_interval, || RuntimeCommand::Fetch);
    let timeout_tick = spawn_ticker(tx.clone(), config.tick_interval, || RuntimeCommand::Tick);
    let reconcile_interval = durable
        .run()
        .reconcile
        .as_ref()
        .filter(|p| p.scan_interval_ms > 0)
        .map(|p| Duration::from_millis(p.scan_interval_ms));
    let reconcile_tick = reconcile_interval
        .map(|period| spawn_ticker(tx.clone(), period, || RuntimeCommand::ReconcileTick));
    let (fetch_requests, fetch_task) = match source {
        Some(source) => {
            let (requests, task) = spawn_fetcher(source, tx.clone(), group_label.clone());
            (Some(requests), Some(task))
        }
        None => (None, None),
    };
    let (count_tx, count_task) = match count_source {
        Some(source) if source.supports_count_bands() => {
            let (requests, task) = spawn_rows_left(source, tx.clone(), group_label.clone());
            (Some(requests), Some(task))
        }
        _ => (None, None),
    };

    let mut pacing = FetchPacing::new(&config);
    let checkpoint_interval = config.checkpoint_interval;
    let join = tokio::spawn(async move {
        if let Ok(rows) = durable.list_quarantine() {
            observe.set_quarantine_entries(&group_label, rows.len() as u64);
        }
        let mut fetch_in_flight = false;
        let mut reconcile_in_flight = false;
        let mut pending_reconcile = false;
        let mut reconcile_turn = false;
        // A redrive's exact fetch must land before an empty forward fetch
        // drains a finite group. Draining drops rediscovery on the floor.
        // A counter, not a bool: a second send that fails must not clear an
        // in-flight request, and each reply decrements once.
        let mut exact_pending: u32 = 0;
        // A command taken from the mailbox while collecting acks, handled next.
        let mut stashed: Option<RuntimeCommand> = None;
        let mut last_checkpoint = Instant::now();
        let rows_left_interval = config.rows_left_interval.max(Duration::from_secs(10));
        let mut last_rows_left = Instant::now()
            .checked_sub(rows_left_interval)
            .unwrap_or_else(Instant::now);
        // Consumers waiting for records, oldest first.
        let mut waiters: VecDeque<Waiter> = VecDeque::new();
        let run = async {
            // Record the running lifecycle, so the store agrees with the
            // supervisor and a restarted process knows to resume the group.
            if durable.run().outcome == RunOutcome::Paused {
                let mut run = durable.run().clone();
                run.outcome = RunOutcome::Active;
                durable.set_run(run);
            }
            durable.apply_reconcile_policy_to_engine();
            durable.snapshot_to_store()?;
            if let Some(requests) = &fetch_requests {
                let mut keys = durable.external_scheduled()?;
                for row in durable.list_redrive_pending()? {
                    if !keys.contains(&row.identity) {
                        keys.push(row.identity);
                    }
                }
                if !keys.is_empty() && requests.try_send(FetchRequest::Exact { keys }).is_ok() {
                    exact_pending = exact_pending.saturating_add(1);
                }
            }
            loop {
                let cmd = match stashed.take() {
                    Some(cmd) => cmd,
                    None => match rx.recv().await {
                        Some(cmd) => cmd,
                        None => break,
                    },
                };
                match cmd {
                    RuntimeCommand::Join { consumer, reply } => {
                        let _ = reply.send(durable.join_consumer(consumer).map_err(Into::into));
                    }
                    RuntimeCommand::Leave { consumer, reply } => {
                        let before = durable.engine().inflight_records();
                        let result = durable.leave_consumer(&consumer);
                        if result.is_ok() {
                            note_replay(
                                &observe,
                                &group_label,
                                &adapter,
                                before,
                                durable.engine().inflight_records(),
                            );
                        }
                        let _ = reply.send(result.map_err(Into::into));
                    }
                    RuntimeCommand::Assign { consumer, reply } => {
                        let result = durable.assign_batch(&consumer).map_err(Into::into);
                        deliver(
                            &mut durable,
                            &observe,
                            &group_label,
                            &adapter,
                            result,
                            reply,
                        );
                    }
                    RuntimeCommand::AssignWait {
                        consumer,
                        wait,
                        reply,
                    } => match durable.assign_batch(&consumer) {
                        Err(StoreError::Core(CoreError::NoWork)) => {
                            waiters.push_back(Waiter {
                                consumer,
                                reply,
                                deadline: Instant::now() + wait,
                            });
                        }
                        result => {
                            let result = result.map_err(Into::into);
                            deliver(
                                &mut durable,
                                &observe,
                                &group_label,
                                &adapter,
                                result,
                                reply,
                            );
                        }
                    },
                    RuntimeCommand::Ack {
                        batch_id,
                        attempt_id,
                        reply,
                    } => {
                        // Take the acks already waiting, so one checkpoint
                        // write covers all of them.
                        let mut acks = vec![(batch_id, attempt_id, reply)];
                        while let Ok(next) = rx.try_recv() {
                            match next {
                                RuntimeCommand::Ack {
                                    batch_id,
                                    attempt_id,
                                    reply,
                                } => {
                                    acks.push((batch_id, attempt_id, reply));
                                }
                                other => {
                                    stashed = Some(other);
                                    break;
                                }
                            }
                        }
                        let _span =
                            tracing::debug_span!("group_ack", group_id = %group_label).entered();
                        let started = Instant::now();
                        let mut results = Vec::with_capacity(acks.len());
                        for (batch_id, attempt_id, _) in &acks {
                            results.push(apply_ack(
                                &mut durable,
                                &observe,
                                &group_label,
                                &adapter,
                                *batch_id,
                                *attempt_id,
                            ));
                        }
                        let persisted = if checkpoint_interval.is_zero() {
                            durable.persist_progress().map_err(RuntimeError::from)
                        } else {
                            Ok(false)
                        };
                        match &persisted {
                            Ok(true) => {
                                observe.record_checkpoint(&group_label, started.elapsed());
                                last_checkpoint = Instant::now();
                            }
                            Ok(false) => {}
                            Err(err) => {
                                tracing::warn!(group_id = %group_label, error = %err, "checkpoint write failed");
                            }
                        }
                        for ((_, _, reply), result) in acks.into_iter().zip(results) {
                            let result = match (&result, &persisted) {
                                (Ok(()), Err(err)) => {
                                    Err(RuntimeError::CheckpointFailed(err.to_string()))
                                }
                                _ => result,
                            };
                            if let Err(ref err) = result {
                                tracing::warn!(group_id = %group_label, error = %err, "ack failed");
                            }
                            let _ = reply.send(result);
                        }
                        if durable.take_quota_just_exhausted() {
                            observe.record_quota_exhausted(&group_label);
                        }
                        if durable.take_quota_stop() {
                            tracing::warn!(
                                group_id = %group_label,
                                "pausing group because the ledger quota was reached"
                            );
                            durable.engine_mut().pause().map_err(RuntimeError::from)?;
                            durable.snapshot_to_store()?;
                            return Ok(GroupExit::Paused);
                        }
                    }
                    RuntimeCommand::Nack {
                        batch_id,
                        attempt_id,
                        poison,
                        reason,
                        retry_after_ms,
                        reply,
                    } => {
                        let result = durable.nack_classified(
                            batch_id,
                            attempt_id,
                            poison,
                            &reason,
                            retry_after_ms,
                        );
                        let result = match result {
                            Ok(crate::core::NackOutcome::Stale) => {
                                observe.record_stale_attempt(&group_label, &adapter);
                                Ok(())
                            }
                            Ok(crate::core::NackOutcome::Requeued { .. }) => {
                                let (retries, expiries) = durable.take_delivery_stats();
                                if retries > 0 {
                                    observe.record_retries(&group_label, &adapter, retries);
                                }
                                if expiries > 0 {
                                    observe.record_lease_expiries(&group_label, &adapter, expiries);
                                }
                                Ok(())
                            }
                            Ok(_) => Ok(()),
                            Err(err) => Err(RuntimeError::from(err)),
                        };
                        if result.is_ok() {
                            if let Ok(q) = durable.list_quarantine() {
                                observe.set_quarantine_entries(&group_label, q.len() as u64);
                            }
                        }
                        if let Err(ref err) = result {
                            tracing::warn!(group_id = %group_label, error = %err, "nack failed");
                        }
                        let _ = reply.send(result);
                    }
                    RuntimeCommand::Redrive {
                        identity_json,
                        dry_run,
                        reply,
                    } => {
                        let result = durable.redrive_with(&identity_json, dry_run, "api");
                        let result = match result {
                            Ok(applied) => {
                                if let Some(ordering) = applied.fetch.clone() {
                                    if let Some(requests) = &fetch_requests {
                                        if requests
                                            .try_send(FetchRequest::Exact {
                                                keys: vec![ordering],
                                            })
                                            .is_ok()
                                        {
                                            exact_pending = exact_pending.saturating_add(1);
                                        }
                                    }
                                }
                                if !dry_run {
                                    if let Ok(rows) = durable.list_quarantine() {
                                        observe.set_quarantine_entries(
                                            &group_label,
                                            rows.len() as u64,
                                        );
                                    }
                                }
                                Ok(applied.redriven)
                            }
                            Err(err) => Err(RuntimeError::from(err)),
                        };
                        let _ = reply.send(result);
                    }
                    RuntimeCommand::Renew {
                        batch_id,
                        attempt_id,
                        reply,
                    } => {
                        let result = durable
                            .renew_lease(batch_id, attempt_id)
                            .map_err(RuntimeError::from);
                        if matches!(result, Ok(crate::core::RenewOutcome::Stale)) {
                            observe.record_stale_attempt(&group_label, &adapter);
                        }
                        let _ = reply.send(result);
                    }
                    RuntimeCommand::ReconcileTick => {
                        pending_reconcile = true;
                        if reconcile_in_flight || fetch_in_flight || reconcile_turn {
                            continue;
                        }
                        let Some(requests) = &fetch_requests else {
                            continue;
                        };
                        if begin_reconcile(&mut durable, requests, &group_label) {
                            reconcile_in_flight = true;
                            pending_reconcile = false;
                            reconcile_turn = true;
                        }
                    }
                    RuntimeCommand::ReconcileFetched { result } => {
                        reconcile_in_flight = false;
                        match result {
                            Ok(page) => match durable.apply_reconcile_page(page) {
                                Ok((n, late)) => {
                                    if n > 0 {
                                        observe.record_rediscovery(
                                            &group_label,
                                            &adapter,
                                            n as u64,
                                        );
                                    }
                                    if late > 0 {
                                        observe.record_late_beyond_window(&group_label, late);
                                    }
                                    observe.record_reconcile_scan(&group_label, &adapter);
                                    if let Ok(Some(epoch)) = durable.reconcile_epoch() {
                                        observe.set_ledger_entries(
                                            &group_label,
                                            &adapter,
                                            epoch.ledger_rows,
                                        );
                                        if epoch.completed {
                                            if let (Some(window_hi), Some(frontier)) = (
                                                epoch.window_hi.clone(),
                                                durable.engine().fetched_cursor().clone(),
                                            ) {
                                                if let Some(lag) = crate::core::ordering_distance(
                                                    &frontier, &window_hi,
                                                ) {
                                                    observe.set_reconcile_lag(
                                                        &group_label,
                                                        &adapter,
                                                        lag,
                                                    );
                                                }
                                            }
                                        }
                                    }
                                    if late > 0 {
                                        observe.record_late_band_delta(
                                            &group_label,
                                            &adapter,
                                            late,
                                        );
                                    }
                                    if durable.take_quota_just_exhausted() {
                                        observe.record_quota_exhausted(&group_label);
                                    }
                                    if durable.take_quota_stop() {
                                        tracing::warn!(
                                            group_id = %group_label,
                                            "pausing group because the ledger quota was reached"
                                        );
                                        durable.engine_mut().pause().map_err(RuntimeError::from)?;
                                        durable.snapshot_to_store()?;
                                        return Ok(GroupExit::Paused);
                                    }
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        group_id = %group_label,
                                        error = %err,
                                        "reconcile apply failed"
                                    );
                                }
                            },
                            Err(err) => {
                                observe.note_source_error(
                                    &group_label,
                                    &adapter,
                                    &err,
                                    crate::samples::system_now_ms(),
                                );
                                tracing::warn!(
                                    group_id = %group_label,
                                    adapter = %adapter,
                                    error = %err,
                                    "reconcile scan failed"
                                );
                            }
                        }
                    }
                    RuntimeCommand::ExactFetched { keys, result } => {
                        exact_pending = exact_pending.saturating_sub(1);
                        match result {
                            Ok(page) => {
                                for key in &keys {
                                    if page.records.iter().any(|record| &record.ordering == key) {
                                        continue;
                                    }
                                    let label = page
                                        .misses
                                        .iter()
                                        .find(|(missed, _)| missed == key)
                                        .map(|(_, kind)| match kind {
                                            crate::core::ExactMissKind::VersionMismatch => {
                                                "version_mismatch"
                                            }
                                            crate::core::ExactMissKind::SourceMissing => {
                                                "source_missing"
                                            }
                                        })
                                        .unwrap_or("source_missing");
                                    if let Err(err) = durable.note_exact_miss(key, label) {
                                        tracing::warn!(
                                            group_id = %group_label,
                                            error = %err,
                                            "redrive miss bookkeeping failed"
                                        );
                                    }
                                }
                                for record in &page.records {
                                    if let Err(err) = durable.note_exact_injected(&record.ordering)
                                    {
                                        tracing::warn!(
                                            group_id = %group_label,
                                            error = %err,
                                            "redrive inject bookkeeping failed"
                                        );
                                    }
                                }
                                if let Err(err) =
                                    durable.engine_mut().ingest_rediscovery(page.records)
                                {
                                    tracing::warn!(
                                        group_id = %group_label,
                                        error = %err,
                                        "redrive inject failed"
                                    );
                                }
                            }
                            Err(err) => {
                                if matches!(
                                    err,
                                    SourceError::Missing(_) | SourceError::VersionMismatch(_)
                                ) {
                                    let label = if matches!(err, SourceError::VersionMismatch(_)) {
                                        "version_mismatch"
                                    } else {
                                        "source_missing"
                                    };
                                    for key in &keys {
                                        if let Err(note) = durable.note_exact_miss(key, label) {
                                            tracing::warn!(
                                                group_id = %group_label,
                                                error = %note,
                                                "redrive miss bookkeeping failed"
                                            );
                                        }
                                    }
                                }
                                observe.note_source_error(
                                    &group_label,
                                    &adapter,
                                    &err,
                                    crate::samples::system_now_ms(),
                                );
                                tracing::warn!(
                                    group_id = %group_label,
                                    error = %err,
                                    "fetch_exact failed"
                                );
                            }
                        }
                    }
                    RuntimeCommand::RowsLeftFetched { result } => match result {
                        Some(Ok(count)) => {
                            observe.set_rows_left(
                                &group_label,
                                crate::samples::system_now_ms(),
                                Some(count),
                            );
                        }
                        Some(Err(SourceError::Contract(_))) => {
                            observe.set_rows_left(
                                &group_label,
                                crate::samples::system_now_ms(),
                                None,
                            );
                        }
                        Some(Err(_)) | None => {}
                    },
                    RuntimeCommand::LiveSnapshot { reply } => {
                        let eng = durable.engine();
                        let _ = reply.send(Ok(LiveSnapshot {
                            lifecycle: eng.lifecycle(),
                            committed: eng.committed_cursor().clone(),
                            fetched: eng.fetched_cursor().clone(),
                            buffer_records: eng.buffer_len(),
                            buffer_bytes: eng.buffer_bytes(),
                            inflight_records: eng.inflight_records(),
                            inflight_batches: eng.inflight_len(),
                            max_buffer_records: eng.config().max_buffer_records,
                            max_buffer_bytes: eng.config().max_buffer_bytes,
                            consumers: durable.list_consumers(),
                            consumer_activity: eng.consumer_activity(),
                        }));
                    }
                    RuntimeCommand::Drain { reply } => {
                        let result = durable
                            .drain()
                            .map_err(RuntimeError::from)
                            .and_then(|()| durable.snapshot_to_store().map_err(Into::into));
                        let _ = reply.send(result);
                    }
                    RuntimeCommand::Fetch => {
                        let now = Instant::now();
                        if fetch_in_flight || !pacing.ready(now) {
                            continue;
                        }
                        if pending_reconcile && !reconcile_turn && !reconcile_in_flight {
                            if let Some(requests) = &fetch_requests {
                                if begin_reconcile(&mut durable, requests, &group_label) {
                                    reconcile_in_flight = true;
                                    pending_reconcile = false;
                                    reconcile_turn = true;
                                    continue;
                                }
                            }
                        }
                        reconcile_turn = false;
                        // A finite group that fetches before anyone joins can
                        // return an empty page, drain, and then refuse the
                        // join. Hold the forward read until a consumer is
                        // joined. This applies to every finite boundary, not
                        // only object and file groups.
                        if durable.run().boundary.is_finite() && !durable.engine().has_consumers() {
                            continue;
                        }
                        let slots = durable.engine().buffer_free_records();
                        if slots == 0 || exact_pending > 0 {
                            continue;
                        }
                        match &fetch_requests {
                            Some(requests) => {
                                if reconcile_in_flight {
                                    continue;
                                }
                                let request = FetchRequest::Forward {
                                    cursor: durable.engine().fetched_cursor().clone(),
                                    limit: slots,
                                };
                                fetch_in_flight = requests.try_send(request).is_ok();
                            }
                            None => {
                                let fetched = durable.poll_fetch()?;
                                if fetched > 0 {
                                    let bytes = fetched
                                        .saturating_mul(durable.engine().config().payload_size);
                                    observe.record_fetch(
                                        &group_label,
                                        &adapter,
                                        fetched as u64,
                                        bytes as u64,
                                        now.elapsed(),
                                    );
                                }
                                pacing.record(fetched == 0, Instant::now());
                                if fetched == 0 && exact_pending == 0 {
                                    maybe_exhaust_finite(&mut durable)?;
                                }
                            }
                        }
                    }
                    RuntimeCommand::Fetched {
                        cursor,
                        result,
                        latency,
                    } => {
                        fetch_in_flight = false;
                        let records = match result {
                            Ok(records) => records,
                            Err(err) => {
                                observe.record_fetch(&group_label, &adapter, 0, 0, latency);
                                observe.note_source_error(
                                    &group_label,
                                    &adapter,
                                    &err,
                                    crate::samples::system_now_ms(),
                                );
                                tracing::warn!(
                                    group_id = %group_label,
                                    adapter = %adapter,
                                    error = %err,
                                    transient = err.is_transient(),
                                    "adapter fetch failed"
                                );
                                return Err(RuntimeError::Source(err));
                            }
                        };
                        if &cursor != durable.engine().fetched_cursor() {
                            // Started before the fetched position moved; read again.
                            continue;
                        }
                        let empty = records.is_empty();
                        let sizes: Vec<usize> = records.iter().map(|r| r.byte_len()).collect();
                        let accepted = durable.engine_mut().ingest(records).map_err(|err| {
                            RuntimeError::Source(SourceError::Contract(err.to_string()))
                        })?;
                        if accepted > 0 {
                            let bytes: usize = sizes.into_iter().take(accepted).sum();
                            observe.record_fetch(
                                &group_label,
                                &adapter,
                                accepted as u64,
                                bytes as u64,
                                latency,
                            );
                        }
                        pacing.record(empty, Instant::now());
                        if empty && exact_pending == 0 {
                            maybe_exhaust_finite(&mut durable)?;
                        }
                    }
                    RuntimeCommand::Tick => {
                        if !checkpoint_interval.is_zero()
                            && last_checkpoint.elapsed() >= checkpoint_interval
                            && durable.needs_persist()
                        {
                            let started = Instant::now();
                            match durable.persist_progress() {
                                Ok(_) => {
                                    observe.record_checkpoint(&group_label, started.elapsed());
                                    last_checkpoint = Instant::now();
                                }
                                Err(err) => {
                                    tracing::warn!(group_id = %group_label, error = %err, "checkpoint write failed");
                                }
                            }
                        }
                        let before = durable.engine().inflight_records();
                        let _ = durable.tick(Instant::now());
                        let (retries, expiries) = durable.take_delivery_stats();
                        if retries > 0 {
                            observe.record_retries(&group_label, &adapter, retries);
                        }
                        if expiries > 0 {
                            observe.record_lease_expiries(&group_label, &adapter, expiries);
                        }
                        note_replay(
                            &observe,
                            &group_label,
                            &adapter,
                            before,
                            durable.engine().inflight_records(),
                        );
                        if last_rows_left.elapsed() >= rows_left_interval
                            && let Some(requests) = &count_tx
                            && let Some((lo, hi)) =
                                rows_left_band(durable.run(), durable.engine().committed_cursor())
                            && requests.try_send((lo, hi)).is_ok()
                        {
                            last_rows_left = Instant::now();
                        }
                    }
                    RuntimeCommand::Stop { reply } => {
                        let started = Instant::now();
                        let res = (|| {
                            let mut run = durable.run().clone();
                            if matches!(run.outcome, RunOutcome::Active | RunOutcome::Exhausted) {
                                run.outcome = RunOutcome::Paused;
                                durable.set_run(run);
                            }
                            durable.engine_mut().pause()?;
                            durable.snapshot_to_store()?;
                            Ok::<(), RuntimeError>(())
                        })();
                        if res.is_ok() {
                            observe.record_checkpoint(&group_label, started.elapsed());
                        }
                        let _ = reply.send(res);
                        return Ok(GroupExit::Paused);
                    }
                    RuntimeCommand::Shutdown { reply } => {
                        let res = durable.snapshot_to_store().map_err(Into::into);
                        let _ = reply.send(res);
                        return Ok(GroupExit::Shutdown);
                    }
                }
                serve_waiters(&mut waiters, &mut durable, &observe, &group_label, &adapter);
                if durable.engine().is_drained() {
                    mark_run_completed(&mut durable, &observe)?;
                    durable.engine_mut().stop()?;
                    durable.snapshot_to_store()?;
                    tracing::info!(group_id = %group_label, "group drained");
                    return Ok(GroupExit::Drained);
                }
            }
            Ok(GroupExit::Shutdown)
        };

        let result = run.await;
        for task in [
            Some(fetch_tick),
            Some(timeout_tick),
            reconcile_tick,
            fetch_task,
            count_task,
        ]
        .into_iter()
        .flatten()
        {
            task.abort();
            let _ = task.await;
        }
        result
    });

    let abort = join.abort_handle();
    SpawnedGroup {
        handle,
        abort,
        join,
    }
}

/// When discovery is empty on a finite boundary, enter draining and mark exhausted.
fn maybe_exhaust_finite<S: StateStore>(durable: &mut DurableGroup<S>) -> RuntimeResult<()> {
    if !durable.run().boundary.is_finite() {
        return Ok(());
    }
    if durable.engine().lifecycle() != crate::core::GroupLifecycle::Running {
        return Ok(());
    }
    let mut run = durable.run().clone();
    if run.outcome == RunOutcome::Active {
        run.outcome = RunOutcome::Exhausted;
        durable.set_run(run);
    }
    durable.drain().map_err(RuntimeError::from)?;
    durable.snapshot_to_store()?;
    Ok(())
}

fn mark_run_completed<S: StateStore>(
    durable: &mut DurableGroup<S>,
    observe: &Observe,
) -> RuntimeResult<()> {
    // `is_drained` already requires empty buffer and inflight.
    if !durable.engine().is_drained() {
        return Ok(());
    }
    let mut run = durable.run().clone();
    if matches!(run.outcome, RunOutcome::Exhausted | RunOutcome::Active) {
        let quarantined = !durable.list_quarantine()?.is_empty();
        run.outcome = if quarantined {
            RunOutcome::CompletedWithExceptions
        } else {
            RunOutcome::Completed
        };
        let label = run.outcome.as_str();
        durable.set_run(run);
        observe.record_run_completion(label);
    }
    Ok(())
}

/// A consumer waiting in [`RuntimeCommand::AssignWait`] for records.
struct Waiter {
    consumer: ConsumerId,
    reply: oneshot::Sender<RuntimeResult<Batch>>,
    deadline: Instant,
}

/// Answer an assign. When the caller is gone, the batch goes back to the
/// buffer for another consumer.
fn deliver<S: StateStore>(
    durable: &mut DurableGroup<S>,
    observe: &Observe,
    group: &str,
    adapter: &str,
    result: RuntimeResult<Batch>,
    reply: oneshot::Sender<RuntimeResult<Batch>>,
) {
    let Ok(batch) = result else {
        let _ = reply.send(result);
        return;
    };
    let id = batch.id;
    let records = batch.records.len() as u64;
    if reply.send(Ok(batch)).is_err() {
        let before = durable.engine().inflight_records();
        durable.engine_mut().requeue_batch(id);
        note_replay(
            observe,
            group,
            adapter,
            before,
            durable.engine().inflight_records(),
        );
    } else {
        observe.record_deliver(group, adapter, records);
    }
}

/// Hand buffered records to waiting consumers in arrival order, and answer
/// `NoWork` to those whose wait has run out.
fn serve_waiters<S: StateStore>(
    waiters: &mut VecDeque<Waiter>,
    durable: &mut DurableGroup<S>,
    observe: &Observe,
    group: &str,
    adapter: &str,
) {
    let now = Instant::now();
    let mut still_waiting = VecDeque::with_capacity(waiters.len());
    while let Some(waiter) = waiters.pop_front() {
        if waiter.reply.is_closed() {
            continue;
        }
        if durable.engine().buffer_len() > 0 {
            let result = durable.assign_batch(&waiter.consumer).map_err(Into::into);
            deliver(durable, observe, group, adapter, result, waiter.reply);
        } else if now >= waiter.deadline {
            let _ = waiter.reply.send(Err(CoreError::NoWork.into()));
        } else {
            still_waiting.push_back(waiter);
        }
    }
    *waiters = still_waiting;
}

/// Send `command()` to the owner every `period` until the owner is gone.
fn spawn_ticker(
    tx: mpsc::Sender<RuntimeCommand>,
    period: Duration,
    command: fn() -> RuntimeCommand,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if tx.send(command()).await.is_err() {
                break;
            }
        }
    })
}

/// Own the source and run one read per request. Results return to the owner
/// through its command mailbox.
fn spawn_fetcher(
    mut source: Box<dyn RecordSource>,
    owner: mpsc::Sender<RuntimeCommand>,
    group_label: String,
) -> (mpsc::Sender<FetchRequest>, JoinHandle<()>) {
    let (requests, mut incoming) = mpsc::channel::<FetchRequest>(1);
    let task = tokio::spawn(async move {
        while let Some(request) = incoming.recv().await {
            match request {
                FetchRequest::Forward { cursor, limit } => {
                    let started = Instant::now();
                    let result = source
                        .fetch_after(&cursor, limit)
                        .instrument(tracing::debug_span!("group_fetch", group_id = %group_label))
                        .await;
                    let reply = RuntimeCommand::Fetched {
                        cursor,
                        result,
                        latency: started.elapsed(),
                    };
                    if owner.send(reply).await.is_err() {
                        break;
                    }
                }
                FetchRequest::Reconcile {
                    window_lo,
                    window_hi,
                    continuation,
                    limit,
                    bands,
                } => {
                    let result = async {
                        let mut page = source
                            .reconcile_scan(&window_lo, &window_hi, &continuation, limit)
                            .await?;
                        if !bands.is_empty() {
                            let counts = source.count_bands(&bands).await?;
                            page.band_counts = bands
                                .into_iter()
                                .zip(counts)
                                .map(|((lo, hi), count)| crate::core::BandCount { lo, hi, count })
                                .collect();
                        }
                        Ok(page)
                    }
                    .instrument(tracing::debug_span!("group_reconcile", group_id = %group_label))
                    .await;
                    let reply = RuntimeCommand::ReconcileFetched { result };
                    if owner.send(reply).await.is_err() {
                        break;
                    }
                }
                FetchRequest::Exact { keys } => {
                    let result = source.fetch_exact(&keys).await;
                    let reply = RuntimeCommand::ExactFetched { keys, result };
                    if owner.send(reply).await.is_err() {
                        break;
                    }
                }
            }
        }
    });
    (requests, task)
}

/// Count on a second source so a slow `count_bands` never sits ahead of `Next`.
fn spawn_rows_left(
    mut source: Box<dyn RecordSource>,
    owner: mpsc::Sender<RuntimeCommand>,
    group_label: String,
) -> (mpsc::Sender<(OrderingValue, OrderingValue)>, JoinHandle<()>) {
    let (requests, mut incoming) = mpsc::channel::<(OrderingValue, OrderingValue)>(1);
    let task = tokio::spawn(async move {
        while let Some((lo, hi)) = incoming.recv().await {
            let counted =
                tokio::time::timeout(Duration::from_secs(5), source.count_bands(&[(lo, hi)]))
                    .instrument(tracing::debug_span!("group_rows_left", group_id = %group_label))
                    .await;
            let result = match counted {
                Ok(Ok(counts)) => Some(Ok(counts.first().copied().unwrap_or(0))),
                Ok(Err(err)) => Some(Err(err)),
                Err(_elapsed) => None,
            };
            if owner
                .send(RuntimeCommand::RowsLeftFetched { result })
                .await
                .is_err()
            {
                break;
            }
        }
    });
    (requests, task)
}

fn rows_left_band(
    run: &crate::core::RunMeta,
    cursor: &crate::core::LogicalCursor,
) -> Option<(OrderingValue, OrderingValue)> {
    use crate::core::{ConsumptionMode, RunOutcome, SourceBoundary};
    if run.mode != ConsumptionMode::Sealed || run.outcome != RunOutcome::Active {
        return None;
    }
    let SourceBoundary::SealedMaxKey { max_key_json } = &run.boundary else {
        return None;
    };
    let end = crate::core::parse_boundary_key(max_key_json)?;
    let hi = successor(&end)?;
    let lo = match cursor {
        None => floor_like(&end)?,
        Some(cursor) => successor(cursor)?,
    };
    Some((lo, hi))
}

fn successor(value: &OrderingValue) -> Option<OrderingValue> {
    use crate::core::OrderingAtom;
    let atom = match value.atoms() {
        [OrderingAtom::U64(n)] => OrderingAtom::U64(n.checked_add(1)?),
        [OrderingAtom::I64(n)] => OrderingAtom::I64(n.checked_add(1)?),
        _ => return None,
    };
    OrderingValue::new(vec![atom]).ok()
}

fn floor_like(value: &OrderingValue) -> Option<OrderingValue> {
    use crate::core::OrderingAtom;
    match value.atoms() {
        [OrderingAtom::U64(_)] => OrderingValue::new(vec![OrderingAtom::U64(0)]).ok(),
        [OrderingAtom::I64(_)] => OrderingValue::new(vec![OrderingAtom::I64(i64::MIN)]).ok(),
        _ => None,
    }
}

fn note_replay(observe: &Observe, group: &str, adapter: &str, before: usize, after: usize) {
    let replayed = before.saturating_sub(after);
    if replayed > 0 {
        observe.record_replay(group, adapter, replayed as u64);
    }
}

/// Apply one ack in memory. The caller writes the checkpoint.
fn apply_ack<S: StateStore>(
    durable: &mut DurableGroup<S>,
    observe: &Observe,
    group: &str,
    adapter: &str,
    batch_id: BatchId,
    attempt_id: Option<u64>,
) -> RuntimeResult<()> {
    let started = Instant::now();
    let before_inflight = durable.engine().inflight_records();
    if durable.ack_attempt_in_memory(batch_id, attempt_id)? == AckOutcome::Stale {
        observe.record_stale_ack(group);
    }
    let acked = before_inflight.saturating_sub(durable.engine().inflight_records());
    if acked > 0 {
        observe.record_ack(group, adapter, acked as u64, started.elapsed());
    }
    Ok(())
}

pub(crate) fn map_join_result(
    result: Result<RuntimeResult<GroupExit>, tokio::task::JoinError>,
) -> RuntimeResult<()> {
    match result {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(RuntimeError::TaskFailed),
    }
}

#[cfg(test)]
mod rows_left_tests {
    use super::{floor_like, rows_left_band, successor};
    use crate::core::{
        ConsumptionMode, GuaranteeProvenance, OrderingAtom, OrderingValue, RunMeta, RunOutcome,
        SourceBoundary,
    };
    use crate::observe::Observe;

    fn run(mode: ConsumptionMode, outcome: RunOutcome, boundary: SourceBoundary) -> RunMeta {
        RunMeta {
            run_id: "r".into(),
            fingerprint: "f".into(),
            mode,
            provenance: GuaranteeProvenance::OperatorAsserted,
            boundary,
            outcome,
            reconcile: None,
        }
    }

    fn sealed(key: &OrderingValue) -> RunMeta {
        run(
            ConsumptionMode::Sealed,
            RunOutcome::Active,
            SourceBoundary::SealedMaxKey {
                max_key_json: serde_json::to_string(key).unwrap(),
            },
        )
    }

    #[test]
    fn rows_left_band_follows_the_cursor_and_rejects_the_rest() {
        assert!(
            rows_left_band(
                &run(
                    ConsumptionMode::BestEffort,
                    RunOutcome::Active,
                    SourceBoundary::None
                ),
                &None,
            )
            .is_none()
        );
        let key = OrderingValue::single_u64(5);
        let mut finished = sealed(&key);
        finished.outcome = RunOutcome::Completed;
        assert!(rows_left_band(&finished, &None).is_none());
        assert!(
            rows_left_band(
                &run(
                    ConsumptionMode::Sealed,
                    RunOutcome::Active,
                    SourceBoundary::SyntheticTotal { total_records: 4 }
                ),
                &None,
            )
            .is_none()
        );
        let (lo, hi) = rows_left_band(&sealed(&key), &None).unwrap();
        assert_eq!(lo, OrderingValue::single_u64(0));
        assert_eq!(hi, OrderingValue::single_u64(6));
        let (lo, hi) = rows_left_band(&sealed(&key), &Some(OrderingValue::single_u64(2))).unwrap();
        assert_eq!(lo, OrderingValue::single_u64(3));
        assert_eq!(hi, OrderingValue::single_u64(6));
        let signed = OrderingValue::new(vec![OrderingAtom::I64(7)]).unwrap();
        let (lo, hi) = rows_left_band(&sealed(&signed), &None).unwrap();
        assert_eq!(
            lo,
            OrderingValue::new(vec![OrderingAtom::I64(i64::MIN)]).unwrap()
        );
        assert_eq!(hi, OrderingValue::new(vec![OrderingAtom::I64(8)]).unwrap());
        assert!(successor(&OrderingValue::single_u64(u64::MAX)).is_none());
        assert!(
            successor(&OrderingValue::new(vec![OrderingAtom::I64(i64::MAX)]).unwrap()).is_none()
        );
        let bytes = OrderingValue::new(vec![OrderingAtom::Bytes(b"a".to_vec())]).unwrap();
        assert!(successor(&bytes).is_none());
        assert!(floor_like(&bytes).is_none());
        assert!(rows_left_band(&sealed(&bytes), &None).is_none());
        assert!(rows_left_band(&sealed(&OrderingValue::single_u64(u64::MAX)), &None).is_none());
        let observe = Observe::new();
        super::note_replay(&observe, "g", "postgres", 3, 1);
        super::note_replay(&observe, "g", "postgres", 1, 3);
    }
}
