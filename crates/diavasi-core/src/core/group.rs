use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::reconcile::{AttemptNote, AttemptOutcome, ReconcilePolicy, retry_delay_ms};

use serde::{Deserialize, Serialize};

use super::ack::ContiguousCommitTracker;
use super::buffer::BoundedBuffer;
use super::consumers::ConsumerRegistry;
use super::error::{CoreError, CoreResult};
use super::ids::{BatchId, ConsumerId, GroupId};
use super::inflight::{Assignment, InFlightTracker};
use super::lifecycle::GroupLifecycle;
use super::ordering::{LogicalCursor, OrderingValue, is_after};
use super::record::{Batch, Record};
use super::source::SyntheticSource;

/// A backoff entry. `Ord` is reversed so [`BinaryHeap`] pops the earliest deadline.
#[derive(Debug)]
struct DelayedAssignment {
    at: Instant,
    seq: u64,
    assignment: Assignment,
}

impl PartialEq for DelayedAssignment {
    fn eq(&self, other: &Self) -> bool {
        self.at == other.at && self.seq == other.seq
    }
}

impl Eq for DelayedAssignment {}

impl PartialOrd for DelayedAssignment {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DelayedAssignment {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .at
            .cmp(&self.at)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Largest payload total in one batch: the 4 MiB default decode limit of gRPC
/// clients, less room for framing. A batch holds at least one record even
/// when that record alone is larger.
pub const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024 - 64 * 1024;

/// What an ack did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckOutcome {
    /// The batch was in flight; its records count as complete.
    Applied,
    /// The batch was not in flight: it was already acked, or it timed out
    /// and was requeued, so its records will be delivered again.
    Stale,
}

/// What a nack did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NackOutcome {
    /// Batch requeued for another attempt.
    Requeued {
        /// Delivery attempts after this nack.
        attempts: u32,
    },
    /// Caller should quarantine (poison or attempts exhausted).
    Quarantine {
        /// Delivery attempts after this nack.
        attempts: u32,
        /// Orderings removed from inflight (persist as quarantine rows).
        orderings: Vec<OrderingValue>,
    },
    /// Batch was not the current lease (stale attempt).
    Stale,
}

/// Static configuration of one consumer group. Stored with the group and
/// serialized as JSON; `batch_timeout` is `{"secs": 30, "nanos": 0}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupConfig {
    /// Group identity, unique within a store.
    pub group_id: GroupId,
    /// Synthetic groups only: the source holds records `1..=total_records`.
    pub total_records: u64,
    /// Synthetic groups only: payload length of each record, in bytes.
    pub payload_size: usize,
    /// Most records the read-ahead buffer holds. At least 1.
    pub max_buffer_records: usize,
    /// Most payload bytes the read-ahead buffer holds. At least 1.
    pub max_buffer_bytes: usize,
    /// Most records in one batch. At least 1 and at most `max_buffer_records`.
    pub batch_max_records: usize,
    /// A batch not acked within this time returns to the buffer for another delivery. The control plane requires at least 100 ms.
    pub batch_timeout: Duration,
}

/// What survives a restart: configuration, lifecycle, committed cursor, and
/// the next batch id. Buffered and in-flight records are not kept; they are
/// read again from the committed cursor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupSnapshot {
    /// The group configuration.
    pub config: GroupConfig,
    /// The lifecycle when the snapshot was taken.
    pub lifecycle: GroupLifecycle,
    /// Last position with every earlier record acked.
    pub committed_cursor: LogicalCursor,
    /// The id the next assigned batch gets.
    pub next_batch_id: u64,
}

/// Result of [`GroupEngine::renew_lease`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenewOutcome {
    /// `assigned_at` moved to now. The same batch id and attempt id stay leased.
    Extended,
    /// The batch is not in flight, or the attempt id does not match.
    Stale,
}

/// What [`GroupEngine::tick`] did with timed-out leases.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TickOutcome {
    /// Batches returned to the buffer.
    pub requeued: usize,
    /// Assignments that exhausted `max_delivery_attempts` on lease timeout.
    /// Each item is the ordering keys and the attempt count.
    pub quarantine: Vec<(Vec<OrderingValue>, u32)>,
}

/// Joined consumer, as the control plane reports it. Process-local.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerActivity {
    /// Consumer id.
    pub id: ConsumerId,
    /// Unix milliseconds when the consumer joined.
    pub connected_since_ms: u64,
    /// Records assigned to this consumer and not yet acked.
    pub inflight_records: u64,
    /// Records this consumer has acked in this process.
    pub acked_total: u64,
    /// Unix milliseconds of the last applied ack.
    pub last_ack_ms: Option<u64>,
    /// `(at_ms, cumulative acks)`, oldest first, for the ack rate.
    pub(crate) ack_samples: Vec<(u64, u64)>,
}

#[derive(Debug, Clone)]
struct ConsumerLive {
    connected_since_ms: u64,
    acked_total: u64,
    last_ack_ms: Option<u64>,
    samples: VecDeque<(u64, u64)>,
}

/// One consumer group's state and rules, without I/O.
///
/// Fetch fills the buffer from the source, `assign_batch` moves records from
/// the buffer to a consumer, `ack` completes them, and `tick` returns batches
/// whose consumer took too long. The committed cursor advances across a
/// contiguous run of acked records.
///
/// ```
/// use std::time::Duration;
/// use diavasi::core::{ConsumerId, GroupConfig, GroupEngine, GroupId, OrderingValue};
///
/// let mut engine = GroupEngine::new(GroupConfig {
///     group_id: GroupId::new("demo")?,
///     total_records: 8,
///     payload_size: 16,
///     max_buffer_records: 4,
///     max_buffer_bytes: 4096,
///     batch_max_records: 2,
///     batch_timeout: Duration::from_secs(30),
/// })?;
/// engine.start()?;
/// let worker = ConsumerId::new("worker-1")?;
/// engine.join_consumer(worker.clone())?;
/// assert_eq!(engine.poll_fetch()?, 4, "fills the buffer to its cap");
/// let batch = engine.assign_batch(&worker)?;
/// engine.ack(batch.id)?;
/// assert_eq!(engine.committed_cursor(), &Some(OrderingValue::single_u64(2)));
/// # Ok::<(), diavasi::core::CoreError>(())
/// ```
#[derive(Debug)]
pub struct GroupEngine {
    config: GroupConfig,
    lifecycle: GroupLifecycle,
    source: SyntheticSource,
    buffer: BoundedBuffer,
    consumers: ConsumerRegistry,
    inflight: InFlightTracker,
    commit: ContiguousCommitTracker,
    fetched_cursor: LogicalCursor,
    next_batch_id: u64,
    next_attempt_id: u64,
    /// Max delivery attempts before quarantine (from reconcile policy or default).
    max_delivery_attempts: u32,
    /// Per-identity delivery attempt counts (survives requeue).
    delivery_attempts: HashMap<OrderingValue, u32>,
    /// Keys scheduled by [`Self::ingest_rediscovery`]. Their acks and
    /// quarantines update the ledger only and never move the forward cursor.
    rediscovered: HashSet<OrderingValue>,
    /// Identities already in the quarantine ledger. The forward path skips them.
    quarantined: HashSet<OrderingValue>,
    /// NACKed assignments that did not fit the buffer. They are not leased.
    pending_requeue: VecDeque<Assignment>,
    /// Identities in the buffer, inflight, delayed queue, or pending requeue.
    open: HashSet<OrderingValue>,
    /// Base retry backoff in milliseconds (NACK / timeout requeue).
    retry_backoff_ms: u64,
    /// Cap for retry backoff in milliseconds.
    retry_backoff_max_ms: u64,
    /// Assignments waiting for backoff before returning to the buffer.
    /// Earlier deadlines pop first.
    delayed: BinaryHeap<DelayedAssignment>,
    /// Tie-break so two delays at the same instant stay ordered.
    delay_seq: u64,
    /// Persisted generation mixed into `attempt_id`. Zero keeps the counter alone.
    lease_epoch: u64,
    /// Jitter for retry delays. Seeded so tests can reproduce a schedule.
    rng: StdRng,
    /// Cap for a client retry-after hint. Zero means use `retry_backoff_max_ms`.
    retry_after_cap_ms: u64,
    /// Per-identity attempt notes, kept until ack or quarantine. Capped at
    /// `max_delivery_attempts`.
    attempt_history: HashMap<OrderingValue, VecDeque<AttemptNote>>,
    /// Join time, acks, and ack samples. Not restored after a restart.
    consumer_stats: HashMap<ConsumerId, ConsumerLive>,
    /// When set, join and ack use this unix millisecond instead of the clock.
    frozen_now_ms: Option<u64>,
}

impl GroupEngine {
    /// A stopped group with an empty buffer. Fails when a cap is zero.
    pub fn new(config: GroupConfig) -> CoreResult<Self> {
        if config.batch_max_records == 0 {
            return Err(CoreError::InvalidArgument(
                "batch_max_records must be non-zero".into(),
            ));
        }
        let buffer = BoundedBuffer::new(config.max_buffer_records, config.max_buffer_bytes)?;
        let source = SyntheticSource::new(config.total_records, config.payload_size);
        Ok(Self {
            config,
            lifecycle: GroupLifecycle::Stopped,
            source,
            buffer,
            consumers: ConsumerRegistry::new(),
            inflight: InFlightTracker::new(),
            commit: ContiguousCommitTracker::new(),
            fetched_cursor: None,
            next_batch_id: 1,
            next_attempt_id: 1,
            max_delivery_attempts: 8,
            delivery_attempts: HashMap::new(),
            rediscovered: HashSet::new(),
            quarantined: HashSet::new(),
            pending_requeue: VecDeque::new(),
            open: HashSet::new(),
            // Zero = immediate requeue (legacy / best_effort). Reconciled
            // policy installs a positive base via set_retry_backoff.
            retry_backoff_ms: 0,
            retry_backoff_max_ms: 30_000,
            delayed: BinaryHeap::new(),
            delay_seq: 0,
            lease_epoch: 0,
            rng: StdRng::from_entropy(),
            retry_after_cap_ms: 0,
            attempt_history: HashMap::new(),
            consumer_stats: HashMap::new(),
            frozen_now_ms: None,
        })
    }

    /// Tests pin join and ack timestamps.
    #[cfg(test)]
    pub(crate) fn freeze_time(&mut self, now_ms: u64) {
        self.frozen_now_ms = Some(now_ms);
    }

    fn now_ms(&self) -> u64 {
        self.frozen_now_ms
            .unwrap_or_else(crate::samples::system_now_ms)
    }

    /// Joined consumers with in-flight and ack counters. Sorted by id.
    pub fn consumer_activity(&self) -> Vec<ConsumerActivity> {
        let mut rows: Vec<_> = self
            .consumer_stats
            .iter()
            .map(|(id, live)| ConsumerActivity {
                id: id.clone(),
                connected_since_ms: live.connected_since_ms,
                inflight_records: self.inflight.records_for(id) as u64,
                acked_total: live.acked_total,
                last_ack_ms: live.last_ack_ms,
                ack_samples: live.samples.iter().copied().collect(),
            })
            .collect();
        rows.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
        rows
    }

    /// Mix `epoch` into new attempt ids as the high 32 bits. `epoch` 0 leaves
    /// attempt ids as the plain counter, which unit tests rely on.
    pub fn set_lease_epoch(&mut self, epoch: u64) {
        self.lease_epoch = epoch;
    }

    /// Cap a client `retry_after` hint. Zero uses `retry_backoff_max_ms`.
    pub fn set_retry_after_cap(&mut self, cap_ms: u64) {
        self.retry_after_cap_ms = cap_ms;
    }

    /// Replace the retry RNG. Tests pass a fixed seed.
    pub fn seed_retry_rng(&mut self, seed: u64) {
        self.rng = StdRng::seed_from_u64(seed);
    }

    /// Override max delivery attempts (reconciled policy). Values below 1 become 1.
    pub fn set_max_delivery_attempts(&mut self, max: u32) {
        self.max_delivery_attempts = max.max(1);
    }

    /// Override retry backoff after a NACK or a lease timeout.
    ///
    /// `base_ms` and `max_ms` are milliseconds. `max_ms` is raised to at least
    /// `base_ms` and at least 1. A base of 0 requeues immediately. The engine
    /// adds jitter of `0..=base/4` on top of [`retry_delay_ms`](crate::core::retry_delay_ms).
    pub fn set_retry_backoff(&mut self, base_ms: u64, max_ms: u64) {
        self.retry_backoff_ms = base_ms;
        self.retry_backoff_max_ms = max_ms.max(base_ms.max(1));
    }

    /// The current lifecycle.
    pub fn lifecycle(&self) -> GroupLifecycle {
        self.lifecycle
    }

    /// Last position with every earlier delivered record acked.
    pub fn committed_cursor(&self) -> &LogicalCursor {
        self.commit.committed()
    }

    /// Last position read from the source. At or after the committed cursor.
    pub fn fetched_cursor(&self) -> &LogicalCursor {
        &self.fetched_cursor
    }

    /// Records in the buffer.
    pub fn buffer_len(&self) -> usize {
        self.buffer.len()
    }

    /// Payload bytes in the buffer.
    pub fn buffer_bytes(&self) -> usize {
        self.buffer.bytes()
    }

    /// Records the buffer can still take.
    pub fn buffer_free_records(&self) -> usize {
        self.buffer.remaining_record_slots()
    }

    /// Batches assigned and not yet acked.
    pub fn inflight_len(&self) -> usize {
        self.inflight.len()
    }

    /// Records in batches assigned and not yet acked.
    pub fn inflight_records(&self) -> usize {
        self.inflight.record_count()
    }

    /// The group configuration.
    pub fn config(&self) -> &GroupConfig {
        &self.config
    }

    /// Move a stopped group to `Running`.
    pub fn start(&mut self) -> CoreResult<()> {
        self.lifecycle = self.lifecycle.transition_to(GroupLifecycle::Starting)?;
        self.lifecycle = self.lifecycle.transition_to(GroupLifecycle::Running)?;
        Ok(())
    }

    /// Stop reading the source and refuse new consumers. Records already
    /// fetched are still delivered and acked. See [`Self::is_drained`].
    pub fn drain(&mut self) -> CoreResult<()> {
        self.lifecycle = self.lifecycle.transition_to(GroupLifecycle::Draining)?;
        Ok(())
    }

    /// True when a draining group has delivered and received acks for
    /// everything it fetched.
    pub fn is_drained(&self) -> bool {
        self.lifecycle == GroupLifecycle::Draining
            && self.buffer.is_empty()
            && self.inflight.is_empty()
            && self.delayed.is_empty()
            && self.pending_requeue.is_empty()
    }

    /// Operator pause: a running or draining group becomes `Stopped`.
    pub fn pause(&mut self) -> CoreResult<()> {
        self.lifecycle = self.lifecycle.transition_to(GroupLifecycle::Stopped)?;
        Ok(())
    }

    /// The joined consumers, sorted.
    pub fn list_consumers(&self) -> Vec<ConsumerId> {
        self.consumers.ids()
    }

    /// Finish a drain: `Draining` becomes `Stopped`. A stopped group stays stopped.
    pub fn stop(&mut self) -> CoreResult<()> {
        match self.lifecycle {
            GroupLifecycle::Draining => {
                self.lifecycle = self.lifecycle.transition_to(GroupLifecycle::Stopped)?;
            }
            GroupLifecycle::Stopped => {}
            other => {
                return Err(CoreError::InvalidTransition {
                    from: other,
                    to: GroupLifecycle::Stopped,
                });
            }
        }
        Ok(())
    }

    /// Mark the group `Failed`.
    pub fn fail(&mut self) -> CoreResult<()> {
        self.lifecycle = self.lifecycle.transition_to(GroupLifecycle::Failed)?;
        Ok(())
    }

    /// The state to persist. See [`GroupSnapshot`].
    pub fn snapshot(&self) -> GroupSnapshot {
        GroupSnapshot {
            config: self.config.clone(),
            lifecycle: self.lifecycle,
            committed_cursor: self.commit.committed().clone(),
            next_batch_id: self.next_batch_id,
        }
    }

    /// Reconstruct from durable snapshot. In-flight work is not restored; source
    /// resumes after committed cursor (at-least-once replay of uncertain work).
    pub fn recover_from(snapshot: GroupSnapshot) -> CoreResult<Self> {
        let mut engine = Self::new(snapshot.config)?;
        engine
            .commit
            .reset_from_committed(snapshot.committed_cursor.clone());
        engine.fetched_cursor = snapshot.committed_cursor;
        engine.next_batch_id = snapshot.next_batch_id.max(1);
        engine.lifecycle = GroupLifecycle::Failed;
        engine.lifecycle = engine.lifecycle.transition_to(GroupLifecycle::Recovering)?;
        engine.lifecycle = engine.lifecycle.transition_to(GroupLifecycle::Running)?;
        Ok(engine)
    }

    /// True when at least one consumer is joined.
    pub fn has_consumers(&self) -> bool {
        !self.consumers.is_empty()
    }

    /// Join a consumer. A draining group accepts no new consumers.
    pub fn join_consumer(&mut self, id: ConsumerId) -> CoreResult<()> {
        self.ensure_dispatch()?;
        if self.lifecycle == GroupLifecycle::Draining {
            return Err(CoreError::NotRunning(self.lifecycle));
        }
        self.consumers.join(id.clone())?;
        let now = self.now_ms();
        self.consumer_stats.insert(
            id,
            ConsumerLive {
                connected_since_ms: now,
                acked_total: 0,
                last_ack_ms: None,
                samples: VecDeque::new(),
            },
        );
        Ok(())
    }

    /// Remove a consumer and return its batches in flight to the buffer.
    pub fn leave_consumer(&mut self, id: &ConsumerId) -> CoreResult<()> {
        self.ensure_dispatch()?;
        self.consumers.leave(id)?;
        self.consumer_stats.remove(id);
        let returned = self.inflight.take_for_consumer(id);
        let (_, leftover) = self.requeue_assignments(returned);
        self.park(leftover);
        Ok(())
    }

    /// Pull from the synthetic source into the buffer while capacity remains.
    /// Returns number of records fetched. A draining group fetches nothing.
    pub fn poll_fetch(&mut self) -> CoreResult<usize> {
        self.ensure_dispatch()?;
        if self.lifecycle == GroupLifecycle::Draining {
            return Ok(0);
        }
        let slots = self.buffer.remaining_record_slots();
        if slots == 0 {
            return Ok(0);
        }
        let page = self.source.fetch_after(&self.fetched_cursor, slots);
        let mut fetched = 0usize;
        for record in page {
            if self.quarantined.contains(&record.ordering) {
                self.fetched_cursor = Some(record.ordering.clone());
                continue;
            }
            if self.open.contains(&record.ordering) {
                self.claim_open_forward(record.ordering);
                continue;
            }
            if !self.buffer.can_accept(&record) {
                break;
            }
            let ordering = record.ordering.clone();
            self.fetched_cursor = Some(ordering.clone());
            self.buffer.push_back(record)?;
            self.open.insert(ordering);
            fetched += 1;
        }
        Ok(fetched)
    }

    /// Push records already read from an external source. Stops when the buffer is full.
    /// The fetched cursor advances only for records that were accepted. A
    /// draining group accepts nothing.
    pub fn ingest(&mut self, records: Vec<Record>) -> CoreResult<usize> {
        self.ensure_dispatch()?;
        if self.lifecycle == GroupLifecycle::Draining {
            return Ok(0);
        }
        let mut fetched = 0usize;
        for record in records {
            if !is_after(&self.fetched_cursor, &record.ordering) {
                return Err(CoreError::InvalidArgument(format!(
                    "source returned {:?}, which is not after the fetched cursor {:?}",
                    record.ordering, self.fetched_cursor
                )));
            }
            if self.quarantined.contains(&record.ordering) {
                self.fetched_cursor = Some(record.ordering.clone());
                continue;
            }
            if self.open.contains(&record.ordering) {
                self.claim_open_forward(record.ordering);
                continue;
            }
            if !self.buffer.can_accept(&record) {
                break;
            }
            let ordering = record.ordering.clone();
            self.fetched_cursor = Some(ordering.clone());
            self.buffer.push_back(record)?;
            self.open.insert(ordering);
            fetched += 1;
        }
        Ok(fetched)
    }

    /// The forward read reached a key that is already buffered or inflight.
    ///
    /// Do not enqueue a second copy. If that copy was scheduled as
    /// rediscovery before this read, it is the forward delivery: drop the
    /// rediscovery mark and record it for the commit tracker. Leaving the
    /// mark on would make the ack ignore the key, and the cursor could then
    /// advance past it.
    fn claim_open_forward(&mut self, ordering: OrderingValue) {
        self.fetched_cursor = Some(ordering.clone());
        if self.rediscovered.remove(&ordering) {
            self.commit.note_delivered(std::iter::once(ordering));
        }
    }

    /// Schedule rediscovered records without advancing the forward frontier.
    ///
    /// These keys are tracked separately from [`ContiguousCommitTracker`].
    /// Acking or quarantining one updates the identity ledger only and never
    /// moves the committed cursor. A redrive starts a fresh attempt budget.
    /// Skips identities already in the buffer, inflight, delayed queue,
    /// pending requeue, or quarantine ledger.
    ///
    /// Returns how many records were accepted. A draining group returns `Ok(0)`
    /// and keeps the records out of the buffer.
    ///
    /// # Errors
    ///
    /// [`CoreError::NotRunning`] when the group is not dispatching.
    pub fn ingest_rediscovery(&mut self, records: Vec<Record>) -> CoreResult<usize> {
        self.ensure_dispatch()?;
        if self.lifecycle == GroupLifecycle::Draining {
            return Ok(0);
        }
        let mut accepted = 0usize;
        // Push front (reverse) so rediscoveries are delivered before newer
        // forward-buffer work, matching timeout requeue priority.
        let mut accepted_records = Vec::new();
        for record in records {
            if self.has_open_identity(&record.ordering) {
                continue;
            }
            if !self.buffer.can_accept(&record) {
                break;
            }
            // An explicit schedule is a redrive: drop the quarantine mark and
            // start the attempt budget over. Reconcile skips quarantined
            // identities before it calls this.
            self.quarantined.remove(&record.ordering);
            self.delivery_attempts.remove(&record.ordering);
            self.rediscovered.insert(record.ordering.clone());
            self.open.insert(record.ordering.clone());
            accepted_records.push(record);
            accepted += 1;
        }
        for record in accepted_records.into_iter().rev() {
            self.buffer.push_front(record).expect("capacity checked");
        }
        Ok(accepted)
    }

    fn has_open_identity(&self, ordering: &OrderingValue) -> bool {
        self.open.contains(ordering)
    }

    /// Remember an identity that is already quarantined so forward reads skip it.
    pub fn note_quarantined(&mut self, ordering: OrderingValue) {
        self.quarantined.insert(ordering);
    }

    /// Drop a quarantine mark so a redrive can schedule the identity again.
    pub fn forget_quarantine(&mut self, ordering: &OrderingValue) {
        self.quarantined.remove(ordering);
        self.delivery_attempts.remove(ordering);
    }

    /// A synthetic record for `ordering`, when this engine's source has it.
    pub fn synthetic_record(&self, ordering: &OrderingValue) -> Option<Record> {
        match ordering.atoms() {
            [super::ordering::OrderingAtom::U64(id)] => self.source.record_at(*id),
            _ => None,
        }
    }

    fn retry_after(&mut self, attempts: u32) -> Duration {
        if self.retry_backoff_ms == 0 {
            return Duration::ZERO;
        }
        let policy = ReconcilePolicy {
            retry_backoff_ms: self.retry_backoff_ms,
            retry_backoff_max_ms: self.retry_backoff_max_ms,
            ..ReconcilePolicy::default()
        };
        let base = retry_delay_ms(&policy, attempts.max(1));
        let span = base / 4;
        let jitter = if span == 0 {
            0
        } else {
            self.rng.gen_range(0..=span)
        };
        Duration::from_millis(base.saturating_add(jitter).min(self.retry_backoff_max_ms))
    }

    fn delay_for(&mut self, attempts: u32, hint_ms: Option<u64>) -> Duration {
        let Some(ms) = hint_ms else {
            return self.retry_after(attempts);
        };
        let cap = if self.retry_after_cap_ms == 0 {
            self.retry_backoff_max_ms
        } else {
            self.retry_after_cap_ms.min(self.retry_backoff_max_ms)
        };
        Duration::from_millis(ms.min(cap))
    }

    /// Queue for backoff, or requeue immediately when delay is zero.
    /// Returns how many assignments entered the buffer now.
    /// A NACK that does not fit stays in `pending_requeue` and is not leased.
    fn enqueue_delayed(
        &mut self,
        now: Instant,
        assignment: Assignment,
        hint_ms: Option<u64>,
    ) -> usize {
        let delay = self.delay_for(assignment.delivery_attempts, hint_ms);
        if delay.is_zero() {
            let (n, leftover) = self.requeue_assignments(vec![assignment]);
            self.park(leftover);
            return n;
        }
        self.push_delayed(now + delay, assignment);
        0
    }

    fn push_delayed(&mut self, at: Instant, assignment: Assignment) {
        let seq = self.delay_seq;
        self.delay_seq = self.delay_seq.saturating_add(1);
        self.delayed.push(DelayedAssignment {
            at,
            seq,
            assignment,
        });
    }

    /// Move delayed assignments whose backoff elapsed into the buffer.
    /// Assignments that do not fit stay delayed and are not leased.
    fn release_delayed(&mut self, now: Instant) -> usize {
        let mut ready = Vec::new();
        while self.delayed.peek().is_some_and(|entry| entry.at <= now) {
            ready.push(self.delayed.pop().expect("peeked").assignment);
        }
        let (n, leftover) = self.requeue_assignments(ready);
        for assignment in leftover {
            self.push_delayed(now, assignment);
        }
        n
    }

    fn drain_pending(&mut self) -> usize {
        let pending: Vec<_> = self.pending_requeue.drain(..).collect();
        let (n, leftover) = self.requeue_assignments(pending);
        self.park(leftover);
        n
    }

    fn park(&mut self, leftover: Vec<Assignment>) {
        for assignment in leftover {
            self.pending_requeue.push_back(assignment);
        }
    }

    /// Hand the next batch to `consumer_id`: up to `batch_max_records` records
    /// and at most [`MAX_BATCH_BYTES`] of payload (at least one record).
    /// [`CoreError::NoWork`] when the buffer is empty.
    pub fn assign_batch(&mut self, consumer_id: &ConsumerId) -> CoreResult<Batch> {
        self.ensure_dispatch()?;
        let _ = self.drain_pending();
        if !self.consumers.contains(consumer_id) {
            return Err(CoreError::UnknownConsumer(consumer_id.to_string()));
        }
        let mut records: Vec<Record> = Vec::new();
        let mut bytes = 0usize;
        while records.len() < self.config.batch_max_records {
            let Some(next) = self.buffer.front() else {
                break;
            };
            let size = next.byte_len();
            if !records.is_empty() && bytes.saturating_add(size) > MAX_BATCH_BYTES {
                break;
            }
            bytes = bytes.saturating_add(size);
            records.push(self.buffer.pop_front().expect("front exists"));
        }
        if records.is_empty() {
            return Err(CoreError::NoWork);
        }
        let batch_id = BatchId::from_u64(self.next_batch_id);
        self.next_batch_id = self.next_batch_id.saturating_add(1);
        let counter = self.next_attempt_id;
        self.next_attempt_id = self.next_attempt_id.saturating_add(1);
        let attempt_id = if self.lease_epoch == 0 {
            counter
        } else {
            (self.lease_epoch << 32) | (counter & 0xffff_ffff)
        };
        let mut max_attempts = 1u32;
        for record in &records {
            let count = self
                .delivery_attempts
                .entry(record.ordering.clone())
                .and_modify(|n| *n = n.saturating_add(1))
                .or_insert(1);
            max_attempts = max_attempts.max(*count);
        }
        self.commit.note_delivered(
            records
                .iter()
                .filter(|r| !self.rediscovered.contains(&r.ordering))
                .map(|r| r.ordering.clone()),
        );
        let lease_deadline_unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .map(|d| d.as_millis() as u64 + self.config.batch_timeout.as_millis() as u64);
        let assignment = Assignment {
            batch_id,
            consumer_id: consumer_id.clone(),
            records: records.clone(),
            assigned_at: Instant::now(),
            attempt_id,
            delivery_attempts: max_attempts,
        };
        self.inflight.insert(assignment)?;
        Ok(Batch {
            id: batch_id,
            consumer_id: consumer_id.clone(),
            records,
            attempt_id,
            lease_deadline_unix_ms,
        })
    }

    /// Return a batch to the buffer when the assignee will never ack it.
    pub fn requeue_batch(&mut self, batch_id: BatchId) {
        if let Some(assignment) = self.inflight.take(batch_id) {
            let (_, leftover) = self.requeue_assignments(vec![assignment]);
            self.park(leftover);
        }
    }

    /// Complete a batch. A batch that is not in flight is a no-op and
    /// returns [`AckOutcome::Stale`].
    pub fn ack(&mut self, batch_id: BatchId) -> CoreResult<AckOutcome> {
        self.ack_attempt(batch_id, None)
    }

    /// Complete a batch with optional attempt fencing.
    ///
    /// `attempt_id` of `None` or `Some(0)` accepts the current lease. Any other
    /// value must match. A miss returns [`AckOutcome::Stale`] and leaves the
    /// lease in place.
    ///
    /// # Errors
    ///
    /// [`CoreError::NotRunning`] when the group is not dispatching.
    pub fn ack_attempt(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
    ) -> CoreResult<AckOutcome> {
        self.ensure_dispatch()?;
        let Some(current) = self.inflight.get(batch_id).map(|a| a.attempt_id) else {
            return Ok(AckOutcome::Stale);
        };
        if let Some(want) = attempt_id {
            if want != 0 && want != current {
                return Ok(AckOutcome::Stale);
            }
        }
        let assignment = self.inflight.take(batch_id).expect("checked");
        let acked_now = assignment.records.len() as u64;
        let consumer = assignment.consumer_id.clone();
        let mut forward = Vec::new();
        for record in assignment.records {
            self.delivery_attempts.remove(&record.ordering);
            self.attempt_history.remove(&record.ordering);
            self.open.remove(&record.ordering);
            if !self.rediscovered.remove(&record.ordering) {
                forward.push(record.ordering);
            }
        }
        self.commit.complete(forward);
        if acked_now > 0 {
            let now = self.now_ms();
            if let Some(live) = self.consumer_stats.get_mut(&consumer) {
                live.acked_total = live.acked_total.saturating_add(acked_now);
                live.last_ack_ms = Some(now);
                if let Some(last) = live.samples.back_mut() {
                    if now / 1000 == last.0 / 1000 {
                        last.1 = live.acked_total;
                    } else {
                        live.samples.push_back((now, live.acked_total));
                    }
                } else {
                    live.samples.push_back((now, live.acked_total));
                }
                while live.samples.len() > 60 {
                    live.samples.pop_front();
                }
            }
        }
        Ok(AckOutcome::Applied)
    }

    /// Nack a batch: requeue or signal quarantine. Optional attempt fencing.
    ///
    /// `attempt_id` of `None` or `Some(0)` accepts the current lease.
    ///
    /// # Errors
    ///
    /// [`CoreError::NotRunning`] when the group is not dispatching.
    ///
    /// ```
    /// use std::time::Duration;
    /// use diavasi::core::{ConsumerId, GroupConfig, GroupEngine, GroupId, NackOutcome};
    ///
    /// let mut engine = GroupEngine::new(GroupConfig {
    ///     group_id: GroupId::new("demo")?,
    ///     total_records: 2,
    ///     payload_size: 4,
    ///     max_buffer_records: 8,
    ///     max_buffer_bytes: 1024,
    ///     batch_max_records: 1,
    ///     batch_timeout: Duration::from_secs(30),
    /// })?;
    /// engine.set_retry_backoff(0, 1);
    /// engine.start()?;
    /// let worker = ConsumerId::new("worker")?;
    /// engine.join_consumer(worker.clone())?;
    /// engine.poll_fetch()?;
    /// let batch = engine.assign_batch(&worker)?;
    /// assert!(matches!(
    ///     engine.nack_attempt(batch.id, Some(99), false)?,
    ///     NackOutcome::Stale
    /// ));
    /// assert!(matches!(
    ///     engine.nack_attempt(batch.id, None, true)?,
    ///     NackOutcome::Quarantine { .. }
    /// ));
    /// engine.poll_fetch()?;
    /// let batch = engine.assign_batch(&worker)?;
    /// assert!(matches!(
    ///     engine.nack_attempt(batch.id, None, false)?,
    ///     NackOutcome::Requeued { attempts: 1 }
    /// ));
    /// # Ok::<(), diavasi::core::CoreError>(())
    /// ```
    pub fn nack_attempt(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
        poison: bool,
    ) -> CoreResult<NackOutcome> {
        self.nack_classified(batch_id, attempt_id, poison, "", None)
    }

    /// Nack with a reason code and an optional client delay hint, in milliseconds.
    ///
    /// `retry_after_ms` is capped by [`Self::set_retry_after_cap`]. Poison still
    /// quarantines and ignores the hint.
    pub fn nack_classified(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
        poison: bool,
        reason: &str,
        retry_after_ms: Option<u64>,
    ) -> CoreResult<NackOutcome> {
        self.ensure_dispatch()?;
        let Some(current) = self.inflight.get(batch_id).map(|a| a.attempt_id) else {
            return Ok(NackOutcome::Stale);
        };
        if let Some(want) = attempt_id {
            if want != 0 && want != current {
                return Ok(NackOutcome::Stale);
            }
        }
        let assignment = self.inflight.take(batch_id).expect("checked");
        let attempts = assignment.delivery_attempts;
        if poison || attempts >= self.max_delivery_attempts {
            let outcome = if poison {
                AttemptOutcome::Poison
            } else {
                AttemptOutcome::Retryable
            };
            self.note_assignment(&assignment, outcome, reason);
            let (orderings, attempts) = self.quarantine_assignment(assignment);
            return Ok(NackOutcome::Quarantine {
                attempts,
                orderings,
            });
        }
        let outcome = if retry_after_ms.is_some() {
            AttemptOutcome::RetryAfter
        } else {
            AttemptOutcome::Retryable
        };
        self.note_assignment(&assignment, outcome, reason);
        self.enqueue_delayed(Instant::now(), assignment, retry_after_ms);
        Ok(NackOutcome::Requeued { attempts })
    }

    /// Extend the soft lease. A mismatched attempt id leaves `assigned_at` alone.
    pub fn renew_lease(
        &mut self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
    ) -> CoreResult<RenewOutcome> {
        self.ensure_dispatch()?;
        let Some(assignment) = self.inflight.get_mut(batch_id) else {
            return Ok(RenewOutcome::Stale);
        };
        if let Some(want) = attempt_id {
            if want != 0 && want != assignment.attempt_id {
                return Ok(RenewOutcome::Stale);
            }
        }
        assignment.assigned_at = Instant::now();
        Ok(RenewOutcome::Extended)
    }

    /// Attempt notes for an identity, removed from the engine. Empty when none were recorded.
    pub fn take_attempt_history(&mut self, ordering: &OrderingValue) -> Vec<AttemptNote> {
        self.attempt_history
            .remove(ordering)
            .map(|notes| notes.into_iter().collect())
            .unwrap_or_default()
    }

    /// Ordering keys currently held for a batch, for quarantine persistence.
    ///
    /// `None` when `batch_id` is not leased.
    pub fn peek_inflight_orderings(&self, batch_id: BatchId) -> Option<Vec<OrderingValue>> {
        self.inflight
            .get(batch_id)
            .map(|a| a.records.iter().map(|r| r.ordering.clone()).collect())
    }

    /// Release delayed retries and return batches older than `batch_timeout`
    /// to the buffer (with backoff). Returns how many batches were requeued.
    ///
    /// A timed-out batch that does not fit stays leased under the same batch
    /// id, with `assigned_at` reset, so a slow worker's late ack still counts.
    /// A NACKed batch never returns to inflight; see [`Self::nack_attempt`].
    pub fn tick(&mut self, now: Instant) -> CoreResult<usize> {
        Ok(self.tick_outcome(now)?.requeued)
    }

    /// See [`Self::tick`]. Also returns leases that exhausted their attempt budget.
    pub fn tick_outcome(&mut self, now: Instant) -> CoreResult<TickOutcome> {
        self.ensure_dispatch()?;
        let mut requeued = self.release_delayed(now);
        requeued += self.drain_pending();
        let timed_out = self.inflight.take_timed_out(now, self.config.batch_timeout);
        let mut quarantine = Vec::new();
        for assignment in timed_out {
            if assignment.delivery_attempts >= self.max_delivery_attempts {
                self.note_assignment(&assignment, AttemptOutcome::LeaseExpired, "");
                quarantine.push(self.quarantine_assignment(assignment));
                continue;
            }
            self.note_assignment(&assignment, AttemptOutcome::Retryable, "");
            let delay = self.retry_after(assignment.delivery_attempts);
            if !delay.is_zero() {
                self.push_delayed(now + delay, assignment);
                continue;
            }
            let (n, leftover) = self.requeue_assignments(vec![assignment]);
            requeued += n;
            for mut assignment in leftover {
                assignment.assigned_at = now;
                let batch_id = assignment.batch_id;
                if self.inflight.get(batch_id).is_some() {
                    self.pending_requeue.push_back(assignment);
                    continue;
                }
                self.inflight.insert(assignment)?;
            }
        }
        requeued += self.release_delayed(now);
        requeued += self.drain_pending();
        Ok(TickOutcome {
            requeued,
            quarantine,
        })
    }

    /// Mark an assignment quarantined and advance the commit cursor past forward keys.
    fn quarantine_assignment(&mut self, assignment: Assignment) -> (Vec<OrderingValue>, u32) {
        let attempts = assignment.delivery_attempts;
        let mut forward = Vec::new();
        let mut orderings = Vec::new();
        for record in assignment.records {
            self.delivery_attempts.remove(&record.ordering);
            self.open.remove(&record.ordering);
            let was_rediscovered = self.rediscovered.remove(&record.ordering);
            self.quarantined.insert(record.ordering.clone());
            if !was_rediscovered {
                forward.push(record.ordering.clone());
            }
            orderings.push(record.ordering);
        }
        self.commit.complete(forward);
        (orderings, attempts)
    }

    fn note_assignment(&mut self, assignment: &Assignment, outcome: AttemptOutcome, reason: &str) {
        for record in &assignment.records {
            self.note_one(&record.ordering, assignment.attempt_id, outcome, reason);
        }
    }

    fn note_one(
        &mut self,
        ordering: &OrderingValue,
        attempt_id: u64,
        outcome: AttemptOutcome,
        reason: &str,
    ) {
        let notes = self.attempt_history.entry(ordering.clone()).or_default();
        notes.push_back(AttemptNote {
            attempt_id,
            outcome,
            at_ms: unix_ms(),
            reason: if reason.is_empty() {
                None
            } else {
                Some(reason.to_string())
            },
        });
        let cap = self.max_delivery_attempts.max(1) as usize;
        while notes.len() > cap {
            notes.pop_front();
        }
    }

    /// Place assignments back in the buffer. Returns how many fit and the
    /// ones that did not, in their original order. Callers keep the leftovers.
    fn requeue_assignments(&mut self, assignments: Vec<Assignment>) -> (usize, Vec<Assignment>) {
        let mut requeued = 0;
        let mut leftover = Vec::new();
        for assignment in assignments.into_iter().rev() {
            let extra_bytes: usize = assignment.records.iter().map(|r| r.byte_len()).sum();
            let fits = self.buffer.len() + assignment.records.len()
                <= self.config.max_buffer_records
                && self.buffer.bytes().saturating_add(extra_bytes) <= self.config.max_buffer_bytes;
            if !fits {
                leftover.push(assignment);
                continue;
            }
            let mut records = assignment.records;
            while let Some(record) = records.pop() {
                self.buffer
                    .push_front(record)
                    .expect("batch fits in the buffer");
            }
            requeued += 1;
        }
        leftover.reverse();
        (requeued, leftover)
    }

    fn ensure_dispatch(&self) -> CoreResult<()> {
        if self.lifecycle.allows_dispatch() {
            Ok(())
        } else {
            Err(CoreError::NotRunning(self.lifecycle))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::ordering::OrderingValue;
    use std::time::Duration;

    fn cfg(total: u64, buf_records: usize, batch: usize) -> GroupConfig {
        GroupConfig {
            group_id: GroupId::new("g1").unwrap(),
            total_records: total,
            payload_size: 8,
            max_buffer_records: buf_records,
            max_buffer_bytes: 1024 * 1024,
            batch_max_records: batch,
            batch_timeout: Duration::from_secs(60),
        }
    }

    fn consume_to_end(engine: &mut GroupEngine, consumer: &ConsumerId) {
        loop {
            let _ = engine.poll_fetch().unwrap();
            match engine.assign_batch(consumer) {
                Ok(batch) => {
                    engine.ack(batch.id).unwrap();
                }
                Err(CoreError::NoWork) => {
                    if engine.buffer_len() == 0
                        && engine.inflight_len() == 0
                        && engine
                            .source
                            .fetch_after(engine.fetched_cursor(), 1)
                            .is_empty()
                    {
                        break;
                    }
                    if engine.inflight_len() > 0 {
                        // Every batch is acked when assigned, so nothing is
                        // left in flight to wait for.
                        break;
                    }
                    let _ = engine.poll_fetch().unwrap();
                    if engine.buffer_len() == 0 {
                        break;
                    }
                }
                Err(e) => panic!("{e}"),
            }
        }
    }

    #[test]
    fn one_consumer_drains_all() {
        let mut engine = GroupEngine::new(cfg(20, 10, 4)).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        consume_to_end(&mut engine, &c);
        assert_eq!(
            engine.committed_cursor(),
            &Some(OrderingValue::single_u64(20))
        );
    }

    #[test]
    fn ack_samples_collapse_to_one_per_second_and_age_out() {
        let mut engine = GroupEngine::new(cfg(30, 64, 1)).unwrap();
        engine.freeze_time(1_000);
        engine.start().unwrap();
        let consumer = ConsumerId::new("c1").unwrap();
        engine.join_consumer(consumer.clone()).unwrap();
        for _ in 0..30 {
            engine.poll_fetch().unwrap();
            let batch = engine.assign_batch(&consumer).unwrap();
            engine.ack(batch.id).unwrap();
        }
        let activity = engine.consumer_activity();
        assert_eq!(activity[0].ack_samples.len(), 1);
        assert_eq!(
            crate::samples::per_sec(&activity[0].ack_samples, 6_000, 5_000),
            0.0
        );
    }

    #[test]
    fn multi_consumer_partition() {
        let mut engine = GroupEngine::new(cfg(30, 10, 3)).unwrap();
        engine.start().unwrap();
        let c1 = ConsumerId::new("c1").unwrap();
        let c2 = ConsumerId::new("c2").unwrap();
        engine.join_consumer(c1.clone()).unwrap();
        engine.join_consumer(c2.clone()).unwrap();
        let mut pending = Vec::new();
        loop {
            let _ = engine.poll_fetch().unwrap();
            let a = engine.assign_batch(&c1);
            let b = engine.assign_batch(&c2);
            match (a, b) {
                (Ok(ba), Ok(bb)) => {
                    pending.push(ba.id);
                    pending.push(bb.id);
                }
                (Ok(ba), Err(CoreError::NoWork)) => pending.push(ba.id),
                (Err(CoreError::NoWork), Ok(bb)) => pending.push(bb.id),
                (Err(CoreError::NoWork), Err(CoreError::NoWork)) => {
                    if pending.is_empty()
                        && engine.buffer_len() == 0
                        && engine
                            .source
                            .fetch_after(engine.fetched_cursor(), 1)
                            .is_empty()
                    {
                        break;
                    }
                }
                (Err(e), _) | (_, Err(e)) => panic!("{e}"),
            }
            // Ack oldest first sometimes, newest first other times.
            if pending.len() >= 2 {
                let id = pending.pop().unwrap();
                engine.ack(id).unwrap();
            } else if let Some(id) = pending.first().copied() {
                engine.ack(id).unwrap();
                pending.remove(0);
            }
        }
        while let Some(id) = pending.pop() {
            engine.ack(id).unwrap();
        }
        assert_eq!(
            engine.committed_cursor(),
            &Some(OrderingValue::single_u64(30))
        );
    }

    #[test]
    fn out_of_order_ack_gap() {
        let mut engine = GroupEngine::new(cfg(6, 10, 2)).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        assert_eq!(engine.poll_fetch().unwrap(), 6);
        let b1 = engine.assign_batch(&c).unwrap();
        let b2 = engine.assign_batch(&c).unwrap();
        let b3 = engine.assign_batch(&c).unwrap();
        engine.ack(b2.id).unwrap();
        engine.ack(b3.id).unwrap();
        assert_eq!(engine.committed_cursor(), &None);
        engine.ack(b1.id).unwrap();
        assert_eq!(
            engine.committed_cursor(),
            &Some(OrderingValue::single_u64(6))
        );
    }

    #[test]
    fn consumer_leave_requeues() {
        let mut engine = GroupEngine::new(cfg(4, 10, 2)).unwrap();
        engine.start().unwrap();
        let c1 = ConsumerId::new("c1").unwrap();
        let c2 = ConsumerId::new("c2").unwrap();
        engine.join_consumer(c1.clone()).unwrap();
        engine.join_consumer(c2.clone()).unwrap();
        let _ = engine.poll_fetch().unwrap();
        let b = engine.assign_batch(&c1).unwrap();
        engine.leave_consumer(&c1).unwrap();
        assert!(engine.inflight.get(b.id).is_none());
        let b2 = engine.assign_batch(&c2).unwrap();
        assert_eq!(b2.records[0].ordering, b.records[0].ordering);
        engine.ack(b2.id).unwrap();
        consume_to_end(&mut engine, &c2);
        assert_eq!(
            engine.committed_cursor(),
            &Some(OrderingValue::single_u64(4))
        );
    }

    #[test]
    fn timeout_requeues() {
        let mut config = cfg(4, 10, 2);
        config.batch_timeout = Duration::from_millis(1);
        let mut engine = GroupEngine::new(config).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        let _ = engine.poll_fetch().unwrap();
        let b = engine.assign_batch(&c).unwrap();
        let n = engine
            .tick(Instant::now() + Duration::from_secs(1))
            .unwrap();
        assert_eq!(n, 1);
        assert!(engine.inflight.get(b.id).is_none());
        let b2 = engine.assign_batch(&c).unwrap();
        assert_eq!(b2.records[0].ordering, b.records[0].ordering);
    }

    #[test]
    fn timeout_keeps_the_batch_inflight_when_the_buffer_is_full() {
        let mut config = cfg(6, 4, 2);
        config.batch_timeout = Duration::from_millis(1);
        let mut engine = GroupEngine::new(config).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        let _ = engine.poll_fetch().unwrap();
        let b = engine.assign_batch(&c).unwrap();
        let _ = engine.poll_fetch().unwrap();
        assert_eq!(engine.buffer_len(), 4);
        engine
            .tick(Instant::now() + Duration::from_secs(1))
            .unwrap();
        assert_eq!(engine.buffer_len(), 4);
        assert!(engine.inflight.get(b.id).is_some());
        engine.ack(b.id).unwrap();
        assert!(engine.inflight.get(b.id).is_none());
    }

    /// B18: `tick` reports batches returned to the buffer, not batches that
    /// timed out and stayed in flight because the buffer was full.
    #[test]
    fn regress_b18_tick_counts_only_requeued_batches() {
        let mut config = cfg(6, 4, 2);
        config.batch_timeout = Duration::from_millis(1);
        let mut engine = GroupEngine::new(config).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let b = engine.assign_batch(&c).unwrap();
        engine.poll_fetch().unwrap();
        assert_eq!(engine.buffer_len(), 4);
        let later = Instant::now() + Duration::from_secs(1);
        assert_eq!(engine.tick(later).unwrap(), 0, "nothing fit in the buffer");
        assert!(engine.inflight.get(b.id).is_some());
    }

    /// B19: an ack for a batch that timed out and was redelivered under a new
    /// id is stale. It does not complete the records.
    #[test]
    fn regress_b19_ack_after_timeout_is_stale() {
        let mut config = cfg(4, 10, 2);
        config.batch_timeout = Duration::from_millis(1);
        let mut engine = GroupEngine::new(config).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let first = engine.assign_batch(&c).unwrap();
        let later = Instant::now() + Duration::from_secs(1);
        assert_eq!(engine.tick(later).unwrap(), 1);
        let again = engine.assign_batch(&c).unwrap();
        assert_eq!(engine.ack(first.id).unwrap(), AckOutcome::Stale);
        assert_eq!(engine.committed_cursor(), &None);
        assert_eq!(engine.ack(again.id).unwrap(), AckOutcome::Applied);
        assert_eq!(
            engine.committed_cursor(),
            &Some(OrderingValue::single_u64(2))
        );
    }

    /// G3: a batch stops before it would exceed `MAX_BATCH_BYTES`, but always
    /// carries at least one record.
    #[test]
    fn regress_g03_batches_stay_under_the_byte_cap() {
        let mut config = cfg(0, 16, 16);
        config.max_buffer_bytes = 64 * 1024 * 1024;
        let mut engine = GroupEngine::new(config).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        let mib = 1024 * 1024;
        let records = (1..=6)
            .map(|id| Record {
                ordering: OrderingValue::single_u64(id),
                payload: bytes::Bytes::from(vec![0u8; if id == 5 { 5 * mib } else { mib }]),
            })
            .collect();
        assert_eq!(engine.ingest(records).unwrap(), 6);
        let sizes = |batch: &Batch| batch.records.iter().map(Record::byte_len).sum::<usize>();
        let first = engine.assign_batch(&c).unwrap();
        assert_eq!(first.records.len(), 3);
        assert!(sizes(&first) <= MAX_BATCH_BYTES);
        let second = engine.assign_batch(&c).unwrap();
        assert_eq!(
            second.records.len(),
            1,
            "record 4 alone; record 5 would exceed"
        );
        let oversized = engine.assign_batch(&c).unwrap();
        assert_eq!(
            oversized.records.len(),
            1,
            "a record over the cap still goes out"
        );
        assert!(sizes(&oversized) > MAX_BATCH_BYTES);
    }

    /// B2: a draining group stops reading the source and refuses new consumers,
    /// but still hands out and accepts acks for what it already holds.
    #[test]
    fn regress_b02_draining_stops_fetch_and_rejects_joins() {
        let mut engine = GroupEngine::new(cfg(20, 4, 2)).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let first = engine.assign_batch(&c).unwrap();
        engine.drain().unwrap();
        let fetched = engine.fetched_cursor().clone();

        let _ = engine.poll_fetch();
        assert_eq!(
            engine.fetched_cursor(),
            &fetched,
            "poll_fetch while draining"
        );
        let _ = engine.ingest(vec![Record {
            ordering: OrderingValue::single_u64(99),
            payload: bytes::Bytes::from_static(b"x"),
        }]);
        assert_eq!(engine.fetched_cursor(), &fetched, "ingest while draining");
        assert!(
            engine
                .join_consumer(ConsumerId::new("c2").unwrap())
                .is_err(),
            "join while draining"
        );

        engine.ack(first.id).unwrap();
        let second = engine.assign_batch(&c).unwrap();
        engine.ack(second.id).unwrap();
        assert_eq!(engine.committed_cursor(), &fetched);
    }

    #[test]
    fn requeue_batch_returns_an_unacked_assignment() {
        let mut engine = GroupEngine::new(cfg(4, 10, 2)).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        let _ = engine.poll_fetch().unwrap();
        let batch = engine.assign_batch(&c).unwrap();
        assert_eq!(engine.inflight_len(), 1);
        engine.requeue_batch(batch.id);
        assert_eq!(engine.inflight_len(), 0);
        let again = engine.assign_batch(&c).unwrap();
        assert_eq!(again.records[0].ordering, batch.records[0].ordering);
    }

    #[test]
    fn duplicate_ack_noop() {
        let mut engine = GroupEngine::new(cfg(2, 10, 2)).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        let _ = engine.poll_fetch().unwrap();
        let b = engine.assign_batch(&c).unwrap();
        engine.ack(b.id).unwrap();
        let committed = engine.committed_cursor().clone();
        engine.ack(b.id).unwrap();
        engine.ack(BatchId::from_u64(999)).unwrap();
        assert_eq!(engine.committed_cursor(), &committed);
    }

    #[test]
    fn restart_from_snapshot_replays_uncommitted() {
        let mut engine = GroupEngine::new(cfg(10, 10, 2)).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        let _ = engine.poll_fetch().unwrap();
        let b1 = engine.assign_batch(&c).unwrap();
        engine.ack(b1.id).unwrap();
        let _b2 = engine.assign_batch(&c).unwrap();
        // Crash before ack of b2.
        let snap = engine.snapshot();
        assert_eq!(snap.committed_cursor, Some(OrderingValue::single_u64(2)));
        let mut engine = GroupEngine::recover_from(snap).unwrap();
        engine.join_consumer(c.clone()).unwrap();
        consume_to_end(&mut engine, &c);
        assert_eq!(
            engine.committed_cursor(),
            &Some(OrderingValue::single_u64(10))
        );
    }

    #[test]
    fn attempt_id_fences_stale_ack_and_nack() {
        let mut engine = GroupEngine::new(cfg(4, 10, 1)).unwrap();
        engine.set_retry_backoff(0, 0);
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let first = engine.assign_batch(&c).unwrap();
        assert!(first.attempt_id > 0);
        engine.requeue_batch(first.id);
        assert_eq!(
            engine
                .ack_attempt(first.id, Some(first.attempt_id))
                .unwrap(),
            AckOutcome::Stale,
            "the batch id from before the requeue is gone"
        );
        let second = engine.assign_batch(&c).unwrap();
        assert_ne!(first.attempt_id, second.attempt_id);
        assert_eq!(
            engine
                .ack_attempt(second.id, Some(first.attempt_id))
                .unwrap(),
            AckOutcome::Stale
        );
        assert_eq!(
            engine
                .nack_attempt(second.id, Some(first.attempt_id), false)
                .unwrap(),
            NackOutcome::Stale
        );
        assert_eq!(
            engine
                .ack_attempt(second.id, Some(second.attempt_id))
                .unwrap(),
            AckOutcome::Applied
        );
    }

    #[test]
    fn nack_exhaustion_returns_quarantine_orderings() {
        let mut engine = GroupEngine::new(cfg(2, 10, 1)).unwrap();
        engine.set_max_delivery_attempts(2);
        engine.set_retry_backoff(0, 0);
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let b1 = engine.assign_batch(&c).unwrap();
        let o1 = engine.nack_attempt(b1.id, None, false).unwrap();
        assert!(matches!(o1, NackOutcome::Requeued { attempts: 1 }));
        let b2 = engine.assign_batch(&c).unwrap();
        let o2 = engine.nack_attempt(b2.id, None, false).unwrap();
        match o2 {
            NackOutcome::Quarantine {
                attempts,
                orderings,
            } => {
                assert_eq!(attempts, 2);
                assert_eq!(orderings.len(), 1);
            }
            other => panic!("expected quarantine, got {other:?}"),
        }
        assert_eq!(engine.inflight_len(), 0);
    }

    #[test]
    fn nack_respects_retry_backoff_before_reassign() {
        let mut engine = GroupEngine::new(cfg(1, 10, 1)).unwrap();
        engine.set_max_delivery_attempts(8);
        engine.set_retry_backoff(50, 1_000);
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let b = engine.assign_batch(&c).unwrap();
        engine.nack_attempt(b.id, None, false).unwrap();
        assert!(
            engine.assign_batch(&c).is_err(),
            "still in backoff; no assign yet"
        );
        engine
            .tick(Instant::now() + Duration::from_millis(200))
            .unwrap();
        let again = engine.assign_batch(&c).unwrap();
        assert_eq!(again.records[0].ordering, b.records[0].ordering);
    }

    #[test]
    fn legacy_attempt_id_zero_acks_the_current_batch() {
        let mut engine = GroupEngine::new(cfg(1, 8, 1)).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let batch = engine.assign_batch(&c).unwrap();
        assert!(batch.attempt_id != 0);
        assert!(matches!(
            engine.ack_attempt(batch.id, Some(0)).unwrap(),
            AckOutcome::Applied
        ));
        assert_eq!(
            engine.committed_cursor(),
            &Some(OrderingValue::single_u64(1))
        );
    }

    #[test]
    fn poison_nack_quarantines_immediately() {
        let mut engine = GroupEngine::new(cfg(2, 10, 1)).unwrap();
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let b = engine.assign_batch(&c).unwrap();
        let outcome = engine.nack_attempt(b.id, None, true).unwrap();
        assert!(matches!(outcome, NackOutcome::Quarantine { .. }));
    }

    #[test]
    fn lease_timeout_quarantines_at_max_attempts() {
        let mut engine = GroupEngine::new(cfg(1, 10, 1)).unwrap();
        engine.set_max_delivery_attempts(1);
        engine.config.batch_timeout = Duration::from_millis(1);
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let batch = engine.assign_batch(&c).unwrap();
        let outcome = engine
            .tick_outcome(Instant::now() + Duration::from_secs(1))
            .unwrap();
        assert_eq!(outcome.requeued, 0);
        assert_eq!(outcome.quarantine.len(), 1);
        assert_eq!(outcome.quarantine[0].1, 1);
        assert_eq!(
            outcome.quarantine[0].0,
            vec![batch.records[0].ordering.clone()]
        );
        assert_eq!(engine.inflight_len(), 0);
        assert_eq!(
            engine.committed_cursor(),
            &Some(batch.records[0].ordering.clone())
        );
    }

    #[test]
    fn renew_extends_the_lease_and_a_stale_attempt_does_not() {
        let mut engine = GroupEngine::new(cfg(2, 10, 1)).unwrap();
        engine.config.batch_timeout = Duration::from_millis(100);
        engine.set_retry_backoff(0, 0);
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let first = engine.assign_batch(&c).unwrap();
        assert_eq!(
            engine
                .renew_lease(first.id, Some(first.attempt_id.wrapping_add(1)))
                .unwrap(),
            RenewOutcome::Stale
        );
        let expired = engine
            .tick(Instant::now() + Duration::from_millis(150))
            .unwrap();
        assert_eq!(expired, 1, "a stale renew must not push the deadline out");
        let second = engine.assign_batch(&c).unwrap();
        assert_eq!(
            engine
                .renew_lease(second.id, Some(second.attempt_id))
                .unwrap(),
            RenewOutcome::Extended
        );
        assert_eq!(
            engine
                .tick(Instant::now() + Duration::from_millis(40))
                .unwrap(),
            0
        );
        assert_eq!(engine.inflight_len(), 1);
        assert_eq!(
            engine
                .tick(Instant::now() + Duration::from_millis(200))
                .unwrap(),
            1
        );
    }

    #[test]
    fn retry_after_hint_is_capped() {
        let mut engine = GroupEngine::new(cfg(1, 10, 1)).unwrap();
        engine.set_max_delivery_attempts(4);
        engine.set_retry_backoff(0, 1_000);
        engine.set_retry_after_cap(200);
        engine.start().unwrap();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        engine.poll_fetch().unwrap();
        let batch = engine.assign_batch(&c).unwrap();
        let outcome = engine
            .nack_classified(batch.id, None, false, "busy", Some(5_000))
            .unwrap();
        assert!(matches!(outcome, NackOutcome::Requeued { .. }));
        assert!(engine.assign_batch(&c).is_err());
        assert_eq!(
            engine
                .tick(Instant::now() + Duration::from_millis(50))
                .unwrap(),
            0
        );
        assert_eq!(
            engine
                .tick(Instant::now() + Duration::from_millis(250))
                .unwrap(),
            1
        );
        let again = engine.assign_batch(&c).unwrap();
        assert_eq!(again.records[0].ordering, batch.records[0].ordering);
    }

    #[test]
    fn rediscovery_before_the_forward_read_still_commits() {
        let mut engine = GroupEngine::new(cfg(4, 8, 3)).unwrap();
        engine.start().unwrap();
        let consumer = ConsumerId::new("c0").unwrap();
        engine.join_consumer(consumer.clone()).unwrap();
        engine
            .ingest_rediscovery(vec![Record {
                ordering: OrderingValue::single_u64(5),
                payload: bytes::Bytes::from_static(b"z"),
            }])
            .unwrap();
        let behind = engine
            .synthetic_record(&OrderingValue::single_u64(1))
            .unwrap();
        engine.ingest_rediscovery(vec![behind]).unwrap();
        engine.poll_fetch().unwrap();
        let mut saw_one = false;
        for _ in 0..8 {
            let Ok(batch) = engine.assign_batch(&consumer) else {
                continue;
            };
            saw_one |= batch
                .records
                .iter()
                .any(|record| record.ordering == OrderingValue::single_u64(1));
            engine.ack(batch.id).unwrap();
        }
        assert!(saw_one, "forward key 1 was not delivered");
        assert_eq!(
            engine.committed_cursor(),
            &Some(OrderingValue::single_u64(4))
        );
    }

    #[test]
    fn ingest_rediscovery_does_not_regress_frontier() {
        let mut engine = GroupEngine::new(cfg(10, 10, 1)).unwrap();
        engine.start().unwrap();
        engine.poll_fetch().unwrap();
        let frontier = engine.fetched_cursor().clone();
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        // Consume key 1 so rediscovery can re-inject it.
        let b = engine.assign_batch(&c).unwrap();
        assert_eq!(b.records[0].ordering, OrderingValue::single_u64(1));
        engine.ack(b.id).unwrap();
        let accepted = engine
            .ingest_rediscovery(vec![Record {
                ordering: OrderingValue::single_u64(1),
                payload: bytes::Bytes::from_static(b"late"),
            }])
            .unwrap();
        assert_eq!(accepted, 1);
        assert_eq!(engine.fetched_cursor(), &frontier);
        // Dedupe: already in buffer → not accepted again.
        assert_eq!(
            engine
                .ingest_rediscovery(vec![Record {
                    ordering: OrderingValue::single_u64(1),
                    payload: bytes::Bytes::from_static(b"dup"),
                }])
                .unwrap(),
            0
        );
        let committed_before = engine.committed_cursor().clone();
        assert_eq!(committed_before, Some(OrderingValue::single_u64(1)));
        let batch = engine.assign_batch(&c).unwrap();
        assert_eq!(batch.records[0].ordering, OrderingValue::single_u64(1));
        engine.ack(batch.id).unwrap();
        assert_eq!(
            engine.committed_cursor(),
            &committed_before,
            "ack of behind-committed rediscovery must not move cursor"
        );
    }

    #[test]
    fn buffer_backpressure() {
        let mut engine = GroupEngine::new(cfg(100, 4, 2)).unwrap();
        engine.start().unwrap();
        assert_eq!(engine.poll_fetch().unwrap(), 4);
        assert_eq!(engine.buffer_len(), 4);
        let n2 = engine.poll_fetch().unwrap();
        assert_eq!(n2, 0);
        let c = ConsumerId::new("c1").unwrap();
        engine.join_consumer(c.clone()).unwrap();
        let b = engine.assign_batch(&c).unwrap();
        engine.ack(b.id).unwrap();
        let n3 = engine.poll_fetch().unwrap();
        assert!(n3 > 0);
    }

    fn k(n: u64) -> OrderingValue {
        OrderingValue::single_u64(n)
    }

    fn rec(n: u64) -> Record {
        Record {
            ordering: k(n),
            payload: bytes::Bytes::from_static(b"x"),
        }
    }

    #[test]
    fn p0_1_rediscovery_ack_never_regresses_committed() {
        let c = ConsumerId::new("c").unwrap();
        let mut e = GroupEngine::new(cfg(0, 64, 1)).unwrap();
        e.start().unwrap();
        e.join_consumer(c.clone()).unwrap();
        e.ingest(vec![rec(10), rec(20), rec(30)]).unwrap();
        let a = e.assign_batch(&c).unwrap();
        let b = e.assign_batch(&c).unwrap();
        let d = e.assign_batch(&c).unwrap();
        e.ack(a.id).unwrap();
        e.ingest_rediscovery(vec![rec(15)]).unwrap();
        let late = e.assign_batch(&c).unwrap();
        e.ack(b.id).unwrap();
        e.ack(d.id).unwrap();
        assert_eq!(e.committed_cursor(), &Some(k(30)));
        e.ack(late.id).unwrap();
        assert_eq!(e.committed_cursor(), &Some(k(30)));
    }

    #[test]
    fn p0_2_quarantine_does_not_block_commit() {
        let c = ConsumerId::new("c").unwrap();
        let mut e = GroupEngine::new(cfg(0, 64, 1)).unwrap();
        e.set_retry_backoff(0, 1);
        e.start().unwrap();
        e.join_consumer(c.clone()).unwrap();
        e.ingest(vec![rec(1), rec(2), rec(3)]).unwrap();
        let q = e.assign_batch(&c).unwrap();
        assert!(matches!(
            e.nack_attempt(q.id, None, true).unwrap(),
            NackOutcome::Quarantine { .. }
        ));
        let x = e.assign_batch(&c).unwrap();
        e.ack(x.id).unwrap();
        let y = e.assign_batch(&c).unwrap();
        e.ack(y.id).unwrap();
        assert_eq!(e.committed_cursor(), &Some(k(3)));
    }

    #[test]
    fn p0_4_nacked_batch_is_not_ackable_when_buffer_full() {
        let c = ConsumerId::new("c").unwrap();
        let mut e = GroupEngine::new(cfg(0, 1, 1)).unwrap();
        e.set_retry_backoff(0, 1);
        e.start().unwrap();
        e.join_consumer(c.clone()).unwrap();
        e.ingest(vec![rec(1)]).unwrap();
        let first = e.assign_batch(&c).unwrap();
        e.ingest(vec![rec(2)]).unwrap();
        e.nack_attempt(first.id, None, false).unwrap();
        assert_eq!(e.ack(first.id).unwrap(), AckOutcome::Stale);
        assert_eq!(e.inflight_len(), 0);
    }

    #[test]
    fn p0_3_redriven_identity_gets_a_fresh_attempt_budget() {
        let c = ConsumerId::new("c").unwrap();
        let mut e = GroupEngine::new(cfg(0, 64, 1)).unwrap();
        e.set_retry_backoff(0, 1);
        e.set_max_delivery_attempts(3);
        e.start().unwrap();
        e.join_consumer(c.clone()).unwrap();
        e.ingest(vec![rec(1)]).unwrap();
        for _ in 0..3 {
            let b = e.assign_batch(&c).unwrap();
            let _ = e.nack_attempt(b.id, None, false).unwrap();
        }
        e.ingest_rediscovery(vec![rec(1)]).unwrap();
        let b = e.assign_batch(&c).unwrap();
        assert!(matches!(
            e.nack_attempt(b.id, None, false).unwrap(),
            NackOutcome::Requeued { attempts: 1 }
        ));
    }

    #[test]
    fn forward_fetch_skips_quarantined_identity() {
        let c = ConsumerId::new("c").unwrap();
        let mut e = GroupEngine::new(cfg(3, 10, 1)).unwrap();
        e.start().unwrap();
        e.join_consumer(c.clone()).unwrap();
        e.poll_fetch().unwrap();
        let q = e.assign_batch(&c).unwrap();
        assert!(matches!(
            e.nack_attempt(q.id, None, true).unwrap(),
            NackOutcome::Quarantine { .. }
        ));
        let snap = e.snapshot();
        let mut recovered = GroupEngine::recover_from(snap).unwrap();
        recovered.note_quarantined(k(1));
        recovered.join_consumer(c.clone()).unwrap();
        recovered.poll_fetch().unwrap();
        let batch = recovered.assign_batch(&c).unwrap();
        assert_eq!(batch.records[0].ordering, k(2));
    }
}
