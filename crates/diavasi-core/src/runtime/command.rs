use std::time::Duration;

use tokio::sync::oneshot;

use crate::core::{
    Batch, BatchId, ConsumerId, GroupLifecycle, LogicalCursor, OrderingValue, Record, SourceError,
};

use super::error::RuntimeResult;

/// Commands sent to the single-owner group runtime task.
pub enum RuntimeCommand {
    /// Add a consumer to the group.
    Join {
        /// The consumer to add.
        consumer: ConsumerId,
        /// Receives the result.
        reply: oneshot::Sender<RuntimeResult<()>>,
    },
    /// Remove a consumer and return its batches in flight to the buffer.
    Leave {
        /// The consumer to remove.
        consumer: ConsumerId,
        /// Receives the result.
        reply: oneshot::Sender<RuntimeResult<()>>,
    },
    /// Assign a batch now, or answer `NoWork`.
    Assign {
        /// The consumer that receives the batch.
        consumer: ConsumerId,
        /// Receives the batch or `NoWork`.
        reply: oneshot::Sender<RuntimeResult<Batch>>,
    },
    /// Assign a batch, waiting up to `wait` for records to arrive before
    /// answering `NoWork`.
    AssignWait {
        /// The consumer that receives the batch.
        consumer: ConsumerId,
        /// Longest time to wait for records.
        wait: Duration,
        /// Receives the batch, or `NoWork` after `wait`.
        reply: oneshot::Sender<RuntimeResult<Batch>>,
    },
    /// Complete a batch.
    Ack {
        /// The batch to complete.
        batch_id: BatchId,
        /// Optional attempt id for fencing (`None` = legacy).
        attempt_id: Option<u64>,
        /// Receives the result after the checkpoint is written (see `checkpoint_interval`).
        reply: oneshot::Sender<RuntimeResult<()>>,
    },
    /// Clear a quarantine row and schedule the identity again.
    Redrive {
        /// Identity JSON, parsed and re-canonicalized by the owner.
        identity_json: String,
        /// Report only. The store and the engine stay unchanged.
        dry_run: bool,
        /// Receives whether the identity was quarantined.
        reply: oneshot::Sender<RuntimeResult<bool>>,
    },
    /// Nack a batch (requeue or quarantine).
    Nack {
        /// The batch to nack.
        batch_id: BatchId,
        /// Optional attempt id for fencing.
        attempt_id: Option<u64>,
        /// Poison toward quarantine.
        poison: bool,
        /// Optional reason code.
        reason: String,
        /// Client delay hint. `None` uses the group's backoff.
        retry_after_ms: Option<u64>,
        /// Receives the result.
        reply: oneshot::Sender<RuntimeResult<()>>,
    },
    /// Extend the soft lease on a batch.
    Renew {
        /// The batch to keep.
        batch_id: BatchId,
        /// Optional attempt id for fencing.
        attempt_id: Option<u64>,
        /// Receives whether the lease was extended.
        reply: oneshot::Sender<RuntimeResult<crate::core::RenewOutcome>>,
    },
    /// Start or continue a reconcile scan page.
    ReconcileTick,
    /// A reconcile scan page finished.
    ReconcileFetched {
        /// Records observed in the window.
        result: Result<crate::core::ReconcileScanPage, SourceError>,
    },
    /// `fetch_exact` finished for a redrive or a startup replay.
    ExactFetched {
        /// The requested identities.
        keys: Vec<OrderingValue>,
        /// The records those identities currently have, or why the read failed.
        result: Result<crate::core::ExactPage, SourceError>,
    },
    /// A sealed-run rows-left count finished. `None` means the statement timed out.
    RowsLeftFetched {
        /// The count, a source error, or a timeout (`None`).
        result: Option<Result<u64, SourceError>>,
    },
    /// Read positions, counts, and consumers in one call.
    LiveSnapshot {
        /// Receives the snapshot.
        reply: oneshot::Sender<RuntimeResult<LiveSnapshot>>,
    },
    /// Start a drain. See [`GroupEngine::drain`](crate::core::GroupEngine::drain).
    Drain {
        /// Receives the result.
        reply: oneshot::Sender<RuntimeResult<()>>,
    },
    /// Wake the owner to consider a fetch. Adapter reads run in a separate
    /// fetch task and come back as [`RuntimeCommand::Fetched`].
    Fetch,
    /// The fetch task finished a read that started at `cursor`.
    Fetched {
        /// The fetched position when the read started.
        cursor: LogicalCursor,
        /// The records, or why the read failed.
        result: Result<Vec<Record>, SourceError>,
        /// How long the read took.
        latency: Duration,
    },
    /// Wake the owner to requeue timed-out in-flight batches.
    Tick,
    /// Operator pause: record `Stopped`, snapshot, and exit.
    Stop {
        /// Receives the result of the final snapshot.
        reply: oneshot::Sender<RuntimeResult<()>>,
    },
    /// Process shutdown: snapshot without changing the lifecycle, and exit.
    Shutdown {
        /// Receives the result of the final snapshot.
        reply: oneshot::Sender<RuntimeResult<()>>,
    },
}

/// A running group's positions, counts, and consumers at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveSnapshot {
    /// The lifecycle.
    pub lifecycle: GroupLifecycle,
    /// Last position with every earlier record acked, in memory.
    pub committed: LogicalCursor,
    /// Last position read from the source.
    pub fetched: LogicalCursor,
    /// Records in the buffer.
    pub buffer_records: usize,
    /// Payload bytes in the buffer.
    pub buffer_bytes: usize,
    /// Records assigned and not yet acked.
    pub inflight_records: usize,
    /// Batches assigned and not yet acked.
    pub inflight_batches: usize,
    /// The buffer record cap.
    pub max_buffer_records: usize,
    /// The buffer byte cap.
    pub max_buffer_bytes: usize,
    /// Joined consumers, sorted.
    pub consumers: Vec<ConsumerId>,
    /// Per-consumer counters. Empty when the engine has not recorded a join.
    pub consumer_activity: Vec<crate::core::ConsumerActivity>,
}

/// Buffer and in-flight counts with the buffer caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferStats {
    /// Records in the buffer.
    pub buffer_len: usize,
    /// Payload bytes in the buffer.
    pub buffer_bytes: usize,
    /// Batches assigned and not yet acked.
    pub inflight_len: usize,
    /// The buffer record cap.
    pub max_buffer_records: usize,
    /// The buffer byte cap.
    pub max_buffer_bytes: usize,
}
