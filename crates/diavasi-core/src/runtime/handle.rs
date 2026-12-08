use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use crate::core::{Batch, BatchId, ConsumerId, GroupId, GroupLifecycle, LogicalCursor};

use super::command::{BufferStats, LiveSnapshot, RuntimeCommand};
use super::error::{RuntimeError, RuntimeResult};

const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// A cloneable client for one running group. Each call is a command to the
/// group's owner task; a call fails with [`RuntimeError::ChannelClosed`] once
/// the task has exited.
#[derive(Clone)]
pub struct GroupHandle {
    group_id: GroupId,
    tx: mpsc::Sender<RuntimeCommand>,
}

impl GroupHandle {
    pub(crate) fn new(group_id: GroupId, tx: mpsc::Sender<RuntimeCommand>) -> Self {
        Self { group_id, tx }
    }

    /// The group this handle talks to.
    pub fn group_id(&self) -> &GroupId {
        &self.group_id
    }

    async fn call<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<RuntimeResult<T>>) -> RuntimeCommand,
    ) -> RuntimeResult<T> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send_timeout(build(reply_tx), DEFAULT_SEND_TIMEOUT)
            .await
            .map_err(|e| match e {
                mpsc::error::SendTimeoutError::Timeout(_) => RuntimeError::ChannelFull,
                mpsc::error::SendTimeoutError::Closed(_) => RuntimeError::ChannelClosed,
            })?;
        reply_rx.await.map_err(|_| RuntimeError::ChannelClosed)?
    }

    /// Add a consumer. A draining group refuses new consumers.
    pub async fn join(&self, consumer: ConsumerId) -> RuntimeResult<()> {
        self.call(|reply| RuntimeCommand::Join { consumer, reply })
            .await
    }

    /// Remove a consumer; its unacked batches return to the buffer.
    pub async fn leave(&self, consumer: &ConsumerId) -> RuntimeResult<()> {
        let consumer = consumer.clone();
        self.call(|reply| RuntimeCommand::Leave { consumer, reply })
            .await
    }

    /// The next batch for `consumer`, or [`CoreError::NoWork`](crate::core::CoreError::NoWork) at once when nothing is buffered. See [`Self::assign_wait`].
    pub async fn assign(&self, consumer: &ConsumerId) -> RuntimeResult<Batch> {
        let consumer = consumer.clone();
        self.call(|reply| RuntimeCommand::Assign { consumer, reply })
            .await
    }

    /// Assign a batch, waiting up to `wait` for records. Answers `NoWork`
    /// only after the wait, so an idle consumer does not poll.
    pub async fn assign_wait(&self, consumer: &ConsumerId, wait: Duration) -> RuntimeResult<Batch> {
        let consumer = consumer.clone();
        self.call(|reply| RuntimeCommand::AssignWait {
            consumer,
            wait,
            reply,
        })
        .await
    }

    /// Complete a batch. Answered after its checkpoint is written, unless a checkpoint interval is set.
    pub async fn ack(&self, batch_id: BatchId) -> RuntimeResult<()> {
        self.ack_attempt(batch_id, None).await
    }

    /// Complete a batch with optional attempt fencing.
    ///
    /// # Errors
    ///
    /// [`RuntimeError::ChannelFull`](crate::runtime::RuntimeError::ChannelFull)
    /// when the group task does not accept the command in time, and
    /// [`RuntimeError::ChannelClosed`](crate::runtime::RuntimeError::ChannelClosed)
    /// when the task has stopped. A stale attempt is `Ok`.
    pub async fn ack_attempt(
        &self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
    ) -> RuntimeResult<()> {
        self.call(|reply| RuntimeCommand::Ack {
            batch_id,
            attempt_id,
            reply,
        })
        .await
    }

    /// Nack a batch (requeue or quarantine).
    ///
    /// # Errors
    ///
    /// [`RuntimeError::ChannelFull`](crate::runtime::RuntimeError::ChannelFull)
    /// or [`RuntimeError::ChannelClosed`](crate::runtime::RuntimeError::ChannelClosed).
    pub async fn nack_attempt(
        &self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
        poison: bool,
        reason: String,
    ) -> RuntimeResult<()> {
        self.nack_classified(batch_id, attempt_id, poison, reason, None)
            .await
    }

    /// Nack with a client delay hint.
    pub async fn nack_classified(
        &self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
        poison: bool,
        reason: String,
        retry_after_ms: Option<u64>,
    ) -> RuntimeResult<()> {
        self.call(|reply| RuntimeCommand::Nack {
            batch_id,
            attempt_id,
            poison,
            reason,
            retry_after_ms,
            reply,
        })
        .await
    }

    /// Extend the soft lease. A stale attempt does not move the deadline.
    pub async fn renew(
        &self,
        batch_id: BatchId,
        attempt_id: Option<u64>,
    ) -> RuntimeResult<crate::core::RenewOutcome> {
        self.call(|reply| RuntimeCommand::Renew {
            batch_id,
            attempt_id,
            reply,
        })
        .await
    }

    /// Clear a quarantine row and schedule that identity again.
    pub async fn redrive(&self, identity_json: String, dry_run: bool) -> RuntimeResult<bool> {
        self.call(|reply| RuntimeCommand::Redrive {
            identity_json,
            dry_run,
            reply,
        })
        .await
    }

    /// Ask the group task to run one reconcile page when the fetch slot is free.
    ///
    /// A tick sent while the task is already fetching sets a flag. The next
    /// fetch serves one reconcile page, then a forward page. The tick itself
    /// does not wait for that page, so a caller can observe `queued` before
    /// the scan runs.
    ///
    /// # Errors
    ///
    /// [`RuntimeError::ChannelFull`](crate::runtime::RuntimeError::ChannelFull)
    /// or [`RuntimeError::ChannelClosed`](crate::runtime::RuntimeError::ChannelClosed).
    pub async fn reconcile_tick(&self) -> RuntimeResult<()> {
        self.tx
            .send_timeout(RuntimeCommand::ReconcileTick, DEFAULT_SEND_TIMEOUT)
            .await
            .map_err(|e| match e {
                mpsc::error::SendTimeoutError::Timeout(_) => RuntimeError::ChannelFull,
                mpsc::error::SendTimeoutError::Closed(_) => RuntimeError::ChannelClosed,
            })?;
        Ok(())
    }

    /// The committed cursor in memory.
    pub async fn snapshot_cursor(&self) -> RuntimeResult<LogicalCursor> {
        Ok(self.live_snapshot().await?.committed)
    }

    /// Buffer and in-flight counts.
    pub async fn buffer_stats(&self) -> RuntimeResult<BufferStats> {
        let snap = self.live_snapshot().await?;
        Ok(BufferStats {
            buffer_len: snap.buffer_records,
            buffer_bytes: snap.buffer_bytes,
            inflight_len: snap.inflight_batches,
            max_buffer_records: snap.max_buffer_records,
            max_buffer_bytes: snap.max_buffer_bytes,
        })
    }

    /// The lifecycle.
    pub async fn lifecycle(&self) -> RuntimeResult<GroupLifecycle> {
        Ok(self.live_snapshot().await?.lifecycle)
    }

    /// The joined consumers, sorted.
    pub async fn list_consumers(&self) -> RuntimeResult<Vec<ConsumerId>> {
        Ok(self.live_snapshot().await?.consumers)
    }

    /// Positions, counts, and consumers in one call.
    pub async fn live_snapshot(&self) -> RuntimeResult<LiveSnapshot> {
        self.call(|reply| RuntimeCommand::LiveSnapshot { reply })
            .await
    }

    /// Start a drain: deliver what is fetched, read nothing new, then stop.
    pub async fn drain(&self) -> RuntimeResult<()> {
        self.call(|reply| RuntimeCommand::Drain { reply }).await
    }

    /// Pause: the group records `Stopped` and its task exits.
    pub async fn stop(&self) -> RuntimeResult<()> {
        self.call(|reply| RuntimeCommand::Stop { reply }).await
    }

    /// Process shutdown: the group saves its progress, keeps its lifecycle,
    /// and its task exits.
    pub async fn shutdown(&self) -> RuntimeResult<()> {
        self.call(|reply| RuntimeCommand::Shutdown { reply }).await
    }
}
