//! Request and response bodies of the HTTP API.

use serde::{Deserialize, Serialize};

use crate::core::{
    ConsumptionMode, GroupConfig, GroupLifecycle, GuaranteeProvenance, LogicalCursor,
    ReconcilePolicy, RunMeta, RunOutcome, SourceBoundary,
};

/// `POST /v1/connections`.
///
/// ```json
/// {"id": "pg-main", "kind": "postgres",
///  "config_json": {"host": "db.internal", "port": 5432, "dbname": "app", "user": "diavasi", "sslmode": "require"},
///  "secret": "s3cret"}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionCreateRequest {
    /// Connection id: 1 to 128 characters from `A-Z a-z 0-9 . _ - :`.
    pub id: String,
    /// Adapter kind: `postgres`, `mongodb`, `redis`, or `scylla`.
    pub kind: String,
    /// Non-secret settings. The keys depend on `kind`; see `docs/adapters`.
    pub config_json: serde_json::Value,
    /// Plaintext secret; sealed at rest and never returned again.
    pub secret: String,
}

/// A connection as the API returns it. The secret is never included.
///
/// ```json
/// {"id": "pg-main", "kind": "postgres", "config_json": {"host": "db.internal"}, "secret_sealed": true}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionView {
    /// Connection id.
    pub id: String,
    /// Adapter kind.
    pub kind: String,
    /// Non-secret settings.
    pub config_json: serde_json::Value,
    /// Always true: the secret is stored sealed.
    pub secret_sealed: bool,
    /// Group ids that read this connection.
    #[serde(default)]
    pub groups: Vec<String>,
}

/// `POST /v1/groups`.
///
/// ```json
/// {"group_id": "orders",
///  "max_buffer_records": 4096, "max_buffer_bytes": 8388608, "batch_max_records": 200,
///  "batch_timeout_ms": 30000,
///  "connection_id": "pg-main",
///  "source_spec": {"table": "app.orders", "order_by": [{"column": "id", "type": "int8"}], "payload": ["id", "total"]}}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupCreateRequest {
    /// Group id: 1 to 128 characters from `A-Z a-z 0-9 . _ - :`.
    pub group_id: String,
    /// Synthetic groups only: number of records. Omit, or 0, for an adapter
    /// group.
    #[serde(default)]
    pub total_records: u64,
    /// Synthetic groups only: payload bytes per record. Omit, or 0, for an
    /// adapter group.
    #[serde(default)]
    pub payload_size: usize,
    /// Most records the buffer holds. At least 1.
    pub max_buffer_records: usize,
    /// Most payload bytes the buffer holds. At least 1.
    pub max_buffer_bytes: usize,
    /// Most records per batch. 1 to `max_buffer_records`.
    pub batch_max_records: usize,
    /// A batch not acked in this many milliseconds is delivered again. At
    /// least 100.
    pub batch_timeout_ms: u64,
    /// A free-text label for the ordering, such as `postgres-keyset`. At most
    /// 1024 bytes. Stored and shown; not interpreted. Empty or omitted means
    /// `synthetic-u64` for a synthetic group and the connection kind for an
    /// adapter group.
    #[serde(default)]
    pub ordering_contract: String,
    /// Optional connection this group reads. Omit for a synthetic group.
    #[serde(default)]
    pub connection_id: Option<String>,
    /// Adapter source contract. Required when `connection_id` is set.
    #[serde(default)]
    pub source_spec: Option<serde_json::Value>,
    /// Consumption mode. Omitting it means `best_effort` (legacy default).
    #[serde(default)]
    pub consumption_mode: Option<ConsumptionMode>,
    /// Optional explicit source boundary. Synthetic groups with `total_records`
    /// get a synthetic boundary automatically. Sealed adapter groups need
    /// `sealed_max_key` / `sealed_snapshot_id` on `source_spec` or this field.
    #[serde(default)]
    pub source_boundary: Option<SourceBoundary>,
    /// Reconcile policy when `consumption_mode` is `reconciled` (defaults apply).
    #[serde(default)]
    pub reconcile: Option<ReconcilePolicy>,
}

/// A group as the API returns it. `lifecycle` agrees with `running`.
///
/// ```json
/// {"group_id": "orders", "total_records": 0, "payload_size": 0,
///  "max_buffer_records": 4096, "max_buffer_bytes": 8388608, "batch_max_records": 200,
///  "batch_timeout_ms": 30000, "ordering_contract": "postgres-keyset",
///  "connection_id": "pg-main", "lifecycle": "Running", "next_batch_id": 1532, "running": true}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupView {
    /// Group id.
    pub group_id: String,
    /// Synthetic groups only: number of records.
    pub total_records: u64,
    /// Synthetic groups only: payload bytes per record.
    pub payload_size: usize,
    /// Most records the buffer holds.
    pub max_buffer_records: usize,
    /// Most payload bytes the buffer holds.
    pub max_buffer_bytes: usize,
    /// Most records per batch.
    pub batch_max_records: usize,
    /// Batch timeout in milliseconds.
    pub batch_timeout_ms: u64,
    /// The ordering label given at create.
    pub ordering_contract: String,
    /// The connection read, or `null` for a synthetic group.
    pub connection_id: Option<String>,
    /// `Running` or `Draining` while running, `Recovering` while waiting to
    /// restart after a failure, otherwise `Stopped` or `Failed`.
    pub lifecycle: GroupLifecycle,
    /// The id the next batch gets, as last stored.
    pub next_batch_id: u64,
    /// True while the group's task runs.
    pub running: bool,
    /// Effective consumption mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumption_mode: Option<ConsumptionMode>,
    /// Why the mode is believed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guarantee_provenance: Option<GuaranteeProvenance>,
    /// Finite boundary, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_boundary: Option<SourceBoundary>,
    /// Run fingerprint (SHA-256 hex).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_fingerprint: Option<String>,
    /// Run outcome (`active`, `completed`, …).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_outcome: Option<RunOutcome>,
    /// Run id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Reconcile policy when mode is reconciled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile: Option<ReconcilePolicy>,
    /// What the connection kind can promise for this group's source spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<CapabilityView>,
    /// True while a finite group is running and nobody has joined. The forward
    /// read waits, so the group does not drain before a consumer can join.
    #[serde(default)]
    pub waiting_for_consumer: bool,
    /// Badge sentence from [`operator_state`].
    #[serde(default)]
    pub state: String,
}

/// Resolved source capabilities for one group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityView {
    /// `best_effort` is accepted.
    pub best_effort: bool,
    /// `monotonic` is accepted.
    pub monotonic: bool,
    /// `sealed` is accepted.
    pub sealed: bool,
    /// `reconciled` is accepted.
    pub reconciled: bool,
    /// `source_spec.mode` when the adapter has one (`list`, `manifest`, `walk`, …).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_mode: Option<String>,
}

/// `GET /v1/groups/{id}/checkpoint`.
///
/// ```json
/// {"group_id": "orders", "durable_cursor": [{"I64": 9001}], "live_cursor": [{"I64": 9001}]}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointView {
    /// Group id.
    pub group_id: String,
    /// The committed cursor in the store. `null` at the start of the stream.
    pub durable_cursor: LogicalCursor,
    /// The committed cursor in the running group, which can lead the stored
    /// one by up to one checkpoint interval. `null` when not running.
    pub live_cursor: Option<LogicalCursor>,
    /// Discovery frontier (furthest ingested). Defaults to durable cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovery_frontier: Option<LogicalCursor>,
    /// Effective consumption mode when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumption_mode: Option<ConsumptionMode>,
    /// Run fingerprint when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_fingerprint: Option<String>,
}

/// Fill GroupView contract fields from run metadata.
pub fn apply_run_to_view(view: &mut GroupView, run: &RunMeta) {
    view.consumption_mode = Some(run.mode);
    view.guarantee_provenance = Some(run.provenance);
    view.source_boundary = Some(run.boundary.clone());
    view.run_fingerprint = Some(run.fingerprint.clone());
    view.run_outcome = Some(run.outcome);
    view.run_id = Some(run.run_id.clone());
    view.reconcile = run.reconcile.clone();
}

/// `GET /v1/status`.
///
/// ```json
/// {"version": "0.15.0", "schema_version": 3, "running_groups": ["orders"], "bind": "127.0.0.1:7700"}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusView {
    /// Server version.
    pub version: String,
    /// Store schema version.
    pub schema_version: u32,
    /// Ids of running groups.
    pub running_groups: Vec<String>,
    /// Control-plane address.
    pub bind: String,
    /// Seconds since this process started. Not durable.
    #[serde(default)]
    pub uptime_secs: u64,
    /// Bytes in the redb file.
    #[serde(default)]
    pub store_bytes: u64,
}

/// `GET /v1/groups/{id}/consumers`.
///
/// ```json
/// {"group_id": "orders", "consumers": ["worker-1", "worker-2"]}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumersView {
    /// Group id.
    pub group_id: String,
    /// Joined consumers, sorted. Empty when the group is not running.
    pub consumers: Vec<String>,
    /// Per-consumer counters. Empty when the group is not running.
    /// `consumers` stays a list of ids so older clients keep decoding.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<ConsumerDetailView>,
}

/// One joined consumer. Times are unix milliseconds and are not durable.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerDetailView {
    /// Consumer id.
    pub id: String,
    /// When the consumer joined this process.
    pub connected_since_ms: u64,
    /// Records assigned and not yet acked.
    pub inflight_records: u64,
    /// Records this consumer has acked in this process.
    pub acked_total: u64,
    /// Acks per second over the last 5 seconds. Zero until two samples exist.
    pub ack_per_sec: f64,
    /// When this consumer last acked, if it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ack_ms: Option<u64>,
}

/// Operator view of one group: position, lag, counters, and the last stop.
///
/// `fetched_cursor` is the runtime's read position while `running` is true.
/// A null cursor then means the group has not fetched yet. While `running` is
/// false there is no live fetched position, so `fetched_cursor` is null.
/// `last_stop_reason` and `recovered` are process-local.
///
/// ```json
/// {"group_id": "orders", "running": true, "lifecycle": "Running",
///  "committed_cursor": [{"I64": 9001}], "fetched_cursor": [{"I64": 9420}],
///  "buffer_records": 300, "buffer_bytes": 61440, "inflight_records": 119,
///  "consumers": ["worker-1", "worker-2"],
///  "records_fetched": 9420, "records_delivered": 9120, "records_acked": 9001,
///  "records_replayed": 12, "bytes": 1929216, "checkpoint_lag": 419,
///  "restarts": 0, "consumer_disconnects": 1, "adapter_errors": 0,
///  "last_stop_reason": null, "recovered": false}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnosticsView {
    /// Group id.
    pub group_id: String,
    /// True while the group's task runs.
    pub running: bool,
    /// Lifecycle; agrees with `running` as in [`GroupView::lifecycle`].
    pub lifecycle: GroupLifecycle,
    /// Last position with every earlier record acked: live while running,
    /// otherwise from the store.
    pub committed_cursor: LogicalCursor,
    /// Last position read from the source. `null` when not running.
    pub fetched_cursor: LogicalCursor,
    /// Records in the buffer.
    pub buffer_records: u64,
    /// Payload bytes in the buffer.
    pub buffer_bytes: u64,
    /// Records assigned and not yet acked.
    pub inflight_records: u64,
    /// Joined consumers.
    pub consumers: Vec<String>,
    /// Records read from the source in this process.
    pub records_fetched: u64,
    /// Records assigned in this process.
    pub records_delivered: u64,
    /// Records acked in this process.
    pub records_acked: u64,
    /// Records delivered again in this process.
    pub records_replayed: u64,
    /// Payload bytes read in this process.
    pub bytes: u64,
    /// Buffer plus in-flight records: fetched and not yet committed.
    pub checkpoint_lag: u64,
    /// Restarts after a failure in this process.
    pub restarts: u64,
    /// Consumer streams that left or dropped in this process.
    pub consumer_disconnects: u64,
    /// Failed source reads in this process.
    pub adapter_errors: u64,
    /// Why the group last stopped in this process: `paused`, `drained`,
    /// `shutdown`, `task aborted`, `task panicked`, or a source error.
    pub last_stop_reason: Option<String>,
    /// True after the supervisor restarted the group in this process.
    pub recovered: bool,
    /// Durable quarantine row count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine_count: Option<u64>,
    /// Latest reconcile epoch id when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile_epoch_id: Option<u64>,
    /// Rediscoveries in the latest epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile_rediscovered: Option<u64>,
    /// Cumulative rows that appeared in a watched band after its baseline count.
    /// Deletes in that band can hide inserts. Bands older than `late_watch_epochs` are not counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_beyond_window: Option<u64>,
    /// Watched bands dropped after `late_watch_epochs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped_bands: Option<u64>,
    /// Identity ledger size.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger_entries: Option<u64>,
    /// `active` or `quota_exhausted` when a reconcile epoch exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile_state: Option<String>,
    /// Ledger identities a reconcile page walked past and did not return.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_missing: Option<u64>,
    /// True while a finite group is running and nobody has joined.
    #[serde(default)]
    pub waiting_for_consumer: bool,
    /// Fetched records per second over 5 seconds. Not durable; zero after a restart.
    #[serde(default)]
    pub fetched_per_sec_5: f64,
    /// Fetched records per second over 60 seconds.
    #[serde(default)]
    pub fetched_per_sec_60: f64,
    /// Delivered records per second over 5 seconds.
    #[serde(default)]
    pub delivered_per_sec_5: f64,
    /// Delivered records per second over 60 seconds.
    #[serde(default)]
    pub delivered_per_sec_60: f64,
    /// Acked records per second over 5 seconds.
    #[serde(default)]
    pub acked_per_sec_5: f64,
    /// Acked records per second over 60 seconds.
    #[serde(default)]
    pub acked_per_sec_60: f64,
    /// Class of the most recent adapter error in this process.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_class: Option<String>,
    /// Unix milliseconds of that error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_at_ms: Option<u64>,
    /// Redacted message, at most 200 characters. No connection string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_message: Option<String>,
    /// Estimate of records between the committed cursor and a sealed finite
    /// boundary. Absent for every other mode. The runtime publishes it; a
    /// diagnostics poll does not count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_left: Option<u64>,
    /// When `rows_left` was published, unix milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows_left_at_ms: Option<u64>,
}

/// `GET /v1/groups/{id}/quarantine`.
///
/// ```json
/// {"group_id": "orders", "entries": [{"identity": [{"I64": 42}], "reason": "poison_nack", "attempts": 1, "quarantined_at_ms": 1700000000000, "history": [{"attempt_id": 7, "outcome": "poison", "at_ms": 1700000000000, "reason": "poison"}]}]}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuarantineListView {
    /// Group id.
    pub group_id: String,
    /// Quarantine rows.
    pub entries: Vec<crate::core::QuarantineEntry>,
    /// Opaque key to pass as `after` for the next page. Absent when this
    /// response is the unpaged list or the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// `POST /v1/groups/{id}/quarantine/redrive`.
///
/// `identity` is an ordering value. A Postgres `int8` key is
/// `[{"I64":42}]`, not `[{"U64":42}]`. Malformed JSON is HTTP 400. A missing
/// row returns `redriven: false`.
///
/// ```json
/// {"identity": [{"I64": 42}], "dry_run": false}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedriveRequest {
    /// Record key. An ordering value, for example `[{"I64":42}]`.
    pub identity: serde_json::Value,
    /// When true, report whether the identity is quarantined and change nothing.
    #[serde(default)]
    pub dry_run: bool,
}

/// Result of a redrive.
///
/// ```json
/// {"group_id": "orders", "identity": [{"I64": 42}], "redriven": true}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedriveView {
    /// Group id.
    pub group_id: String,
    /// Identity that was redriven.
    pub identity: crate::core::OrderingValue,
    /// False when the identity was not in quarantine (idempotent no-op).
    pub redriven: bool,
}

/// `POST /v1/groups/{id}/reconcile` — start or continue a reconcile scan.
///
/// HTTP 400 when the group is not reconciled. HTTP 409 when a live scan is
/// requested and the group is stopped. `dry_run` reports the epoch and does
/// not queue a tick.
///
/// ```json
/// {"dry_run": false}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileRequest {
    /// When true, only report current epoch without scheduling a tick.
    #[serde(default)]
    pub dry_run: bool,
}

/// Reconcile status / initiate response.
///
/// `queued` matches `tick_requested`: the scan waits for the fetch slot.
///
/// ```json
/// {"group_id": "orders", "tick_requested": true, "queued": true}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileView {
    /// Group id.
    pub group_id: String,
    /// Whether a tick was requested.
    pub tick_requested: bool,
    /// True when the scan was queued for the fetch slot. The scan may still be running.
    #[serde(default)]
    pub queued: bool,
    /// Current epoch, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<crate::core::ReconcileEpoch>,
}

/// `POST /v1/store/backup`.
///
/// ```json
/// {"path": "/var/backups/diavasi/meta-2026-09-27.redb"}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupRequest {
    /// Absolute path on the server for the copy. It must not exist.
    pub path: String,
}

/// What a backup wrote.
///
/// ```json
/// {"path": "/var/backups/diavasi/meta-2026-09-27.redb", "connections": 2, "groups": 5}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupView {
    /// Where the copy was written.
    pub path: String,
    /// Connections copied.
    pub connections: usize,
    /// Groups copied, each with its checkpoint.
    pub groups: usize,
}

/// One group on `GET /v1/groups/summary`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupSummaryRow {
    /// Group id.
    pub group_id: String,
    /// Adapter kind: `synthetic`, `postgres`, `s3`, `file`, and the others.
    pub kind: String,
    /// Connection this group reads. Absent for a synthetic group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_id: Option<String>,
    /// Consumption mode, when the group has a run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Guarantee provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<String>,
    /// Lifecycle.
    pub lifecycle: GroupLifecycle,
    /// Run outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_outcome: Option<crate::core::RunOutcome>,
    /// Finite group with nobody joined.
    pub waiting_for_consumer: bool,
    /// Joined consumers.
    pub consumer_count: u64,
    /// Records in the buffer.
    pub buffered: u64,
    /// Records assigned and not yet acked.
    pub inflight: u64,
    /// Ack rate over 5 seconds.
    pub ack_per_sec: f64,
    /// Delivered records per second over 5 seconds.
    pub delivered_per_sec: f64,
    /// Buffer plus in-flight records.
    pub checkpoint_lag: u64,
    /// Durable quarantine rows.
    pub quarantine_count: u64,
    /// Age of the last adapter error, milliseconds, when one exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_age_ms: Option<u64>,
    /// Failed, waiting, quarantined, or a last error in the last 10 minutes.
    pub attention: bool,
    /// Badge sentence. Same function the console and the TUI use.
    pub state: String,
}

/// `GET /v1/summary/groups`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupSummaryView {
    /// Rows in this page, attention first, then name.
    pub groups: Vec<GroupSummaryRow>,
    /// Opaque group id to pass as `after`. Absent on the last page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    /// Matching groups whose lifecycle is running, counted before paging.
    pub running: u64,
    /// Groups matching the filter, before paging.
    pub total: u64,
    /// Sum of each matching group's 5-second delivered rate, before paging.
    pub delivered_per_sec: f64,
    /// Sum of ack rates across every matching group.
    pub acked_per_sec: f64,
    /// Sum of checkpoint lag across every matching group.
    pub checkpoint_lag: u64,
    /// Sum of quarantine counts across every matching group.
    pub quarantined: u64,
}

/// One current metric sample for a group.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricSampleView {
    /// Prometheus name.
    pub name: String,
    /// Label names and values, group id included.
    pub labels: Vec<(String, String)>,
    /// Current value.
    pub value: f64,
}

/// `GET /v1/groups/{id}/metrics`. Current samples only. At most 200 series.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupMetricsView {
    /// Group id.
    pub group_id: String,
    /// Samples whose labels include this group.
    pub samples: Vec<MetricSampleView>,
}

/// `GET /v1/groups/{id}/reconcile/history`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileHistoryView {
    /// Group id.
    pub group_id: String,
    /// Oldest first.
    pub epochs: Vec<crate::core::ReconcileEpochSummary>,
    /// Opaque epoch key for the next page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// `GET /v1/groups/{id}/redrive`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedriveAuditView {
    /// Group id.
    pub group_id: String,
    /// Oldest first.
    pub entries: Vec<crate::core::RedriveAuditEntry>,
    /// Opaque key for the next page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// The body of every error response.
///
/// ```json
/// {"error": "group is running; pause it before delete: orders"}
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    /// What went wrong.
    pub error: String,
}

/// Badge shown for a group. First match wins.
///
/// `Aborted` and `Finishing` are not in the original screen list. `Finishing`
/// is an exhausted run that still has work in flight. `Starting` and
/// `Recovering` are Running.
pub fn operator_state(
    lifecycle: GroupLifecycle,
    outcome: Option<crate::core::RunOutcome>,
    waiting_for_consumer: bool,
) -> &'static str {
    use crate::core::RunOutcome;
    if lifecycle == GroupLifecycle::Failed || outcome == Some(RunOutcome::Failed) {
        return "Failed";
    }
    if outcome == Some(RunOutcome::Aborted) {
        return "Aborted";
    }
    if waiting_for_consumer {
        return "Waiting for consumer";
    }
    if outcome == Some(RunOutcome::Paused) {
        return "Paused";
    }
    if lifecycle == GroupLifecycle::Draining {
        return "Draining";
    }
    if outcome == Some(RunOutcome::Completed) {
        return "Completed";
    }
    if outcome == Some(RunOutcome::CompletedWithExceptions) {
        return "Completed with exceptions";
    }
    if outcome == Some(RunOutcome::Exhausted) {
        return "Finishing";
    }
    if lifecycle == GroupLifecycle::Stopped {
        return "Stopped";
    }
    "Running"
}

/// Cursor text shared by the console and the TUI. Null is a dash.
pub fn cursor_text(value: &serde_json::Value) -> String {
    if value.is_null() {
        "-".into()
    } else {
        value.to_string()
    }
}

/// Longest group, connection, or consumer id.
pub const MAX_ID_LEN: usize = 128;
/// Shortest batch timeout. A shorter one requeues batches faster than a
/// consumer can ack them.
pub const MIN_BATCH_TIMEOUT_MS: u64 = 100;

/// Ids appear in URL paths and metric labels: 1 to [`MAX_ID_LEN`] characters
/// from `A-Z a-z 0-9 . _ - :`.
pub fn check_id(what: &str, id: &str) -> Result<(), String> {
    let valid = !id.is_empty()
        && id.len() <= MAX_ID_LEN
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':'));
    if valid {
        Ok(())
    } else {
        Err(format!(
            "{what} must be 1 to {MAX_ID_LEN} characters from A-Z a-z 0-9 . _ - :"
        ))
    }
}

/// Validate a create request and build the group configuration. The error
/// text is returned to the caller with HTTP 400.
pub fn group_config_from_create(req: &GroupCreateRequest) -> Result<GroupConfig, String> {
    check_id("group id", &req.group_id)?;
    let group_id = crate::core::GroupId::new(req.group_id.clone()).map_err(|e| e.to_string())?;
    if req.batch_max_records == 0 {
        return Err("batch_max_records must be non-zero".into());
    }
    if req.max_buffer_records == 0 {
        return Err("max_buffer_records must be non-zero".into());
    }
    if req.max_buffer_bytes == 0 {
        return Err("max_buffer_bytes must be non-zero".into());
    }
    if req.batch_max_records > req.max_buffer_records {
        return Err("batch_max_records must not exceed max_buffer_records".into());
    }
    if req.batch_timeout_ms < MIN_BATCH_TIMEOUT_MS {
        return Err(format!(
            "batch_timeout_ms must be at least {MIN_BATCH_TIMEOUT_MS}"
        ));
    }
    Ok(GroupConfig {
        group_id,
        total_records: req.total_records,
        payload_size: req.payload_size,
        max_buffer_records: req.max_buffer_records,
        max_buffer_bytes: req.max_buffer_bytes,
        batch_max_records: req.batch_max_records,
        batch_timeout: std::time::Duration::from_millis(req.batch_timeout_ms),
    })
}

#[cfg(test)]
mod tests {
    use super::operator_state;
    use crate::core::{GroupLifecycle, RunOutcome};

    fn spec(lifecycle: GroupLifecycle, outcome: Option<RunOutcome>, waiting: bool) -> &'static str {
        if lifecycle == GroupLifecycle::Failed || outcome == Some(RunOutcome::Failed) {
            return "Failed";
        }
        if outcome == Some(RunOutcome::Aborted) {
            return "Aborted";
        }
        if waiting {
            return "Waiting for consumer";
        }
        if outcome == Some(RunOutcome::Paused) {
            return "Paused";
        }
        if lifecycle == GroupLifecycle::Draining {
            return "Draining";
        }
        if outcome == Some(RunOutcome::Completed) {
            return "Completed";
        }
        if outcome == Some(RunOutcome::CompletedWithExceptions) {
            return "Completed with exceptions";
        }
        if outcome == Some(RunOutcome::Exhausted) {
            return "Finishing";
        }
        if lifecycle == GroupLifecycle::Stopped {
            return "Stopped";
        }
        "Running"
    }

    #[test]
    fn every_lifecycle_and_outcome_has_one_badge() {
        let lives = [
            GroupLifecycle::Stopped,
            GroupLifecycle::Starting,
            GroupLifecycle::Running,
            GroupLifecycle::Draining,
            GroupLifecycle::Failed,
            GroupLifecycle::Recovering,
        ];
        let outcomes = [
            RunOutcome::Active,
            RunOutcome::Paused,
            RunOutcome::Exhausted,
            RunOutcome::Completed,
            RunOutcome::CompletedWithExceptions,
            RunOutcome::Failed,
            RunOutcome::Aborted,
        ];
        for life in lives {
            for outcome in outcomes {
                for waiting in [false, true] {
                    assert_eq!(
                        operator_state(life, Some(outcome), waiting),
                        spec(life, Some(outcome), waiting),
                        "{life:?} {outcome:?} waiting={waiting}"
                    );
                }
            }
            assert_eq!(operator_state(life, None, false), spec(life, None, false));
        }
    }
}
