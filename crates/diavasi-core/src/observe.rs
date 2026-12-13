//! Prometheus metrics and log setup.
//!
//! Counters move when a fetch, delivery, ack, replay, restart, disconnect, or
//! adapter error happens. Buffer and in-flight gauges are filled at scrape time
//! from live group handles, so a stopped group does not keep a stale series.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder,
};

const LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

/// Prometheus name, labels, and value for one series.
pub type MetricSample = (String, Vec<(String, String)>, f64);

/// One running group's gauge values, collected when `/metrics` is scraped.
#[derive(Debug, Clone)]
pub struct GaugeSample {
    /// The group.
    pub group_id: String,
    /// Records in the buffer.
    pub buffer_records: u64,
    /// Payload bytes in the buffer.
    pub buffer_bytes: u64,
    /// Records assigned and not yet acked.
    pub inflight_records: u64,
    /// Buffer plus in-flight records: fetched and not yet committed.
    pub checkpoint_lag: u64,
    /// Joined consumers.
    pub consumer_count: u64,
}

/// Counter values for one group, for the diagnostics view.
#[derive(Debug, Clone, Copy, Default)]
pub struct CounterSnapshot {
    /// Records read from the source.
    pub records_fetched: u64,
    /// Records assigned to consumers.
    pub records_delivered: u64,
    /// Records acked.
    pub records_acked: u64,
    /// Records returned to the buffer for another delivery.
    pub records_replayed: u64,
    /// Payload bytes read from the source.
    pub bytes: u64,
    /// Successful restarts after a failure.
    pub restarts: u64,
    /// Consumer streams that left or dropped.
    pub consumer_disconnects: u64,
    /// Source reads that failed.
    pub adapter_errors: u64,
}

/// The process's metrics registry. Cloning shares it. `docs/observability.md`
/// lists every metric.
///
/// ```
/// use std::time::Duration;
/// use diavasi::observe::Observe;
/// let observe = Observe::new();
/// observe.record_fetch("orders", "postgres", 200, 12_800, Duration::from_millis(3));
/// assert_eq!(observe.counters("orders", "postgres").records_fetched, 200);
/// assert!(observe.render(1, &[]).contains("diavasi_group_records_fetched_total"));
/// ```
#[derive(Clone)]
pub struct Observe {
    inner: Arc<Inner>,
    book: Arc<Mutex<crate::samples::OperatorBook>>,
    /// Group and adapter pairs that have recorded a counter, so the sampler
    /// knows what to read. Dropped in [`Self::forget_group`].
    seen: Arc<Mutex<Vec<(String, String)>>>,
}

struct Inner {
    registry: Registry,
    groups_running: IntGauge,
    fetched: IntCounterVec,
    delivered: IntCounterVec,
    acked: IntCounterVec,
    replayed: IntCounterVec,
    bytes: IntCounterVec,
    buffer_records: IntGaugeVec,
    buffer_bytes: IntGaugeVec,
    inflight_records: IntGaugeVec,
    checkpoint_lag: IntGaugeVec,
    consumer_count: IntGaugeVec,
    fetch_latency: HistogramVec,
    ack_latency: HistogramVec,
    checkpoint_latency: HistogramVec,
    restarts: IntCounterVec,
    recovery_failures: IntCounterVec,
    stale_acks: IntCounterVec,
    rediscoveries: IntCounterVec,
    late_beyond_window: IntCounterVec,
    quota_exhausted: IntCounterVec,
    quarantine_entries: IntGaugeVec,
    reconcile_lag: IntGaugeVec,
    reconcile_scans: IntCounterVec,
    retries: IntCounterVec,
    lease_expiries: IntCounterVec,
    stale_attempts: IntCounterVec,
    ledger_entries: IntGaugeVec,
    late_band_delta: IntCounterVec,
    contract_failures: IntCounterVec,
    contract_validation_failures: IntCounterVec,
    run_completions: IntCounterVec,
    disconnects: IntCounterVec,
    adapter_errors: IntCounterVec,
    object_errors: IntCounterVec,
    object_list_calls: IntCounterVec,
    object_listed_keys: IntCounterVec,
    object_metadata_bytes: IntCounterVec,
    object_scan_progress: IntGaugeVec,
    scrape: Mutex<()>,
}

/// A closed set of object and file source error labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectErrorClass {
    /// A list or walk call failed.
    List,
    /// A body read failed.
    Get,
    /// A metadata read failed.
    Head,
    /// The manifest or object metadata broke the contract.
    GetMeta,
    /// The object or path is gone.
    Missing,
    /// A pinned version or digest did not match.
    VersionMismatch,
    /// The store asked the caller to slow down.
    Throttle,
    /// A walk skipped a symlink.
    SkippedSymlink,
    /// A walk skipped a non-regular file.
    SkippedSpecial,
    /// A walk skipped a name that is not UTF-8.
    SkippedName,
}

impl ObjectErrorClass {
    /// Prometheus `class` label.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::List => "list",
            Self::Get => "get",
            Self::Head => "head",
            Self::GetMeta => "get_meta",
            Self::Missing => "missing",
            Self::VersionMismatch => "version_mismatch",
            Self::Throttle => "throttle",
            Self::SkippedSymlink => "skipped_symlink",
            Self::SkippedSpecial => "skipped_special",
            Self::SkippedName => "skipped_name",
        }
    }

    /// The operation a transient failure was performing.
    pub fn from_operation(op: &str) -> Self {
        match op {
            "head" => Self::Head,
            "get" => Self::Get,
            _ => Self::List,
        }
    }

    fn all() -> [Self; 10] {
        [
            Self::List,
            Self::Get,
            Self::Head,
            Self::GetMeta,
            Self::Missing,
            Self::VersionMismatch,
            Self::Throttle,
            Self::SkippedSymlink,
            Self::SkippedSpecial,
            Self::SkippedName,
        ]
    }
}

/// Counters for object and file sources. Cloning shares the process registry.
#[derive(Clone)]
pub struct ObjectMetrics {
    errors: IntCounterVec,
    list_calls: IntCounterVec,
    listed_keys: IntCounterVec,
    metadata_bytes: IntCounterVec,
    scan_progress: IntGaugeVec,
}

impl ObjectMetrics {
    /// Count one source error.
    pub fn record_error(&self, group: &str, adapter: &str, class: ObjectErrorClass) {
        self.errors
            .with_label_values(&[group, adapter, class.as_str()])
            .inc();
    }

    /// Count one list or walk call.
    ///
    /// `keys` is the number of entries in this page. `metadata_bytes` is the
    /// byte length of those keys (object keys or relative paths), not object
    /// bodies. The S3 and file adapters count the same thing.
    pub fn record_list(&self, group: &str, adapter: &str, keys: u64, metadata_bytes: u64) {
        self.list_calls.with_label_values(&[group, adapter]).inc();
        self.listed_keys
            .with_label_values(&[group, adapter])
            .inc_by(keys);
        self.metadata_bytes
            .with_label_values(&[group, adapter])
            .inc_by(metadata_bytes);
    }

    /// Entries emitted so far in the current scan, not the size of the last page.
    ///
    /// A new scan (no cursor) starts at zero. Later pages add to that total.
    pub fn set_scan_progress(&self, group: &str, adapter: &str, n: u64) {
        self.scan_progress
            .with_label_values(&[group, adapter])
            .set(i64::try_from(n).unwrap_or(i64::MAX));
    }
}

impl Observe {
    /// A registry with every metric registered and no series.
    pub fn new() -> Self {
        let registry = Registry::new();
        let groups_running = gauge("diavasi_groups_running", "Group runtimes currently running");
        let fetched = counter_vec(
            "diavasi_group_records_fetched_total",
            "Records read from the source into a group",
            &["group_id", "adapter"],
        );
        let delivered = counter_vec(
            "diavasi_group_records_delivered_total",
            "Records assigned to a consumer",
            &["group_id", "adapter"],
        );
        let acked = counter_vec(
            "diavasi_group_records_acked_total",
            "Records acknowledged by a consumer",
            &["group_id", "adapter"],
        );
        let replayed = counter_vec(
            "diavasi_group_records_replayed_total",
            "Records returned to the buffer for another delivery",
            &["group_id", "adapter"],
        );
        let bytes = counter_vec(
            "diavasi_group_bytes_total",
            "Payload bytes read from the source into a group",
            &["group_id", "adapter"],
        );
        let buffer_records = gauge_vec(
            "diavasi_group_buffer_records",
            "Records waiting in the group buffer",
            &["group_id"],
        );
        let buffer_bytes = gauge_vec(
            "diavasi_group_buffer_bytes",
            "Payload bytes waiting in the group buffer",
            &["group_id"],
        );
        let inflight_records = gauge_vec(
            "diavasi_group_inflight_records",
            "Records assigned and not yet acknowledged",
            &["group_id"],
        );
        let checkpoint_lag = gauge_vec(
            "diavasi_group_checkpoint_lag",
            "Records fetched and not yet committed (buffer plus in flight)",
            &["group_id"],
        );
        let consumer_count = gauge_vec(
            "diavasi_consumer_count",
            "Consumers joined to the group",
            &["group_id"],
        );
        let fetch_latency = histogram_vec(
            "diavasi_group_fetch_latency_seconds",
            "Time to read one fetch from the source",
            &["group_id", "adapter"],
        );
        let ack_latency = histogram_vec(
            "diavasi_group_ack_latency_seconds",
            "Time to apply an acknowledgement",
            &["group_id", "adapter"],
        );
        let checkpoint_latency = histogram_vec(
            "diavasi_checkpoint_write_latency_seconds",
            "Time to persist a committed cursor",
            &["group_id"],
        );
        let restarts = counter_vec(
            "diavasi_group_restarts_total",
            "Unexpected group-task exits that the supervisor respawned",
            &["group_id"],
        );
        let recovery_failures = counter_vec(
            "diavasi_group_recovery_failures_total",
            "Restarts of a failed group that could not open its source",
            &["group_id"],
        );
        let stale_acks = counter_vec(
            "diavasi_group_stale_acks_total",
            "Acks for batches no longer in flight, usually timed out and redelivered",
            &["group_id"],
        );
        let contract_failures = counter_vec(
            "diavasi_group_contract_failures_total",
            "Groups stopped because the source data broke its contract",
            &["group_id"],
        );
        let contract_validation_failures = counter_vec(
            "diavasi_contract_validation_failures_total",
            "Create/open requests rejected for unsupported consumption contracts",
            &["kind", "mode"],
        );
        let run_completions = counter_vec(
            "diavasi_group_run_completions_total",
            "Finite runs that reached a terminal run outcome",
            &["outcome"],
        );
        let disconnects = counter_vec(
            "diavasi_consumer_disconnects_total",
            "Consumer sessions that left or dropped",
            &["group_id"],
        );
        let adapter_errors = counter_vec(
            "diavasi_adapter_errors_total",
            "Source reads that failed",
            &["group_id", "adapter"],
        );
        let object_errors = counter_vec(
            "diavasi_object_source_errors_total",
            "Object and file source errors by class",
            &["group_id", "adapter", "class"],
        );
        let object_list_calls = counter_vec(
            "diavasi_object_list_calls_total",
            "List or walk calls issued by an object or file source",
            &["group_id", "adapter"],
        );
        let object_listed_keys = counter_vec(
            "diavasi_object_listed_keys_total",
            "Keys or paths returned by a list or walk",
            &["group_id", "adapter"],
        );
        let object_metadata_bytes = counter_vec(
            "diavasi_object_metadata_bytes_total",
            "Key or path bytes of listed entries; object bodies are not copied",
            &["group_id", "adapter"],
        );
        let object_scan_progress = gauge_vec(
            "diavasi_object_scan_progress",
            "Entries emitted so far in the current object or file scan",
            &["group_id", "adapter"],
        );
        let rediscoveries = counter_vec(
            "diavasi_group_rediscoveries_total",
            "Identities rediscovered by reconcile lookback and scheduled for delivery",
            &["group_id", "adapter"],
        );
        let late_beyond_window = counter_vec(
            "diavasi_group_late_beyond_window_total",
            "Source keys reported outside the configured reconcile lookback window",
            &["group_id"],
        );
        let quota_exhausted = counter_vec(
            "diavasi_group_ledger_quota_exhausted_total",
            "Times a group reached its reconcile ledger quota",
            &["group_id"],
        );
        let reconcile_lag = gauge_vec(
            "diavasi_group_reconcile_lag",
            "Keys the frontier has moved past the last completed reconcile window",
            &["group_id", "adapter"],
        );
        let reconcile_scans = counter_vec(
            "diavasi_group_reconcile_scans_total",
            "Reconcile pages applied",
            &["group_id", "adapter"],
        );
        let retries = counter_vec(
            "diavasi_group_retries_total",
            "Batches requeued after a nack or a lease timeout",
            &["group_id", "adapter"],
        );
        let lease_expiries = counter_vec(
            "diavasi_group_lease_expiries_total",
            "Leases that exhausted max_delivery_attempts",
            &["group_id", "adapter"],
        );
        let stale_attempts = counter_vec(
            "diavasi_group_stale_attempts_total",
            "Nacks and lease renewals whose attempt id did not match",
            &["group_id", "adapter"],
        );
        let ledger_entries = gauge_vec(
            "diavasi_group_ledger_entries",
            "Identity ledger rows for a group",
            &["group_id", "adapter"],
        );
        let late_band_delta = counter_vec(
            "diavasi_group_late_band_delta_total",
            "Rows that appeared in a watched band after its baseline count",
            &["group_id", "adapter"],
        );
        let quarantine_entries = gauge_vec(
            "diavasi_group_quarantine_entries",
            "Durable quarantine rows for a group",
            &["group_id"],
        );

        for metric in [
            groups_running.clone().boxed(),
            fetched.clone().boxed(),
            delivered.clone().boxed(),
            acked.clone().boxed(),
            replayed.clone().boxed(),
            bytes.clone().boxed(),
            buffer_records.clone().boxed(),
            buffer_bytes.clone().boxed(),
            inflight_records.clone().boxed(),
            checkpoint_lag.clone().boxed(),
            consumer_count.clone().boxed(),
            fetch_latency.clone().boxed(),
            ack_latency.clone().boxed(),
            checkpoint_latency.clone().boxed(),
            restarts.clone().boxed(),
            recovery_failures.clone().boxed(),
            stale_acks.clone().boxed(),
            rediscoveries.clone().boxed(),
            late_beyond_window.clone().boxed(),
            quota_exhausted.clone().boxed(),
            quarantine_entries.clone().boxed(),
            reconcile_lag.clone().boxed(),
            reconcile_scans.clone().boxed(),
            retries.clone().boxed(),
            lease_expiries.clone().boxed(),
            stale_attempts.clone().boxed(),
            ledger_entries.clone().boxed(),
            late_band_delta.clone().boxed(),
            contract_failures.clone().boxed(),
            contract_validation_failures.clone().boxed(),
            run_completions.clone().boxed(),
            disconnects.clone().boxed(),
            adapter_errors.clone().boxed(),
            object_errors.clone().boxed(),
            object_list_calls.clone().boxed(),
            object_listed_keys.clone().boxed(),
            object_metadata_bytes.clone().boxed(),
            object_scan_progress.clone().boxed(),
        ] {
            registry.register(metric).expect("metric names are unique");
        }

        Self {
            inner: Arc::new(Inner {
                registry,
                groups_running,
                fetched,
                delivered,
                acked,
                replayed,
                bytes,
                buffer_records,
                buffer_bytes,
                inflight_records,
                checkpoint_lag,
                consumer_count,
                fetch_latency,
                ack_latency,
                checkpoint_latency,
                restarts,
                recovery_failures,
                stale_acks,
                rediscoveries,
                late_beyond_window,
                quota_exhausted,
                quarantine_entries,
                reconcile_lag,
                reconcile_scans,
                retries,
                lease_expiries,
                stale_attempts,
                ledger_entries,
                late_band_delta,
                contract_failures,
                contract_validation_failures,
                run_completions,
                disconnects,
                adapter_errors,
                object_errors,
                object_list_calls,
                object_listed_keys,
                object_metadata_bytes,
                object_scan_progress,
                scrape: Mutex::new(()),
            }),
            book: Arc::new(Mutex::new(crate::samples::OperatorBook::default())),
            seen: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Remember a group so the 1 Hz sampler reads it. The runtime calls this
    /// when the group starts. The fetch, deliver, and ack paths do not.
    pub fn register_group(&self, group: &str, adapter: &str) {
        self.remember(group, adapter);
    }

    /// Samples whose `group_id` label equals `group_id`, from the registry.
    /// Label values are not parsed out of the text encoding, so a comma or a
    /// quote in a value stays intact. At most `limit` samples.
    pub fn group_samples(&self, group_id: &str, limit: usize) -> Vec<MetricSample> {
        let mut samples = Vec::new();
        for family in self.inner.registry.gather() {
            let name = family.get_name();
            for metric in family.get_metric() {
                let labels: Vec<(String, String)> = metric
                    .get_label()
                    .iter()
                    .map(|label| (label.get_name().to_string(), label.get_value().to_string()))
                    .collect();
                if !labels
                    .iter()
                    .any(|(key, value)| key == "group_id" && value == group_id)
                {
                    continue;
                }
                let value = match family.get_field_type() {
                    prometheus::proto::MetricType::COUNTER => metric.get_counter().get_value(),
                    prometheus::proto::MetricType::GAUGE => metric.get_gauge().get_value(),
                    prometheus::proto::MetricType::HISTOGRAM => {
                        metric.get_histogram().get_sample_count() as f64
                    }
                    _ => continue,
                };
                samples.push((name.to_string(), labels, value));
                if samples.len() >= limit {
                    return samples;
                }
            }
        }
        samples
    }

    fn remember(&self, group: &str, adapter: &str) {
        let mut seen = self.seen.lock().unwrap_or_else(|err| err.into_inner());
        let pair = (group.to_string(), adapter.to_string());
        if !seen.contains(&pair) {
            seen.push(pair);
        }
    }

    /// Read current counters into the rate rings. The sampler calls this once
    /// a second. Tests call it with a chosen timestamp. Rates are not durable:
    /// a new process starts at zero.
    pub fn sample_rates(&self, now_ms: u64) {
        let seen = self
            .seen
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        let mut book = self.book.lock().unwrap_or_else(|err| err.into_inner());
        for (group, adapter) in seen {
            let counters = self.counters(&group, &adapter);
            book.sample(
                &group,
                now_ms,
                counters.records_fetched,
                counters.records_delivered,
                counters.records_acked,
            );
        }
    }

    /// Rates for one group. Zeros when the ring has fewer than two samples.
    pub fn rates(&self, group: &str, now_ms: u64) -> crate::Rates {
        self.book
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .rates(group, now_ms)
    }

    /// Record a source failure with its class and a redacted message.
    pub fn note_source_error(
        &self,
        group: &str,
        adapter: &str,
        err: &crate::core::SourceError,
        at_ms: u64,
    ) {
        self.record_adapter_error(group, adapter);
        self.book
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .note_error(
                group,
                crate::samples::source_error_class(err),
                at_ms,
                &err.to_string(),
            );
    }

    /// The last adapter error this process recorded for the group.
    pub fn last_error(&self, group: &str) -> Option<crate::LastError> {
        self.book
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .last_error(group)
    }

    /// Publish the runtime's rows-left estimate. Diagnostics only reads it.
    pub fn set_rows_left(&self, group: &str, at_ms: u64, value: Option<u64>) {
        self.book
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .set_rows_left(group, at_ms, value);
    }

    /// The cached rows-left estimate, with the time it was published.
    pub fn rows_left(&self, group: &str) -> Option<crate::RowsLeftSample> {
        self.book
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .rows_left(group)
    }

    /// Handle the object and file adapters use. Label sets are fixed:
    /// `group_id`, `adapter`, and for errors a `class` of `list`, `get_meta`,
    /// `missing`, `version_mismatch`, or `throttle`. Object keys are not labels.
    pub fn object_metrics(&self) -> ObjectMetrics {
        ObjectMetrics {
            errors: self.inner.object_errors.clone(),
            list_calls: self.inner.object_list_calls.clone(),
            listed_keys: self.inner.object_listed_keys.clone(),
            metadata_bytes: self.inner.object_metadata_bytes.clone(),
            scan_progress: self.inner.object_scan_progress.clone(),
        }
    }

    /// A source read returned `records` records of `bytes` payload bytes in `latency`.
    pub fn record_fetch(
        &self,
        group: &str,
        adapter: &str,
        records: u64,
        bytes: u64,
        latency: Duration,
    ) {
        if records > 0 {
            self.inner
                .fetched
                .with_label_values(&[group, adapter])
                .inc_by(records);
        }
        if bytes > 0 {
            self.inner
                .bytes
                .with_label_values(&[group, adapter])
                .inc_by(bytes);
        }
        self.inner
            .fetch_latency
            .with_label_values(&[group, adapter])
            .observe(latency.as_secs_f64());
    }

    /// `records` records were assigned to a consumer.
    pub fn record_deliver(&self, group: &str, adapter: &str, records: u64) {
        if records > 0 {
            self.inner
                .delivered
                .with_label_values(&[group, adapter])
                .inc_by(records);
        }
    }

    /// `records` records were acked; applying the ack took `latency`.
    pub fn record_ack(&self, group: &str, adapter: &str, records: u64, latency: Duration) {
        if records > 0 {
            self.inner
                .acked
                .with_label_values(&[group, adapter])
                .inc_by(records);
        }
        self.inner
            .ack_latency
            .with_label_values(&[group, adapter])
            .observe(latency.as_secs_f64());
    }

    /// `records` records went back to the buffer for another delivery.
    pub fn record_replay(&self, group: &str, adapter: &str, records: u64) {
        if records > 0 {
            self.inner
                .replayed
                .with_label_values(&[group, adapter])
                .inc_by(records);
        }
    }

    /// A checkpoint write took `latency`.
    pub fn record_checkpoint(&self, group: &str, latency: Duration) {
        self.inner
            .checkpoint_latency
            .with_label_values(&[group])
            .observe(latency.as_secs_f64());
    }

    /// The supervisor restarted the group after a failure.
    pub fn record_restart(&self, group: &str) {
        self.inner.restarts.with_label_values(&[group]).inc();
    }

    /// A restart could not open the source.
    pub fn record_recovery_failure(&self, group: &str) {
        self.inner
            .recovery_failures
            .with_label_values(&[group])
            .inc();
    }

    /// An ack arrived for a batch no longer in flight.
    pub fn record_stale_ack(&self, group: &str) {
        self.inner.stale_acks.with_label_values(&[group]).inc();
    }

    /// Identities rediscovered by reconcile lookback and scheduled.
    pub fn record_rediscovery(&self, group: &str, adapter: &str, n: u64) {
        if n > 0 {
            self.inner
                .rediscoveries
                .with_label_values(&[group, adapter])
                .inc_by(n);
        }
    }

    /// Keys observed beyond the configured lookback window.
    pub fn record_late_beyond_window(&self, group: &str, n: u64) {
        if n > 0 {
            self.inner
                .late_beyond_window
                .with_label_values(&[group])
                .inc_by(n);
        }
    }

    /// A nack or renew named an attempt that is no longer current.
    pub fn record_stale_attempt(&self, group: &str, adapter: &str) {
        self.inner
            .stale_attempts
            .with_label_values(&[group, adapter])
            .inc();
    }

    /// One reconcile page was applied.
    pub fn record_reconcile_scan(&self, group: &str, adapter: &str) {
        self.inner
            .reconcile_scans
            .with_label_values(&[group, adapter])
            .inc();
    }

    /// Batches sent back for another delivery.
    pub fn record_retries(&self, group: &str, adapter: &str, n: u64) {
        if n > 0 {
            self.inner
                .retries
                .with_label_values(&[group, adapter])
                .inc_by(n);
        }
    }

    /// Leases that reached the attempt cap.
    pub fn record_lease_expiries(&self, group: &str, adapter: &str, n: u64) {
        if n > 0 {
            self.inner
                .lease_expiries
                .with_label_values(&[group, adapter])
                .inc_by(n);
        }
    }

    /// Frontier minus the last completed window high key, for a single integer key.
    pub fn set_reconcile_lag(&self, group: &str, adapter: &str, lag: u64) {
        self.inner
            .reconcile_lag
            .with_label_values(&[group, adapter])
            .set(lag as i64);
    }

    /// Identity ledger size.
    pub fn set_ledger_entries(&self, group: &str, adapter: &str, n: u64) {
        self.inner
            .ledger_entries
            .with_label_values(&[group, adapter])
            .set(n as i64);
    }

    /// Positive recount of a band that has left the window.
    pub fn record_late_band_delta(&self, group: &str, adapter: &str, n: u64) {
        if n > 0 {
            self.inner
                .late_band_delta
                .with_label_values(&[group, adapter])
                .inc_by(n);
        }
    }

    /// The ledger quota stopped further reconcile scheduling.
    pub fn record_quota_exhausted(&self, group: &str) {
        self.inner.quota_exhausted.with_label_values(&[group]).inc();
    }

    /// Update the quarantine gauge for a group.
    pub fn set_quarantine_entries(&self, group: &str, n: u64) {
        self.inner
            .quarantine_entries
            .with_label_values(&[group])
            .set(n as i64);
    }

    /// Count a consumer session that left or dropped. The consumer id is
    /// chosen by clients, so it is logged, not used as a label.
    pub fn record_disconnect(&self, group: &str) {
        self.inner.disconnects.with_label_values(&[group]).inc();
    }

    /// The group stopped because its source broke the contract.
    pub fn record_contract_failure(&self, group: &str) {
        self.inner
            .contract_failures
            .with_label_values(&[group])
            .inc();
    }

    /// A create/open request was rejected for contract reasons.
    pub fn record_contract_validation_failure(&self, kind: &str, mode: &str) {
        self.inner
            .contract_validation_failures
            .with_label_values(&[kind, mode])
            .inc();
    }

    /// A finite run reached a durable terminal outcome (`completed`, `exhausted`, …).
    pub fn record_run_completion(&self, outcome: &str) {
        self.inner
            .run_completions
            .with_label_values(&[outcome])
            .inc();
    }

    /// A source read failed.
    pub fn record_adapter_error(&self, group: &str, adapter: &str) {
        self.remember(group, adapter);
        self.inner
            .adapter_errors
            .with_label_values(&[group, adapter])
            .inc();
    }

    /// Counter values for one group. Reading does not create series.
    pub fn counters(&self, group: &str, adapter: &str) -> CounterSnapshot {
        let both = [("group_id", group), ("adapter", adapter)];
        let only_group = [("group_id", group)];
        CounterSnapshot {
            records_fetched: counter_value(&self.inner.fetched, &both),
            records_delivered: counter_value(&self.inner.delivered, &both),
            records_acked: counter_value(&self.inner.acked, &both),
            records_replayed: counter_value(&self.inner.replayed, &both),
            bytes: counter_value(&self.inner.bytes, &both),
            restarts: counter_value(&self.inner.restarts, &only_group),
            consumer_disconnects: counter_value(&self.inner.disconnects, &only_group),
            adapter_errors: counter_value(&self.inner.adapter_errors, &both),
        }
    }

    /// Remove every series of a deleted group.
    pub fn forget_group(&self, group: &str, adapter: &str) {
        let inner = &self.inner;
        for vec in [
            &inner.fetched,
            &inner.delivered,
            &inner.acked,
            &inner.replayed,
            &inner.bytes,
            &inner.adapter_errors,
        ] {
            let _ = vec.remove_label_values(&[group, adapter]);
        }
        for vec in [
            &inner.restarts,
            &inner.recovery_failures,
            &inner.stale_acks,
            &inner.contract_failures,
            &inner.disconnects,
        ] {
            let _ = vec.remove_label_values(&[group]);
        }
        for vec in [&inner.fetch_latency, &inner.ack_latency] {
            let _ = vec.remove_label_values(&[group, adapter]);
        }
        let _ = inner.checkpoint_latency.remove_label_values(&[group]);
        for vec in [
            &inner.reconcile_scans,
            &inner.retries,
            &inner.lease_expiries,
            &inner.stale_attempts,
            &inner.late_band_delta,
        ] {
            let _ = vec.remove_label_values(&[group, adapter]);
        }
        for vec in [&inner.reconcile_lag, &inner.ledger_entries] {
            let _ = vec.remove_label_values(&[group, adapter]);
        }
        let _ = inner.quarantine_entries.remove_label_values(&[group]);
        let _ = inner.quota_exhausted.remove_label_values(&[group]);
        for class in ObjectErrorClass::all() {
            let _ = inner
                .object_errors
                .remove_label_values(&[group, adapter, class.as_str()]);
        }
        for vec in [
            &inner.object_list_calls,
            &inner.object_listed_keys,
            &inner.object_metadata_bytes,
        ] {
            let _ = vec.remove_label_values(&[group, adapter]);
        }
        let _ = inner
            .object_scan_progress
            .remove_label_values(&[group, adapter]);
        self.seen
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .retain(|(seen_group, seen_adapter)| seen_group != group || seen_adapter != adapter);
        self.book
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .forget(group);
    }

    /// Replace gauge series with `samples` and encode the registry as Prometheus text.
    pub fn render(&self, running: usize, samples: &[GaugeSample]) -> String {
        let _scrape = self.inner.scrape.lock().expect("metrics scrape");
        self.inner.groups_running.set(running as i64);
        self.inner.buffer_records.reset();
        self.inner.buffer_bytes.reset();
        self.inner.inflight_records.reset();
        self.inner.checkpoint_lag.reset();
        self.inner.consumer_count.reset();
        for sample in samples {
            let group = sample.group_id.as_str();
            self.inner
                .buffer_records
                .with_label_values(&[group])
                .set(sample.buffer_records as i64);
            self.inner
                .buffer_bytes
                .with_label_values(&[group])
                .set(sample.buffer_bytes as i64);
            self.inner
                .inflight_records
                .with_label_values(&[group])
                .set(sample.inflight_records as i64);
            self.inner
                .checkpoint_lag
                .with_label_values(&[group])
                .set(sample.checkpoint_lag as i64);
            self.inner
                .consumer_count
                .with_label_values(&[group])
                .set(sample.consumer_count as i64);
        }
        let mut buf = Vec::new();
        TextEncoder::new()
            .encode(&self.inner.registry.gather(), &mut buf)
            .expect("prometheus text encode");
        String::from_utf8(buf).expect("prometheus text is utf-8")
    }
}

impl Default for Observe {
    fn default() -> Self {
        Self::new()
    }
}

/// Install the `diavasi serve` subscriber.
///
/// `DIAVASI_LOG_FORMAT=json` selects JSON lines. Any other value, including an
/// unset variable, selects the text formatter. `RUST_LOG` selects the filter
/// and defaults to `info`, which leaves debug spans off.
pub fn init_serve_tracing() {
    let filter =
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let format = std::env::var("DIAVASI_LOG_FORMAT").unwrap_or_else(|_| "text".into());
    match format.as_str() {
        "json" => {
            tracing_subscriber::fmt()
                .json()
                .with_env_filter(filter)
                .init();
        }
        "text" => {
            tracing_subscriber::fmt().with_env_filter(filter).init();
        }
        other => {
            eprintln!("DIAVASI_LOG_FORMAT={other} is unknown; using text");
            tracing_subscriber::fmt().with_env_filter(filter).init();
        }
    }
}

fn gauge(name: &str, help: &str) -> IntGauge {
    IntGauge::with_opts(Opts::new(name, help)).expect("gauge")
}

fn counter_vec(name: &str, help: &str, labels: &[&str]) -> IntCounterVec {
    IntCounterVec::new(Opts::new(name, help), labels).expect("counter")
}

fn gauge_vec(name: &str, help: &str, labels: &[&str]) -> IntGaugeVec {
    IntGaugeVec::new(Opts::new(name, help), labels).expect("gauge vec")
}

fn histogram_vec(name: &str, help: &str, labels: &[&str]) -> HistogramVec {
    HistogramVec::new(
        HistogramOpts::new(name, help).buckets(LATENCY_BUCKETS.to_vec()),
        labels,
    )
    .expect("histogram")
}

/// The value of the series whose labels equal `labels`, or 0. Unlike
/// `get_metric_with_label_values`, this never creates a series.
fn counter_value(counter: &IntCounterVec, labels: &[(&str, &str)]) -> u64 {
    use prometheus::core::Collector;

    counter
        .collect()
        .iter()
        .flat_map(|family| family.get_metric())
        .find(|metric| {
            labels.iter().all(|(name, value)| {
                metric
                    .get_label()
                    .iter()
                    .any(|pair| pair.get_name() == *name && pair.get_value() == *value)
            })
        })
        .map(|metric| metric.get_counter().get_value() as u64)
        .unwrap_or(0)
}

trait BoxedCollector {
    fn boxed(self) -> Box<dyn prometheus::core::Collector>;
}

impl<T> BoxedCollector for T
where
    T: prometheus::core::Collector + 'static,
{
    fn boxed(self) -> Box<dyn prometheus::core::Collector> {
        Box::new(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_samples_keep_a_comma_and_a_quote_in_the_label() {
        let observe = Observe::new();
        let id = "a,b\"c";
        observe.register_group(id, "synthetic");
        observe.record_fetch(id, "synthetic", 1, 1, Duration::from_millis(1));
        let samples = observe.group_samples(id, 200);
        assert!(
            samples.iter().any(|(_, labels, _)| {
                labels
                    .iter()
                    .any(|(key, value)| key == "group_id" && value == id)
            }),
            "{samples:?}"
        );
    }

    /// B24: reading counters for diagnostics must not create metric series.
    #[test]
    fn regress_b24_reading_counters_does_not_create_series() {
        let observe = Observe::new();
        let counters = observe.counters("ghost", "synthetic");
        assert_eq!(counters.records_fetched, 0);
        let text = observe.render(0, &[]);
        assert!(!text.contains("ghost"), "{text}");
    }

    /// B24: deleting a group removes its series.
    #[test]
    fn regress_b24_forget_group_removes_its_series() {
        let observe = Observe::new();
        observe.record_fetch("gone", "synthetic", 3, 30, Duration::from_millis(1));
        observe.record_restart("gone");
        assert!(observe.render(0, &[]).contains("gone"));
        let metrics = observe.object_metrics();
        metrics.record_error("gone", "s3", ObjectErrorClass::List);
        metrics.record_list("gone", "s3", 3, 12);
        metrics.set_scan_progress("gone", "s3", 3);
        assert!(
            observe
                .render(0, &[])
                .contains("diavasi_object_scan_progress")
        );
        observe.forget_group("gone", "synthetic");
        observe.forget_group("gone", "s3");
        let text = observe.render(0, &[]);
        assert!(!text.contains("gone"), "{text}");
    }

    /// B24: consumer ids are chosen by clients, so they must not become
    /// labels. `record_disconnect` no longer takes one.
    #[test]
    fn regress_b24_disconnects_do_not_label_consumer_ids() {
        let observe = Observe::new();
        observe.record_disconnect("g1");
        let text = observe.render(0, &[]);
        assert!(!text.contains("consumer_id"), "{text}");
        assert_eq!(observe.counters("g1", "synthetic").consumer_disconnects, 1);
    }

    /// Reconcile series are one per group and adapter. Quarantine and quota
    /// are one per group. None of them carry a consumer id.
    #[test]
    fn reconcile_metrics_are_bounded_by_group_and_adapter() {
        let observe = Observe::new();
        observe.record_reconcile_scan("g", "synthetic");
        observe.record_retries("g", "synthetic", 2);
        observe.record_lease_expiries("g", "synthetic", 1);
        observe.record_stale_attempt("g", "synthetic");
        observe.set_ledger_entries("g", "synthetic", 4);
        observe.set_reconcile_lag("g", "synthetic", 3);
        observe.record_late_band_delta("g", "synthetic", 1);
        observe.record_quota_exhausted("g");
        observe.set_quarantine_entries("g", 2);
        let text = observe.render(0, &[]);
        for name in [
            "diavasi_group_reconcile_scans_total",
            "diavasi_group_retries_total",
            "diavasi_group_lease_expiries_total",
            "diavasi_group_stale_attempts_total",
            "diavasi_group_ledger_entries",
            "diavasi_group_reconcile_lag",
            "diavasi_group_late_band_delta_total",
            "diavasi_group_ledger_quota_exhausted_total",
            "diavasi_group_quarantine_entries",
        ] {
            assert!(text.contains(name), "{name} missing:\n{text}");
        }
        assert!(text.contains("group_id=\"g\""));
        assert!(text.contains("adapter=\"synthetic\""));
        assert!(!text.contains("consumer_id"), "{text}");
        observe.forget_group("g", "synthetic");
        let text = observe.render(0, &[]);
        assert!(!text.contains("group_id=\"g\""), "{text}");
    }
}
