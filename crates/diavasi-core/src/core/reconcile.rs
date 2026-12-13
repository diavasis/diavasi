//! Reconciliation policy, identity ledger, and quarantine types (ADR 0015).

use serde::{Deserialize, Serialize};

use super::ordering::{LogicalCursor, OrderingAtom, OrderingValue};

/// One prepared reconcile page: the window to scan and the bands to recount.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcilePrepare {
    /// Inclusive low key of the lookback window.
    pub window_lo: LogicalCursor,
    /// Inclusive high key of the lookback window.
    pub window_hi: LogicalCursor,
    /// Resume after this key, or `None` at the start of the window.
    pub continuation: LogicalCursor,
    /// Integer lookback copied from the policy. Timestamp groups still scan by `lookback_ms`.
    pub lookback_keys: u64,
    /// Half-open bands `[lo, hi)` to count on this page.
    pub bands: Vec<(OrderingValue, OrderingValue)>,
}

/// Opt-in lookback and retention for `reconciled` mode.
///
/// `lookback_keys` is an integer delta for a single integer key (synthetic
/// `U64`, Postgres `int2`/`int4`/`int8`). It is rejected for timestamps;
/// those use `lookback_ms`. Composite, text, bytea, and uuid keys are
/// rejected at group create. `lookback_keys`, `lookback_ms`, and `domain`
/// are part of the run fingerprint. Scan interval, quota, attempt cap,
/// backoff, `on_quota`, and `retry_after_cap_ms` are not.
///
/// Defaults: `lookback_keys` 1000, `scan_interval_ms` 5000, `ledger_quota`
/// 1_000_000, `max_delivery_attempts` 8, `retry_backoff_ms` 100,
/// `retry_backoff_max_ms` 30_000, `late_watch_epochs` 10. `validate` rejects
/// a zero quota, a zero lookback, a scan interval below 100ms, and a max
/// backoff below the base.
///
/// ```
/// use diavasi::core::ReconcilePolicy;
/// let policy = ReconcilePolicy {
///     lookback_keys: 10,
///     ..ReconcilePolicy::default()
/// };
/// assert!(policy.validate().is_ok());
/// let parsed: ReconcilePolicy = serde_json::from_str(r#"{"lookback_keys":10}"#).unwrap();
/// assert_eq!(parsed.lookback_keys, 10);
/// assert_eq!(parsed.scan_interval_ms, 5_000);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcilePolicy {
    /// Integer keys behind the frontier. Not a duration, and not used for timestamps.
    #[serde(default = "default_lookback_keys")]
    pub lookback_keys: u64,
    /// Minimum interval between automatic reconcile scans, in milliseconds.
    #[serde(default = "default_scan_interval_ms")]
    pub scan_interval_ms: u64,
    /// Max identities stored in the ledger for one group (quota).
    #[serde(default = "default_ledger_quota")]
    pub ledger_quota: u64,
    /// Max delivery attempts before quarantine.
    #[serde(default = "default_max_delivery_attempts")]
    pub max_delivery_attempts: u32,
    /// Base backoff for retries, in milliseconds.
    #[serde(default = "default_retry_backoff_ms")]
    pub retry_backoff_ms: u64,
    /// Max backoff cap, in milliseconds.
    #[serde(default = "default_retry_backoff_max_ms")]
    pub retry_backoff_max_ms: u64,
    /// Lookback duration for a timestamp key, in milliseconds.
    /// Required when the domain is [`ReconcileDomain::TimestampMicros`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lookback_ms: Option<u64>,
    /// How many completed epochs to keep recounting a band after it leaves the window.
    #[serde(
        default = "default_late_watch_epochs",
        skip_serializing_if = "is_default_late_watch"
    )]
    pub late_watch_epochs: u32,
    /// Key domain this policy was validated against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<ReconcileDomain>,
    /// What to do when the ledger reaches `ledger_quota`. Not part of the run fingerprint.
    #[serde(default, skip_serializing_if = "is_report_quota")]
    pub on_quota: OnQuota,
    /// Cap, in milliseconds, for a client `retry_after` hint. Zero uses `retry_backoff_max_ms`.
    /// Not part of the run fingerprint.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub retry_after_cap_ms: u64,
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// Action when the identity ledger reaches its quota.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum OnQuota {
    /// Keep the group running, stop scheduling new ledger rows, and report `quota_exhausted`.
    #[default]
    Report,
    /// Pause the group. A restart does not resume it until an operator starts it.
    Stop,
}

fn is_report_quota(value: &OnQuota) -> bool {
    *value == OnQuota::Report
}

/// What a reconciled group can scan behind its frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileDomain {
    /// A single `int2`, `int4`, `int8`, or synthetic id. Lookback is `lookback_keys`.
    IntegerKey,
    /// A single `timestamptz`, stored as microseconds. Lookback is `lookback_ms`.
    TimestampMicros,
    /// A full scan of a defined set (an object prefix or a file root).
    ///
    /// `lookback_keys` is not a window over byte keys. Each epoch lists the
    /// whole set with `window_lo` and `window_hi` unset. A record is scheduled
    /// only when its first atom is at or below the forward frontier's first
    /// atom. Keys past that frontier stay with the forward read, so an object
    /// is not delivered twice. At the end of a completed epoch, acknowledged
    /// and source-missing rows older than the epoch are deleted only when
    /// their key is at or below the frontier stored on the epoch.
    Snapshot,
}

fn default_late_watch_epochs() -> u32 {
    10
}

fn is_default_late_watch(value: &u32) -> bool {
    *value == default_late_watch_epochs()
}

fn default_lookback_keys() -> u64 {
    1_000
}
fn default_scan_interval_ms() -> u64 {
    5_000
}
fn default_ledger_quota() -> u64 {
    1_000_000
}
fn default_max_delivery_attempts() -> u32 {
    8
}
fn default_retry_backoff_ms() -> u64 {
    100
}
fn default_retry_backoff_max_ms() -> u64 {
    30_000
}

impl Default for ReconcilePolicy {
    fn default() -> Self {
        Self {
            lookback_keys: default_lookback_keys(),
            scan_interval_ms: default_scan_interval_ms(),
            ledger_quota: default_ledger_quota(),
            max_delivery_attempts: default_max_delivery_attempts(),
            retry_backoff_ms: default_retry_backoff_ms(),
            retry_backoff_max_ms: default_retry_backoff_max_ms(),
            lookback_ms: None,
            late_watch_epochs: default_late_watch_epochs(),
            domain: None,
            on_quota: OnQuota::Report,
            retry_after_cap_ms: 0,
        }
    }
}

impl ReconcilePolicy {
    /// Reject values that would silently disable reconciliation.
    pub fn validate(&self) -> Result<(), String> {
        if self.lookback_keys == 0 {
            return Err("lookback_keys must be at least 1".into());
        }
        if self.ledger_quota == 0 {
            return Err("ledger_quota must be at least 1".into());
        }
        if self.max_delivery_attempts == 0 {
            return Err("max_delivery_attempts must be at least 1".into());
        }
        if self.scan_interval_ms < 100 {
            return Err("scan_interval_ms must be at least 100".into());
        }
        if self.retry_backoff_max_ms < self.retry_backoff_ms {
            return Err("retry_backoff_max_ms must be >= retry_backoff_ms".into());
        }
        if self.late_watch_epochs == 0 {
            return Err("late_watch_epochs must be at least 1".into());
        }
        if self.domain == Some(ReconcileDomain::TimestampMicros)
            && self.lookback_ms.unwrap_or(0) == 0
        {
            return Err("lookback_ms must be at least 1 for a timestamp key".into());
        }
        Ok(())
    }
}

/// Progress of one reconcile epoch for a group.
///
/// A new epoch starts when the previous one is `completed` (or none exists).
/// `prepare_reconcile_scan` stores `window_lo` and `window_hi`, clears
/// `continuation`, and resets `rediscovered` to 0. `late_beyond_window`,
/// `dropped_bands`, `ledger_rows`, `source_missing`, and `quota_exhausted`
/// carry over. Each page updates `continuation` until `window_complete`,
/// which sets `completed`.
///
/// Window and band bounds are [`OrderingValue`]s, the same type as a record
/// key. [`identity_key`] is only the redb row key.
///
/// ```
/// use diavasi::core::{OrderingValue, ReconcileEpoch};
/// let epoch = ReconcileEpoch {
///     epoch_id: 3,
///     window_lo: Some(OrderingValue::single_u64(11)),
///     window_hi: Some(OrderingValue::single_u64(20)),
///     completed: true,
///     rediscovered: 2,
///     late_beyond_window: 1,
///     ..ReconcileEpoch::default()
/// };
/// assert!(epoch.completed);
/// assert_eq!(epoch.rediscovered, 2);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ReconcileEpoch {
    /// Monotonic epoch id within the group.
    pub epoch_id: u64,
    /// Inclusive high water (discovery frontier at epoch start).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_hi: Option<super::ordering::OrderingValue>,
    /// Inclusive low water after applying lookback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_lo: Option<super::ordering::OrderingValue>,
    /// Continuation cursor inside the window, if a page remains.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<super::ordering::OrderingValue>,
    /// True when this epoch finished scanning its window.
    pub completed: bool,
    /// Count of identities rediscovered in this epoch.
    pub rediscovered: u64,
    /// Cumulative count of rows that appeared in a watched band after its baseline count.
    /// Deletes in the same band can hide inserts. Bands older than `late_watch_epochs` are not watched.
    pub late_beyond_window: u64,
    /// Bands whose row counts are recounted on each completed epoch.
    #[serde(default)]
    pub bands: Vec<LateBand>,
    /// Bands dropped because they aged out of `late_watch_epochs`.
    #[serde(default)]
    pub dropped_bands: u64,
    /// Ledger rows for this group. Maintained on write and prune so quota checks do not scan.
    #[serde(default)]
    pub ledger_rows: u64,
    /// True once scheduling stopped because `ledger_quota` was reached.
    #[serde(default)]
    pub quota_exhausted: bool,
    /// Ledger identities a completed page walked past and did not return.
    /// Cumulative. This is evidence, not a quarantine trigger: a delete after
    /// ack is normal.
    #[serde(default)]
    pub source_missing: u64,
    /// Forward frontier when a snapshot epoch completed. Prune uses the first
    /// atom and leaves rows above it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_frontier: Option<super::ordering::OrderingValue>,
    /// Unix milliseconds when this epoch id was first written. Absent on rows
    /// migrated from schema 4.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_ms: Option<u64>,
    /// Unix milliseconds when `completed` first became true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_ms: Option<u64>,
    /// Records the epoch's scans returned. Not a source `COUNT`.
    #[serde(default)]
    pub scanned: u64,
}

/// One finished or in-progress epoch, kept for the console history.
///
/// At most 50 of these are stored per group. Times are absent when the row
/// was seeded from a schema 4 epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ReconcileEpochSummary {
    /// Epoch id.
    pub epoch_id: u64,
    /// When the epoch was first written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_ms: Option<u64>,
    /// When the epoch completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_ms: Option<u64>,
    /// `active`, `completed`, or `quota_exhausted`.
    pub state: String,
    /// Records returned by scans in this epoch.
    #[serde(default)]
    pub scanned: u64,
    /// Identities rediscovered.
    #[serde(default)]
    pub rediscovered: u64,
    /// Ledger identities a page walked past.
    #[serde(default)]
    pub source_missing: u64,
    /// Late rows beyond the window.
    #[serde(default)]
    pub late_beyond_window: u64,
    /// Ledger size at the time of the write.
    #[serde(default)]
    pub ledger_rows: u64,
    /// `finished_ms - started_ms` when both are known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

/// A fixed key range counted once when it left the window, then recounted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LateBand {
    /// Inclusive low key.
    pub lo: super::ordering::OrderingValue,
    /// Exclusive high key.
    pub hi: super::ordering::OrderingValue,
    /// Last count. `None` until the baseline count is stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    /// Completed epochs remaining before this band is dropped.
    pub epochs_left: u32,
}

/// Durable state for one record identity under reconciliation.
///
/// | State | Who writes it |
/// | --- | --- |
/// | `Scheduled` | Reconcile schedules the key, or redrive queues it, before the buffer sees it. |
/// | `Delivering` | Reserved. Assign does not write this state today. |
/// | `Acknowledged` | An ack of a reconciled identity. |
/// | `SourceMissing` | A reconcile page walked a span that contains this identity and did not return it. Evidence only, never a quarantine trigger. |
/// | `Quarantined` | Poison, attempt exhaustion, or a lease that timed out at the attempt cap. |
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentityLedgerState {
    /// Seen in a scan and scheduled for delivery.
    Scheduled,
    /// Assigned at least once. Not written on the assign path today.
    Delivering,
    /// Acked. A rediscovery ack writes this and does not move the committed cursor.
    Acknowledged,
    /// A scanned span contained this identity and the page did not return it.
    SourceMissing,
    /// Poison, exhausted retries, or an expired lease at the attempt cap.
    Quarantined,
}

/// One identity ledger row (payload not stored).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityLedgerEntry {
    /// Record key. Compared as an [`OrderingValue`](super::ordering::OrderingValue), not as text.
    pub identity: super::ordering::OrderingValue,
    /// First epoch that scheduled this identity.
    pub first_seen_epoch: u64,
    /// Last epoch that observed this identity.
    pub last_seen_epoch: u64,
    /// Ledger state.
    pub state: IdentityLedgerState,
    /// Delivery attempts so far.
    pub attempts: u32,
}

/// Why a record entered quarantine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuarantineReason {
    /// Max delivery attempts exhausted.
    MaxAttempts,
    /// Client sent a poison NACK.
    PoisonNack,
    /// Source no longer has the record while it was still outstanding.
    SourceMissing,
    /// The soft lease timed out `max_delivery_attempts` times.
    LeaseExpired,
}

/// Durable quarantine row, as one element of `GET /v1/groups/{id}/quarantine`.
///
/// `note` is an operator comment. A client NACK reason is not stored here;
/// it is on `history` and must be at most 64 bytes of `[a-z0-9_.-]`.
///
/// ```
/// use diavasi::core::{AttemptNote, AttemptOutcome, OrderingAtom, OrderingValue, QuarantineEntry, QuarantineReason};
/// let row = QuarantineEntry {
///     identity: OrderingValue::new(vec![OrderingAtom::I64(42)]).unwrap(),
///     reason: QuarantineReason::PoisonNack,
///     attempts: 1,
///     quarantined_at_ms: 1_700_000_000_000,
///     note: None,
///     history: vec![AttemptNote {
///         attempt_id: 7,
///         outcome: AttemptOutcome::Poison,
///         at_ms: 1_700_000_000_000,
///         reason: Some("poison".into()),
///     }],
/// };
/// let json = serde_json::to_value(&row).unwrap();
/// assert_eq!(json["reason"], "poison_nack");
/// assert_eq!(json["history"][0]["outcome"], "poison");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuarantineEntry {
    /// Record key.
    pub identity: super::ordering::OrderingValue,
    /// Safe reason code (no payload).
    pub reason: QuarantineReason,
    /// Attempts before quarantine.
    pub attempts: u32,
    /// Unix millis when quarantined.
    pub quarantined_at_ms: u64,
    /// Optional human note (operator / system). A reason code, not a payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Attempts that led here, newest last, capped at `max_delivery_attempts`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<AttemptNote>,
}

/// One delivery attempt recorded on a quarantine row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptNote {
    /// Attempt id of the lease this note belongs to.
    pub attempt_id: u64,
    /// What the attempt did.
    pub outcome: AttemptOutcome,
    /// Wall time, milliseconds since the unix epoch.
    pub at_ms: u64,
    /// Reason code when the client sent one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Outcome stored in [`AttemptNote`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptOutcome {
    /// The client asked for a retry with the group's backoff.
    Retryable,
    /// The client asked to quarantine.
    Poison,
    /// The client asked to wait for a delay it supplied.
    RetryAfter,
    /// The soft lease timed out.
    LeaseExpired,
}

/// One redrive of a quarantined identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedriveAuditEntry {
    /// Record key.
    pub identity: super::ordering::OrderingValue,
    /// Wall time of the redrive, milliseconds since the unix epoch.
    pub at_ms: u64,
    /// Quarantine reason before the row was cleared.
    pub previous_reason: String,
    /// Who requested the redrive (`api` or `cli`).
    pub actor: String,
    /// `scheduled` when the identity was queued, `dry_run` when nothing was written.
    pub result: String,
}

/// A redrive requested while the group was stopped. The runtime drains the
/// row on the next start: synthetic keys are injected, external keys are
/// fetched with `fetch_exact`, then the row is deleted. The ledger
/// `Scheduled` row is the crash-recovery copy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedrivePending {
    /// Record key.
    pub identity: super::ordering::OrderingValue,
    /// Who requested the redrive (`api` or `cli`).
    pub actor: String,
    /// Wall time of the request, milliseconds since the unix epoch.
    pub at_ms: u64,
}

/// How far `later` sits after `earlier` for a single integer key.
///
/// Returns `None` when either value is not one `u64` or one `i64`.
pub fn ordering_distance(later: &OrderingValue, earlier: &OrderingValue) -> Option<u64> {
    use super::ordering::OrderingAtom;
    match (later.atoms(), earlier.atoms()) {
        ([OrderingAtom::U64(later)], [OrderingAtom::U64(earlier)]) => {
            Some(later.saturating_sub(*earlier))
        }
        ([OrderingAtom::I64(later)], [OrderingAtom::I64(earlier)]) => {
            Some(u64::try_from(later.saturating_sub(*earlier)).unwrap_or(0))
        }
        _ => None,
    }
}

/// Encode an ordering value as the ledger and quarantine key.
///
/// The encoding is the JSON array of atoms. Redrive accepts any whitespace
/// and stores this canonical form.
///
/// ```
/// use diavasi::core::{identity_key, parse_identity_key, OrderingAtom, OrderingValue};
/// let key = identity_key(&OrderingValue::single_u64(42));
/// assert_eq!(key, r#"[{"U64":42}]"#);
/// assert_eq!(parse_identity_key(&key), Some(OrderingValue::single_u64(42)));
/// let signed = OrderingValue::new(vec![OrderingAtom::I64(-7)]).unwrap();
/// assert_eq!(identity_key(&signed), r#"[{"I64":-7}]"#);
/// assert_eq!(parse_identity_key(&identity_key(&signed)), Some(signed));
/// assert!(parse_identity_key("not-json").is_none());
/// ```
pub fn identity_key(ordering: &OrderingValue) -> String {
    serde_json::to_string(ordering).unwrap_or_else(|_| "null".into())
}

/// Ledger and quarantine row key. Byte order matches [`OrderingValue`].
///
/// [`identity_key`] stays the JSON form the redrive API accepts. That text
/// does not sort like the value, so a range read would return the wrong rows.
///
/// ```
/// use diavasi::core::{identity_row_key, parse_identity_row_key, OrderingValue};
/// let nine = OrderingValue::single_u64(9);
/// let ten = OrderingValue::single_u64(10);
/// assert!(identity_row_key(&nine) < identity_row_key(&ten));
/// assert_eq!(parse_identity_row_key(&identity_row_key(&ten)), Some(ten));
/// ```
pub fn identity_row_key(ordering: &OrderingValue) -> String {
    super::ordering::order_key(ordering)
}

/// Inverse of [`identity_row_key`].
pub fn parse_identity_row_key(key: &str) -> Option<OrderingValue> {
    super::ordering::parse_order_key(key)
}

/// Decode a ledger key. Returns `None` when `key` is not an ordering value.
pub fn parse_identity_key(key: &str) -> Option<OrderingValue> {
    serde_json::from_str(key).ok()
}

/// `sealed_max_key` as stored on a run boundary.
///
/// A JSON number becomes one `I64` atom when it fits, otherwise one `U64`.
/// An `OrderingValue` array is stored in canonical JSON. A string is accepted
/// only when it is already that JSON.
pub fn canonical_boundary_key(value: &serde_json::Value) -> Option<String> {
    let parsed = match value {
        serde_json::Value::Number(number) => match number.as_i64() {
            Some(n) => OrderingValue::new(vec![OrderingAtom::I64(n)]).ok()?,
            None => OrderingValue::single_u64(number.as_u64()?),
        },
        serde_json::Value::Array(_) => serde_json::from_value(value.clone()).ok()?,
        serde_json::Value::String(text) => parse_boundary_key(text)?,
        _ => return None,
    };
    serde_json::to_string(&parsed).ok()
}

/// Parse a stored boundary: `OrderingValue` JSON, or a bare integer such as `"42"`.
pub fn parse_boundary_key(raw: &str) -> Option<OrderingValue> {
    if let Some(value) = parse_identity_key(raw) {
        return Some(value);
    }
    if let Ok(n) = raw.parse::<i64>() {
        return OrderingValue::new(vec![OrderingAtom::I64(n)]).ok();
    }
    if let Ok(n) = raw.parse::<u64>() {
        return Some(OrderingValue::single_u64(n));
    }
    None
}

/// Base retry delay in milliseconds, before the engine adds jitter.
///
/// Attempt 1 is `retry_backoff_ms`. Each later attempt doubles that, and the
/// result is capped at `retry_backoff_max_ms`. [`GroupEngine`](super::group::GroupEngine)
/// then adds a uniform jitter in `0..=base/4` from a seeded [`StdRng`](rand::rngs::StdRng).
/// A base of 0 stays 0, so the engine requeues immediately.
///
/// ```
/// use diavasi::core::{retry_delay_ms, ReconcilePolicy};
/// let policy = ReconcilePolicy {
///     retry_backoff_ms: 100,
///     retry_backoff_max_ms: 250,
///     ..ReconcilePolicy::default()
/// };
/// assert_eq!(retry_delay_ms(&policy, 1), 100);
/// assert_eq!(retry_delay_ms(&policy, 2), 200);
/// assert_eq!(retry_delay_ms(&policy, 3), 250);
/// ```
pub fn retry_delay_ms(policy: &ReconcilePolicy, attempt: u32) -> u64 {
    let exp = attempt.saturating_sub(1).min(16);
    policy
        .retry_backoff_ms
        .saturating_mul(1u64 << exp)
        .min(policy.retry_backoff_max_ms)
}

/// A NACK reason stored on a quarantine row: at most 64 bytes of `[a-z0-9_.-]`.
pub fn is_safe_nack_reason(reason: &str) -> bool {
    reason.len() <= 64
        && reason
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-'))
}

/// Inclusive lookback window for `policy`'s domain.
///
/// Integer keys use `lookback_keys`. Timestamp keys use `lookback_ms` converted
/// to microseconds. Returns `None` when the frontier is not a single integer.
pub fn lookback_for(
    frontier: &OrderingValue,
    policy: &ReconcilePolicy,
) -> Option<(OrderingValue, OrderingValue)> {
    // A byte-key window is one key. Snapshot scans the whole defined set
    // instead of pretending lookback covers a prefix.
    if policy.domain == Some(ReconcileDomain::Snapshot) {
        return None;
    }
    if policy.domain == Some(ReconcileDomain::TimestampMicros) {
        let micros = policy.lookback_ms?.saturating_mul(1_000);
        let atoms = frontier.atoms();
        let super::ordering::OrderingAtom::I64(hi) = atoms.first()? else {
            return None;
        };
        if atoms.len() != 1 {
            return None;
        }
        let delta = i64::try_from(micros).unwrap_or(i64::MAX);
        let lo = hi.saturating_sub(delta);
        return Some((
            OrderingValue::new(vec![super::ordering::OrderingAtom::I64(lo)]).ok()?,
            OrderingValue::new(vec![super::ordering::OrderingAtom::I64(*hi)]).ok()?,
        ));
    }
    lookback_window(frontier, policy.lookback_keys)
}

/// Inclusive lookback window `(window_lo, window_hi)` behind a single-atom frontier.
///
/// The span is `max(lookback_keys, 1) - 1`, so `lookback_keys` of 0 or 1 is
/// the frontier alone. Group create rejects 0. A `u64` or `i64` frontier
/// subtracts that span. A `bytes` frontier has no integer delta, so the
/// window is that one key. A composite frontier returns `None`.
///
/// ```
/// use diavasi::core::{lookback_window, OrderingAtom, OrderingValue};
/// let hi = OrderingValue::single_u64(100);
/// let (lo, hi2) = lookback_window(&hi, 10).unwrap();
/// assert_eq!(lo, OrderingValue::single_u64(91));
/// assert_eq!(hi2, hi);
/// let hi = OrderingValue::new(vec![OrderingAtom::I64(-3)]).unwrap();
/// let (lo, _) = lookback_window(&hi, 4).unwrap();
/// assert_eq!(lo.atoms(), [OrderingAtom::I64(-6)]);
/// let bytes = OrderingValue::new(vec![OrderingAtom::Bytes(b"a".to_vec())]).unwrap();
/// let (lo, hi) = lookback_window(&bytes, 10).unwrap();
/// assert_eq!(lo, hi);
/// let composite = OrderingValue::new(vec![OrderingAtom::U64(1), OrderingAtom::U64(2)]).unwrap();
/// assert!(lookback_window(&composite, 10).is_none());
/// ```
pub fn lookback_window(
    frontier: &OrderingValue,
    lookback_keys: u64,
) -> Option<(OrderingValue, OrderingValue)> {
    let atoms = frontier.atoms();
    if atoms.len() != 1 {
        return None;
    }
    match &atoms[0] {
        super::ordering::OrderingAtom::U64(hi) => {
            let span = lookback_keys.max(1).saturating_sub(1);
            let lo = hi.saturating_sub(span);
            Some((
                OrderingValue::single_u64(lo),
                OrderingValue::single_u64(*hi),
            ))
        }
        super::ordering::OrderingAtom::I64(hi) => {
            // Postgres int/timestamptz keys are I64; same integer delta as U64.
            let span = lookback_keys.max(1).saturating_sub(1);
            let span_i = i64::try_from(span).unwrap_or(i64::MAX);
            let lo = hi.saturating_sub(span_i);
            Some((
                OrderingValue::new(vec![super::ordering::OrderingAtom::I64(lo)]).ok()?,
                OrderingValue::new(vec![super::ordering::OrderingAtom::I64(*hi)]).ok()?,
            ))
        }
        super::ordering::OrderingAtom::Bytes(hi) => {
            // Bytea keys have no integer delta; expose a single-key window at hi.
            let _ = lookback_keys;
            let key =
                OrderingValue::new(vec![super::ordering::OrderingAtom::Bytes(hi.clone())]).ok()?;
            Some((key.clone(), key))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::OrderingValue;

    #[test]
    fn lookback_window_u64() {
        let hi = OrderingValue::single_u64(100);
        let (lo, hi2) = lookback_window(&hi, 10).unwrap();
        assert_eq!(hi2, hi);
        assert_eq!(lo, OrderingValue::single_u64(91));
        let (lo1, _) = lookback_window(&hi, 1).unwrap();
        assert_eq!(lo1, OrderingValue::single_u64(100));
        let (lo0, _) = lookback_window(&hi, 0).unwrap();
        assert_eq!(lo0, OrderingValue::single_u64(100));
    }

    #[test]
    fn lookback_window_i64_postgres_int8() {
        use crate::core::OrderingAtom;
        let hi = OrderingValue::new(vec![OrderingAtom::I64(2)]).unwrap();
        let (lo, hi2) = lookback_window(&hi, 10).unwrap();
        assert_eq!(hi2, hi);
        assert_eq!(lo.atoms(), [OrderingAtom::I64(-7)]);
        let (lo1, _) = lookback_window(&hi, 3).unwrap();
        assert_eq!(lo1.atoms(), [OrderingAtom::I64(0)]);
    }

    #[test]
    fn retry_delay_grows_and_caps() {
        let policy = ReconcilePolicy {
            retry_backoff_ms: 100,
            retry_backoff_max_ms: 1_000,
            ..ReconcilePolicy::default()
        };
        let d1 = retry_delay_ms(&policy, 1);
        let d4 = retry_delay_ms(&policy, 4);
        assert!(d4 >= d1);
        assert!(d4 <= 1_000);
    }
}
