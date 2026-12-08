//! Reconciliation policy, identity ledger, and quarantine types (ADR 0015).

use serde::{Deserialize, Serialize};

use super::ordering::OrderingValue;

/// Opt-in lookback and retention for `reconciled` mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcilePolicy {
    /// How many keys (or integer delta for a single int key) to look behind the frontier.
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
        }
    }
}

/// Progress of one reconcile epoch for a group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ReconcileEpoch {
    /// Monotonic epoch id within the group.
    pub epoch_id: u64,
    /// Inclusive high water (discovery frontier at epoch start), encoded as ordering JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_hi_json: Option<String>,
    /// Inclusive low water after applying lookback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_lo_json: Option<String>,
    /// Continuation cursor inside the window (JSON ordering), if a page remains.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation_json: Option<String>,
    /// True when this epoch finished scanning its window.
    pub completed: bool,
    /// Count of identities rediscovered in this epoch.
    pub rediscovered: u64,
    /// Count of keys observed beyond the configured window (reported, not discovered).
    pub late_beyond_window: u64,
}

/// Durable state for one record identity under reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdentityLedgerState {
    /// Seen in a scan and scheduled for delivery.
    Scheduled,
    /// Assigned at least once (in flight or pending retry).
    Delivering,
    /// Contiguously acknowledged (or acked as rediscovery side work).
    Acknowledged,
    /// Source no longer returns this identity.
    SourceMissing,
    /// Exhausted retries / poison NACK.
    Quarantined,
}

/// One identity ledger row (payload not stored).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityLedgerEntry {
    /// Canonical JSON of the ordering atoms.
    pub identity_json: String,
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
}

/// Durable quarantine row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuarantineEntry {
    /// Canonical identity JSON.
    pub identity_json: String,
    /// Safe reason code (no payload).
    pub reason: QuarantineReason,
    /// Attempts before quarantine.
    pub attempts: u32,
    /// Unix millis when quarantined.
    pub quarantined_at_ms: u64,
    /// Optional human note (operator / system).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// One redrive of a quarantined identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedriveAuditEntry {
    /// Canonical identity JSON.
    pub identity_json: String,
    /// Wall time of the redrive, milliseconds since the unix epoch.
    pub at_ms: u64,
    /// Quarantine reason before the row was cleared.
    pub previous_reason: String,
    /// Who requested the redrive (`api` or `cli`).
    pub actor: String,
    /// `scheduled` when the identity was queued, `dry_run` when nothing was written.
    pub result: String,
}

/// Encode an ordering value as a stable ledger key.
pub fn identity_key(ordering: &OrderingValue) -> String {
    serde_json::to_string(ordering).unwrap_or_else(|_| "null".into())
}

/// Decode a ledger key back to an ordering value when possible.
pub fn parse_identity_key(key: &str) -> Option<OrderingValue> {
    serde_json::from_str(key).ok()
}

/// Compute retry delay with exponential backoff and deterministic jitter from attempt.
pub fn retry_delay_ms(policy: &ReconcilePolicy, attempt: u32) -> u64 {
    let exp = attempt.saturating_sub(1).min(16);
    let base = policy
        .retry_backoff_ms
        .saturating_mul(1u64 << exp)
        .min(policy.retry_backoff_max_ms);
    let jitter = (u64::from(attempt).wrapping_mul(37)) % (base / 4).max(1);
    base.saturating_add(jitter).min(policy.retry_backoff_max_ms)
}

/// Compute inclusive lookback window behind a frontier for a single u64 key.
///
/// Returns `(window_lo, window_hi)` as [`OrderingValue`]s. Multi-atom frontiers
/// are not supported for integer delta lookback (returns `None`).
/// `lookback_keys == 0` yields a degenerate window at the frontier alone.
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
