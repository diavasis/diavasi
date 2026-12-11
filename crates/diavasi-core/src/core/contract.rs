//! Consumption contracts: mode, provenance, boundary, and run identity.
//!
//! See [ADR 0014](../../../../../docs/adr/0014-consumption-contracts.md) and
//! [ADR 0015](../../../../../docs/adr/0015-reconciliation-and-recovery.md).

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::ordering::LogicalCursor;
use super::reconcile::ReconcilePolicy;

/// How strongly Diavasi claims discovery completeness for a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ConsumptionMode {
    /// Newly eligible records may appear behind the frontier; omissions possible.
    #[default]
    BestEffort,
    /// Under a validated contract, no newly eligible record appears behind the frontier.
    Monotonic,
    /// Stable immutable finite boundary; completeness is relative to that boundary.
    Sealed,
    /// Bounded key-domain lookback rediscovers late-visible inserts (ADR 0015).
    Reconciled,
}

impl ConsumptionMode {
    /// Wire name used in JSON and errors.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BestEffort => "best_effort",
            Self::Monotonic => "monotonic",
            Self::Sealed => "sealed",
            Self::Reconciled => "reconciled",
        }
    }
}

/// Why an effective guarantee is believed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum GuaranteeProvenance {
    /// The adapter declares it can offer this mode for the validated spec.
    AdapterSupported,
    /// The operator asserted a producer obligation; Diavasi did not prove it.
    #[default]
    OperatorAsserted,
    /// Runtime checks (catalog, boundary) validated the claim for this open.
    RuntimeValidated,
}

impl GuaranteeProvenance {
    /// Wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AdapterSupported => "adapter_supported",
            Self::OperatorAsserted => "operator_asserted",
            Self::RuntimeValidated => "runtime_validated",
        }
    }
}

/// What modes an adapter may offer for a concrete open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SourceCapabilities {
    /// Continuous or finite best-effort scans.
    pub best_effort: bool,
    /// Monotonic discovery under uniqueness / producer constraints.
    pub monotonic: bool,
    /// Finite sealed boundary.
    pub sealed: bool,
    /// Bounded lookback reconciliation (Postgres unique keyset, sealed synthetic).
    pub reconciled: bool,
}

impl SourceCapabilities {
    /// Whether `mode` is listed as supported.
    pub fn supports(self, mode: ConsumptionMode) -> bool {
        match mode {
            ConsumptionMode::BestEffort => self.best_effort,
            ConsumptionMode::Monotonic => self.monotonic,
            ConsumptionMode::Sealed => self.sealed,
            ConsumptionMode::Reconciled => self.reconciled,
        }
    }
}

/// Finite end of discovery, or continuous.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SourceBoundary {
    /// Continuous group: no terminal discovery end.
    #[default]
    None,
    /// Synthetic `1..=total_records`.
    SyntheticTotal {
        /// Inclusive last record id.
        total_records: u64,
    },
    /// Explicit sealed maximum key (canonical JSON of order atoms / source key).
    SealedMaxKey {
        /// Canonical JSON encoding of the inclusive upper bound cursor atoms.
        max_key_json: String,
    },
    /// Named snapshot / stamp the operator asserts is immutable.
    Snapshot {
        /// Operator-supplied snapshot id.
        snapshot_id: String,
    },
}

impl SourceBoundary {
    /// True when discovery has a defined end.
    pub fn is_finite(&self) -> bool {
        !matches!(self, Self::None)
    }
}

/// Durable run outcome, separate from [`super::GroupLifecycle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    /// Fetching and/or delivering.
    #[default]
    Active,
    /// Operator pause.
    Paused,
    /// Finite discovery returned empty; in-flight may remain.
    Exhausted,
    /// Exhausted and every discovered record was acked.
    Completed,
    /// Exhausted; quarantine remains (not a successful clean completion).
    CompletedWithExceptions,
    /// Stopped by a contract or fatal error.
    Failed,
    /// Operator deleted or abandoned the run before completion.
    Aborted,
}

impl RunOutcome {
    /// Wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Exhausted => "exhausted",
            Self::Completed => "completed",
            Self::CompletedWithExceptions => "completed_with_exceptions",
            Self::Failed => "failed",
            Self::Aborted => "aborted",
        }
    }
}

/// Persisted consumption identity for one group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunMeta {
    /// Stable id for this consumption identity (hex fingerprint prefix or uuid).
    pub run_id: String,
    /// SHA-256 hex of canonical source + mode + boundary + reconcile policy.
    pub fingerprint: String,
    /// Effective consumption mode.
    pub mode: ConsumptionMode,
    /// Why the mode is believed.
    pub provenance: GuaranteeProvenance,
    /// Finite boundary, if any.
    pub boundary: SourceBoundary,
    /// Terminal or active run outcome.
    pub outcome: RunOutcome,
    /// Reconcile policy when mode is `reconciled`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile: Option<ReconcilePolicy>,
}

impl RunMeta {
    /// Legacy continuous best-effort run for schema v1 groups / unlabeled creates.
    pub fn legacy_best_effort(
        group_id: &str,
        kind: &str,
        connection_id: Option<&str>,
        source_spec: Option<&serde_json::Value>,
        boundary: SourceBoundary,
    ) -> Self {
        let fingerprint = fingerprint_parts(
            kind,
            connection_id,
            &source_spec.cloned(),
            ConsumptionMode::BestEffort,
            &boundary,
            None,
        );
        Self {
            run_id: format!("legacy-{group_id}"),
            fingerprint,
            mode: ConsumptionMode::BestEffort,
            provenance: GuaranteeProvenance::OperatorAsserted,
            boundary,
            outcome: RunOutcome::Active,
            reconcile: None,
        }
    }
}

/// Inputs that define a run fingerprint.
#[derive(Debug, Clone)]
pub struct FingerprintInput<'a> {
    /// Adapter kind or `"synthetic"`.
    pub kind: &'a str,
    /// Connection id when present.
    pub connection_id: Option<&'a str>,
    /// Adapter source_spec JSON.
    pub source_spec: Option<&'a serde_json::Value>,
    /// Requested mode.
    pub mode: ConsumptionMode,
    /// Boundary.
    pub boundary: &'a SourceBoundary,
    /// Reconcile policy when present.
    pub reconcile: Option<&'a ReconcilePolicy>,
}

/// Canonical SHA-256 hex fingerprint of source/config/mode/boundary/policy.
pub fn run_fingerprint(input: &FingerprintInput<'_>) -> String {
    fingerprint_parts(
        input.kind,
        input.connection_id,
        &input.source_spec.cloned(),
        input.mode,
        input.boundary,
        input.reconcile,
    )
}

fn fingerprint_parts(
    kind: &str,
    connection_id: Option<&str>,
    source_spec: &Option<serde_json::Value>,
    mode: ConsumptionMode,
    boundary: &SourceBoundary,
    reconcile: Option<&ReconcilePolicy>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(kind.as_bytes());
    hasher.update([0]);
    hasher.update(connection_id.unwrap_or("").as_bytes());
    hasher.update([0]);
    let spec = source_spec
        .as_ref()
        .map(|v| serde_json::to_string(v).unwrap_or_default())
        .unwrap_or_default();
    hasher.update(spec.as_bytes());
    hasher.update([0]);
    hasher.update(mode.as_str().as_bytes());
    hasher.update([0]);
    let boundary_json = serde_json::to_string(boundary).unwrap_or_default();
    hasher.update(boundary_json.as_bytes());
    hasher.update([0]);
    // Coverage only. Scan interval, quota, retries, and on_quota can change without a new run.
    let policy_json = reconcile
        .map(|p| {
            serde_json::json!({
                "lookback_keys": p.lookback_keys,
                "lookback_ms": p.lookback_ms,
                "domain": p.domain,
            })
            .to_string()
        })
        .unwrap_or_default();
    hasher.update(policy_json.as_bytes());
    hex::encode(hasher.finalize())
}

/// Discovery frontier: furthest ingested position (may lead committed).
pub type DiscoveryFrontier = LogicalCursor;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_stable_and_sensitive() {
        let boundary = SourceBoundary::None;
        let a = run_fingerprint(&FingerprintInput {
            kind: "postgres",
            connection_id: Some("pg"),
            source_spec: Some(&serde_json::json!({"table": "t"})),
            mode: ConsumptionMode::BestEffort,
            boundary: &boundary,
            reconcile: None,
        });
        let b = run_fingerprint(&FingerprintInput {
            kind: "postgres",
            connection_id: Some("pg"),
            source_spec: Some(&serde_json::json!({"table": "t"})),
            mode: ConsumptionMode::BestEffort,
            boundary: &boundary,
            reconcile: None,
        });
        assert_eq!(a, b);
        let c = run_fingerprint(&FingerprintInput {
            kind: "postgres",
            connection_id: Some("pg"),
            source_spec: Some(&serde_json::json!({"table": "u"})),
            mode: ConsumptionMode::BestEffort,
            boundary: &boundary,
            reconcile: None,
        });
        assert_ne!(a, c);
    }

    #[test]
    fn fingerprint_ignores_operational_reconcile_knobs() {
        use crate::core::{OnQuota, ReconcileDomain, ReconcilePolicy};
        let boundary = SourceBoundary::None;
        let coverage = ReconcilePolicy {
            lookback_keys: 50,
            domain: Some(ReconcileDomain::IntegerKey),
            ..ReconcilePolicy::default()
        };
        let retuned = ReconcilePolicy {
            scan_interval_ms: 250,
            ledger_quota: 10,
            max_delivery_attempts: 2,
            on_quota: OnQuota::Stop,
            ..coverage.clone()
        };
        let wider = ReconcilePolicy {
            lookback_keys: 51,
            ..coverage.clone()
        };
        let fp = |policy: &ReconcilePolicy| {
            run_fingerprint(&FingerprintInput {
                kind: "postgres",
                connection_id: Some("pg"),
                source_spec: None,
                mode: ConsumptionMode::Reconciled,
                boundary: &boundary,
                reconcile: Some(policy),
            })
        };
        assert_eq!(fp(&coverage), fp(&retuned));
        assert_ne!(fp(&coverage), fp(&wider));
    }

    #[test]
    fn reconciled_requires_capability_bit() {
        let caps = SourceCapabilities {
            best_effort: true,
            monotonic: true,
            sealed: true,
            reconciled: false,
        };
        assert!(!caps.supports(ConsumptionMode::Reconciled));
        assert!(
            SourceCapabilities {
                reconciled: true,
                ..caps
            }
            .supports(ConsumptionMode::Reconciled)
        );
    }

    #[test]
    fn contract_fingerprint_bench() {
        let boundary = SourceBoundary::SyntheticTotal {
            total_records: 10_000,
        };
        let spec =
            serde_json::json!({"table": "t", "order_by": [{"column": "id", "type": "int8"}]});
        let started = std::time::Instant::now();
        let n = 5_000u32;
        let mut last = String::new();
        for i in 0..n {
            last = run_fingerprint(&FingerprintInput {
                kind: "postgres",
                connection_id: Some("pg"),
                source_spec: Some(&spec),
                mode: if i % 2 == 0 {
                    ConsumptionMode::BestEffort
                } else {
                    ConsumptionMode::Monotonic
                },
                boundary: &boundary,
                reconcile: None,
            });
        }
        let elapsed = started.elapsed();
        eprintln!(
            "stage-14 fingerprint: {n} hashes in {:?} ({:.0} ns/op), last_len={}",
            elapsed,
            elapsed.as_nanos() as f64 / f64::from(n),
            last.len()
        );
        assert_eq!(last.len(), 64);
    }
}
