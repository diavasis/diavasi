//! Validate requested consumption modes against adapter capabilities.

use crate::core::{
    ConsumptionMode, FingerprintInput, GuaranteeProvenance, ReconcilePolicy, RunMeta,
    SourceBoundary, SourceCapabilities, run_fingerprint,
};

/// Result of validating a create/open contract request.
#[derive(Debug, Clone)]
pub struct ValidatedContract {
    /// Run metadata to persist.
    pub run: RunMeta,
}

/// Error when a requested mode/boundary cannot be accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractValidationError(pub String);

impl std::fmt::Display for ContractValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ContractValidationError {}

/// Build capabilities for a connection kind and source_spec.
pub fn capabilities_for(kind: &str, source_spec: Option<&serde_json::Value>) -> SourceCapabilities {
    match kind {
        "synthetic" => SourceCapabilities {
            best_effort: true,
            monotonic: true,
            sealed: true,
            // Sealed synthetic can full-rescan within 1..=total.
            reconciled: true,
        },
        "postgres" => {
            let unsafe_ack = source_spec
                .and_then(|s| s.get("acknowledge_unsafe"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            SourceCapabilities {
                best_effort: true,
                monotonic: !unsafe_ack,
                sealed: !unsafe_ack,
                // Unique keyset required at open; capability is offered here and
                // catalog uniqueness is enforced when opening reconciled groups.
                reconciled: !unsafe_ack,
            }
        }
        "mongodb" => {
            let unsafe_ack = source_spec
                .and_then(|s| s.get("acknowledge_unsafe"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            SourceCapabilities {
                best_effort: true,
                monotonic: !unsafe_ack,
                sealed: !unsafe_ack,
                reconciled: false,
            }
        }
        "redis" => SourceCapabilities {
            best_effort: true,
            monotonic: false,
            sealed: false,
            reconciled: false,
        },
        "scylla" => SourceCapabilities {
            best_effort: true,
            monotonic: true,
            sealed: true,
            reconciled: false,
        },
        _ => SourceCapabilities {
            best_effort: true,
            monotonic: false,
            sealed: false,
            reconciled: false,
        },
    }
}

/// Resolve boundary from request fields.
///
/// Synthetic `total_records` becomes a finite boundary only when the operator
/// asks for `sealed` (or already passes an explicit boundary). Default
/// `best_effort` synthetic groups stay continuous so empty fetches do not
/// auto-drain.
pub fn resolve_boundary(
    kind: &str,
    total_records: u64,
    mode: ConsumptionMode,
    boundary: Option<&SourceBoundary>,
    source_spec: Option<&serde_json::Value>,
) -> Result<SourceBoundary, ContractValidationError> {
    if let Some(b) = boundary {
        return Ok(b.clone());
    }
    if kind == "synthetic" && total_records > 0 && mode == ConsumptionMode::Sealed {
        return Ok(SourceBoundary::SyntheticTotal { total_records });
    }
    if let Some(spec) = source_spec {
        if let Some(id) = spec.get("sealed_snapshot_id").and_then(|v| v.as_str()) {
            if !id.is_empty() {
                return Ok(SourceBoundary::Snapshot {
                    snapshot_id: id.to_string(),
                });
            }
        }
        if let Some(key) = spec.get("sealed_max_key") {
            return Ok(SourceBoundary::SealedMaxKey {
                max_key_json: key.to_string(),
            });
        }
    }
    Ok(SourceBoundary::None)
}

/// Parse reconcile policy from create JSON (optional object `reconcile`).
pub fn parse_reconcile_policy(
    source_spec: Option<&serde_json::Value>,
    explicit: Option<&ReconcilePolicy>,
) -> ReconcilePolicy {
    if let Some(p) = explicit {
        return p.clone();
    }
    let mut policy = ReconcilePolicy::default();
    let Some(spec) = source_spec.and_then(|s| s.get("reconcile")) else {
        return policy;
    };
    if let Some(n) = spec.get("lookback_keys").and_then(|v| v.as_u64()) {
        policy.lookback_keys = n.max(1);
    }
    if let Some(n) = spec.get("scan_interval_ms").and_then(|v| v.as_u64()) {
        policy.scan_interval_ms = n.max(100);
    }
    if let Some(n) = spec.get("ledger_quota").and_then(|v| v.as_u64()) {
        policy.ledger_quota = n.max(1);
    }
    if let Some(n) = spec.get("max_delivery_attempts").and_then(|v| v.as_u64()) {
        policy.max_delivery_attempts = n.clamp(1, 10_000) as u32;
    }
    if let Some(n) = spec.get("retry_backoff_ms").and_then(|v| v.as_u64()) {
        policy.retry_backoff_ms = n.max(1);
    }
    if let Some(n) = spec.get("retry_backoff_max_ms").and_then(|v| v.as_u64()) {
        policy.retry_backoff_max_ms = n.max(policy.retry_backoff_ms);
    }
    policy
}

/// Validate mode + boundary for create.
pub fn validate_contract(
    kind: &str,
    connection_id: Option<&str>,
    source_spec: Option<&serde_json::Value>,
    mode: ConsumptionMode,
    boundary: SourceBoundary,
    group_id: &str,
    reconcile: Option<&ReconcilePolicy>,
) -> Result<ValidatedContract, ContractValidationError> {
    let caps = capabilities_for(kind, source_spec);
    if !caps.supports(mode) {
        return Err(ContractValidationError(format!(
            "consumption mode '{}' is not supported for kind '{kind}'",
            mode.as_str()
        )));
    }
    if mode == ConsumptionMode::Sealed && !boundary.is_finite() {
        return Err(ContractValidationError(
            "sealed mode requires a finite source boundary (synthetic total, sealed_max_key, or sealed_snapshot_id)".into(),
        ));
    }
    let unsafe_ack = source_spec
        .and_then(|s| s.get("acknowledge_unsafe"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if unsafe_ack
        && matches!(
            mode,
            ConsumptionMode::Monotonic | ConsumptionMode::Sealed | ConsumptionMode::Reconciled
        )
    {
        return Err(ContractValidationError(
            "acknowledge_unsafe forbids monotonic, sealed, and reconciled modes".into(),
        ));
    }

    let policy = if mode == ConsumptionMode::Reconciled {
        Some(parse_reconcile_policy(source_spec, reconcile))
    } else {
        None
    };

    let provenance = match mode {
        ConsumptionMode::BestEffort if kind != "synthetic" && connection_id.is_some() => {
            GuaranteeProvenance::OperatorAsserted
        }
        ConsumptionMode::BestEffort => GuaranteeProvenance::AdapterSupported,
        ConsumptionMode::Monotonic | ConsumptionMode::Sealed | ConsumptionMode::Reconciled => {
            GuaranteeProvenance::RuntimeValidated
        }
    };

    let fingerprint = run_fingerprint(&FingerprintInput {
        kind,
        connection_id,
        source_spec,
        mode,
        boundary: &boundary,
        reconcile: policy.as_ref(),
    });
    let run_id = format!("{group_id}-{}", &fingerprint[..16.min(fingerprint.len())]);
    Ok(ValidatedContract {
        run: RunMeta {
            run_id,
            fingerprint,
            mode,
            provenance,
            boundary,
            outcome: crate::core::RunOutcome::Active,
            reconcile: policy,
        },
    })
}

/// Fail closed when stored run fingerprint no longer matches source/config.
pub fn assert_fingerprint_matches(
    kind: &str,
    connection_id: Option<&str>,
    source_spec: Option<&serde_json::Value>,
    run: &RunMeta,
) -> Result<(), ContractValidationError> {
    let expected = run_fingerprint(&FingerprintInput {
        kind,
        connection_id,
        source_spec,
        mode: run.mode,
        boundary: &run.boundary,
        reconcile: run.reconcile.as_ref(),
    });
    if expected != run.fingerprint {
        return Err(ContractValidationError(
            "run fingerprint mismatch: source or contract changed; create a new group instead of reinterpreting the checkpoint".into(),
        ));
    }
    if let SourceBoundary::Snapshot { snapshot_id } = &run.boundary {
        let live = source_spec
            .and_then(|s| s.get("sealed_snapshot_id"))
            .and_then(|v| v.as_str());
        if live != Some(snapshot_id.as_str()) {
            return Err(ContractValidationError(format!(
                "snapshot boundary '{snapshot_id}' no longer matches source_spec; refuse reopen under a different snapshot"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_reconciled_postgres() {
        let run = validate_contract(
            "postgres",
            Some("pg"),
            Some(&serde_json::json!({"table": "t"})),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap()
        .run;
        assert_eq!(run.mode, ConsumptionMode::Reconciled);
        assert!(run.reconcile.is_some());
    }

    #[test]
    fn redis_rejects_reconciled() {
        let err = validate_contract(
            "redis",
            Some("r"),
            Some(&serde_json::json!({})),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("not supported"));
    }

    #[test]
    fn redis_rejects_monotonic() {
        let err = validate_contract(
            "redis",
            Some("r"),
            Some(&serde_json::json!({})),
            ConsumptionMode::Monotonic,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("not supported"));
    }

    #[test]
    fn sealed_needs_boundary() {
        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&serde_json::json!({})),
            ConsumptionMode::Sealed,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("finite"));
    }
}
