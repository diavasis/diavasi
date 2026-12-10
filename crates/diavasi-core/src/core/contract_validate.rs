//! Validate requested consumption modes against adapter capabilities.

use crate::core::{
    ConsumptionMode, FingerprintInput, GuaranteeProvenance, ReconcileDomain, ReconcilePolicy,
    RunMeta, SourceBoundary, SourceCapabilities, run_fingerprint,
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
            // Synthetic uses the same integer lookback as Postgres. It is a test
            // source: its rows are not late, so a rescan does not prove lateness.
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

/// Mode matrix for `s3` and `file`. Lexicographic listing is not monotonic
/// arrival: monotonic is offered only when the operator sets `ordering` to
/// `producer_monotonic`, and never for a directory bucket.
///
/// Factories call this. [`capabilities_for`] does not, so a kind string in
/// the core crate cannot pretend to be an object source.
pub fn object_capabilities(source_spec: Option<&serde_json::Value>) -> SourceCapabilities {
    let mode = source_spec
        .and_then(|spec| spec.get("mode"))
        .and_then(|value| value.as_str())
        .unwrap_or("");
    let ordering = source_spec
        .and_then(|spec| spec.get("ordering"))
        .and_then(|value| value.as_str());
    let directory = source_spec
        .and_then(|spec| spec.get("bucket_type"))
        .and_then(|value| value.as_str())
        == Some("directory");
    let digest = source_spec
        .and_then(|spec| spec.pointer("/manifest/sha256"))
        .and_then(|value| value.as_str())
        .is_some_and(|sha| !sha.is_empty());
    let monotonic = ordering == Some("producer_monotonic") && !directory;
    match mode {
        "list" | "walk" => SourceCapabilities {
            best_effort: true,
            monotonic,
            sealed: false,
            reconciled: false,
        },
        "manifest" => SourceCapabilities {
            best_effort: false,
            monotonic: false,
            sealed: digest,
            reconciled: false,
        },
        "relist" | "rewalk" => SourceCapabilities {
            best_effort: false,
            monotonic: false,
            sealed: false,
            reconciled: true,
        },
        _ => SourceCapabilities {
            best_effort: false,
            monotonic: false,
            sealed: false,
            reconciled: false,
        },
    }
}

/// Why a mode is believed for this kind. Object and file monotonic groups are
/// [`GuaranteeProvenance::OperatorAsserted`]: listing order is not proof of
/// arrival order.
pub fn provenance_for(
    kind: &str,
    mode: ConsumptionMode,
    connection_id: Option<&str>,
) -> GuaranteeProvenance {
    match mode {
        ConsumptionMode::BestEffort if kind != "synthetic" && connection_id.is_some() => {
            GuaranteeProvenance::OperatorAsserted
        }
        ConsumptionMode::BestEffort => GuaranteeProvenance::AdapterSupported,
        ConsumptionMode::Monotonic if matches!(kind, "s3" | "file") => {
            GuaranteeProvenance::OperatorAsserted
        }
        ConsumptionMode::Monotonic | ConsumptionMode::Sealed | ConsumptionMode::Reconciled => {
            GuaranteeProvenance::RuntimeValidated
        }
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
        if let SourceBoundary::Snapshot { snapshot_id } = b {
            if let Some(sha) = source_spec
                .and_then(|spec| spec.pointer("/manifest/sha256"))
                .and_then(|value| value.as_str())
            {
                if !sha.is_empty() && snapshot_id != sha {
                    return Err(ContractValidationError(
                        "source_boundary snapshot_id must match manifest.sha256".into(),
                    ));
                }
            }
        }
        return Ok(b.clone());
    }
    if kind == "synthetic" && total_records > 0 && mode == ConsumptionMode::Sealed {
        return Ok(SourceBoundary::SyntheticTotal { total_records });
    }
    if let Some(spec) = source_spec {
        if mode == ConsumptionMode::Sealed {
            if let Some(sha) = spec
                .pointer("/manifest/sha256")
                .and_then(|value| value.as_str())
            {
                if !sha.is_empty() {
                    return Ok(SourceBoundary::Snapshot {
                        snapshot_id: sha.to_string(),
                    });
                }
            }
        }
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

/// The request policy, or the default. `source_spec.reconcile` is not read.
pub fn parse_reconcile_policy(
    _source_spec: Option<&serde_json::Value>,
    explicit: Option<&ReconcilePolicy>,
) -> ReconcilePolicy {
    explicit.cloned().unwrap_or_default()
}

/// Classify `order_by` for reconciled mode.
///
/// One integer column or a synthetic source is [`ReconcileDomain::IntegerKey`].
/// One `timestamptz` column is [`ReconcileDomain::TimestampMicros`]. Composite
/// keys, `text`, `bytea`, and `uuid` are rejected with the column and type.
pub fn classify_reconcile_domain(
    kind: &str,
    source_spec: Option<&serde_json::Value>,
) -> Result<ReconcileDomain, ContractValidationError> {
    if kind == "synthetic" {
        return Ok(ReconcileDomain::IntegerKey);
    }
    if matches!(kind, "s3" | "file") {
        let mode = source_spec
            .and_then(|spec| spec.get("mode"))
            .and_then(|value| value.as_str())
            .unwrap_or("");
        return match mode {
            "relist" | "rewalk" => Ok(ReconcileDomain::Snapshot),
            "inventory" => Err(ContractValidationError(
                "inventory mode is deferred; AWS Inventory reports are untested".into(),
            )),
            _ => Err(ContractValidationError(format!(
                "reconciled mode for kind {kind} requires source_spec.mode of relist or rewalk"
            ))),
        };
    }
    let cols = source_spec
        .and_then(|spec| spec.get("order_by"))
        .and_then(|value| value.as_array())
        .ok_or_else(|| {
            ContractValidationError("reconciled mode requires a single order_by column".into())
        })?;
    if cols.len() != 1 {
        let names = cols.iter().map(column_name).collect::<Vec<_>>().join(", ");
        return Err(ContractValidationError(format!(
            "reconciled mode does not support composite key ({names})"
        )));
    }
    let name = column_name(&cols[0]);
    let ty = cols[0]
        .get("type")
        .and_then(|value| value.as_str())
        .unwrap_or("unknown");
    match ty {
        "int2" | "int4" | "int8" => Ok(ReconcileDomain::IntegerKey),
        "timestamptz" => Ok(ReconcileDomain::TimestampMicros),
        _ => Err(ContractValidationError(format!(
            "reconciled mode does not support column {name} of type {ty}"
        ))),
    }
}

fn column_name(value: &serde_json::Value) -> String {
    value
        .get("column")
        .or_else(|| value.get("field"))
        .or_else(|| value.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("order_by")
        .to_string()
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
    if matches!(kind, "s3" | "file")
        && source_spec
            .and_then(|spec| spec.get("mode"))
            .and_then(|value| value.as_str())
            == Some("inventory")
    {
        return Err(ContractValidationError(
            "inventory mode is deferred; AWS Inventory reports are untested".into(),
        ));
    }
    let caps = if matches!(kind, "s3" | "file") {
        object_capabilities(source_spec)
    } else {
        capabilities_for(kind, source_spec)
    };
    if !caps.supports(mode) {
        if matches!(kind, "s3" | "file") && mode == ConsumptionMode::Monotonic {
            let directory = source_spec
                .and_then(|spec| spec.get("bucket_type"))
                .and_then(|value| value.as_str())
                == Some("directory");
            if directory {
                return Err(ContractValidationError(
                    "directory buckets do not support monotonic mode".into(),
                ));
            }
            return Err(ContractValidationError(
                "monotonic object and file groups require source_spec.ordering of producer_monotonic; listing order is not arrival order".into(),
            ));
        }
        return Err(ContractValidationError(format!(
            "consumption mode '{}' is not supported for kind '{kind}'",
            mode.as_str()
        )));
    }
    if mode == ConsumptionMode::Sealed && !boundary.is_finite() {
        return Err(ContractValidationError(
            "sealed mode requires a finite source boundary (synthetic total, sealed_max_key, sealed_snapshot_id, or manifest.sha256)".into(),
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

    if source_spec.and_then(|spec| spec.get("reconcile")).is_some() {
        return Err(ContractValidationError(
            "reconcile belongs on the group request, not source_spec".into(),
        ));
    }
    if reconcile.is_some() && mode != ConsumptionMode::Reconciled {
        return Err(ContractValidationError(
            "reconcile requires consumption_mode=reconciled".into(),
        ));
    }
    let policy = if mode == ConsumptionMode::Reconciled {
        let mut policy = parse_reconcile_policy(source_spec, reconcile);
        let domain = classify_reconcile_domain(kind, source_spec)?;
        policy.domain = Some(domain);
        if domain == ReconcileDomain::TimestampMicros {
            let column = source_spec
                .and_then(|spec| spec.get("order_by"))
                .and_then(|value| value.as_array())
                .and_then(|cols| cols.first())
                .map(column_name)
                .unwrap_or_else(|| "order_by".into());
            if policy.lookback_ms.unwrap_or(0) == 0 {
                return Err(ContractValidationError(format!(
                    "lookback_ms is required for column {column} of type timestamptz"
                )));
            }
        }
        policy.validate().map_err(ContractValidationError)?;
        Some(policy)
    } else {
        None
    };

    let provenance = provenance_for(kind, mode, connection_id);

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
            .and_then(|spec| spec.get("sealed_snapshot_id"))
            .and_then(|value| value.as_str())
            .or_else(|| {
                source_spec
                    .and_then(|spec| spec.pointer("/manifest/sha256"))
                    .and_then(|value| value.as_str())
            });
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
            Some(
                &serde_json::json!({"table": "t", "order_by": [{"column": "id", "type": "int8"}]}),
            ),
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
    fn rejects_composite_text_and_timestamp_without_duration() {
        let composite = serde_json::json!({
            "order_by": [
                {"column": "created_at", "type": "timestamptz"},
                {"column": "id", "type": "int8"}
            ]
        });
        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&composite),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("composite"), "{err}");
        assert!(err.0.contains("created_at"), "{err}");

        let text = serde_json::json!({"order_by": [{"column": "name", "type": "text"}]});
        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&text),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("name"), "{err}");
        assert!(err.0.contains("text"), "{err}");

        let bytea = serde_json::json!({"order_by": [{"column": "key", "type": "bytea"}]});
        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&bytea),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("bytea"), "{err}");

        let ts = serde_json::json!({"order_by": [{"column": "created_at", "type": "timestamptz"}]});
        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&ts),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("lookback_ms"), "{err}");
        assert!(err.0.contains("created_at"), "{err}");

        let ok = validate_contract(
            "postgres",
            Some("pg"),
            Some(&ts),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            Some(&ReconcilePolicy {
                lookback_ms: Some(5_000),
                ..ReconcilePolicy::default()
            }),
        )
        .unwrap();
        assert_eq!(
            ok.run.reconcile.unwrap().domain,
            Some(ReconcileDomain::TimestampMicros)
        );
    }

    #[test]
    fn rejects_reconcile_on_the_wrong_mode_and_in_source_spec() {
        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&serde_json::json!({"order_by": [{"column": "id", "type": "int8"}]})),
            ConsumptionMode::BestEffort,
            SourceBoundary::None,
            "g",
            Some(&ReconcilePolicy::default()),
        )
        .unwrap_err();
        assert!(err.0.contains("consumption_mode=reconciled"), "{err}");

        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&serde_json::json!({
                "order_by": [{"column": "id", "type": "int8"}],
                "reconcile": {"lookback_keys": 10}
            })),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("source_spec"), "{err}");
    }

    #[test]
    fn rejects_zero_quota_and_zero_lookback() {
        let spec = serde_json::json!({"order_by": [{"column": "id", "type": "int8"}]});
        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&spec),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            Some(&ReconcilePolicy {
                ledger_quota: 0,
                ..ReconcilePolicy::default()
            }),
        )
        .unwrap_err();
        assert!(err.0.contains("ledger_quota"), "{err}");

        let err = validate_contract(
            "postgres",
            Some("pg"),
            Some(&spec),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            Some(&ReconcilePolicy {
                lookback_keys: 0,
                ..ReconcilePolicy::default()
            }),
        )
        .unwrap_err();
        assert!(err.0.contains("lookback_keys"), "{err}");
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

    #[test]
    fn existing_kinds_keep_their_capabilities() {
        let full = SourceCapabilities {
            best_effort: true,
            monotonic: true,
            sealed: true,
            reconciled: true,
        };
        assert_eq!(capabilities_for("synthetic", None), full);
        assert!(capabilities_for("postgres", None).reconciled);
        assert!(!capabilities_for("mongodb", None).reconciled);
        assert!(!capabilities_for("redis", None).monotonic);
        assert!(capabilities_for("scylla", None).sealed);
        assert!(capabilities_for("unknown", None).best_effort);
        assert!(!capabilities_for("unknown", None).monotonic);
        assert_eq!(
            provenance_for("postgres", ConsumptionMode::Monotonic, Some("pg")),
            GuaranteeProvenance::RuntimeValidated
        );
        assert_eq!(
            provenance_for("postgres", ConsumptionMode::BestEffort, Some("pg")),
            GuaranteeProvenance::OperatorAsserted
        );
    }

    #[test]
    fn object_modes_match_the_matrix_and_pin_the_digest() {
        let list = serde_json::json!({"mode": "list"});
        let caps = object_capabilities(Some(&list));
        assert!(caps.best_effort);
        assert!(!caps.monotonic);
        let ordered = serde_json::json!({"mode": "list", "ordering": "producer_monotonic"});
        assert!(object_capabilities(Some(&ordered)).monotonic);
        let directory = serde_json::json!({
            "mode": "list",
            "ordering": "producer_monotonic",
            "bucket_type": "directory"
        });
        assert!(!object_capabilities(Some(&directory)).monotonic);
        let err = validate_contract(
            "s3",
            Some("s3"),
            Some(&directory),
            ConsumptionMode::Monotonic,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(err.0.contains("directory"));
        let manifest = serde_json::json!({
            "mode": "manifest",
            "manifest": {"sha256": "abc"}
        });
        assert!(object_capabilities(Some(&manifest)).sealed);
        let boundary =
            resolve_boundary("s3", 0, ConsumptionMode::Sealed, None, Some(&manifest)).unwrap();
        assert_eq!(
            boundary,
            SourceBoundary::Snapshot {
                snapshot_id: "abc".into()
            }
        );
        let other = serde_json::json!({
            "mode": "manifest",
            "manifest": {"sha256": "def"}
        });
        let a = validate_contract(
            "s3",
            Some("s3"),
            Some(&manifest),
            ConsumptionMode::Sealed,
            boundary,
            "g",
            None,
        )
        .unwrap();
        let b = validate_contract(
            "s3",
            Some("s3"),
            Some(&other),
            ConsumptionMode::Sealed,
            SourceBoundary::Snapshot {
                snapshot_id: "def".into(),
            },
            "g",
            None,
        )
        .unwrap();
        assert_ne!(a.run.fingerprint, b.run.fingerprint);
        assert_eq!(a.run.provenance, GuaranteeProvenance::RuntimeValidated);
        let monotonic = validate_contract(
            "file",
            Some("files"),
            Some(&serde_json::json!({"mode": "walk", "ordering": "producer_monotonic"})),
            ConsumptionMode::Monotonic,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap();
        assert_eq!(
            monotonic.run.provenance,
            GuaranteeProvenance::OperatorAsserted
        );
        let relist = validate_contract(
            "s3",
            Some("s3"),
            Some(&serde_json::json!({"mode": "relist", "bucket": "b"})),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap();
        assert_eq!(
            relist.run.reconcile.unwrap().domain,
            Some(ReconcileDomain::Snapshot)
        );
        let inventory = validate_contract(
            "s3",
            Some("s3"),
            Some(&serde_json::json!({"mode": "inventory"})),
            ConsumptionMode::Reconciled,
            SourceBoundary::None,
            "g",
            None,
        )
        .unwrap_err();
        assert!(inventory.0.contains("deferred"));
    }
}
