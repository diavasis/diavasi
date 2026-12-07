use serde::{Deserialize, Serialize};

use crate::core::{
    DiscoveryFrontier, GroupConfig, GroupId, GroupLifecycle, LogicalCursor, RunMeta,
};

/// Ciphertext plus nonce for a sealed connection secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealedSecret {
    /// The 12-byte ChaCha20-Poly1305 nonce, random per secret.
    pub nonce: Vec<u8>,
    /// The encrypted secret with its authentication tag.
    pub ciphertext: Vec<u8>,
}

/// Persisted connection definition. Secrets are sealed at rest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionRecord {
    /// Connection id, unique within the store.
    pub id: String,
    /// Adapter kind label (`"synthetic"`, `"postgres"`, ...).
    pub kind: String,
    /// Non-secret configuration JSON.
    pub config_json: serde_json::Value,
    /// The password or token, sealed with the store key.
    pub sealed_secret: SealedSecret,
}

/// Durable group definition fields (no buffer / inflight / fetched cursor).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupRecord {
    /// The group configuration.
    pub config: GroupConfig,
    /// The lifecycle the running group last recorded. `Running` or `Draining` groups resume when the server starts.
    pub lifecycle: GroupLifecycle,
    /// The id the next assigned batch gets.
    pub next_batch_id: u64,
    /// A free-text label for the ordering the source promises, such as
    /// `postgres-keyset`. Stored and shown; not interpreted.
    pub ordering_contract: String,
    /// When set, the group reads this connection instead of the synthetic source.
    #[serde(default)]
    pub connection_id: Option<String>,
    /// Adapter query contract. Absent for synthetic groups.
    #[serde(default)]
    pub source_spec: Option<serde_json::Value>,
    /// Consumption run identity (mode, boundary, fingerprint, outcome).
    /// Absent in schema v1 JSON; filled by migration or create.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunMeta>,
}

impl GroupRecord {
    /// The group id.
    pub fn group_id(&self) -> &GroupId {
        &self.config.group_id
    }

    /// Effective run metadata, using legacy best-effort defaults when absent.
    pub fn run_or_legacy(&self) -> RunMeta {
        self.run.clone().unwrap_or_else(|| {
            let kind = if self.connection_id.is_some() {
                "unknown"
            } else {
                "synthetic"
            };
            RunMeta::legacy_best_effort(
                self.config.group_id.as_str(),
                kind,
                self.connection_id.as_deref(),
                self.source_spec.as_ref(),
                crate::core::SourceBoundary::None,
            )
        })
    }
}

/// Checkpoint payload stored under a group id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CheckpointRecord {
    pub cursor: LogicalCursor,
    /// Furthest ingested discovery position; defaults to `cursor` for v1 rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovery_frontier: Option<DiscoveryFrontier>,
}

impl CheckpointRecord {
    pub(crate) fn new(cursor: LogicalCursor) -> Self {
        Self {
            discovery_frontier: Some(cursor.clone()),
            cursor,
        }
    }

    pub(crate) fn with_frontier(cursor: LogicalCursor, frontier: LogicalCursor) -> Self {
        Self {
            discovery_frontier: Some(frontier),
            cursor,
        }
    }

    pub(crate) fn frontier(&self) -> DiscoveryFrontier {
        self.discovery_frontier
            .clone()
            .unwrap_or_else(|| self.cursor.clone())
    }
}
