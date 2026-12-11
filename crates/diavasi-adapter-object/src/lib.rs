//! S3 and local-file sources. Payloads are references, not object bytes.
//!
//! See `docs/adr/0016-object-and-file-sources.md` and `docs/adapters/object.md`.
//!
//! The `diavasi` binary's `RoutingFactory` delegates kind `s3` to [`S3Factory`]
//! and kind `file` to [`FileFactory`]. Register both before serving:
//!
//! ```
//! use std::sync::Arc;
//! use diavasi::runtime::SourceFactory;
//! use diavasi_adapter_object::{FileFactory, S3Factory};
//!
//! let factories: Vec<Arc<dyn SourceFactory>> = vec![Arc::new(S3Factory), Arc::new(FileFactory)];
//! assert_eq!(factories[0].kind(), "s3");
//! assert_eq!(factories[1].kind(), "file");
//! ```

#![deny(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]

mod envelope;
mod file;
mod manifest;
mod order;
mod s3;
mod spec;

pub use envelope::{
    ENVELOPE_JSON_SCHEMA, ENVELOPE_SCHEMA, EnvelopeIdentity, ObjectEnvelope, Retrieval,
    decode_envelope,
};
pub use file::{FileSource, read_confined};
pub use manifest::{MANIFEST_JSON_SCHEMA, MANIFEST_SCHEMA, sha256_hex};
pub use s3::{ObjectClient, ObjectSource, path_round_trips};
pub use spec::S3Spec;

use diavasi::core::RecordSource;
use diavasi::runtime::{SourceFactory, SourceOpen};
use futures::future::BoxFuture;

/// Factory for connection kind `s3`.
pub struct S3Factory;

/// Factory for connection kind `file`.
pub struct FileFactory;

impl SourceFactory for S3Factory {
    fn kind(&self) -> &str {
        "s3"
    }

    fn capabilities(
        &self,
        kind: &str,
        source_spec: Option<&serde_json::Value>,
    ) -> diavasi::core::SourceCapabilities {
        parsed_capabilities(kind, self.kind(), source_spec, true)
    }

    fn open(
        &self,
        request: SourceOpen,
    ) -> BoxFuture<'static, Result<Box<dyn RecordSource>, String>> {
        Box::pin(async move {
            let source = ObjectSource::open(request).await?;
            Ok(Box::new(source) as Box<dyn RecordSource>)
        })
    }

    fn validate(&self, request: SourceOpen) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async move { ObjectSource::validate(request).await })
    }
}

impl SourceFactory for FileFactory {
    fn kind(&self) -> &str {
        "file"
    }

    fn capabilities(
        &self,
        kind: &str,
        source_spec: Option<&serde_json::Value>,
    ) -> diavasi::core::SourceCapabilities {
        parsed_capabilities(kind, self.kind(), source_spec, false)
    }

    fn open(
        &self,
        request: SourceOpen,
    ) -> BoxFuture<'static, Result<Box<dyn RecordSource>, String>> {
        Box::pin(async move {
            let source = FileSource::open(request).await?;
            Ok(Box::new(source) as Box<dyn RecordSource>)
        })
    }

    fn validate(&self, request: SourceOpen) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async move { FileSource::validate(request).await })
    }
}

fn parsed_capabilities(
    kind: &str,
    factory_kind: &str,
    source_spec: Option<&serde_json::Value>,
    object: bool,
) -> diavasi::core::SourceCapabilities {
    if kind != factory_kind {
        return diavasi::core::contract_validate::capabilities_for(kind, source_spec);
    }
    let Some(value) = source_spec else {
        return diavasi::core::SourceCapabilities::default();
    };
    let parsed = if object {
        spec::S3Spec::parse(value).map(|spec| {
            spec::mode_capabilities(
                spec.mode,
                spec.ordering.as_deref(),
                spec.bucket_type.as_deref(),
            )
        })
    } else {
        spec::FileSpec::parse(value)
            .map(|spec| spec::mode_capabilities(spec.mode, spec.ordering.as_deref(), None))
    };
    parsed.unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_follow_the_parsed_spec() {
        let sha = "ab".repeat(32);
        let list = serde_json::json!({"bucket": "b", "mode": "list"});
        let caps = S3Factory.capabilities("s3", Some(&list));
        assert!(caps.best_effort);
        assert!(!caps.monotonic);
        assert!(!caps.sealed);
        let ordered = serde_json::json!({
            "bucket": "b",
            "mode": "list",
            "ordering": "producer_monotonic"
        });
        assert!(S3Factory.capabilities("s3", Some(&ordered)).monotonic);
        let directory = serde_json::json!({
            "bucket": "b",
            "mode": "list",
            "ordering": "producer_monotonic",
            "bucket_type": "directory"
        });
        assert!(!S3Factory.capabilities("s3", Some(&directory)).monotonic);
        let short = serde_json::json!({
            "bucket": "b",
            "mode": "manifest",
            "manifest": {"key": "m", "sha256": "abc"}
        });
        assert!(!S3Factory.capabilities("s3", Some(&short)).sealed);
        let manifest = serde_json::json!({
            "bucket": "b",
            "mode": "manifest",
            "manifest": {"key": "m", "sha256": sha}
        });
        let sealed = S3Factory.capabilities("s3", Some(&manifest));
        assert!(sealed.sealed);
        assert!(!sealed.best_effort);
        let relist = serde_json::json!({"bucket": "b", "mode": "relist"});
        assert!(S3Factory.capabilities("s3", Some(&relist)).reconciled);
        let walk = serde_json::json!({
            "root_id": "docs",
            "mode": "walk",
            "ordering": "producer_monotonic"
        });
        assert!(FileFactory.capabilities("file", Some(&walk)).monotonic);
        assert!(!FileFactory.capabilities("file", Some(&walk)).sealed);
    }

    fn connection(kind: &str, config: serde_json::Value) -> diavasi::store::ConnectionRecord {
        diavasi::store::ConnectionRecord {
            id: "c".into(),
            kind: kind.into(),
            config_json: config,
            sealed_secret: diavasi::store::SealedSecret {
                nonce: vec![0; 12],
                ciphertext: Vec::new(),
            },
        }
    }

    #[tokio::test]
    async fn factories_open_and_validate_a_file_root() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), b"a").unwrap();
        let request = SourceOpen {
            connection: connection(
                "file",
                serde_json::json!({"root": dir.path().to_str().unwrap()}),
            ),
            source_spec: serde_json::json!({"root_id": "docs", "mode": "walk"}),
            secret: Vec::new(),
            group_id: "g".into(),
            metrics: None,
        };
        FileFactory
            .validate(SourceOpen {
                connection: connection(
                    "file",
                    serde_json::json!({"root": dir.path().to_str().unwrap()}),
                ),
                source_spec: serde_json::json!({"root_id": "docs", "mode": "walk"}),
                secret: Vec::new(),
                group_id: String::new(),
                metrics: None,
            })
            .await
            .unwrap();
        let mut source = FileFactory.open(request).await.unwrap();
        let page = source.fetch_after(&None, 10).await.unwrap();
        assert_eq!(page.len(), 1);
        let missing = FileFactory.validate(SourceOpen {
            connection: connection("file", serde_json::json!({"root": "/no/such/diavasi-root"})),
            source_spec: serde_json::json!({"root_id": "docs", "mode": "walk"}),
            secret: Vec::new(),
            group_id: String::new(),
            metrics: None,
        });
        assert!(missing.await.is_err());
        let bad = S3Factory.open(SourceOpen {
            connection: connection("s3", serde_json::json!({"region": "us-east-1"})),
            source_spec: serde_json::json!({"mode": "list"}),
            secret: Vec::new(),
            group_id: "g".into(),
            metrics: None,
        });
        assert!(bad.await.is_err());
        let bad_validate = S3Factory.validate(SourceOpen {
            connection: connection("s3", serde_json::json!({"region": "us-east-1"})),
            source_spec: serde_json::json!({"bucket": "b", "mode": "walk"}),
            secret: Vec::new(),
            group_id: String::new(),
            metrics: None,
        });
        assert!(bad_validate.await.is_err());
    }
}
