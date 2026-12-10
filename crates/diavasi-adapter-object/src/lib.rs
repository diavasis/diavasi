//! S3 and local-file sources. Payloads are references, not object bytes.
//!
//! See `docs/adr/0016-object-and-file-sources.md` and `docs/adapters/object.md`.

#![deny(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]

mod envelope;
mod file;
mod manifest;
mod order;
mod s3;
mod spec;

pub use envelope::{
    ENVELOPE_JSON_SCHEMA, ENVELOPE_SCHEMA, ObjectEnvelope, Retrieval, decode_envelope,
};
pub use file::{FileSource, read_confined};
pub use manifest::{MANIFEST_JSON_SCHEMA, MANIFEST_SCHEMA, sha256_hex};
pub use s3::{ObjectSource, get_object_bytes, path_round_trips};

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
        source_spec: Option<&serde_json::Value>,
    ) -> diavasi::core::SourceCapabilities {
        diavasi::core::object_capabilities(source_spec)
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
        source_spec: Option<&serde_json::Value>,
    ) -> diavasi::core::SourceCapabilities {
        diavasi::core::object_capabilities(source_spec)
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
