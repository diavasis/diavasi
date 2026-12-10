//! S3 and MinIO. The payload is a reference envelope. The server does not
//! download object bodies.

use std::sync::Arc;
use std::time::Duration;

use diavasi::core::{
    LogicalCursor, OrderingAtom, OrderingValue, ReconcileScanPage, Record, RecordSource,
    SourceError,
};
use diavasi::observe::ObjectMetrics;
use diavasi::runtime::SourceOpen;
use futures::StreamExt;
use futures::future::BoxFuture;
use object_store::path::Path;
use object_store::{GetOptions, ObjectMeta, ObjectStore};

use crate::envelope::{
    ObjectEnvelope, Retrieval, decode_envelope, encode_envelope, identity_bytes, ordering_bytes,
    ordering_index,
};
use crate::manifest::{parse_manifest, require_digest};
use crate::spec::{DiscoveryMode, S3Config, S3Spec, parse_secret};

/// An S3 listing, manifest, or prefix re-list.
pub struct ObjectSource {
    store: Arc<dyn ObjectStore>,
    spec: S3Spec,
    source_id: String,
    endpoint: Option<String>,
    group_id: String,
    metrics: Option<ObjectMetrics>,
    manifest: Option<crate::manifest::Manifest>,
    weaker_logged: bool,
}

impl ObjectSource {
    /// Open from a stored connection. The secret is static keys or empty.
    pub async fn open(request: SourceOpen) -> Result<Self, String> {
        let spec = S3Spec::parse(&request.source_spec)?;
        let config = S3Config::parse(&request.connection.config_json)?;
        let store = build_store(&config, &request.secret, &spec.bucket)?;
        Ok(Self::from_store(
            store,
            spec,
            request.connection.id,
            config.endpoint,
            request.group_id,
            request.metrics,
        ))
    }

    /// Validate the spec and that the client can be built. Does not list.
    pub async fn validate(request: SourceOpen) -> Result<(), String> {
        let spec = S3Spec::parse(&request.source_spec)?;
        let config = S3Config::parse(&request.connection.config_json)?;
        let _ = build_store(&config, &request.secret, &spec.bucket)?;
        Ok(())
    }

    pub(crate) fn from_store(
        store: Arc<dyn ObjectStore>,
        spec: S3Spec,
        source_id: String,
        endpoint: Option<String>,
        group_id: String,
        metrics: Option<ObjectMetrics>,
    ) -> Self {
        Self {
            store,
            spec,
            source_id,
            endpoint,
            group_id,
            metrics,
            manifest: None,
            weaker_logged: false,
        }
    }

    fn note_error(&self, class: &'static str) {
        if let Some(metrics) = &self.metrics {
            metrics.record_error(&self.group_id, "s3", class);
        }
        tracing::warn!(adapter = "s3", class, "object source error");
    }

    async fn list_after(
        &self,
        after_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ObjectMeta>, SourceError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let prefix = prefix_path(&self.spec.prefix)?;
        let offset = match after_key {
            Some(key) => Some(parse_key(key)?),
            None => None,
        };
        let metas = with_retry(|| async {
            let mut stream = match &offset {
                Some(offset) => self.store.list_with_offset(prefix.as_ref(), offset),
                None => self.store.list(prefix.as_ref()),
            };
            let mut out = Vec::new();
            while let Some(item) = stream.next().await {
                let meta = item?;
                let key = meta.location.to_string();
                if !self.spec.prefix.is_empty() && !key.starts_with(&self.spec.prefix) {
                    continue;
                }
                if after_key.is_some_and(|after| key.as_str() <= after) {
                    continue;
                }
                out.push(meta);
                if out.len() >= limit {
                    break;
                }
            }
            out.sort_by(|left, right| left.location.as_ref().cmp(right.location.as_ref()));
            Ok(out)
        })
        .await
        .inspect_err(|err| self.note_error(class_of(err)))?;
        let metadata_bytes: u64 = metas
            .iter()
            .map(|meta| meta.location.as_ref().len() as u64)
            .sum();
        if let Some(metrics) = &self.metrics {
            metrics.record_list(&self.group_id, "s3", metas.len() as u64, metadata_bytes);
            metrics.set_scan_progress(&self.group_id, "s3", metas.len() as u64);
        }
        Ok(metas)
    }

    fn record_from_meta(
        &self,
        meta: &ObjectMeta,
        ordering: OrderingValue,
    ) -> Result<Record, SourceError> {
        let key = meta.location.to_string();
        let version = meta.version.clone().or_else(|| meta.e_tag.clone());
        let identity = String::from_utf8(identity_bytes(&key, version.as_deref()))
            .map_err(|_| SourceError::Contract("object identity is not utf-8".into()))?;
        let envelope = ObjectEnvelope {
            schema: crate::envelope::ENVELOPE_SCHEMA.into(),
            source_id: self.source_id.clone(),
            key,
            identity,
            version,
            size: Some(meta.size as u64),
            content_type: None,
            checksum: None,
            retrieval: Retrieval::Object {
                bucket: self.spec.bucket.clone(),
                endpoint: self.endpoint.clone(),
            },
            weaker: false,
        };
        Ok(Record {
            ordering,
            payload: encode_envelope(&envelope).map_err(SourceError::Contract)?,
        })
    }

    async fn ensure_manifest(&mut self) -> Result<(), SourceError> {
        if self.manifest.is_some() {
            return Ok(());
        }
        let manifest_ref = self
            .spec
            .manifest
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest mode requires a manifest".into()))?;
        let key = manifest_ref
            .key
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest.key is required".into()))?;
        if !path_round_trips(&key) {
            self.note_error("get_meta");
            return Err(SourceError::Contract(
                "manifest key cannot be represented as an object path".into(),
            ));
        }
        let pinned = manifest_ref.version_id.is_some() || manifest_ref.etag.is_some();
        let bytes = if pinned {
            self.read_manifest(&key, &manifest_ref, false).await?
        } else {
            let (first, etag) = self.read_manifest_unpinned(&key).await?;
            require_digest(&first, &manifest_ref.sha256, self.spec.max_manifest_bytes)
                .map_err(SourceError::Contract)?;
            let mut pinned_ref = manifest_ref.clone();
            pinned_ref.etag = etag;
            let second = self.read_manifest(&key, &pinned_ref, true).await?;
            if second != first {
                self.note_error("version_mismatch");
                return Err(SourceError::VersionMismatch(
                    "manifest changed between the hash pass and the read".into(),
                ));
            }
            second
        };
        if pinned {
            require_digest(&bytes, &manifest_ref.sha256, self.spec.max_manifest_bytes)
                .map_err(SourceError::Contract)?;
        }
        let manifest = parse_manifest(
            &bytes,
            self.spec.max_manifest_bytes,
            self.spec.max_manifest_entries,
        )
        .map_err(SourceError::Contract)?;
        if manifest.weaker && !self.weaker_logged {
            tracing::warn!(
                adapter = "s3",
                "sealed manifest has entries without a version; the contract is weaker"
            );
            self.weaker_logged = true;
        }
        self.manifest = Some(manifest);
        Ok(())
    }

    async fn read_manifest_unpinned(
        &self,
        key: &str,
    ) -> Result<(Vec<u8>, Option<String>), SourceError> {
        let path = parse_key(key)?;
        let get = with_retry(|| self.store.get(&path))
            .await
            .inspect_err(|err| self.note_error(class_of(err)))?;
        let etag = get.meta.e_tag.clone();
        let bytes = read_capped(get, self.spec.max_manifest_bytes).await?;
        Ok((bytes, etag))
    }

    async fn read_manifest(
        &self,
        key: &str,
        manifest: &crate::spec::ManifestRef,
        if_match: bool,
    ) -> Result<Vec<u8>, SourceError> {
        let path = parse_key(key)?;
        let mut options = GetOptions::default();
        if let Some(version) = &manifest.version_id {
            options.version = Some(version.clone());
        }
        if if_match || manifest.version_id.is_none() {
            if let Some(etag) = &manifest.etag {
                options.if_match = Some(etag.clone());
            }
        }
        let get = with_retry(|| self.store.get_opts(&path, options.clone()))
            .await
            .inspect_err(|err| self.note_error(class_of(err)))?;
        read_capped(get, self.spec.max_manifest_bytes).await
    }

    fn manifest_records(
        &self,
        cursor: Option<u64>,
        limit: usize,
    ) -> Result<Vec<Record>, SourceError> {
        let manifest = self
            .manifest
            .as_ref()
            .ok_or_else(|| SourceError::Contract("manifest is not loaded".into()))?;
        let start = cursor.map(|index| index.saturating_add(1)).unwrap_or(0) as usize;
        let mut out = Vec::new();
        for (offset, entry) in manifest.entries.iter().enumerate().skip(start) {
            if out.len() >= limit {
                break;
            }
            if !path_round_trips(&entry.key) {
                return Err(SourceError::Contract(
                    "a manifest key cannot be represented as an object path".into(),
                ));
            }
            let version = entry.version.clone().or(entry.etag.clone());
            let weaker = version.is_none();
            let envelope = ObjectEnvelope {
                schema: crate::envelope::ENVELOPE_SCHEMA.into(),
                source_id: self.source_id.clone(),
                key: entry.key.clone(),
                identity: entry.identity.clone(),
                version,
                size: entry.size,
                content_type: entry.content_type.clone(),
                checksum: entry.checksum.clone(),
                retrieval: Retrieval::Object {
                    bucket: self.spec.bucket.clone(),
                    endpoint: self.endpoint.clone(),
                },
                weaker,
            };
            out.push(Record {
                ordering: ordering_index(offset as u64),
                payload: encode_envelope(&envelope).map_err(SourceError::Contract)?,
            });
        }
        Ok(out)
    }
}

impl RecordSource for ObjectSource {
    fn fetch_after<'a>(
        &'a mut self,
        cursor: &'a LogicalCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>> {
        Box::pin(async move {
            match self.spec.mode {
                DiscoveryMode::Manifest => {
                    self.ensure_manifest().await?;
                    let index = cursor_u64(cursor)?;
                    self.manifest_records(index, limit)
                }
                DiscoveryMode::List | DiscoveryMode::Relist => {
                    let after = cursor_key(cursor, self.spec.mode)?;
                    let metas = self.list_after(after.as_deref(), limit).await?;
                    let mut records = Vec::with_capacity(metas.len());
                    for meta in &metas {
                        let key = meta.location.to_string();
                        let version = meta.version.clone().or_else(|| meta.e_tag.clone());
                        let ordering = if self.spec.mode == DiscoveryMode::Relist {
                            ordering_bytes(&identity_bytes(&key, version.as_deref()))
                                .map_err(SourceError::Contract)?
                        } else {
                            ordering_bytes(key.as_bytes()).map_err(SourceError::Contract)?
                        };
                        records.push(self.record_from_meta(meta, ordering)?);
                    }
                    Ok(records)
                }
                DiscoveryMode::Walk | DiscoveryMode::Rewalk => Err(SourceError::Contract(
                    "file modes are not served by the s3 source".into(),
                )),
            }
        })
    }

    fn fetch_exact<'a>(
        &'a mut self,
        keys: &'a [OrderingValue],
    ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>> {
        Box::pin(async move {
            let mut out = Vec::new();
            match self.spec.mode {
                DiscoveryMode::Manifest => {
                    self.ensure_manifest().await?;
                    for key in keys {
                        let Some(index) = u64_atom(key) else {
                            continue;
                        };
                        let page = self.manifest_records(index.checked_sub(1), 1)?;
                        if let Some(record) = page.into_iter().next() {
                            if &record.ordering == key {
                                out.push(record);
                            }
                        }
                    }
                }
                DiscoveryMode::List | DiscoveryMode::Relist => {
                    for key in keys {
                        let Some(bytes) = bytes_atom(key) else {
                            continue;
                        };
                        let key_str = std::str::from_utf8(
                            bytes.split(|byte| *byte == 0).next().unwrap_or(bytes),
                        )
                        .map_err(|_| SourceError::Contract("object key is not utf-8".into()))?;
                        let path = parse_key(key_str)?;
                        let meta = with_retry(|| self.store.head(&path))
                            .await
                            .inspect_err(|err| self.note_error(class_of(err)))?;
                        out.push(self.record_from_meta(&meta, key.clone())?);
                    }
                }
                DiscoveryMode::Walk | DiscoveryMode::Rewalk => {}
            }
            Ok(out)
        })
    }

    fn reconcile_scan<'a>(
        &'a mut self,
        window_lo: &'a LogicalCursor,
        window_hi: &'a LogicalCursor,
        continuation: &'a LogicalCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<ReconcileScanPage, SourceError>> {
        Box::pin(async move {
            if self.spec.mode != DiscoveryMode::Relist {
                return Err(SourceError::Contract(
                    "s3 reconcile requires source_spec.mode of relist".into(),
                ));
            }
            if window_lo.is_some() || window_hi.is_some() {
                return Err(SourceError::Contract(
                    "snapshot reconcile does not use a key window".into(),
                ));
            }
            let after = cursor_key(continuation, DiscoveryMode::Relist)?;
            let metas = self.list_after(after.as_deref(), limit).await?;
            let complete = metas.len() < limit;
            let mut records = Vec::with_capacity(metas.len());
            for meta in &metas {
                let key = meta.location.to_string();
                let version = meta.version.clone().or_else(|| meta.e_tag.clone());
                let ordering = ordering_bytes(&identity_bytes(&key, version.as_deref()))
                    .map_err(SourceError::Contract)?;
                records.push(self.record_from_meta(meta, ordering)?);
            }
            let continuation = if complete {
                None
            } else {
                records.last().map(|record| record.ordering.clone())
            };
            Ok(ReconcileScanPage {
                records,
                continuation,
                window_complete: complete,
                below_window_hint: 0,
                band_counts: Vec::new(),
            })
        })
    }
}

/// True when `object_store`'s path type can hold `key` unchanged.
pub fn path_round_trips(key: &str) -> bool {
    match Path::parse(key) {
        Ok(path) => path.as_ref() == key,
        Err(_) => false,
    }
}

fn prefix_path(prefix: &str) -> Result<Option<Path>, SourceError> {
    if prefix.is_empty() {
        return Ok(None);
    }
    // A trailing slash is a directory prefix. Path rejects it, so the parent
    // path is listed and keys are filtered by the original string.
    let trimmed = prefix.trim_end_matches('/');
    if trimmed.is_empty() {
        return Ok(None);
    }
    Ok(Some(parse_key(trimmed)?))
}

fn parse_key(key: &str) -> Result<Path, SourceError> {
    Path::parse(key).map_err(|_| SourceError::Contract("object key is not a valid path".into()))
}

fn u64_atom(value: &OrderingValue) -> Option<u64> {
    match value.atoms() {
        [OrderingAtom::U64(index)] => Some(*index),
        _ => None,
    }
}

fn bytes_atom(value: &OrderingValue) -> Option<&[u8]> {
    match value.atoms() {
        [OrderingAtom::Bytes(bytes)] => Some(bytes),
        _ => None,
    }
}

fn cursor_u64(cursor: &LogicalCursor) -> Result<Option<u64>, SourceError> {
    match cursor {
        None => Ok(None),
        Some(value) => match value.atoms() {
            [OrderingAtom::U64(index)] => Ok(Some(*index)),
            _ => Err(SourceError::Contract(
                "manifest cursor must be an entry index".into(),
            )),
        },
    }
}

fn cursor_key(cursor: &LogicalCursor, mode: DiscoveryMode) -> Result<Option<String>, SourceError> {
    let Some(value) = cursor else {
        return Ok(None);
    };
    let bytes = match value.atoms() {
        [OrderingAtom::Bytes(bytes)] => bytes,
        _ => {
            return Err(SourceError::Contract(
                "object cursor must be key bytes".into(),
            ));
        }
    };
    let key = if mode == DiscoveryMode::Relist {
        bytes.split(|byte| *byte == 0).next().unwrap_or(bytes)
    } else {
        bytes.as_slice()
    };
    let key = std::str::from_utf8(key)
        .map_err(|_| SourceError::Contract("object cursor is not utf-8".into()))?;
    Ok(Some(key.to_string()))
}

fn build_store(
    config: &S3Config,
    secret: &[u8],
    bucket: &str,
) -> Result<Arc<dyn ObjectStore>, String> {
    let keys = parse_secret(secret)?;
    let mut builder = if keys.is_none() {
        object_store::aws::AmazonS3Builder::from_env()
    } else {
        object_store::aws::AmazonS3Builder::new()
    };
    builder = builder
        .with_bucket_name(bucket)
        .with_region(&config.region)
        .with_virtual_hosted_style_request(!config.path_style)
        .with_allow_http(config.allow_http);
    if let Some(endpoint) = &config.endpoint {
        builder = builder.with_endpoint(endpoint);
    }
    if let Some(keys) = keys {
        builder = builder
            .with_access_key_id(keys.access_key_id)
            .with_secret_access_key(keys.secret_access_key);
        if let Some(token) = keys.session_token {
            builder = builder.with_token(token);
        }
    }
    if let Some(ca) = &config.ca_pem {
        let pem = std::fs::read(ca).map_err(|err| format!("reading ca_pem: {err}"))?;
        let cert = object_store::Certificate::from_pem(&pem)
            .map_err(|err| format!("parsing ca_pem: {err}"))?;
        let options = object_store::ClientOptions::new()
            .with_allow_http(config.allow_http)
            .with_root_certificate(cert);
        builder = builder.with_client_options(options);
    }
    let store = builder.build().map_err(|err| format!("s3 client: {err}"))?;
    Ok(Arc::new(store))
}

async fn with_retry<T, F, Fut>(mut op: F) -> Result<T, SourceError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, object_store::Error>>,
{
    let mut delay = Duration::from_millis(20);
    let mut attempt = 0;
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(err) => {
                let mapped = classify(&err);
                if mapped.is_transient() && attempt < 4 {
                    attempt += 1;
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(1));
                    continue;
                }
                return Err(mapped);
            }
        }
    }
}

fn classify(err: &object_store::Error) -> SourceError {
    let text = err.to_string();
    let lower = text.to_ascii_lowercase();
    if lower.contains("slowdown")
        || lower.contains("throttl")
        || lower.contains("too many requests")
        || lower.contains("503")
        || lower.contains("429")
    {
        SourceError::Throttled(text)
    } else if lower.contains("not found") || lower.contains("404") || lower.contains("nosuchkey") {
        SourceError::Missing(text)
    } else if lower.contains("precondition") || lower.contains("412") || lower.contains("conflict")
    {
        SourceError::VersionMismatch(text)
    } else {
        SourceError::Transient(text)
    }
}

fn class_of(err: &SourceError) -> &'static str {
    match err {
        SourceError::Missing(_) => "missing",
        SourceError::VersionMismatch(_) => "version_mismatch",
        SourceError::Throttled(_) => "throttle",
        SourceError::Contract(_) => "get_meta",
        SourceError::Transient(_) => "list",
        _ => "list",
    }
}

async fn read_capped(get: object_store::GetResult, max_bytes: u64) -> Result<Vec<u8>, SourceError> {
    let mut stream = get.into_stream();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| classify(&err))?;
        if out.len() as u64 + chunk.len() as u64 > max_bytes {
            return Err(SourceError::Contract(format!(
                "manifest exceeds {max_bytes} bytes"
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// Decode helper re-export used by tests that round-trip a payload.
#[allow(dead_code)]
/// Fetch object bytes with an optional version id or `If-Match` ETag.
///
/// This is for a worker. The server does not call it. A missing object or a
/// failed validator returns an error the worker can NACK; the bytes of a
/// newer version are not returned in their place.
pub async fn get_object_bytes(
    config_json: &serde_json::Value,
    secret: &[u8],
    bucket: &str,
    key: &str,
    version: Option<&str>,
    etag: Option<&str>,
    max_bytes: u64,
) -> Result<Vec<u8>, String> {
    let config = S3Config::parse(config_json)?;
    let store = build_store(&config, secret, bucket)?;
    let path = parse_key(key).map_err(|err| err.message().to_string())?;
    let mut options = GetOptions::default();
    if let Some(version) = version {
        options.version = Some(version.to_string());
    }
    if let Some(etag) = etag {
        options.if_match = Some(etag.to_string());
    }
    let get = store
        .get_opts(&path, options)
        .await
        .map_err(|err| match classify(&err) {
            SourceError::Missing(_) => format!("missing: {err}"),
            SourceError::VersionMismatch(_) => format!("version_mismatch: {err}"),
            other => other.message().to_string(),
        })?;
    let bytes = read_capped(get, max_bytes)
        .await
        .map_err(|err| err.message().to_string())?;
    Ok(bytes)
}

fn _decode(bytes: &[u8]) -> Result<ObjectEnvelope, String> {
    decode_envelope(bytes)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::envelope::decode_envelope;
    use object_store::ObjectStore;
    use object_store::memory::InMemory;
    use object_store::path::Path;

    #[tokio::test]
    async fn list_payload_does_not_grow_with_the_object() {
        let store = InMemory::new();
        let big = bytes::Bytes::from(vec![9u8; 2_000_000]);
        store.put(&Path::from("p/a"), big.into()).await.unwrap();
        store
            .put(
                &Path::from("p-b"),
                bytes::Bytes::from_static(b"side").into(),
            )
            .await
            .unwrap();
        store
            .put(&Path::from("p/b"), bytes::Bytes::from_static(b"in").into())
            .await
            .unwrap();
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": "docs",
            "prefix": "p/",
            "mode": "list"
        }))
        .unwrap();
        let mut source =
            ObjectSource::from_store(Arc::new(store), spec, "s3".into(), None, "g".into(), None);
        let page = source.fetch_after(&None, 10).await.unwrap();
        let keys: Vec<_> = page
            .iter()
            .map(|record| decode_envelope(&record.payload).unwrap().key)
            .collect();
        assert_eq!(keys, vec!["p/a".to_string(), "p/b".to_string()]);
        assert!(page.iter().all(|record| record.payload.len() < 2048));
        let rest = source
            .fetch_after(&Some(page[0].ordering.clone()), 10)
            .await
            .unwrap();
        assert_eq!(rest.len(), 1);
    }

    #[tokio::test]
    async fn manifest_digest_and_duplicates() {
        let good = br#"{"schema":"diavasi.manifest.v1","namespace":"docs","manifest_id":"m","sealed":true,"entries":[{"identity":"a","key":"a","version":"1"},{"identity":"b","key":"b","etag":"e"}]}"#;
        let sha = crate::manifest::sha256_hex(good);
        let store = InMemory::new();
        store
            .put(
                &Path::from("manifest.json"),
                bytes::Bytes::from_static(good).into(),
            )
            .await
            .unwrap();
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": "docs",
            "mode": "manifest",
            "manifest": {"key": "manifest.json", "sha256": sha, "etag": "ignored"}
        }));
        // etag is optional; a wrong pin must fail closed rather than substitute bytes.
        assert!(spec.is_ok());
        let spec = spec.unwrap();
        let mut source =
            ObjectSource::from_store(Arc::new(store), spec, "s3".into(), None, "g".into(), None);
        let err = source.fetch_after(&None, 10).await.unwrap_err();
        assert!(err.stops_the_group(), "{err}");

        let dup = br#"{"schema":"diavasi.manifest.v1","namespace":"n","manifest_id":"m","sealed":true,"entries":[{"identity":"a","key":"a"},{"identity":"a","key":"b"}]}"#;
        assert!(crate::manifest::parse_manifest(dup, 1024, 10).is_err());
        let huge = vec![b' '; 32];
        assert!(crate::manifest::parse_manifest(&huge, 8, 10).is_err());
        assert!(!path_round_trips("a//b"));
        assert!(!path_round_trips("a/../b"));
    }

    #[tokio::test(start_paused = true)]
    async fn throttle_retries_without_a_wall_clock_sleep() {
        let left = AtomicUsize::new(2);
        let started = tokio::time::Instant::now();
        let task = tokio::spawn(async move {
            with_retry(|| {
                let previous = left.fetch_sub(1, Ordering::SeqCst);
                async move {
                    if previous > 0 {
                        Err(object_store::Error::Generic {
                            store: "s3",
                            source: "SlowDown".into(),
                        })
                    } else {
                        Ok(7)
                    }
                }
            })
            .await
        });
        for _ in 0..6 {
            tokio::task::yield_now().await;
            tokio::time::advance(std::time::Duration::from_millis(200)).await;
        }
        let value = task.await.unwrap().unwrap();
        assert_eq!(value, 7);
        assert!(started.elapsed() >= std::time::Duration::from_millis(20));
    }

    #[test]
    fn inventory_is_deferred() {
        let err =
            S3Spec::parse(&serde_json::json!({"bucket": "b", "mode": "inventory"})).unwrap_err();
        assert!(err.contains("deferred"));
    }

    /// MinIO over HTTP. Skipped unless `MINIO_ENDPOINT` is set. `DIAVASI_REQUIRE_DB=1`
    /// makes a missing endpoint a failure, which is what `scripts/check.sh` does.
    #[tokio::test]
    async fn minio_list_prefix_resume_overwrite_and_delete() {
        let Some(endpoint) = std::env::var("MINIO_ENDPOINT")
            .ok()
            .filter(|value| !value.is_empty())
        else {
            if std::env::var("DIAVASI_REQUIRE_DB").as_deref() == Ok("1") {
                panic!("DIAVASI_REQUIRE_DB=1 but MINIO_ENDPOINT is not set");
            }
            return;
        };
        let access = std::env::var("MINIO_ACCESS_KEY").unwrap_or_else(|_| "diavasi".into());
        let secret_key =
            std::env::var("MINIO_SECRET_KEY").unwrap_or_else(|_| "diavasi-secret".into());
        let bucket = std::env::var("MINIO_BUCKET").unwrap_or_else(|_| "diavasi".into());
        create_bucket_http(&endpoint, &access, &secret_key, &bucket);
        let prefix = format!("it{}/", std::process::id());
        let secret = serde_json::to_vec(&serde_json::json!({
            "access_key_id": access,
            "secret_access_key": secret_key
        }))
        .unwrap();
        let config = S3Config::parse(&serde_json::json!({
            "endpoint": endpoint,
            "region": "us-east-1",
            "path_style": true,
            "allow_http": endpoint.starts_with("http://")
        }))
        .unwrap();
        let store = build_store(&config, &secret, &bucket).unwrap();
        let put = |key: &str, body: &'static [u8]| {
            let store = Arc::clone(&store);
            let key = key.to_string();
            async move {
                store
                    .put(&Path::from(key.as_str()), bytes::Bytes::from(body).into())
                    .await
                    .unwrap();
            }
        };
        put(&format!("{prefix}a"), b"a").await;
        put(&format!("{prefix}b"), b"b").await;
        put(&format!("{prefix}caf\u{e9}"), b"cafe").await;
        put(&format!("it{}-side", std::process::id()), b"side").await;
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": bucket,
            "prefix": prefix,
            "mode": "list"
        }))
        .unwrap();
        let mut source = ObjectSource::from_store(
            Arc::clone(&store),
            spec,
            "s3".into(),
            Some(endpoint.clone()),
            "g".into(),
            None,
        );
        let empty = {
            let spec = S3Spec::parse(&serde_json::json!({
                "bucket": bucket,
                "prefix": format!("{prefix}none/"),
                "mode": "list"
            }))
            .unwrap();
            let mut source = ObjectSource::from_store(
                Arc::clone(&store),
                spec,
                "s3".into(),
                Some(endpoint.clone()),
                "g".into(),
                None,
            );
            source.fetch_after(&None, 10).await.unwrap()
        };
        assert!(empty.is_empty());
        let first = source.fetch_after(&None, 1).await.unwrap();
        assert_eq!(first.len(), 1);
        let mut keys = vec![decode_envelope(&first[0].payload).unwrap().key];
        let mut cursor = Some(first[0].ordering.clone());
        loop {
            let page = source.fetch_after(&cursor, 1).await.unwrap();
            if page.is_empty() {
                break;
            }
            keys.push(decode_envelope(&page[0].payload).unwrap().key);
            cursor = Some(page[0].ordering.clone());
        }
        let cafe = format!("{prefix}caf%C3%A9");
        assert_eq!(keys, vec![format!("{prefix}a"), format!("{prefix}b"), cafe]);
        let behind = format!("{prefix}a-late");
        put(&behind, b"late").await;
        let after = source.fetch_after(&cursor, 10).await.unwrap();
        assert!(
            after
                .iter()
                .all(|record| decode_envelope(&record.payload).unwrap().key != behind),
            "a key behind the cursor is an omission in list mode"
        );
        let before = source
            .fetch_after(&None, 10)
            .await
            .unwrap()
            .iter()
            .map(|record| decode_envelope(&record.payload).unwrap())
            .find(|envelope| envelope.key.ends_with("/b"))
            .unwrap()
            .version;
        put(&format!("{prefix}b"), b"bee").await;
        let after_overwrite = source
            .fetch_after(&None, 10)
            .await
            .unwrap()
            .iter()
            .map(|record| decode_envelope(&record.payload).unwrap())
            .find(|envelope| envelope.key.ends_with("/b"))
            .unwrap()
            .version;
        assert_ne!(before, after_overwrite);
        store
            .delete(&Path::from(format!("{prefix}b").as_str()))
            .await
            .unwrap();
        let left: Vec<_> = source
            .fetch_after(&None, 10)
            .await
            .unwrap()
            .iter()
            .map(|record| decode_envelope(&record.payload).unwrap().key)
            .collect();
        assert!(!left.iter().any(|key| key.ends_with("/b")));
    }

    fn create_bucket_http(endpoint: &str, access: &str, secret: &str, bucket: &str) {
        let url = endpoint.trim_end_matches('/');
        let rest = url
            .strip_prefix("http://")
            .expect("the MinIO integration test uses the HTTP compose service");
        let (host, port) = rest.split_once(':').unwrap_or((rest, "80"));
        let port: u16 = port.parse().unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let days = now / 86_400;
        let secs = now % 86_400;
        let (year, month, day) = civil_from_days(days);
        let amz = format!(
            "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
            secs / 3600,
            (secs % 3600) / 60,
            secs % 60
        );
        let daystamp = format!("{year:04}{month:02}{day:02}");
        let payload = hex_sha256(b"");
        let host_header = format!("{host}:{port}");
        let canonical = format!(
            "PUT\n/{bucket}\n\nhost:{host_header}\nx-amz-content-sha256:{payload}\nx-amz-date:{amz}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload}"
        );
        let scope = format!("{daystamp}/us-east-1/s3/aws4_request");
        let string = format!(
            "AWS4-HMAC-SHA256\n{amz}\n{scope}\n{}",
            hex_sha256(canonical.as_bytes())
        );
        let mut key = hmac_sha256(format!("AWS4{secret}").as_bytes(), daystamp.as_bytes());
        key = hmac_sha256(&key, b"us-east-1");
        key = hmac_sha256(&key, b"s3");
        key = hmac_sha256(&key, b"aws4_request");
        let signature = hex::encode(hmac_sha256(&key, string.as_bytes()));
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={signature}"
        );
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect((host, port)).expect("minio");
        let request = format!(
            "PUT /{bucket} HTTP/1.1\r\nHost: {host_header}\r\nx-amz-date: {amz}\r\nx-amz-content-sha256: {payload}\r\nAuthorization: {auth}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let status = response.lines().next().unwrap_or("");
        assert!(
            status.contains("200") || status.contains("409"),
            "create bucket: {response}"
        );
    }

    fn hex_sha256(bytes: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(bytes))
    }

    fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut block = [0u8; 64];
        if key.len() > 64 {
            let hashed = Sha256::digest(key);
            block[..hashed.len()].copy_from_slice(&hashed);
        } else {
            block[..key.len()].copy_from_slice(key);
        }
        let mut ipad = [0x36u8; 64];
        let mut opad = [0x5cu8; 64];
        for i in 0..64 {
            ipad[i] ^= block[i];
            opad[i] ^= block[i];
        }
        let mut inner = Sha256::new();
        inner.update(ipad);
        inner.update(data);
        let inner = inner.finalize();
        let mut outer = Sha256::new();
        outer.update(opad);
        outer.update(inner);
        outer.finalize().into()
    }

    fn civil_from_days(days: u64) -> (i32, u32, u32) {
        let z = days as i64 + 719_468;
        let era = z.div_euclid(146_097);
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
        let y = yoe as i64 + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        let y = if m <= 2 { y + 1 } else { y };
        (y as i32, m as u32, d as u32)
    }
}
