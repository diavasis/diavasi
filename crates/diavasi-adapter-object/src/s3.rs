//! S3 and MinIO. The payload is a reference envelope. The server does not
//! download object bodies.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use diavasi::core::{
    ExactMissKind, ExactPage, LogicalCursor, OrderingAtom, OrderingValue, ReconcileScanPage,
    Record, RecordSource, SourceError,
};
use diavasi::observe::{ObjectErrorClass, ObjectMetrics};
use diavasi::runtime::SourceOpen;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{GetOptions, GetResult, ObjectMeta, ObjectStore};
use sha2::{Digest, Sha256};

use crate::envelope::{
    EnvelopeIdentity, ObjectEnvelope, Retrieval, encode_envelope, ordering_bytes, ordering_index,
    ordering_versioned,
};
use crate::manifest::{EntryPump, ManifestCheck, ManifestEntry};
use crate::spec::{DiscoveryMode, S3Config, S3Spec, parse_secret};

/// Pass-2 reader. The stream stays open between pages.
struct ManifestDelivery {
    stream: tokio::sync::Mutex<BoxStream<'static, object_store::Result<bytes::Bytes>>>,
    pump: EntryPump,
    pending: VecDeque<ManifestEntry>,
    hasher: Sha256,
    expected: String,
    delivered: u64,
    eof: bool,
    max_entry: u64,
}

/// ETag or version recorded by the check pass, so delivery cannot mix two objects.
#[derive(Clone)]
struct ManifestPin {
    key: String,
    version_id: Option<String>,
    etag: Option<String>,
    jsonl: bool,
    expected: String,
}

/// An S3 listing, manifest, or prefix re-list.
pub struct ObjectSource {
    store: Arc<dyn ObjectStore>,
    spec: S3Spec,
    source_id: String,
    endpoint: Option<String>,
    group_id: String,
    metrics: Option<ObjectMetrics>,
    /// Positioned pass-2 reader. Absent until the check pass has accepted the digest.
    manifest: Option<ManifestDelivery>,
    manifest_pin: Option<ManifestPin>,
    weaker_logged: bool,
    /// Entries emitted since the cursor was absent.
    scan_emitted: u64,
}

impl ObjectSource {
    /// Open from a stored connection. The secret is static keys or empty.
    ///
    /// # Errors
    ///
    /// Returns an error when `source_spec` or `config_json` does not parse,
    /// or the S3 client cannot be built. No request is sent.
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

    /// Check that the bucket or manifest answers. One HEAD or one list of
    /// limit 1. The manifest body is not read. A digest mismatch is left for
    /// the first fetch.
    ///
    /// # Errors
    ///
    /// Returns an error when the spec does not parse, the client cannot be
    /// built, or that one request fails. A missing bucket or manifest fails
    /// here. A wrong digest does not.
    pub async fn validate(request: SourceOpen) -> Result<(), String> {
        let spec = S3Spec::parse(&request.source_spec)?;
        let config = S3Config::parse(&request.connection.config_json)?;
        let store = build_store(&config, &request.secret, &spec.bucket)?;
        match spec.mode {
            DiscoveryMode::Manifest => {
                let key = spec
                    .manifest
                    .as_ref()
                    .and_then(|manifest| manifest.key.as_deref())
                    .ok_or("manifest.key is required")?;
                let path = parse_key(key).map_err(|err| err.message().to_string())?;
                store
                    .get_opts(
                        &path,
                        GetOptions {
                            head: true,
                            ..GetOptions::default()
                        },
                    )
                    .await
                    .map_err(|err| classify(&err).message().to_string())?;
            }
            DiscoveryMode::List | DiscoveryMode::Relist => {
                let (prefix, _) =
                    list_bounds(&spec.prefix).map_err(|err| err.message().to_string())?;
                let mut stream = store.list(prefix.as_ref());
                if let Some(item) = stream.next().await {
                    item.map_err(|err| classify(&err).message().to_string())?;
                }
            }
            DiscoveryMode::Walk | DiscoveryMode::Rewalk => {
                return Err("file modes are not served by the s3 source".into());
            }
        }
        Ok(())
    }

    /// Build a source on an existing bucket client.
    ///
    /// `open` builds that client from a connection. Benches pass an in-memory store here.
    pub fn from_store(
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
            manifest_pin: None,
            weaker_logged: false,
            scan_emitted: 0,
        }
    }

    fn note_error(&self, class: ObjectErrorClass) {
        if let Some(metrics) = &self.metrics {
            metrics.record_error(&self.group_id, "s3", class);
        }
        tracing::warn!(
            adapter = "s3",
            class = class.as_str(),
            "object source error"
        );
    }

    fn note_page(&mut self, fresh: bool, entries: u64, metadata_bytes: u64) {
        if fresh {
            self.scan_emitted = 0;
        }
        self.scan_emitted = self.scan_emitted.saturating_add(entries);
        if let Some(metrics) = &self.metrics {
            metrics.record_list(&self.group_id, "s3", entries, metadata_bytes);
            metrics.set_scan_progress(&self.group_id, "s3", self.scan_emitted);
        }
    }

    async fn list_after(
        &mut self,
        after_key: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ObjectMeta>, bool), SourceError> {
        if limit == 0 {
            return Ok((Vec::new(), true));
        }
        let (list_prefix, raw) = list_bounds(&self.spec.prefix)?;
        let start = later_key(after_key, raw_offset(raw.as_str()));
        let offset = match start {
            Some(key) => Some(parse_key(key)?),
            None => None,
        };
        let (metas, complete) = with_retry(|| async {
            let mut stream = match &offset {
                Some(offset) => self.store.list_with_offset(list_prefix.as_ref(), offset),
                None => self.store.list(list_prefix.as_ref()),
            };
            let mut out = Vec::new();
            let mut complete = false;
            while let Some(item) = stream.next().await {
                let meta = item?;
                let key = meta.location.to_string();
                if !raw.is_empty() && !key.starts_with(&raw) {
                    if start.is_none_or(|start| key.as_str() > start) {
                        complete = true;
                        break;
                    }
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
            if out.len() < limit {
                complete = true;
            }
            out.sort_by(|left, right| left.location.as_ref().cmp(right.location.as_ref()));
            Ok((out, complete))
        })
        .await
        .inspect_err(|err| self.note_error(class_of(err, "list")))?;
        let metadata_bytes: u64 = metas
            .iter()
            .map(|meta| meta.location.as_ref().len() as u64)
            .sum();
        self.note_page(after_key.is_none(), metas.len() as u64, metadata_bytes);
        Ok((metas, complete))
    }

    fn record_from_meta(
        &self,
        meta: &ObjectMeta,
        ordering: OrderingValue,
    ) -> Result<Record, SourceError> {
        let key = meta.location.to_string();
        let version = meta.version.clone().or_else(|| meta.e_tag.clone());
        let identity = EnvelopeIdentity::new(&key, version.clone());
        let envelope = ObjectEnvelope {
            schema: crate::envelope::ENVELOPE_SCHEMA.into(),
            source_id: self.source_id.clone(),
            key,
            identity,
            version,
            size: Some(meta.size),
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

    /// Check pass, then open a positioned delivery reader. Nothing is delivered
    /// until the digest, duplicates, namespace, and prefix have been accepted.
    async fn ensure_manifest(&mut self) -> Result<(), SourceError> {
        if self.manifest.is_some() {
            return Ok(());
        }
        let pin = self.check_manifest().await?;
        let get = self.open_manifest(&pin).await?;
        self.manifest = Some(delivery_from(get, &pin, self.spec.max_manifest_bytes));
        self.manifest_pin = Some(pin);
        Ok(())
    }

    async fn check_manifest(&mut self) -> Result<ManifestPin, SourceError> {
        let manifest_ref = self
            .spec
            .manifest
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest mode requires a manifest".into()))?;
        let key = manifest_ref
            .key
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest.key is required".into()))?;
        let jsonl = manifest_ref.format == "jsonl";
        let get = self
            .open_manifest_at(
                &key,
                manifest_ref.version_id.as_deref(),
                manifest_ref.etag.as_deref(),
            )
            .await?;
        let etag = get.meta.e_tag.clone().or(manifest_ref.etag.clone());
        let version_id = manifest_ref.version_id.clone().or(get.meta.version.clone());
        if manifest_ref.version_id.is_none() && manifest_ref.etag.is_none() && etag.is_none() {
            return Err(SourceError::Contract(
                "manifest object has no etag to pin the delivery read".into(),
            ));
        }
        let max_entry = self.spec.max_manifest_bytes;
        let mut pump = EntryPump::new(jsonl);
        let mut hasher = Sha256::new();
        let mut check = ManifestCheck::new(self.spec.max_manifest_entries);
        let mut stream = get.into_stream();
        loop {
            match stream.next().await {
                None => {
                    let tail = pump.finish(max_entry).map_err(manifest_error)?;
                    self.note_entries(&tail, &mut check)?;
                    break;
                }
                Some(Err(err)) => {
                    let mapped = classify(&err);
                    self.note_error(class_of(&mapped, "get"));
                    return Err(mapped);
                }
                Some(Ok(chunk)) => {
                    hasher.update(&chunk);
                    let entries = pump.push(&chunk, max_entry).map_err(manifest_error)?;
                    self.note_entries(&entries, &mut check)?;
                }
            }
        }
        let digest = hex::encode(hasher.finalize());
        if !digest.eq_ignore_ascii_case(&manifest_ref.sha256) {
            return Err(SourceError::VersionMismatch(
                "manifest sha256 does not match the object bytes".into(),
            ));
        }
        let namespace = pump
            .namespace
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest has no namespace".into()))?;
        if !namespace_matches(&namespace, &self.spec.bucket, &self.spec.prefix) {
            return Err(SourceError::Contract(format!(
                "manifest namespace {namespace} does not match bucket {}",
                self.spec.bucket
            )));
        }
        if check.weaker() && !self.weaker_logged {
            tracing::warn!(
                adapter = "s3",
                "sealed manifest has entries without a version; the contract is weaker"
            );
            self.weaker_logged = true;
        }
        Ok(ManifestPin {
            key,
            version_id,
            etag,
            jsonl,
            expected: manifest_ref.sha256,
        })
    }

    fn note_entries(
        &self,
        entries: &[ManifestEntry],
        check: &mut ManifestCheck,
    ) -> Result<(), SourceError> {
        for entry in entries {
            if !path_round_trips(&entry.key) {
                return Err(SourceError::Contract(
                    "a manifest key cannot be represented as an object path".into(),
                ));
            }
            check
                .push(entry, &self.spec.prefix)
                .map_err(SourceError::Contract)?;
        }
        Ok(())
    }

    async fn open_manifest(&self, pin: &ManifestPin) -> Result<GetResult, SourceError> {
        self.open_manifest_at(&pin.key, pin.version_id.as_deref(), pin.etag.as_deref())
            .await
    }

    async fn open_manifest_at(
        &self,
        key: &str,
        version: Option<&str>,
        etag: Option<&str>,
    ) -> Result<GetResult, SourceError> {
        if !path_round_trips(key) {
            self.note_error(ObjectErrorClass::GetMeta);
            return Err(SourceError::Contract(
                "manifest key cannot be represented as an object path".into(),
            ));
        }
        let path = parse_key(key)?;
        let mut options = GetOptions::default();
        if let Some(version) = version {
            options.version = Some(version.to_string());
        }
        if let Some(etag) = etag {
            options.if_match = Some(etag.to_string());
        }
        with_retry(|| self.store.get_opts(&path, options.clone()))
            .await
            .inspect_err(|err| self.note_error(class_of(err, "get")))
    }

    async fn reopen_delivery(&mut self) -> Result<(), SourceError> {
        let pin = self
            .manifest_pin
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest is not loaded".into()))?;
        let get = self.open_manifest(&pin).await?;
        self.manifest = Some(delivery_from(get, &pin, self.spec.max_manifest_bytes));
        Ok(())
    }

    async fn pull_entries(&mut self, n: usize) -> Result<Vec<ManifestEntry>, SourceError> {
        loop {
            let step = {
                let pass = self
                    .manifest
                    .as_mut()
                    .ok_or_else(|| SourceError::Contract("manifest is not loaded".into()))?;
                if pass.pending.len() >= n || pass.eof {
                    break;
                }
                let mut stream = pass.stream.lock().await;
                stream.next().await
            };
            match step {
                None => {
                    let pass = self.manifest.as_mut().unwrap();
                    pass.eof = true;
                    let tail = pass.pump.finish(pass.max_entry).map_err(manifest_error)?;
                    pass.pending.extend(tail);
                    let digest = hex::encode(pass.hasher.clone().finalize());
                    if !digest.eq_ignore_ascii_case(&pass.expected) {
                        return Err(SourceError::VersionMismatch(
                            "manifest changed between the hash pass and the read".into(),
                        ));
                    }
                }
                Some(Err(err)) => {
                    let mapped = classify(&err);
                    self.note_error(class_of(&mapped, "get"));
                    return Err(mapped);
                }
                Some(Ok(chunk)) => {
                    let pass = self.manifest.as_mut().unwrap();
                    let max_entry = pass.max_entry;
                    pass.hasher.update(&chunk);
                    let parsed = pass.pump.push(&chunk, max_entry).map_err(manifest_error)?;
                    pass.pending.extend(parsed);
                }
            }
        }
        let pass = self.manifest.as_mut().unwrap();
        let take = n.min(pass.pending.len());
        pass.delivered += take as u64;
        Ok(pass.pending.drain(..take).collect())
    }

    async fn manifest_records(
        &mut self,
        cursor: Option<u64>,
        limit: usize,
    ) -> Result<(Vec<Record>, u64), SourceError> {
        let start = cursor.map(|index| index.saturating_add(1)).unwrap_or(0);
        let delivered = self
            .manifest
            .as_ref()
            .map(|pass| pass.delivered)
            .unwrap_or(0);
        if delivered > start {
            self.reopen_delivery().await?;
        }
        while self
            .manifest
            .as_ref()
            .map(|pass| pass.delivered)
            .unwrap_or(0)
            < start
        {
            let skipped = self.pull_entries(1).await?;
            if skipped.is_empty() {
                return Ok((Vec::new(), 0));
            }
        }
        let entries = self.pull_entries(limit).await?;
        let mut out = Vec::new();
        let mut metadata_bytes = 0u64;
        for (offset, entry) in entries.into_iter().enumerate() {
            metadata_bytes = metadata_bytes.saturating_add(entry.key.len() as u64);
            let version = entry.version.clone().or(entry.etag.clone());
            let weaker = version.is_none();
            let envelope = ObjectEnvelope {
                schema: crate::envelope::ENVELOPE_SCHEMA.into(),
                source_id: self.source_id.clone(),
                key: entry.key.clone(),
                identity: EnvelopeIdentity::new(&entry.key, version.clone()),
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
                ordering: ordering_index(start + offset as u64),
                payload: encode_envelope(&envelope).map_err(SourceError::Contract)?,
            });
        }
        Ok((out, metadata_bytes))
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
                    let (records, metadata_bytes) = self.manifest_records(index, limit).await?;
                    self.note_page(index.is_none(), records.len() as u64, metadata_bytes);
                    Ok(records)
                }
                DiscoveryMode::List | DiscoveryMode::Relist => {
                    let after = cursor_key(cursor, self.spec.mode)?;
                    let (metas, _) = self.list_after(after.as_deref(), limit).await?;
                    let mut records = Vec::with_capacity(metas.len());
                    for meta in &metas {
                        let key = meta.location.to_string();
                        let version = meta.version.clone().or_else(|| meta.e_tag.clone());
                        let ordering = if self.spec.mode == DiscoveryMode::Relist {
                            ordering_versioned(&key, version.as_deref())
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
    ) -> BoxFuture<'a, Result<ExactPage, SourceError>> {
        Box::pin(async move {
            let mut out = Vec::new();
            let mut misses = Vec::new();
            match self.spec.mode {
                DiscoveryMode::Manifest => {
                    self.ensure_manifest().await?;
                    for key in keys {
                        let Some(index) = u64_atom(key) else {
                            continue;
                        };
                        let (page, _) = self.manifest_records(index.checked_sub(1), 1).await?;
                        if let Some(record) = page.into_iter().next() {
                            if &record.ordering == key {
                                out.push(record);
                            }
                        }
                    }
                }
                DiscoveryMode::List | DiscoveryMode::Relist => {
                    for key in keys {
                        let Some((key_bytes, pinned)) = key_and_version(key) else {
                            continue;
                        };
                        let key_str = std::str::from_utf8(key_bytes)
                            .map_err(|_| SourceError::Contract("object key is not utf-8".into()))?;
                        let path = parse_key(key_str)?;
                        let meta = match with_retry(|| {
                            self.store.get_opts(
                                &path,
                                GetOptions {
                                    head: true,
                                    ..GetOptions::default()
                                },
                            )
                        })
                        .await
                        {
                            Ok(get) => get.meta,
                            Err(SourceError::Missing(_)) => {
                                misses.push((key.clone(), ExactMissKind::SourceMissing));
                                continue;
                            }
                            Err(err) => {
                                self.note_error(class_of(&err, "head"));
                                return Err(err);
                            }
                        };
                        if let Some(pinned) = pinned {
                            let current = meta
                                .version
                                .as_deref()
                                .or(meta.e_tag.as_deref())
                                .unwrap_or("");
                            if current.as_bytes() != pinned {
                                misses.push((key.clone(), ExactMissKind::VersionMismatch));
                                continue;
                            }
                        }
                        out.push(self.record_from_meta(&meta, key.clone())?);
                    }
                }
                DiscoveryMode::Walk | DiscoveryMode::Rewalk => {}
            }
            Ok(ExactPage {
                records: out,
                misses,
            })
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
            let (metas, complete) = self.list_after(after.as_deref(), limit).await?;
            let mut records = Vec::with_capacity(metas.len());
            for meta in &metas {
                let key = meta.location.to_string();
                let version = meta.version.clone().or_else(|| meta.e_tag.clone());
                let ordering =
                    ordering_versioned(&key, version.as_deref()).map_err(SourceError::Contract)?;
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

fn delivery_from(get: GetResult, pin: &ManifestPin, max_entry: u64) -> ManifestDelivery {
    ManifestDelivery {
        stream: tokio::sync::Mutex::new(get.into_stream()),
        pump: EntryPump::new(pin.jsonl),
        pending: VecDeque::new(),
        hasher: Sha256::new(),
        expected: pin.expected.clone(),
        delivered: 0,
        eof: false,
        max_entry,
    }
}

fn manifest_error(err: String) -> SourceError {
    if err.contains("sha256") {
        SourceError::VersionMismatch(err)
    } else {
        SourceError::Contract(err)
    }
}

fn namespace_matches(namespace: &str, bucket: &str, prefix: &str) -> bool {
    let prefix = prefix.trim_matches('/');
    if namespace == bucket {
        return true;
    }
    if prefix.is_empty() {
        return namespace.starts_with(&format!("{bucket}/"));
    }
    namespace == format!("{bucket}/{prefix}") || namespace == prefix
}

/// True when `object_store`'s path type can hold `key` unchanged.
///
/// # Examples
///
/// ```
/// use diavasi_adapter_object::path_round_trips;
/// assert!(path_round_trips("docs/a.txt"));
/// assert!(!path_round_trips("a//b"));
/// assert!(!path_round_trips("a/../b"));
/// ```
pub fn path_round_trips(key: &str) -> bool {
    match Path::parse(key) {
        Ok(path) => path.as_ref() == key,
        Err(_) => false,
    }
}

/// List scope and the raw prefix string.
///
/// A trailing slash is a directory. Anything else, such as `logs/2026-`, lists
/// the parent segment and keeps keys that start with the raw string.
fn list_bounds(prefix: &str) -> Result<(Option<Path>, String), SourceError> {
    if prefix.is_empty() {
        return Ok((None, String::new()));
    }
    if prefix.ends_with('/') {
        let trimmed = prefix.trim_end_matches('/');
        let path = if trimmed.is_empty() {
            None
        } else {
            Some(parse_key(trimmed)?)
        };
        return Ok((path, prefix.to_string()));
    }
    match prefix.rsplit_once('/') {
        Some((parent, _)) if !parent.is_empty() => {
            Ok((Some(parse_key(parent)?), prefix.to_string()))
        }
        _ => Ok((None, prefix.to_string())),
    }
}

/// Exclusive list offset. A directory prefix is not itself a path.
fn raw_offset(raw: &str) -> Option<&str> {
    if raw.is_empty() || raw.ends_with('/') {
        None
    } else {
        Some(raw)
    }
}

fn later_key<'a>(cursor: Option<&'a str>, prefix: Option<&'a str>) -> Option<&'a str> {
    match (cursor, prefix) {
        (Some(cursor), Some(prefix)) => Some(if cursor > prefix { cursor } else { prefix }),
        (Some(cursor), None) => Some(cursor),
        (None, Some(prefix)) => Some(prefix),
        (None, None) => None,
    }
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

/// Key bytes and the pinned version, from a two-atom ordering or a legacy
/// `key\0version` blob.
fn key_and_version(value: &OrderingValue) -> Option<(&[u8], Option<&[u8]>)> {
    match value.atoms() {
        [OrderingAtom::Bytes(key), OrderingAtom::Bytes(version)] => Some((key, Some(version))),
        [OrderingAtom::Bytes(bytes)] => {
            let mut parts = bytes.split(|byte| *byte == 0);
            let key = parts.next().unwrap_or(bytes);
            Some((key, parts.next()))
        }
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
        [OrderingAtom::Bytes(bytes), ..] => bytes,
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

/// Credential and region variables copied into the client.
///
/// `object_store` 0.14.2 has `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` and no
/// raw `AWS_CONTAINER_AUTHORIZATION_TOKEN`. Endpoint and transport keys are
/// not in this list; those come from the spec.
const CREDENTIAL_ENV: &[(&str, object_store::aws::AmazonS3ConfigKey)] = &[
    (
        "AWS_ACCESS_KEY_ID",
        object_store::aws::AmazonS3ConfigKey::AccessKeyId,
    ),
    (
        "AWS_SECRET_ACCESS_KEY",
        object_store::aws::AmazonS3ConfigKey::SecretAccessKey,
    ),
    (
        "AWS_SESSION_TOKEN",
        object_store::aws::AmazonS3ConfigKey::Token,
    ),
    ("AWS_REGION", object_store::aws::AmazonS3ConfigKey::Region),
    (
        "AWS_DEFAULT_REGION",
        object_store::aws::AmazonS3ConfigKey::DefaultRegion,
    ),
    (
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        object_store::aws::AmazonS3ConfigKey::WebIdentityTokenFile,
    ),
    (
        "AWS_ROLE_ARN",
        object_store::aws::AmazonS3ConfigKey::RoleArn,
    ),
    (
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        object_store::aws::AmazonS3ConfigKey::ContainerCredentialsRelativeUri,
    ),
    (
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        object_store::aws::AmazonS3ConfigKey::ContainerCredentialsFullUri,
    ),
    (
        "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        object_store::aws::AmazonS3ConfigKey::ContainerAuthorizationTokenFile,
    ),
];

fn build_store(
    config: &S3Config,
    secret: &[u8],
    bucket: &str,
) -> Result<Arc<dyn ObjectStore>, String> {
    let keys = parse_secret(secret)?;
    let mut builder = object_store::aws::AmazonS3Builder::new();
    for (name, key) in CREDENTIAL_ENV {
        if let Ok(value) = std::env::var(name) {
            if !value.is_empty() {
                builder = builder.with_config(*key, value);
            }
        }
    }
    builder = builder
        .with_bucket_name(bucket)
        .with_region(&config.region)
        .with_virtual_hosted_style_request(!config.path_style)
        .with_retry(object_store::RetryConfig {
            max_retries: 3,
            retry_timeout: Duration::from_secs(20),
            ..Default::default()
        });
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
    let mut options = object_store::ClientOptions::new().with_allow_http(config.allow_http);
    if let Some(proxy) = env_first(&["HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"]) {
        options = options.with_proxy_url(proxy);
    }
    if let Some(excludes) = env_first(&["NO_PROXY", "no_proxy"]) {
        options = options.with_proxy_excludes(excludes);
    }
    if let Some(ca) = &config.ca_pem {
        let pem = std::fs::read(ca).map_err(|err| format!("reading ca_pem: {err}"))?;
        let cert = object_store::Certificate::from_pem(&pem)
            .map_err(|err| format!("parsing ca_pem: {err}"))?;
        options = options.with_root_certificate(cert);
    }
    builder = builder.with_client_options(options);
    let store = builder.build().map_err(|err| format!("s3 client: {err}"))?;
    Ok(Arc::new(store))
}

fn env_first(names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()))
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
                if matches!(mapped, SourceError::Throttled(_)) && attempt < 4 {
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

pub(crate) fn classify(err: &object_store::Error) -> SourceError {
    let text = err.to_string();
    match err {
        object_store::Error::NotFound { .. } => SourceError::Missing(text),
        object_store::Error::Precondition { .. } | object_store::Error::AlreadyExists { .. } => {
            SourceError::VersionMismatch(text)
        }
        object_store::Error::Generic { source, .. } => match http_status(source.as_ref()) {
            Some(404) => SourceError::Missing(text),
            Some(409 | 412) => SourceError::VersionMismatch(text),
            Some(429 | 503) => SourceError::Throttled(text),
            _ => SourceError::Transient(text),
        },
        _ => SourceError::Transient(text),
    }
}

/// HTTP status from the error's source chain, not from the object key.
fn http_status(err: &dyn std::error::Error) -> Option<u16> {
    let mut current = Some(err);
    let mut found = None;
    while let Some(err) = current {
        if let Some(status) = status_in(&err.to_string()) {
            found = Some(status);
        }
        current = err.source();
    }
    found
}

fn status_in(text: &str) -> Option<u16> {
    let rest = text.split("status code: ").nth(1)?;
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.len() == 3 {
        digits.parse().ok()
    } else {
        None
    }
}

fn class_of(err: &SourceError, op: &str) -> ObjectErrorClass {
    match err {
        SourceError::Missing(_) => ObjectErrorClass::Missing,
        SourceError::VersionMismatch(_) => ObjectErrorClass::VersionMismatch,
        SourceError::Throttled(_) => ObjectErrorClass::Throttle,
        SourceError::Contract(_) => ObjectErrorClass::GetMeta,
        _ => ObjectErrorClass::from_operation(op),
    }
}

/// One S3 client for one bucket. A worker opens it once and reuses it.
pub struct ObjectClient {
    store: Arc<dyn ObjectStore>,
}

impl ObjectClient {
    /// Open `bucket` from connection config and a secret.
    ///
    /// # Errors
    ///
    /// Returns an error when `config_json` is not an S3 config or `secret`
    /// is not empty and not JSON.
    ///
    /// # Examples
    ///
    /// ```
    /// match diavasi_adapter_object::ObjectClient::open(
    ///     &serde_json::json!({"region": "us-east-1"}),
    ///     b"not-json",
    ///     "bucket",
    /// ) {
    ///     Ok(_) => panic!("a non-JSON secret must fail"),
    ///     Err(err) => assert!(err.contains("s3 secret must be empty or JSON"), "{err}"),
    /// }
    /// ```
    pub fn open(
        config_json: &serde_json::Value,
        secret: &[u8],
        bucket: &str,
    ) -> Result<Self, String> {
        let config = S3Config::parse(config_json)?;
        Ok(Self {
            store: build_store(&config, secret, bucket)?,
        })
    }

    /// Stream the object and return the SHA-256 hex of its bytes.
    ///
    /// Chunks are hashed and dropped. The body is not kept.
    ///
    /// # Errors
    ///
    /// A cap miss says `object exceeds {max_bytes} bytes`. A missing object
    /// starts with `missing`. A failed validator starts with
    /// `version_mismatch`. Other client errors are returned as text.
    pub async fn sha256_hex(
        &self,
        key: &str,
        version: Option<&str>,
        etag: Option<&str>,
        max_bytes: u64,
    ) -> Result<String, String> {
        let path = parse_key(key).map_err(|err| err.message().to_string())?;
        let mut options = GetOptions::default();
        if let Some(version) = version {
            options.version = Some(version.to_string());
        }
        if let Some(etag) = etag {
            options.if_match = Some(etag.to_string());
        }
        let get =
            self.store
                .get_opts(&path, options)
                .await
                .map_err(|err| match classify(&err) {
                    SourceError::Missing(_) => format!("missing: {err}"),
                    SourceError::VersionMismatch(_) => format!("version_mismatch: {err}"),
                    other => other.message().to_string(),
                })?;
        let mut stream = get.into_stream();
        let mut hasher = Sha256::new();
        let mut seen = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|err| classify(&err).message().to_string())?;
            let next = seen.saturating_add(chunk.len() as u64);
            if next > max_bytes {
                return Err(format!("object exceeds {max_bytes} bytes"));
            }
            hasher.update(&chunk);
            seen = next;
        }
        Ok(hex::encode(hasher.finalize()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    use super::*;
    use crate::envelope::decode_envelope;
    use object_store::ObjectStoreExt;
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

    #[tokio::test]
    async fn manifest_pages_resume_and_reject_a_foreign_key() {
        let body = br#"{"schema":"diavasi.manifest.v1","namespace":"docs","manifest_id":"m","sealed":true,"entries":[{"identity":"a","key":"p/a","version":"1"},{"identity":"b","key":"p/b","version":"2"}]}"#;
        let sha = crate::manifest::sha256_hex(body);
        let store = InMemory::new();
        store
            .put(
                &Path::from("manifest.json"),
                bytes::Bytes::from_static(body).into(),
            )
            .await
            .unwrap();
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": "docs",
            "prefix": "p/",
            "mode": "manifest",
            "manifest": {"key": "manifest.json", "sha256": sha}
        }))
        .unwrap();
        let mut source =
            ObjectSource::from_store(Arc::new(store), spec, "s3".into(), None, "g".into(), None);
        let first = source.fetch_after(&None, 1).await.unwrap();
        assert_eq!(decode_envelope(&first[0].payload).unwrap().key, "p/a");
        let second = source
            .fetch_after(&Some(first[0].ordering.clone()), 10)
            .await
            .unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(decode_envelope(&second[0].payload).unwrap().key, "p/b");

        let store = InMemory::new();
        store
            .put(
                &Path::from("manifest.json"),
                bytes::Bytes::from_static(body).into(),
            )
            .await
            .unwrap();
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": "docs",
            "prefix": "p/",
            "mode": "manifest",
            "manifest": {"key": "manifest.json", "sha256": sha}
        }))
        .unwrap();
        let mut restarted =
            ObjectSource::from_store(Arc::new(store), spec, "s3".into(), None, "g".into(), None);
        let skipped = restarted
            .fetch_after(&Some(first[0].ordering.clone()), 10)
            .await
            .unwrap();
        assert_eq!(skipped.len(), 1);
        assert_eq!(decode_envelope(&skipped[0].payload).unwrap().key, "p/b");

        let foreign = br#"{"schema":"diavasi.manifest.v1","namespace":"docs","manifest_id":"m","sealed":true,"entries":[{"identity":"a","key":"other","version":"1"}]}"#;
        let foreign_sha = crate::manifest::sha256_hex(foreign);
        let store = InMemory::new();
        store
            .put(
                &Path::from("manifest.json"),
                bytes::Bytes::from_static(foreign).into(),
            )
            .await
            .unwrap();
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": "docs",
            "prefix": "p/",
            "mode": "manifest",
            "manifest": {"key": "manifest.json", "sha256": foreign_sha}
        }))
        .unwrap();
        let mut source =
            ObjectSource::from_store(Arc::new(store), spec, "s3".into(), None, "g".into(), None);
        let err = source.fetch_after(&None, 10).await.unwrap_err();
        assert!(err.to_string().contains("outside the prefix"), "{err}");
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
                            source: Box::new(HttpStatus {
                                status: 503,
                                body: "SlowDown",
                            }),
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

    #[derive(Debug)]
    struct HttpStatus {
        status: u16,
        body: &'static str,
    }

    impl std::fmt::Display for HttpStatus {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(
                f,
                "Server returned non-2xx status code: {}: {}",
                self.status, self.body
            )
        }
    }

    impl std::error::Error for HttpStatus {}

    #[derive(Debug)]
    struct Plain(&'static str);

    impl std::fmt::Display for Plain {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Plain {}

    #[test]
    fn classify_ignores_404_inside_the_key() {
        let err = object_store::Error::Generic {
            store: "s3",
            source: Box::new(Plain(
                "error sending request for reports/2404/x: connection reset",
            )),
        };
        assert!(classify(&err).is_transient());
        let missing = object_store::Error::NotFound {
            path: "reports/2404/x".into(),
            source: Box::new(Plain("not found")),
        };
        assert!(matches!(classify(&missing), SourceError::Missing(_)));
        let slow = object_store::Error::Generic {
            store: "s3",
            source: Box::new(HttpStatus {
                status: 503,
                body: "SlowDown",
            }),
        };
        assert!(matches!(classify(&slow), SourceError::Throttled(_)));
    }

    #[tokio::test]
    async fn partial_prefix_starts_in_range_and_stops() {
        let store = InMemory::new();
        for i in 0..20 {
            store
                .put(
                    &Path::from(format!("logs/2025-{i:02}")),
                    bytes::Bytes::from_static(b"x").into(),
                )
                .await
                .unwrap();
            store
                .put(
                    &Path::from(format!("logs/2027-{i:02}")),
                    bytes::Bytes::from_static(b"y").into(),
                )
                .await
                .unwrap();
        }
        store
            .put(
                &Path::from("logs/2026-01"),
                bytes::Bytes::from_static(b"z").into(),
            )
            .await
            .unwrap();
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": "docs",
            "prefix": "logs/2026-",
            "mode": "list"
        }))
        .unwrap();
        let mut source =
            ObjectSource::from_store(Arc::new(store), spec, "s3".into(), None, "g".into(), None);
        let page = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            source.fetch_after(&None, 5),
        )
        .await
        .expect("prefix scan did not stop")
        .unwrap();
        let keys: Vec<_> = page
            .iter()
            .map(|record| decode_envelope(&record.payload).unwrap().key)
            .collect();
        assert_eq!(keys, vec!["logs/2026-01".to_string()]);
        let next = source
            .fetch_after(&Some(page[0].ordering.clone()), 5)
            .await
            .unwrap();
        assert!(next.is_empty());
    }

    #[tokio::test]
    async fn endpoint_is_not_taken_from_the_environment() {
        let previous = {
            let _guard = ENV_LOCK.lock().unwrap();
            let previous = std::env::var("AWS_ENDPOINT").ok();
            // SAFETY: ENV_LOCK is held while the variable is written.
            unsafe { std::env::set_var("AWS_ENDPOINT", "http://127.0.0.1:9") };
            previous
        };
        let config = S3Config::parse(&serde_json::json!({"region": "us-east-1"})).unwrap();
        let secret = br#"{"access_key_id":"AKIATEST","secret_access_key":"secret"}"#;
        let store = build_store(&config, secret, "docs").unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            store.get_opts(&Path::from("k"), GetOptions::default()),
        )
        .await;
        let _guard = ENV_LOCK.lock().unwrap();
        if let Some(value) = previous {
            // SAFETY: same lock as the set above; the previous value is restored.
            unsafe { std::env::set_var("AWS_ENDPOINT", value) };
        } else {
            // SAFETY: same lock; the variable was unset when the test started.
            unsafe { std::env::remove_var("AWS_ENDPOINT") };
        }
        match result {
            Ok(Err(err)) => assert!(
                !err.to_string().contains("127.0.0.1"),
                "spec without an endpoint followed AWS_ENDPOINT: {err}"
            ),
            Err(_timeout) => {}
            Ok(Ok(_)) => panic!("head succeeded without a bucket"),
        }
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
        // check.sh, CI, and the tutorial create this bucket with mc. A missing
        // bucket fails the first put.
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
        let cafe_key = format!("{prefix}café");
        store
            .put(
                &Path::parse(&cafe_key).unwrap(),
                bytes::Bytes::from_static(b"cafe").into(),
            )
            .await
            .unwrap();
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
        assert_eq!(
            keys,
            vec![format!("{prefix}a"), format!("{prefix}b"), cafe_key.clone()]
        );
        let client = ObjectClient::open(
            &serde_json::json!({
                "endpoint": endpoint,
                "region": "us-east-1",
                "path_style": true,
                "allow_http": endpoint.starts_with("http://")
            }),
            &secret,
            &bucket,
        )
        .unwrap();
        let digest = client
            .sha256_hex(&cafe_key, None, None, 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(digest, crate::manifest::sha256_hex(b"cafe"));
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
        let scope = Path::parse(prefix.trim_end_matches('/')).unwrap();
        let mut listed = store.list(Some(&scope));
        while let Some(item) = listed.next().await {
            store.delete(&item.unwrap().location).await.unwrap();
        }
        store
            .delete(&Path::parse(format!("it{}-side", std::process::id())).unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn exact_and_reconcile_round_trip_an_in_memory_bucket() {
        let store = InMemory::new();
        store
            .put(
                &Path::from("docs/a"),
                bytes::Bytes::from_static(b"a").into(),
            )
            .await
            .unwrap();
        store
            .put(
                &Path::from("docs/b"),
                bytes::Bytes::from_static(b"b").into(),
            )
            .await
            .unwrap();
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": "mem",
            "prefix": "docs/",
            "mode": "relist"
        }))
        .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(store);
        let mut source = ObjectSource::from_store(
            Arc::clone(&store),
            spec,
            "s3".into(),
            None,
            "g".into(),
            None,
        );
        let page = source.fetch_after(&None, 1).await.unwrap();
        assert_eq!(page.len(), 1);
        let hit = source
            .fetch_exact(&[page[0].ordering.clone()])
            .await
            .unwrap();
        assert_eq!(hit.records.len(), 1);
        assert!(hit.misses.is_empty());
        let scan = source.reconcile_scan(&None, &None, &None, 1).await.unwrap();
        assert_eq!(scan.records.len(), 1);
        assert!(scan.continuation.is_some());
        let rest = source
            .reconcile_scan(&None, &None, &scan.continuation, 10)
            .await
            .unwrap();
        assert!(rest.window_complete);
        let err = source
            .reconcile_scan(&Some(page[0].ordering.clone()), &None, &None, 1)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("key window"), "{err}");
        store.delete(&Path::from("docs/a")).await.unwrap();
        store
            .put(
                &Path::from("docs/a"),
                bytes::Bytes::from_static(b"aa").into(),
            )
            .await
            .unwrap();
        let missed = source
            .fetch_exact(&[page[0].ordering.clone()])
            .await
            .unwrap();
        assert!(missed.records.is_empty());
        assert!(matches!(missed.misses[0].1, ExactMissKind::VersionMismatch));
        store.delete(&Path::from("docs/a")).await.unwrap();
        let gone = source
            .fetch_exact(&[page[0].ordering.clone()])
            .await
            .unwrap();
        assert!(matches!(gone.misses[0].1, ExactMissKind::SourceMissing));
        let list = S3Spec::parse(&serde_json::json!({
            "bucket": "mem",
            "prefix": "docs/",
            "mode": "list"
        }))
        .unwrap();
        let mut listed = ObjectSource::from_store(store, list, "s3".into(), None, "g".into(), None);
        let err = listed
            .reconcile_scan(&None, &None, &None, 1)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("relist"), "{err}");
    }

    #[tokio::test]
    async fn ca_pem_is_read_before_any_request() {
        let missing = ObjectClient::open(
            &serde_json::json!({"region": "us-east-1", "ca_pem": "/no/such/ca.pem"}),
            b"",
            "bucket",
        );
        let err = match missing {
            Ok(_) => panic!("a missing ca_pem must fail"),
            Err(err) => err,
        };
        assert!(err.contains("reading ca_pem"), "{err}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ca.pem");
        std::fs::write(
            &path,
            b"-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let bad = ObjectClient::open(
            &serde_json::json!({"region": "us-east-1", "ca_pem": path}),
            b"",
            "bucket",
        );
        let err = match bad {
            Ok(_) => panic!("a bad ca_pem must fail"),
            Err(err) => err,
        };
        assert!(
            err.contains("parsing ca_pem") || err.contains("builder error"),
            "{err}"
        );
    }

    /// One 503 from a proxy in front of MinIO, then the retried list.
    /// Skipped unless `MINIO_ENDPOINT` is set. The retry waits 20ms.
    #[tokio::test]
    async fn fault_proxy_retries_503_slowdown_then_lists() {
        let Some(endpoint) = std::env::var("MINIO_ENDPOINT")
            .ok()
            .filter(|value| !value.is_empty())
        else {
            if std::env::var("DIAVASI_REQUIRE_DB").as_deref() == Ok("1") {
                panic!("DIAVASI_REQUIRE_DB=1 but MINIO_ENDPOINT is not set");
            }
            return;
        };
        let upstream = endpoint
            .trim_start_matches("https://")
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string();
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(listener.local_addr().unwrap()).unwrap();
                let mut first = true;
                loop {
                    let (mut inbound, _) = listener.accept().await.unwrap();
                    let fail = first;
                    first = false;
                    let upstream = upstream.clone();
                    tokio::spawn(async move {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        let mut buf = vec![0u8; 64 * 1024];
                        let mut have = 0usize;
                        loop {
                            let n = inbound.read(&mut buf[have..]).await.unwrap();
                            if n == 0 {
                                return;
                            }
                            have += n;
                            if buf[..have].windows(4).any(|window| window == b"\r\n\r\n") {
                                break;
                            }
                        }
                        if fail {
                            let body = b"SlowDown";
                            let head = format!(
                                "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            );
                            inbound.write_all(head.as_bytes()).await.unwrap();
                            inbound.write_all(body).await.unwrap();
                            return;
                        }
                        let mut outbound =
                            tokio::net::TcpStream::connect(upstream.as_str()).await.unwrap();
                        outbound.write_all(&buf[..have]).await.unwrap();
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    });
                }
            });
        });
        let addr = addr_rx.recv().unwrap();
        let access = std::env::var("MINIO_ACCESS_KEY").unwrap_or_else(|_| "diavasi".into());
        let secret_key =
            std::env::var("MINIO_SECRET_KEY").unwrap_or_else(|_| "diavasi-secret".into());
        let bucket = std::env::var("MINIO_BUCKET").unwrap_or_else(|_| "diavasi".into());
        let prefix = format!("proxy{}/", std::process::id());
        let secret = serde_json::to_vec(&serde_json::json!({
            "access_key_id": access,
            "secret_access_key": secret_key
        }))
        .unwrap();
        let direct = S3Config::parse(&serde_json::json!({
            "endpoint": endpoint,
            "region": "us-east-1",
            "path_style": true,
            "allow_http": endpoint.starts_with("http://")
        }))
        .unwrap();
        let store = build_store(&direct, &secret, &bucket).unwrap();
        store
            .put(
                &Path::from(format!("{prefix}a")),
                bytes::Bytes::from_static(b"a").into(),
            )
            .await
            .unwrap();
        let options = object_store::ClientOptions::new().with_allow_http(true);
        let proxied = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(&bucket)
            .with_region("us-east-1")
            .with_access_key_id(&access)
            .with_secret_access_key(&secret_key)
            .with_endpoint(format!("http://{addr}"))
            .with_virtual_hosted_style_request(false)
            .with_client_options(options)
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                retry_timeout: Duration::from_millis(1),
                ..Default::default()
            })
            .build()
            .unwrap();
        let spec = S3Spec::parse(&serde_json::json!({
            "bucket": bucket,
            "prefix": prefix,
            "mode": "list"
        }))
        .unwrap();
        let mut source = ObjectSource::from_store(
            Arc::new(proxied),
            spec,
            "s3".into(),
            Some(format!("http://{addr}")),
            "g".into(),
            None,
        );
        let page = source.fetch_after(&None, 10).await.unwrap();
        assert_eq!(page.len(), 1);
        assert!(
            decode_envelope(&page[0].payload)
                .unwrap()
                .key
                .ends_with("/a")
        );
        store
            .delete(&Path::from(format!("{prefix}a")))
            .await
            .unwrap();
    }
}
