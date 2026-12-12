//! Local files. Confinement is a directory file descriptor, not a string prefix.
//! Linux opens with `openat2` and `RESOLVE_BENEATH` when that syscall works.
//! Other targets, including macOS, walk one component at a time with
//! `O_NOFOLLOW`. The worker must open the same way: this only covers discovery.

use std::ffi::CString;
use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use diavasi::core::{
    ExactPage, LogicalCursor, OrderingAtom, OrderingValue, ReconcileScanPage, Record, RecordSource,
    SourceError,
};
use diavasi::observe::{ObjectErrorClass, ObjectMetrics};
use diavasi::runtime::SourceOpen;
use futures::future::BoxFuture;
use rustix::fs::{CWD, Mode, OFlags};

use crate::envelope::{
    EnvelopeIdentity, ObjectEnvelope, Retrieval, encode_envelope, ordering_bytes, ordering_index,
    ordering_versioned,
};
use crate::manifest::{ManifestCheck, ManifestRead, sha256_hex};
use crate::order::{DirEntryName, WalkResume, walk_page};
use crate::spec::{DiscoveryMode, FileConfig, FileSpec};

/// A directory walk, a sealed manifest, or a reconciled re-walk.
///
/// Walks, digests, and manifest reads run on `spawn_blocking`. The state sits
/// behind a mutex so that task can own it without borrowing the future.
pub struct FileSource {
    body: Arc<Mutex<FileBody>>,
}

struct FileBody {
    root: OwnedFd,
    spec: FileSpec,
    source_id: String,
    group_id: String,
    metrics: Option<ObjectMetrics>,
    manifest: Option<ManifestRead<std::fs::File>>,
    /// Hint only: `(dev, ino, size, mtime_ns)` can collide when a rewrite
    /// lands inside one mtime tick and keeps the same size.
    digest_cache: std::collections::HashMap<(u64, u64, u64, i64), String>,
    weaker_logged: bool,
    skipped_symlink: u64,
    skipped_special: u64,
    /// Entries emitted since the cursor was absent.
    scan_emitted: u64,
    /// Directory stack from the previous page. Kept only while the next
    /// cursor is the path that page last emitted.
    walk: Option<WalkResume>,
    /// Directory reads in this process. A continued page does not add one
    /// for a directory already on the stack.
    dir_reads: u64,
}

impl FileSource {
    fn lock(&self) -> std::sync::MutexGuard<'_, FileBody> {
        self.body.lock().unwrap_or_else(|err| err.into_inner())
    }

    /// Open `config_json.root` and keep the directory fd.
    ///
    /// # Errors
    ///
    /// Returns an error when the spec or config does not parse, `root` is
    /// not an absolute directory, or that directory cannot be opened.
    pub async fn open(request: SourceOpen) -> Result<Self, String> {
        let spec = FileSpec::parse(&request.source_spec)?;
        let config = FileConfig::parse(&request.connection.config_json)?;
        Self::open_root(
            spec,
            config,
            request.connection.id,
            request.group_id,
            request.metrics,
        )
    }

    /// Check the spec and that the root, prefix, or manifest path can be opened.
    /// The manifest body is not read. One directory open, not a content hash.
    ///
    /// # Errors
    ///
    /// Returns an error when the spec or config does not parse, or the root,
    /// prefix directory, or manifest path cannot be opened.
    pub async fn validate(request: SourceOpen) -> Result<(), String> {
        let spec = FileSpec::parse(&request.source_spec)?;
        let config = FileConfig::parse(&request.connection.config_json)?;
        let source = Self::open_root(spec, config, request.connection.id, String::new(), None)?;
        let body = source.lock();
        let target = if body.spec.mode == DiscoveryMode::Manifest {
            body.spec
                .manifest
                .as_ref()
                .and_then(|manifest| manifest.path.clone())
                .ok_or("manifest.path is required")?
        } else {
            body.spec.prefix.trim_matches('/').to_string()
        };
        if target.is_empty() {
            return Ok(());
        }
        let want_dir = body.spec.mode != DiscoveryMode::Manifest;
        open_beneath(&body.root, &target, want_dir)?;
        Ok(())
    }

    fn open_root(
        spec: FileSpec,
        config: FileConfig,
        source_id: String,
        group_id: String,
        metrics: Option<ObjectMetrics>,
    ) -> Result<Self, String> {
        let path = PathBuf::from(&config.root);
        if !path.is_dir() {
            return Err("config_json.root is not a directory".to_string());
        }
        let root = rustix::fs::openat(
            CWD,
            path.as_path(),
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|err| format!("opening root: {err}"))?;
        Ok(Self {
            body: Arc::new(Mutex::new(FileBody {
                root,
                spec,
                source_id,
                group_id,
                metrics,
                manifest: None,
                digest_cache: std::collections::HashMap::new(),
                weaker_logged: false,
                skipped_symlink: 0,
                skipped_special: 0,
                scan_emitted: 0,
                walk: None,
                dir_reads: 0,
            })),
        })
    }
}

impl FileBody {
    fn strict(&self) -> bool {
        !matches!(self.spec.mode, DiscoveryMode::Walk)
            || self.spec.ordering.as_deref() == Some("producer_monotonic")
    }

    fn note_skip(&mut self, class: ObjectErrorClass) {
        match class {
            ObjectErrorClass::SkippedSymlink => {
                self.skipped_symlink = self.skipped_symlink.saturating_add(1);
            }
            _ => {
                self.skipped_special = self.skipped_special.saturating_add(1);
            }
        }
        if let Some(metrics) = &self.metrics {
            metrics.record_error(&self.group_id, "file", class);
        }
    }

    fn note_page(&mut self, fresh: bool, entries: u64, metadata_bytes: u64) {
        if fresh {
            self.scan_emitted = 0;
        }
        self.scan_emitted = self.scan_emitted.saturating_add(entries);
        if let Some(metrics) = &self.metrics {
            metrics.record_list(&self.group_id, "file", entries, metadata_bytes);
            metrics.set_scan_progress(&self.group_id, "file", self.scan_emitted);
        }
    }

    fn walk_paths(
        &mut self,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<String>, SourceError> {
        let prefix = self.spec.prefix.trim_matches('/').to_string();
        let root = if prefix.is_empty() {
            dup_dir(&self.root)
        } else {
            open_beneath(&self.root, &prefix, true)
        }
        .map_err(SourceError::Contract)?;
        let strict = self.strict();
        let mut skipped = Vec::new();
        let held = self.walk.take();
        let depth = self.spec.max_depth;
        let (paths, walk) = walk_page(
            &mut |dir| self.list_dir(dir),
            &mut |rel| confirm_file(&root, rel, strict, &mut skipped),
            cursor,
            limit,
            depth,
            held,
        )
        .map_err(SourceError::Contract)?;
        self.walk = walk;
        for class in skipped {
            self.note_skip(class);
        }
        Ok(paths)
    }

    /// Directory `rel` is relative to the configured prefix, which is the walk root.
    fn list_dir(&mut self, rel: &str) -> Result<Vec<DirEntryName>, String> {
        self.dir_reads = self.dir_reads.saturating_add(1);
        let full = self.qualify(rel);
        let dir = if full.is_empty() {
            dup_dir(&self.root)?
        } else {
            open_beneath(&self.root, &full, true)?
        };
        let mut names = Vec::new();
        let mut reader =
            rustix::fs::Dir::read_from(dir.try_clone().map_err(|err| err.to_string())?)
                .map_err(|err| err.to_string())?;
        while let Some(entry) = reader.read() {
            let entry = entry.map_err(|err| err.to_string())?;
            let raw = entry.file_name().to_bytes();
            if raw == b"." || raw == b".." {
                continue;
            }
            let Ok(name) = std::str::from_utf8(raw) else {
                if self.strict() {
                    return Err("a directory entry is not utf-8".into());
                }
                self.note_skip(ObjectErrorClass::SkippedName);
                continue;
            };
            if name == "." || name == ".." || name.contains('/') || name.contains('\0') {
                return Err("a directory entry escapes the root".into());
            }
            if self.spec.skip_hidden && name.starts_with('.') {
                continue;
            }
            if !self.spec.partial_suffix.is_empty() && name.ends_with(&self.spec.partial_suffix) {
                continue;
            }
            let c_name = CString::new(name).map_err(|_| "path contains NUL".to_string())?;
            let stat = rustix::fs::statat(
                &dir,
                c_name.as_c_str(),
                rustix::fs::AtFlags::SYMLINK_NOFOLLOW,
            )
            .map_err(|err| err.to_string())?;
            let kind = rustix::fs::FileType::from_raw_mode(stat.st_mode);
            if kind == rustix::fs::FileType::Symlink {
                if self.strict() {
                    return Err("symlink is not followed".into());
                }
                self.note_skip(ObjectErrorClass::SkippedSymlink);
                continue;
            }
            let is_dir = kind == rustix::fs::FileType::Directory;
            if !is_dir && kind != rustix::fs::FileType::RegularFile {
                self.note_skip(ObjectErrorClass::SkippedSpecial);
                continue;
            }
            names.push(DirEntryName {
                name: name.to_string(),
                is_dir,
            });
        }
        Ok(names)
    }

    fn cursor_under_prefix(&self, cursor: &LogicalCursor) -> Result<Option<Vec<u8>>, SourceError> {
        let Some(bytes) = Self::cursor_path(cursor)? else {
            return Ok(None);
        };
        let prefix = self.spec.prefix.trim_matches('/');
        if prefix.is_empty() {
            return Ok(Some(bytes));
        }
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| SourceError::Contract("file cursor is not utf-8".into()))?;
        let rest = text
            .strip_prefix(prefix)
            .and_then(|rest| rest.strip_prefix('/'))
            .ok_or_else(|| SourceError::Contract("file cursor is outside the prefix".into()))?;
        Ok(Some(rest.as_bytes().to_vec()))
    }

    fn qualify(&self, rel: &str) -> String {
        let prefix = self.spec.prefix.trim_matches('/');
        if prefix.is_empty() {
            rel.to_string()
        } else if rel.is_empty() {
            prefix.to_string()
        } else {
            format!("{prefix}/{rel}")
        }
    }

    fn digest(&mut self, rel: &str) -> Result<String, SourceError> {
        let fd = open_beneath(&self.root, rel, false).map_err(map_open_error)?;
        let stat = rustix::fs::fstat(&fd).map_err(|err| SourceError::Transient(err.to_string()))?;
        if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::RegularFile {
            return Err(SourceError::Contract("not a regular file".into()));
        }
        let key = (
            stat.st_dev as u64,
            stat.st_ino as u64,
            stat.st_size as u64,
            mtime_ns(&stat),
        );
        if self.digest_cache.len() > 1024 {
            self.digest_cache.clear();
        }
        if let Some(hit) = self.digest_cache.get(&key) {
            return Ok(hit.clone());
        }
        let digest = hash_fd(fd).map_err(SourceError::Transient)?;
        self.digest_cache.insert(key, digest.clone());
        Ok(digest)
    }

    fn records_for(&mut self, paths: &[String]) -> Result<Vec<Record>, SourceError> {
        let mut out = Vec::with_capacity(paths.len());
        for rel in paths {
            let rel = self.qualify(rel);
            let digest =
                if self.spec.identity == "digest" || self.spec.mode == DiscoveryMode::Rewalk {
                    Some(self.digest(&rel)?)
                } else {
                    None
                };
            let ordering = if digest.is_some() {
                ordering_versioned(&rel, digest.as_deref()).map_err(SourceError::Contract)?
            } else {
                ordering_bytes(rel.as_bytes()).map_err(SourceError::Contract)?
            };
            let envelope = ObjectEnvelope {
                schema: crate::envelope::ENVELOPE_SCHEMA.into(),
                source_id: self.source_id.clone(),
                key: rel.clone(),
                identity: EnvelopeIdentity::new(&rel, digest.clone()),
                version: digest.clone(),
                size: None,
                content_type: None,
                checksum: digest.clone(),
                retrieval: Retrieval::File {
                    root_id: self.spec.root_id.clone(),
                    path: rel.clone(),
                },
                weaker: false,
            };
            out.push(Record {
                ordering,
                payload: encode_envelope(&envelope).map_err(SourceError::Contract)?,
            });
        }
        Ok(out)
    }

    fn cursor_path(cursor: &LogicalCursor) -> Result<Option<Vec<u8>>, SourceError> {
        let Some(value) = cursor else {
            return Ok(None);
        };
        match value.atoms() {
            [OrderingAtom::Bytes(bytes), ..] => {
                let path = bytes.split(|byte| *byte == 0).next().unwrap_or(bytes);
                Ok(Some(path.to_vec()))
            }
            _ => Err(SourceError::Contract(
                "file cursor must be a relative path".into(),
            )),
        }
    }

    fn ensure_manifest(&mut self) -> Result<(), SourceError> {
        if self.manifest.is_some() {
            return Ok(());
        }
        let manifest_ref = self
            .spec
            .manifest
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest mode requires a manifest".into()))?;
        let path = manifest_ref
            .path
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest.path is required".into()))?;
        let jsonl = manifest_ref.format == "jsonl";
        let fd = open_beneath(&self.root, &path, false).map_err(map_open_error)?;
        let mut pass = ManifestRead::new(
            std::fs::File::from(fd),
            jsonl,
            manifest_ref.sha256.clone(),
            self.spec.max_manifest_bytes,
        );
        self.drain_checks(&mut pass)?;
        pass.rewind().map_err(SourceError::Contract)?;
        self.manifest = Some(pass);
        Ok(())
    }

    fn drain_checks(&mut self, pass: &mut ManifestRead<std::fs::File>) -> Result<(), SourceError> {
        let mut check = ManifestCheck::new(self.spec.max_manifest_entries);
        loop {
            let batch = pass.pull(64).map_err(manifest_error)?;
            if batch.is_empty() {
                break;
            }
            for entry in batch {
                check
                    .push(&entry, &self.spec.prefix)
                    .map_err(SourceError::Contract)?;
            }
        }
        let namespace = pass
            .pump
            .namespace
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest has no namespace".into()))?;
        if namespace != self.spec.root_id
            && !namespace.starts_with(&format!("{}/", self.spec.root_id))
        {
            return Err(SourceError::Contract(format!(
                "manifest namespace {namespace} does not match root_id {}",
                self.spec.root_id
            )));
        }
        if check.weaker() && !self.weaker_logged {
            tracing::warn!(
                adapter = "file",
                "sealed manifest has entries without a version; the contract is weaker"
            );
            self.weaker_logged = true;
        }
        Ok(())
    }

    fn manifest_records(
        &mut self,
        cursor: Option<u64>,
        limit: usize,
    ) -> Result<(Vec<Record>, u64), SourceError> {
        let start = cursor.map(|index| index.saturating_add(1)).unwrap_or(0);
        let pass = self
            .manifest
            .as_mut()
            .ok_or_else(|| SourceError::Contract("manifest is not loaded".into()))?;
        if pass.delivered() > start {
            pass.rewind().map_err(SourceError::Transient)?;
        }
        while pass.delivered() < start {
            let skipped = pass.pull(1).map_err(manifest_error)?;
            if skipped.is_empty() {
                return Ok((Vec::new(), 0));
            }
        }
        let entries = pass.pull(limit).map_err(manifest_error)?;
        let entries: Vec<_> = entries
            .into_iter()
            .enumerate()
            .map(|(offset, entry)| (start as usize + offset, entry))
            .collect();
        let mut out = Vec::new();
        let mut metadata_bytes = 0u64;
        for (index, entry) in entries {
            metadata_bytes = metadata_bytes.saturating_add(entry.key.len() as u64);
            let version = entry.version.clone().or(entry.etag.clone());
            let envelope = ObjectEnvelope {
                schema: crate::envelope::ENVELOPE_SCHEMA.into(),
                source_id: self.source_id.clone(),
                key: entry.key.clone(),
                identity: EnvelopeIdentity::new(&entry.key, version.clone()),
                version: version.clone(),
                size: entry.size,
                content_type: entry.content_type.clone(),
                checksum: entry.checksum.clone(),
                retrieval: Retrieval::File {
                    root_id: self.spec.root_id.clone(),
                    path: entry.key,
                },
                weaker: version.is_none(),
            };
            out.push(Record {
                ordering: ordering_index(index as u64),
                payload: encode_envelope(&envelope).map_err(SourceError::Contract)?,
            });
        }
        Ok((out, metadata_bytes))
    }

    fn fetch_after_sync(
        &mut self,
        cursor: &LogicalCursor,
        limit: usize,
    ) -> Result<Vec<Record>, SourceError> {
        match self.spec.mode {
            DiscoveryMode::Manifest => {
                self.ensure_manifest()?;
                let index = match cursor {
                    None => None,
                    Some(value) => match value.atoms() {
                        [OrderingAtom::U64(index)] => Some(*index),
                        _ => {
                            return Err(SourceError::Contract(
                                "manifest cursor must be an entry index".into(),
                            ));
                        }
                    },
                };
                let (records, metadata_bytes) = self.manifest_records(index, limit)?;
                self.note_page(index.is_none(), records.len() as u64, metadata_bytes);
                Ok(records)
            }
            DiscoveryMode::Walk | DiscoveryMode::Rewalk => {
                let cursor_bytes = self.cursor_under_prefix(cursor)?;
                let paths = self.walk_paths(cursor_bytes.as_deref(), limit)?;
                let metadata_bytes: u64 = paths
                    .iter()
                    .map(|path| self.qualify(path).len() as u64)
                    .sum();
                let records = self.records_for(&paths)?;
                self.note_page(cursor.is_none(), records.len() as u64, metadata_bytes);
                Ok(records)
            }
            DiscoveryMode::List | DiscoveryMode::Relist => Err(SourceError::Contract(
                "s3 modes are not served by the file source".into(),
            )),
        }
    }

    fn fetch_exact_sync(&mut self, keys: &[OrderingValue]) -> Result<ExactPage, SourceError> {
        let mut out = Vec::new();
        if self.spec.mode == DiscoveryMode::Manifest {
            self.ensure_manifest()?;
            for key in keys {
                let Some(index) = (match key.atoms() {
                    [OrderingAtom::U64(index)] => Some(*index),
                    _ => None,
                }) else {
                    continue;
                };
                let (page, _) = self.manifest_records(index.checked_sub(1), 1)?;
                if let Some(record) = page.into_iter().next() {
                    if &record.ordering == key {
                        out.push(record);
                    }
                }
            }
        }
        Ok(ExactPage::records(out))
    }

    fn reconcile_sync(
        &mut self,
        window_lo: &LogicalCursor,
        window_hi: &LogicalCursor,
        continuation: &LogicalCursor,
        limit: usize,
    ) -> Result<ReconcileScanPage, SourceError> {
        if self.spec.mode != DiscoveryMode::Rewalk {
            return Err(SourceError::Contract(
                "file reconcile requires source_spec.mode of rewalk".into(),
            ));
        }
        if window_lo.is_some() || window_hi.is_some() {
            return Err(SourceError::Contract(
                "snapshot reconcile does not use a key window".into(),
            ));
        }
        let fresh = continuation.is_none();
        if fresh {
            self.digest_cache.clear();
        }
        let cursor_bytes = self.cursor_under_prefix(continuation)?;
        let paths = self.walk_paths(cursor_bytes.as_deref(), limit)?;
        let complete = paths.len() < limit;
        let metadata_bytes: u64 = paths
            .iter()
            .map(|path| self.qualify(path).len() as u64)
            .sum();
        let records = self.records_for(&paths)?;
        let continuation = if complete {
            None
        } else {
            records.last().map(|record| record.ordering.clone())
        };
        self.note_page(fresh, records.len() as u64, metadata_bytes);
        Ok(ReconcileScanPage {
            records,
            continuation,
            window_complete: complete,
            below_window_hint: 0,
            band_counts: Vec::new(),
        })
    }
}

impl RecordSource for FileSource {
    fn fetch_after<'a>(
        &'a mut self,
        cursor: &'a LogicalCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>> {
        let body = Arc::clone(&self.body);
        let cursor = cursor.clone();
        Box::pin(async move {
            spawn_file(move || {
                let mut body = lock_body(&body);
                body.fetch_after_sync(&cursor, limit)
            })
            .await
        })
    }

    fn fetch_exact<'a>(
        &'a mut self,
        keys: &'a [OrderingValue],
    ) -> BoxFuture<'a, Result<ExactPage, SourceError>> {
        let body = Arc::clone(&self.body);
        let keys = keys.to_vec();
        Box::pin(async move {
            spawn_file(move || {
                let mut body = lock_body(&body);
                body.fetch_exact_sync(&keys)
            })
            .await
        })
    }

    fn reconcile_scan<'a>(
        &'a mut self,
        window_lo: &'a LogicalCursor,
        window_hi: &'a LogicalCursor,
        continuation: &'a LogicalCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<ReconcileScanPage, SourceError>> {
        let body = Arc::clone(&self.body);
        let window_lo = window_lo.clone();
        let window_hi = window_hi.clone();
        let continuation = continuation.clone();
        Box::pin(async move {
            spawn_file(move || {
                let mut body = lock_body(&body);
                body.reconcile_sync(&window_lo, &window_hi, &continuation, limit)
            })
            .await
        })
    }
}

fn lock_body(body: &Mutex<FileBody>) -> std::sync::MutexGuard<'_, FileBody> {
    body.lock().unwrap_or_else(|err| err.into_inner())
}

async fn spawn_file<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, SourceError> + Send + 'static,
) -> Result<T, SourceError> {
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result,
        Err(err) => Err(SourceError::Transient(err.to_string())),
    }
}

/// Read a file through the same confined open the server uses for discovery.
///
/// `root` is the host directory the operator mapped to `root_id`. `rel` is the
/// envelope path. Symlinks and `..` fail. This does not make a later open by
/// a different process safe; the worker has to call it itself.
///
/// # Examples
///
/// ```
/// let root = std::env::temp_dir().join(format!("diavasi-read-{}", std::process::id()));
/// let _ = std::fs::remove_dir_all(&root);
/// std::fs::create_dir_all(&root).unwrap();
/// std::fs::write(root.join("a.txt"), b"alpha").unwrap();
/// assert_eq!(diavasi_adapter_object::read_confined(&root, "a.txt").unwrap(), b"alpha");
/// assert!(diavasi_adapter_object::read_confined(&root, "../secret").unwrap_err().contains("escapes"));
/// let _ = std::fs::remove_dir_all(&root);
/// ```
///
/// # Errors
///
/// Returns an error when `root` is not absolute, the path escapes the root,
/// a component is a symlink, or the final file cannot be read.
pub fn read_confined(root: &std::path::Path, rel: &str) -> Result<Vec<u8>, String> {
    if !root.is_absolute() {
        return Err("root must be absolute".into());
    }
    let fd = rustix::fs::openat(
        CWD,
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|err| format!("opening root: {err}"))?;
    let file = open_beneath(&fd, rel, false)?;
    read_fd(file)
}

fn dup_dir(root: &OwnedFd) -> Result<OwnedFd, String> {
    rustix::fs::openat(
        root,
        ".",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|err| err.to_string())
}

/// `Ok(true)` keeps the file. `Ok(false)` skips it. A strict walk returns the error.
fn confirm_file(
    root: &OwnedFd,
    rel: &str,
    strict: bool,
    skipped: &mut Vec<ObjectErrorClass>,
) -> Result<bool, String> {
    match open_beneath(root, rel, false) {
        Ok(fd) => {
            drop(fd);
            Ok(true)
        }
        Err(err) => {
            let mapped = map_open_error(err);
            if strict {
                return Err(mapped.message().to_string());
            }
            let class = match &mapped {
                SourceError::Contract(text)
                    if text.contains("symlink") || text.contains("not a regular") =>
                {
                    ObjectErrorClass::SkippedSymlink
                }
                SourceError::Missing(_) => ObjectErrorClass::SkippedSpecial,
                SourceError::Contract(_) => ObjectErrorClass::SkippedSpecial,
                other => return Err(other.message().to_string()),
            };
            skipped.push(class);
            Ok(false)
        }
    }
}

fn open_beneath(root: &OwnedFd, rel: &str, want_dir: bool) -> Result<OwnedFd, String> {
    if rel.is_empty() {
        return dup_dir(root);
    }
    if rel.starts_with('/')
        || rel
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err("path escapes the root".into());
    }
    #[cfg(target_os = "linux")]
    if let Some(fd) = open_beneath_linux(root, rel, want_dir) {
        let current = fd?;
        if !want_dir {
            let stat = rustix::fs::fstat(&current).map_err(|err| err.to_string())?;
            if rustix::fs::FileType::from_raw_mode(stat.st_mode)
                != rustix::fs::FileType::RegularFile
            {
                return Err(format!("not a regular file: {rel}"));
            }
        }
        return Ok(current);
    }
    let mut current = dup_dir(root)?;
    let parts: Vec<&str> = rel.split('/').collect();
    for (index, part) in parts.iter().enumerate() {
        let last = index + 1 == parts.len();
        let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
        if !last || want_dir {
            flags |= OFlags::DIRECTORY;
        }
        let name = CString::new(*part).map_err(|_| "path contains NUL".to_string())?;
        current = rustix::fs::openat(&current, name.as_c_str(), flags, Mode::empty())
            .map_err(|err| io_err(err, format!("opening {rel}")))?;
    }
    if !want_dir {
        let stat = rustix::fs::fstat(&current).map_err(|err| err.to_string())?;
        if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::RegularFile {
            return Err(format!("not a regular file: {rel}"));
        }
    }
    Ok(current)
}

#[cfg(target_os = "linux")]
fn open_beneath_linux(
    root: &OwnedFd,
    rel: &str,
    want_dir: bool,
) -> Option<Result<OwnedFd, String>> {
    use rustix::fs::ResolveFlags;
    let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    if want_dir {
        flags |= OFlags::DIRECTORY;
    }
    let resolve = ResolveFlags::BENEATH | ResolveFlags::NO_MAGICLINKS | ResolveFlags::NO_SYMLINKS;
    match rustix::fs::openat2(root, rel, flags, Mode::empty(), resolve) {
        Ok(fd) => Some(Ok(fd)),
        Err(err) if err == rustix::io::Errno::NOSYS => None,
        Err(err) => Some(Err(io_err(err, format!("opening {rel}")))),
    }
}

fn read_fd(fd: OwnedFd) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let mut file = std::fs::File::from(fd);
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).map_err(|err| err.to_string())?;
    Ok(buf)
}

fn mtime_ns(stat: &rustix::fs::Stat) -> i64 {
    #[allow(clippy::unnecessary_cast)]
    let nsec = stat.st_mtime_nsec as i64;
    stat.st_mtime
        .saturating_mul(1_000_000_000)
        .saturating_add(nsec)
}

fn io_err(err: rustix::io::Errno, detail: impl std::fmt::Display) -> String {
    format!("errno:{}: {detail}", err.raw_os_error())
}

fn manifest_error(err: String) -> SourceError {
    if err.contains("sha256") {
        SourceError::VersionMismatch(err)
    } else {
        SourceError::Contract(err)
    }
}

fn map_open_error(err: String) -> SourceError {
    let code = err
        .strip_prefix("errno:")
        .and_then(|rest| rest.split(':').next()?.parse::<i32>().ok());
    match code.map(rustix::io::Errno::from_raw_os_error) {
        Some(rustix::io::Errno::NOENT) => SourceError::Missing(err),
        Some(rustix::io::Errno::LOOP) => {
            SourceError::Contract(format!("symlink is not followed: {err}"))
        }
        Some(rustix::io::Errno::ACCESS | rustix::io::Errno::NOTDIR) => SourceError::Contract(err),
        Some(_) => SourceError::Transient(err),
        None if err.contains("not found") => SourceError::Missing(err),
        None => SourceError::Contract(err),
    }
}

fn hash_fd(fd: OwnedFd) -> Result<String, String> {
    use sha2::Digest;
    use std::io::Read;
    let mut file = std::fs::File::from(fd);
    let mut hasher = sha2::Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).map_err(|err| err.to_string())?;
        if n == 0 {
            break;
        }
        sha2::Digest::update(&mut hasher, &buf[..n]);
    }
    Ok(hex_sha(&hasher))
}

fn hex_sha(hasher: &sha2::Sha256) -> String {
    use sha2::Digest;
    let digest = hasher.clone().finalize();
    sha256_hex(&digest)
}

#[cfg(test)]
mod tests {
    use std::os::unix::ffi::OsStringExt;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    use super::*;
    use crate::spec::{FileConfig, FileSpec};

    fn source(dir: &Path, mode: &str, ordering: Option<&str>) -> FileSource {
        let mut spec = serde_json::json!({"root_id": "docs", "mode": mode});
        if let Some(ordering) = ordering {
            spec["ordering"] = serde_json::json!(ordering);
        }
        let parsed = FileSpec::parse(&spec).unwrap();
        let config = FileConfig {
            root: dir.to_str().unwrap().to_string(),
        };
        FileSource::open_root(parsed, config, "files".into(), "g".into(), None).unwrap()
    }

    #[tokio::test]
    async fn full_path_order_and_resume() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("a")).unwrap();
        std::fs::write(dir.path().join("a").join("b"), b"nested").unwrap();
        std::fs::write(dir.path().join("a-b"), b"sibling").unwrap();
        let mut source = source(dir.path(), "walk", None);
        let page = source.fetch_after(&None, 10).await.unwrap();
        let keys: Vec<_> = page
            .iter()
            .map(|record| decode_key(&record.payload))
            .collect();
        assert_eq!(keys, vec!["a-b".to_string(), "a/b".to_string()]);
        let rest = source
            .fetch_after(&Some(page[0].ordering.clone()), 10)
            .await
            .unwrap();
        assert_eq!(
            rest.iter()
                .map(|record| decode_key(&record.payload))
                .collect::<Vec<_>>(),
            vec!["a/b".to_string()]
        );
        assert!(page[0].payload.len() < 2048);
    }

    #[tokio::test]
    async fn second_page_does_not_reread_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["a", "b", "c", "d"] {
            std::fs::write(dir.path().join(name), name).unwrap();
        }
        let mut source = source(dir.path(), "walk", None);
        let first = source.fetch_after(&None, 2).await.unwrap();
        assert_eq!(first.len(), 2);
        let reads = source.lock().dir_reads;
        assert_eq!(reads, 1);
        let rest = source
            .fetch_after(&Some(first[1].ordering.clone()), 2)
            .await
            .unwrap();
        assert_eq!(rest.len(), 2);
        assert_eq!(
            source.lock().dir_reads,
            reads,
            "the next page reused the directory stack"
        );
    }

    #[tokio::test]
    async fn symlink_stops_a_strict_walk() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("ok"), b"ok").unwrap();
        std::os::unix::fs::symlink("/etc/passwd", dir.path().join("out")).unwrap();
        let mut best = source(dir.path(), "walk", None);
        let page = best.fetch_after(&None, 10).await.unwrap();
        assert_eq!(
            page.iter()
                .map(|record| decode_key(&record.payload))
                .collect::<Vec<_>>(),
            vec!["ok".to_string()]
        );
        let mut strict = source(dir.path(), "walk", Some("producer_monotonic"));
        let err = strict.fetch_after(&None, 10).await.unwrap_err();
        assert!(err.stops_the_group(), "{err}");
        assert!(err.to_string().contains("symlink"), "{err}");
        let escaped = read_confined(dir.path(), "../secret");
        assert!(escaped.unwrap_err().contains("escapes"));
    }

    #[tokio::test]
    async fn non_utf8_name_fails_a_strict_walk() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("ok"), b"ok").unwrap();
        let odd = std::ffi::OsString::from_vec(vec![0xff, 0xfe]);
        if std::fs::write(dir.path().join(&odd), b"x").is_err() {
            eprintln!("skipping non-utf8 name: the filesystem refused it");
            return;
        }
        let mut best = source(dir.path(), "walk", None);
        let page = best.fetch_after(&None, 10).await.unwrap();
        assert_eq!(
            page.iter()
                .map(|record| decode_key(&record.payload))
                .collect::<Vec<_>>(),
            vec!["ok".to_string()]
        );
        let mut strict = source(dir.path(), "walk", Some("producer_monotonic"));
        let err = strict.fetch_after(&None, 10).await.unwrap_err();
        assert!(err.stops_the_group(), "{err}");
        assert!(err.to_string().contains("utf-8"), "{err}");
    }

    #[tokio::test]
    async fn sealed_manifest_rejects_a_bad_digest_and_hides_partials() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("keep"), b"keep").unwrap();
        std::fs::write(dir.path().join("keep.partial"), b"nope").unwrap();
        let body = b"{\"schema\":\"diavasi.manifest.v1\",\"namespace\":\"docs\",\"manifest_id\":\"m\",\"sealed\":true,\"entries\":[{\"identity\":\"keep\",\"key\":\"keep\",\"version\":\"1\"}]}";
        std::fs::write(dir.path().join("MANIFEST.json"), body).unwrap();
        let sha = crate::manifest::sha256_hex(body);
        let spec = FileSpec::parse(&serde_json::json!({
            "root_id": "docs",
            "mode": "manifest",
            "manifest": {"path": "MANIFEST.json", "sha256": sha}
        }))
        .unwrap();
        let mut source = FileSource::open_root(
            spec,
            FileConfig {
                root: dir.path().to_str().unwrap().into(),
            },
            "files".into(),
            "g".into(),
            None,
        )
        .unwrap();
        let page = source.fetch_after(&None, 10).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(decode_key(&page[0].payload), "keep");
        let again = source
            .fetch_exact(std::slice::from_ref(&page[0].ordering))
            .await
            .unwrap();
        assert_eq!(again.records.len(), 1);
        let bad = FileSpec::parse(&serde_json::json!({
            "root_id": "docs",
            "mode": "manifest",
            "manifest": {"path": "MANIFEST.json", "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
        }))
        .unwrap();
        let mut bad_source = FileSource::open_root(
            bad,
            FileConfig {
                root: dir.path().to_str().unwrap().into(),
            },
            "files".into(),
            "g".into(),
            None,
        )
        .unwrap();
        assert!(bad_source.fetch_after(&None, 10).await.is_err());
    }

    #[tokio::test]
    async fn rewalk_skips_a_partial_and_fails_a_locked_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("keep"), b"keep").unwrap();
        std::fs::write(dir.path().join("keep.partial"), b"nope").unwrap();
        let spec =
            FileSpec::parse(&serde_json::json!({"root_id": "docs", "mode": "walk"})).unwrap();
        let mut source = FileSource::open_root(
            spec,
            FileConfig {
                root: dir.path().to_str().unwrap().into(),
            },
            "files".into(),
            "g".into(),
            None,
        )
        .unwrap();
        let page = source.fetch_after(&None, 10).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(decode_key(&page[0].payload), "keep");

        let euid = std::process::Command::new("id").arg("-u").output().unwrap();
        let euid = String::from_utf8_lossy(&euid.stdout)
            .trim()
            .parse::<u32>()
            .unwrap_or(1);
        if euid == 0 {
            eprintln!("skipping locked directory: running as root");
            return;
        }
        let nested = dir.path().join("locked");
        std::fs::create_dir(&nested).unwrap();
        std::fs::write(nested.join("secret"), b"x").unwrap();
        let mut perms = std::fs::metadata(&nested).unwrap().permissions();
        perms.set_mode(0o0);
        std::fs::set_permissions(&nested, perms).unwrap();
        let spec =
            FileSpec::parse(&serde_json::json!({"root_id": "docs", "mode": "rewalk"})).unwrap();
        let mut sealed = FileSource::open_root(
            spec,
            FileConfig {
                root: dir.path().to_str().unwrap().into(),
            },
            "files".into(),
            "g".into(),
            None,
        )
        .unwrap();
        let failed = sealed.fetch_after(&None, 10).await;
        let mut perms = std::fs::metadata(&nested).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&nested, perms).unwrap();
        let err = failed.expect_err("a locked directory is an error");
        assert!(err.stops_the_group(), "{err}");
        assert!(err.to_string().contains("errno:13"), "{err}");
    }

    #[tokio::test]
    async fn fifo_does_not_block_the_walk() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), b"a").unwrap();
        let fifo = dir.path().join("p");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let mut source = source(dir.path(), "walk", None);
        let page = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            source.fetch_after(&None, 10),
        )
        .await
        .expect("fifo blocked the walk");
        let page = page.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(decode_key(&page[0].payload), "a");
    }

    #[tokio::test]
    async fn prefix_is_a_directory_not_a_string() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..5 {
            std::fs::write(dir.path().join(format!("a{i}")), b"x").unwrap();
        }
        std::fs::create_dir(dir.path().join("z")).unwrap();
        std::fs::write(dir.path().join("z").join("want"), b"x").unwrap();
        std::fs::create_dir(dir.path().join("docs")).unwrap();
        std::fs::write(dir.path().join("docs").join("a"), b"x").unwrap();
        std::fs::create_dir(dir.path().join("docs2")).unwrap();
        std::fs::write(dir.path().join("docs2").join("secret"), b"x").unwrap();

        let z =
            FileSpec::parse(&serde_json::json!({"root_id": "r", "mode": "walk", "prefix": "z/"}))
                .unwrap();
        let mut source = FileSource::open_root(
            z,
            FileConfig {
                root: dir.path().to_str().unwrap().into(),
            },
            "files".into(),
            "g".into(),
            None,
        )
        .unwrap();
        let page = source.fetch_after(&None, 2).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(decode_key(&page[0].payload), "z/want");

        let docs =
            FileSpec::parse(&serde_json::json!({"root_id": "r", "mode": "walk", "prefix": "docs"}))
                .unwrap();
        let mut source = FileSource::open_root(
            docs,
            FileConfig {
                root: dir.path().to_str().unwrap().into(),
            },
            "files".into(),
            "g".into(),
            None,
        )
        .unwrap();
        let page = source.fetch_after(&None, 10).await.unwrap();
        let keys: Vec<_> = page
            .iter()
            .map(|record| decode_key(&record.payload))
            .collect();
        assert_eq!(keys, vec!["docs/a".to_string()]);
    }

    fn decode_key(payload: &[u8]) -> String {
        crate::envelope::decode_envelope(payload).unwrap().key
    }

    fn decode_version(payload: &[u8]) -> Option<String> {
        crate::envelope::decode_envelope(payload).unwrap().version
    }

    #[tokio::test]
    async fn replaced_file_changes_the_rewalk_digest() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), b"one").unwrap();
        let mut source = source(dir.path(), "rewalk", None);
        let first = source.fetch_after(&None, 10).await.unwrap();
        let before = decode_version(&first[0].payload).unwrap();
        std::fs::write(dir.path().join("a"), b"two-two").unwrap();
        let second = source.fetch_after(&None, 10).await.unwrap();
        let after = decode_version(&second[0].payload).unwrap();
        assert_ne!(before, after);
        assert_eq!(decode_key(&second[0].payload), "a");
    }

    #[tokio::test]
    async fn symlink_swapped_in_mid_walk_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), b"a").unwrap();
        std::fs::write(dir.path().join("b"), b"b").unwrap();
        std::fs::write(dir.path().join("c"), b"c").unwrap();
        let mut walk = source(dir.path(), "walk", None);
        let first = walk.fetch_after(&None, 1).await.unwrap();
        assert_eq!(decode_key(&first[0].payload), "a");
        std::fs::remove_file(dir.path().join("b")).unwrap();
        std::os::unix::fs::symlink(dir.path().join("a"), dir.path().join("b")).unwrap();
        let rest = walk
            .fetch_after(&Some(first[0].ordering.clone()), 10)
            .await
            .unwrap();
        let keys: Vec<_> = rest
            .iter()
            .map(|record| decode_key(&record.payload))
            .collect();
        assert_eq!(keys, vec!["c".to_string()]);
        let mut strict = source(dir.path(), "walk", Some("producer_monotonic"));
        let err = strict
            .fetch_after(&Some(first[0].ordering.clone()), 10)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
    }

    #[tokio::test]
    async fn restart_on_a_deep_tree_resumes_without_a_gap() {
        let dir = tempfile::tempdir().unwrap();
        for path in ["a", "b/c", "b/d/e", "b/d/f", "g"] {
            let full = dir.path().join(path);
            std::fs::create_dir_all(full.parent().unwrap()).unwrap();
            std::fs::write(full, path).unwrap();
        }
        let mut walk = source(dir.path(), "walk", None);
        let mut keys = Vec::new();
        let mut cursor = None;
        loop {
            let page = walk.fetch_after(&cursor, 1).await.unwrap();
            let Some(record) = page.into_iter().next() else {
                break;
            };
            keys.push(decode_key(&record.payload));
            cursor = Some(record.ordering);
        }
        assert_eq!(
            keys,
            vec![
                "a".to_string(),
                "b/c".to_string(),
                "b/d/e".to_string(),
                "b/d/f".to_string(),
                "g".to_string()
            ]
        );
        let mut restarted = source(dir.path(), "walk", None);
        let first = restarted.fetch_after(&None, 1).await.unwrap();
        let tail = restarted
            .fetch_after(&Some(first[0].ordering.clone()), 10)
            .await
            .unwrap();
        let mut again = vec![decode_key(&first[0].payload)];
        again.extend(tail.iter().map(|record| decode_key(&record.payload)));
        assert_eq!(again, keys);
    }

    /// P0-3: manifest discovery returns the envelope and does not open the
    /// object. A FIFO would block a body read.
    #[tokio::test]
    async fn manifest_discovery_does_not_read_the_object_body() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("blob");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("mkfifo");
        assert!(status.success());
        let body = b"{\"schema\":\"diavasi.manifest.v1\",\"namespace\":\"docs\",\"manifest_id\":\"m\",\"sealed\":true,\"entries\":[{\"identity\":\"blob\",\"key\":\"blob\",\"version\":\"1\"}]}";
        std::fs::write(dir.path().join("MANIFEST.json"), body).unwrap();
        let sha = crate::manifest::sha256_hex(body);
        let spec = FileSpec::parse(&serde_json::json!({
            "root_id": "docs",
            "mode": "manifest",
            "manifest": {"path": "MANIFEST.json", "sha256": sha}
        }))
        .unwrap();
        let mut source = FileSource::open_root(
            spec,
            FileConfig {
                root: dir.path().to_str().unwrap().into(),
            },
            "files".into(),
            "g".into(),
            None,
        )
        .unwrap();
        let page = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            source.fetch_after(&None, 10),
        )
        .await
        .expect("reading the object body would block on the fifo")
        .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(decode_key(&page[0].payload), "blob");
        assert!(page[0].payload.len() < 2048);
    }

    #[tokio::test]
    async fn rewalk_reconcile_scans_the_root_and_rejects_a_window() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), b"a").unwrap();
        std::fs::write(dir.path().join("b"), b"b").unwrap();
        let mut walk = source(dir.path(), "walk", None);
        let err = RecordSource::reconcile_scan(&mut walk, &None, &None, &None, 10)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("rewalk"), "{err}");

        let mut rewalk = source(dir.path(), "rewalk", None);
        let window = Some(OrderingValue::single_u64(1));
        let err = RecordSource::reconcile_scan(&mut rewalk, &window, &None, &None, 10)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("window"), "{err}");
        let page = RecordSource::reconcile_scan(&mut rewalk, &None, &None, &None, 1)
            .await
            .unwrap();
        assert_eq!(page.records.len(), 1);
        assert!(page.continuation.is_some());
        assert!(!page.window_complete);
        let rest = RecordSource::reconcile_scan(&mut rewalk, &None, &None, &page.continuation, 10)
            .await
            .unwrap();
        assert!(rest.window_complete);
        assert_eq!(rest.records.len(), 1);

        let spec = FileSpec::parse(&serde_json::json!({
            "root_id": "docs",
            "mode": "rewalk",
            "prefix": "docs"
        }))
        .unwrap();
        let mut prefixed = FileSource::open_root(
            spec,
            FileConfig {
                root: dir.path().to_str().unwrap().into(),
            },
            "files".into(),
            "g".into(),
            None,
        )
        .unwrap();
        let outside =
            Some(OrderingValue::new(vec![OrderingAtom::Bytes(b"other/a".to_vec())]).unwrap());
        let err = RecordSource::reconcile_scan(&mut prefixed, &None, &None, &outside, 10)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("outside"), "{err}");
        let odd = Some(OrderingValue::new(vec![OrderingAtom::Bytes(vec![0xff])]).unwrap());
        let err = RecordSource::reconcile_scan(&mut prefixed, &None, &None, &odd, 10)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("utf-8"), "{err}");
    }
}
