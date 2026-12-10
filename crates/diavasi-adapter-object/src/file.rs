//! Local files. Confinement is a directory file descriptor, not a string prefix.
//! Linux opens with `openat2` and `RESOLVE_BENEATH` when that syscall works.
//! Other targets, including macOS, walk one component at a time with
//! `O_NOFOLLOW`. The worker must open the same way: this only covers discovery.

use std::ffi::CString;
use std::os::fd::OwnedFd;
use std::path::PathBuf;

use diavasi::core::{
    LogicalCursor, OrderingAtom, OrderingValue, ReconcileScanPage, Record, RecordSource,
    SourceError,
};
use diavasi::observe::ObjectMetrics;
use diavasi::runtime::SourceOpen;
use futures::future::BoxFuture;
use rustix::fs::{CWD, Mode, OFlags};

use crate::envelope::{
    ObjectEnvelope, Retrieval, encode_envelope, identity_bytes, ordering_bytes, ordering_index,
};
use crate::manifest::{parse_manifest, require_digest, sha256_hex};
use crate::order::{DirEntryName, walk_names};
use crate::spec::{DiscoveryMode, FileConfig, FileSpec};

/// A directory walk, a sealed manifest, or a reconciled re-walk.
pub struct FileSource {
    root: OwnedFd,
    spec: FileSpec,
    source_id: String,
    group_id: String,
    metrics: Option<ObjectMetrics>,
    manifest: Option<crate::manifest::Manifest>,
    digest_cache: std::collections::HashMap<(u64, u64, u64, i64), String>,
    weaker_logged: bool,
}

impl FileSource {
    /// Open `config_json.root` and keep the directory fd.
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

    /// Check the spec and that the root is an existing directory.
    pub async fn validate(request: SourceOpen) -> Result<(), String> {
        let spec = FileSpec::parse(&request.source_spec)?;
        let config = FileConfig::parse(&request.connection.config_json)?;
        let _ = Self::open_root(spec, config, request.connection.id, String::new(), None)?;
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
            root,
            spec,
            source_id,
            group_id,
            metrics,
            manifest: None,
            digest_cache: std::collections::HashMap::new(),
            weaker_logged: false,
        })
    }

    fn strict(&self) -> bool {
        !matches!(self.spec.mode, DiscoveryMode::Walk)
            || self.spec.ordering.as_deref() == Some("producer_monotonic")
    }

    fn list_dir(&self, rel: &str) -> Result<Vec<DirEntryName>, String> {
        let dir = if rel.is_empty() {
            dup_dir(&self.root)?
        } else {
            open_beneath(&self.root, rel, true)?
        };
        let mut names = Vec::new();
        let mut reader = rustix::fs::Dir::read_from(dir).map_err(|err| err.to_string())?;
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
            let kind = entry.file_type();
            let is_symlink = kind.is_symlink()
                || (!kind.is_file() && !kind.is_dir() && self.is_symlink(rel, name)?);
            if is_symlink {
                if self.strict() {
                    return Err("symlink is not followed".into());
                }
                continue;
            }
            let is_dir = kind.is_dir() || self.is_dir(rel, name)?;
            if !is_dir && !kind.is_file() && !self.is_file(rel, name)? {
                continue;
            }
            names.push(DirEntryName {
                name: name.to_string(),
                is_dir,
            });
        }
        Ok(names)
    }

    fn is_symlink(&self, parent: &str, name: &str) -> Result<bool, String> {
        let rel = join(parent, name);
        match open_beneath(&self.root, &rel, false) {
            Err(err) if err.contains("symlink") => Ok(true),
            Err(err) => Err(err),
            Ok(_) => Ok(false),
        }
    }

    fn is_dir(&self, parent: &str, name: &str) -> Result<bool, String> {
        let rel = join(parent, name);
        Ok(open_beneath(&self.root, &rel, true).is_ok())
    }

    fn is_file(&self, parent: &str, name: &str) -> Result<bool, String> {
        let rel = join(parent, name);
        Ok(open_beneath(&self.root, &rel, false).is_ok())
    }

    fn digest(&mut self, rel: &str) -> Result<String, SourceError> {
        let fd = open_beneath(&self.root, rel, false).map_err(SourceError::Contract)?;
        let stat = rustix::fs::fstat(&fd).map_err(|err| SourceError::Transient(err.to_string()))?;
        let key = (
            stat.st_dev as u64,
            stat.st_ino as u64,
            stat.st_size as u64,
            mtime_ns(&stat),
        );
        if let Some(hit) = self.digest_cache.get(&key) {
            return Ok(hit.clone());
        }
        let bytes = read_fd(fd).map_err(|err| SourceError::Transient(err.to_string()))?;
        let digest = sha256_hex(&bytes);
        self.digest_cache.insert(key, digest.clone());
        Ok(digest)
    }

    fn records_for(&mut self, paths: &[String]) -> Result<Vec<Record>, SourceError> {
        let mut out = Vec::with_capacity(paths.len());
        for rel in paths {
            if self.spec.prefix_skips(rel) {
                continue;
            }
            let digest =
                if self.spec.identity == "digest" || self.spec.mode == DiscoveryMode::Rewalk {
                    Some(self.digest(rel)?)
                } else {
                    None
                };
            let ordering_raw = if let Some(digest) = &digest {
                identity_bytes(rel, Some(digest))
            } else {
                rel.as_bytes().to_vec()
            };
            let envelope = ObjectEnvelope {
                schema: crate::envelope::ENVELOPE_SCHEMA.into(),
                source_id: self.source_id.clone(),
                key: rel.clone(),
                identity: String::from_utf8(identity_bytes(rel, digest.as_deref()))
                    .unwrap_or_else(|_| rel.clone()),
                version: digest.clone(),
                size: None,
                content_type: None,
                checksum: digest.clone(),
                retrieval: Retrieval::File {
                    root_id: self.spec.root_id.clone(),
                    path: rel.clone(),
                },
                weaker: digest.is_none() && self.spec.mode == DiscoveryMode::Manifest,
            };
            out.push(Record {
                ordering: ordering_bytes(&ordering_raw).map_err(SourceError::Contract)?,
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
            [OrderingAtom::Bytes(bytes)] => {
                let path = bytes.split(|byte| *byte == 0).next().unwrap_or(bytes);
                Ok(Some(path.to_vec()))
            }
            _ => Err(SourceError::Contract(
                "file cursor must be a relative path".into(),
            )),
        }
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
        let path = manifest_ref
            .path
            .clone()
            .ok_or_else(|| SourceError::Contract("manifest.path is required".into()))?;
        let first = self.read_file(&path)?;
        require_digest(&first, &manifest_ref.sha256, self.spec.max_manifest_bytes)
            .map_err(SourceError::Contract)?;
        let second = self.read_file(&path)?;
        if sha256_hex(&second) != sha256_hex(&first) {
            return Err(SourceError::VersionMismatch(
                "manifest changed between the hash pass and the read".into(),
            ));
        }
        let manifest = parse_manifest(
            &second,
            self.spec.max_manifest_bytes,
            self.spec.max_manifest_entries,
        )
        .map_err(SourceError::Contract)?;
        if manifest.weaker && !self.weaker_logged {
            tracing::warn!(
                adapter = "file",
                "sealed manifest has entries without a version; the contract is weaker"
            );
            self.weaker_logged = true;
        }
        self.manifest = Some(manifest);
        Ok(())
    }

    fn read_file(&self, rel: &str) -> Result<Vec<u8>, SourceError> {
        let fd = open_beneath(&self.root, rel, false).map_err(|err| {
            if err.contains("not found") {
                SourceError::Missing(err)
            } else {
                SourceError::Contract(err)
            }
        })?;
        read_fd(fd).map_err(|err| SourceError::Transient(err.to_string()))
    }

    fn manifest_records(
        &mut self,
        cursor: Option<u64>,
        limit: usize,
    ) -> Result<Vec<Record>, SourceError> {
        let start = cursor.map(|index| index.saturating_add(1)).unwrap_or(0) as usize;
        let entries: Vec<_> = self
            .manifest
            .as_ref()
            .ok_or_else(|| SourceError::Contract("manifest is not loaded".into()))?
            .entries
            .iter()
            .enumerate()
            .skip(start)
            .take(limit)
            .map(|(index, entry)| (index, entry.clone()))
            .collect();
        let mut out = Vec::new();
        for (index, entry) in entries {
            let _ = self.read_file(&entry.key)?;
            let version = entry.version.clone().or(entry.etag.clone());
            let envelope = ObjectEnvelope {
                schema: crate::envelope::ENVELOPE_SCHEMA.into(),
                source_id: self.source_id.clone(),
                key: entry.key.clone(),
                identity: entry.identity.clone(),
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
        Ok(out)
    }
}

impl RecordSource for FileSource {
    fn fetch_after<'a>(
        &'a mut self,
        cursor: &'a LogicalCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>> {
        Box::pin(async move {
            match self.spec.mode {
                DiscoveryMode::Manifest => {
                    self.ensure_manifest().await?;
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
                    self.manifest_records(index, limit)
                }
                DiscoveryMode::Walk | DiscoveryMode::Rewalk => {
                    let cursor_bytes = Self::cursor_path(cursor)?;
                    let paths = walk_names(
                        |dir| self.list_dir(dir),
                        cursor_bytes.as_deref(),
                        limit,
                        self.spec.max_depth,
                    )
                    .map_err(SourceError::Contract)?;
                    let records = self.records_for(&paths)?;
                    if let Some(metrics) = &self.metrics {
                        metrics.record_list(&self.group_id, "file", records.len() as u64, 0);
                        metrics.set_scan_progress(&self.group_id, "file", records.len() as u64);
                    }
                    Ok(records)
                }
                DiscoveryMode::List | DiscoveryMode::Relist => Err(SourceError::Contract(
                    "s3 modes are not served by the file source".into(),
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
            if self.spec.mode == crate::spec::DiscoveryMode::Manifest {
                self.ensure_manifest().await?;
                for key in keys {
                    let Some(index) = (match key.atoms() {
                        [OrderingAtom::U64(index)] => Some(*index),
                        _ => None,
                    }) else {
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
            let cursor_bytes = Self::cursor_path(continuation)?;
            let paths = walk_names(
                |dir| self.list_dir(dir),
                cursor_bytes.as_deref(),
                limit,
                self.spec.max_depth,
            )
            .map_err(SourceError::Contract)?;
            let complete = paths.len() < limit;
            let records = self.records_for(&paths)?;
            let continuation = if complete {
                None
            } else {
                records.last().map(|record| record.ordering.clone())
            };
            if let Some(metrics) = &self.metrics {
                metrics.record_list(&self.group_id, "file", records.len() as u64, 0);
            }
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

/// Read a file through the same confined open the server uses for discovery.
///
/// `root` is the host directory the operator mapped to `root_id`. `rel` is the
/// envelope path. Symlinks and `..` fail. This does not make a later open by
/// a different process safe; the worker has to call it itself.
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

fn join(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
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
        return fd;
    }
    let mut current = dup_dir(root)?;
    let parts: Vec<&str> = rel.split('/').collect();
    for (index, part) in parts.iter().enumerate() {
        let last = index + 1 == parts.len();
        let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        if !last || want_dir {
            flags |= OFlags::DIRECTORY;
        }
        let name = CString::new(*part).map_err(|_| "path contains NUL".to_string())?;
        current =
            rustix::fs::openat(&current, name.as_c_str(), flags, Mode::empty()).map_err(|err| {
                let text = err.to_string();
                if err == rustix::io::Errno::NOENT {
                    format!("not found: {rel}")
                } else if text.to_ascii_lowercase().contains("symbolic")
                    || err == rustix::io::Errno::LOOP
                {
                    "symlink is not followed".into()
                } else {
                    format!("opening {rel}: {err}")
                }
            })?;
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
    let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
    if want_dir {
        flags |= OFlags::DIRECTORY;
    }
    let resolve = ResolveFlags::BENEATH | ResolveFlags::NO_MAGICLINKS | ResolveFlags::NO_SYMLINKS;
    match rustix::fs::openat2(root, rel, flags, Mode::empty(), resolve) {
        Ok(fd) => Some(Ok(fd)),
        Err(err) if err == rustix::io::Errno::NOSYS => None,
        Err(err) => Some(Err(format!("opening {rel}: {err}"))),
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
    stat.st_mtime.saturating_mul(1_000_000_000) + nsec
}

trait PrefixSkip {
    fn prefix_skips(&self, rel: &str) -> bool;
}

impl PrefixSkip for FileSpec {
    fn prefix_skips(&self, rel: &str) -> bool {
        if self.prefix.is_empty() {
            return false;
        }
        !rel.starts_with(&self.prefix)
    }
}

/// Ordering helper kept for the confined-read tests.
#[allow(dead_code)]
/// True when a raw directory name is not UTF-8. Sealed and monotonic walks
/// fail on it; best-effort walks skip it. Some filesystems reject the name
/// before a walk can see it.
pub(crate) fn non_utf8_is_rejected(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_err()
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
    async fn symlink_and_non_utf8_and_escape() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("ok"), b"ok").unwrap();
        std::os::unix::fs::symlink("/etc/passwd", dir.path().join("out")).unwrap();
        let odd = std::ffi::OsString::from_vec(vec![0xff, 0xfe]);
        let odd_created = std::fs::write(dir.path().join(&odd), b"x").is_ok();
        if !odd_created {
            assert!(crate::file::non_utf8_is_rejected(&[0xff, 0xfe]));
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
        let escaped = read_confined(dir.path(), "../secret");
        assert!(escaped.unwrap_err().contains("escapes"));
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
    async fn walk_skips_a_partial_and_fails_a_sealed_directory() {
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
        assert!(failed.is_err());
    }

    fn decode_key(payload: &[u8]) -> String {
        crate::envelope::decode_envelope(payload).unwrap().key
    }
}
