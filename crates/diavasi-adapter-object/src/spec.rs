//! Connection and source specs. The bucket, prefix, root id, mode, and manifest
//! live in `source_spec` (they are fingerprinted). `config_json` is only how
//! to connect.

use serde::Deserialize;

use crate::manifest::{DEFAULT_MAX_BYTES, DEFAULT_MAX_ENTRIES};

/// How a group discovers objects or files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscoveryMode {
    /// S3 listing. Pairs with `best_effort`, or `monotonic` when `ordering` is `producer_monotonic`.
    List,
    /// Sealed manifest. Pairs with `sealed`. `manifest.sha256` is required.
    Manifest,
    /// Reconciled full prefix listing. Pairs with `reconciled`.
    Relist,
    /// Filesystem walk. Pairs with `best_effort`, or `monotonic` when `ordering` is `producer_monotonic`.
    Walk,
    /// Reconciled full walk. Pairs with `reconciled`.
    Rewalk,
}

impl DiscoveryMode {
    fn parse(kind: &str, raw: &str) -> Result<Self, String> {
        let mode = match (kind, raw) {
            ("s3", "list") => Self::List,
            ("s3", "manifest") | ("file", "manifest") => Self::Manifest,
            ("s3", "relist") => Self::Relist,
            ("file", "walk") => Self::Walk,
            ("file", "rewalk") => Self::Rewalk,
            (_, "inventory") => {
                return Err(
                    "inventory mode is deferred; AWS Inventory reports are untested".into(),
                );
            }
            _ => {
                return Err(format!(
                    "mode {raw} is not valid for kind {kind}; expected {}",
                    if kind == "s3" {
                        "list, manifest, or relist"
                    } else {
                        "walk, manifest, or rewalk"
                    }
                ));
            }
        };
        Ok(mode)
    }
}

/// Pinned manifest location. `sha256` is required for sealed mode.
///
/// ```json
/// {"path": "manifest.json", "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "format": "json"}
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestRef {
    /// Object key, for S3.
    pub key: Option<String>,
    /// Relative path, for a file root.
    pub path: Option<String>,
    /// Version id, when the bucket is versioned.
    pub version_id: Option<String>,
    /// ETag validator, when there is no version id.
    pub etag: Option<String>,
    /// Required SHA-256 hex of the manifest bytes.
    pub sha256: String,
    /// `json` or `jsonl`.
    pub format: String,
}

/// Capabilities for a parsed object or file spec. A manifest mode has already
/// required a 64-hex digest, so sealed is offered only then. Listing order is
/// not arrival order: monotonic needs `ordering: producer_monotonic`, and a
/// directory bucket never offers it.
pub(crate) fn mode_capabilities(
    mode: DiscoveryMode,
    ordering: Option<&str>,
    bucket_type: Option<&str>,
) -> diavasi::core::SourceCapabilities {
    let directory = bucket_type == Some("directory");
    let monotonic = ordering == Some("producer_monotonic") && !directory;
    match mode {
        DiscoveryMode::List | DiscoveryMode::Walk => diavasi::core::SourceCapabilities {
            best_effort: true,
            monotonic,
            sealed: false,
            reconciled: false,
        },
        DiscoveryMode::Manifest => diavasi::core::SourceCapabilities {
            best_effort: false,
            monotonic: false,
            sealed: true,
            reconciled: false,
        },
        DiscoveryMode::Relist | DiscoveryMode::Rewalk => diavasi::core::SourceCapabilities {
            best_effort: false,
            monotonic: false,
            sealed: false,
            reconciled: true,
        },
    }
}

/// S3 source spec.
///
/// ```json
/// {"bucket": "diavasi", "prefix": "docs/", "mode": "list"}
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Spec {
    /// Bucket name. Part of the run fingerprint.
    pub bucket: String,
    /// Key prefix. Empty lists the bucket. A directory prefix should end in `/`.
    pub prefix: String,
    /// Discovery mode.
    pub mode: DiscoveryMode,
    /// `producer_monotonic` when the operator asserts arrival order.
    pub ordering: Option<String>,
    /// `directory` rejects monotonic mode.
    pub bucket_type: Option<String>,
    /// Manifest, for `manifest` mode.
    pub manifest: Option<ManifestRef>,
    /// Maximum bytes of one manifest entry. Default 64 MiB. Not a cap on the whole document.
    pub max_manifest_bytes: u64,
    /// Maximum number of manifest entries. Default 1_000_000.
    pub max_manifest_entries: u64,
}

/// File source spec. The host path is not here.
///
/// ```json
/// {"root_id": "docs", "mode": "walk"}
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSpec {
    /// Stable name carried on the envelope.
    pub root_id: String,
    /// Optional relative prefix.
    pub prefix: String,
    /// Discovery mode.
    pub mode: DiscoveryMode,
    /// `producer_monotonic` when the operator asserts arrival order.
    pub ordering: Option<String>,
    /// Skip names starting with `.`.
    pub skip_hidden: bool,
    /// Ignore names ending with this suffix. The producer writes, then renames.
    pub partial_suffix: String,
    /// Maximum directory depth.
    pub max_depth: usize,
    /// `path` or `digest`. Rewalk defaults to digest.
    pub identity: String,
    /// Manifest, for `manifest` mode.
    pub manifest: Option<ManifestRef>,
    /// Maximum bytes of one manifest entry. Default 64 MiB. Not a cap on the whole document.
    pub max_manifest_bytes: u64,
    /// Maximum number of manifest entries. Default 1_000_000.
    pub max_manifest_entries: u64,
}

/// S3 connection. Secrets are not in here.
///
/// ```json
/// {"endpoint": "https://127.0.0.1:9443", "region": "us-east-1", "path_style": true}
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Config {
    /// Custom endpoint, for MinIO. Absent for AWS.
    pub endpoint: Option<String>,
    /// Region. Defaults to `us-east-1`.
    pub region: String,
    /// Path-style requests. Default true when `endpoint` is set.
    pub path_style: bool,
    /// Allow `http://`. Default false.
    pub allow_http: bool,
    /// PEM file for a private CA. The path is not a secret.
    pub ca_pem: Option<String>,
}

/// Absolute host path of a file root.
///
/// ```json
/// {"root": "/var/diavasi/docs"}
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileConfig {
    /// Absolute directory. Not fingerprinted and not put on the envelope.
    pub root: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawManifest {
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    version_id: Option<String>,
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    sha256: Option<String>,
    #[serde(default)]
    format: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawS3 {
    bucket: String,
    #[serde(default)]
    prefix: String,
    mode: String,
    #[serde(default)]
    ordering: Option<String>,
    #[serde(default)]
    bucket_type: Option<String>,
    #[serde(default)]
    manifest: Option<RawManifest>,
    #[serde(default)]
    max_manifest_bytes: Option<u64>,
    #[serde(default)]
    max_manifest_entries: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFile {
    root_id: String,
    #[serde(default)]
    prefix: String,
    mode: String,
    #[serde(default)]
    ordering: Option<String>,
    #[serde(default)]
    skip_hidden: bool,
    #[serde(default)]
    partial_suffix: Option<String>,
    #[serde(default)]
    max_depth: Option<u64>,
    #[serde(default)]
    identity: Option<String>,
    #[serde(default)]
    manifest: Option<RawManifest>,
    #[serde(default)]
    max_manifest_bytes: Option<u64>,
    #[serde(default)]
    max_manifest_entries: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawS3Config {
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    region: Option<String>,
    #[serde(default)]
    path_style: Option<bool>,
    #[serde(default)]
    allow_http: Option<bool>,
    #[serde(default)]
    ca_pem: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFileConfig {
    root: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSecret {
    #[serde(default)]
    access_key_id: Option<String>,
    #[serde(default)]
    secret_access_key: Option<String>,
    #[serde(default)]
    session_token: Option<String>,
}

impl S3Spec {
    /// Parse a `source_spec` object.
    ///
    /// # Errors
    ///
    /// Returns an error when a field is missing, unknown, or not a valid mode.
    pub fn parse(value: &serde_json::Value) -> Result<Self, String> {
        let raw: RawS3 = diavasi::runtime::parse_json(value, "source_spec")?;
        let mode = DiscoveryMode::parse("s3", &raw.mode)?;
        if raw.bucket.is_empty() || raw.bucket.contains('/') {
            return Err("source_spec.bucket must be a bucket name".into());
        }
        if raw.prefix.contains('\0') {
            return Err("source_spec.prefix must not contain NUL".into());
        }
        let manifest = manifest_ref(mode, &raw.manifest, true)?;
        Ok(Self {
            bucket: raw.bucket,
            prefix: raw.prefix,
            mode,
            ordering: raw.ordering,
            bucket_type: raw.bucket_type,
            manifest,
            max_manifest_bytes: raw.max_manifest_bytes.unwrap_or(DEFAULT_MAX_BYTES),
            max_manifest_entries: raw.max_manifest_entries.unwrap_or(DEFAULT_MAX_ENTRIES),
        })
    }
}

impl FileSpec {
    pub(crate) fn parse(value: &serde_json::Value) -> Result<Self, String> {
        let raw: RawFile = diavasi::runtime::parse_json(value, "source_spec")?;
        let mode = DiscoveryMode::parse("file", &raw.mode)?;
        if raw.root_id.is_empty() || raw.root_id.contains('/') || raw.root_id.contains('\0') {
            return Err("source_spec.root_id must be a single path segment".into());
        }
        if !prefix_segments_ok(&raw.prefix) {
            return Err("source_spec.prefix must stay under the root".into());
        }
        let identity = raw.identity.unwrap_or_else(|| {
            if mode == DiscoveryMode::Rewalk {
                "digest".into()
            } else {
                "path".into()
            }
        });
        if identity != "path" && identity != "digest" {
            return Err("source_spec.identity must be path or digest".into());
        }
        let depth = raw.max_depth.unwrap_or(32);
        if depth == 0 || depth > 256 {
            return Err("source_spec.max_depth must be from 1 to 256".into());
        }
        Ok(Self {
            root_id: raw.root_id,
            prefix: raw.prefix,
            mode,
            ordering: raw.ordering,
            skip_hidden: raw.skip_hidden,
            partial_suffix: raw.partial_suffix.unwrap_or_else(|| ".partial".into()),
            max_depth: usize::try_from(depth).unwrap_or(32),
            identity,
            manifest: manifest_ref(mode, &raw.manifest, false)?,
            max_manifest_bytes: raw.max_manifest_bytes.unwrap_or(DEFAULT_MAX_BYTES),
            max_manifest_entries: raw.max_manifest_entries.unwrap_or(DEFAULT_MAX_ENTRIES),
        })
    }
}

fn manifest_ref(
    mode: DiscoveryMode,
    raw: &Option<RawManifest>,
    object: bool,
) -> Result<Option<ManifestRef>, String> {
    if mode != DiscoveryMode::Manifest {
        if raw.is_some() {
            return Err("manifest is only valid when mode is manifest".into());
        }
        return Ok(None);
    }
    let raw = raw
        .as_ref()
        .ok_or("manifest mode requires source_spec.manifest")?;
    let sha = raw
        .sha256
        .as_deref()
        .filter(|sha| !sha.is_empty())
        .ok_or("manifest.sha256 is required for sealed mode")?;
    if sha.len() != 64 || !sha.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err("manifest.sha256 must be 64 hex characters".into());
    }
    let format = raw.format.as_deref().unwrap_or("json");
    if format != "json" && format != "jsonl" {
        return Err("manifest.format must be json or jsonl".into());
    }
    if object {
        if raw.key.as_deref().unwrap_or("").is_empty() {
            return Err("manifest.key is required".into());
        }
    } else {
        if raw.version_id.is_some() || raw.etag.is_some() {
            return Err("file manifests do not take version_id or etag".into());
        }
        if !path_segments_ok(raw.path.as_deref().unwrap_or("")) {
            return Err("manifest.path must be a relative path under the root".into());
        }
    }
    Ok(Some(ManifestRef {
        key: raw.key.clone(),
        path: raw.path.clone(),
        version_id: raw.version_id.clone(),
        etag: raw.etag.clone(),
        format: format.to_string(),
        sha256: sha.to_string(),
    }))
}

fn prefix_segments_ok(prefix: &str) -> bool {
    if prefix.contains('\0') {
        return false;
    }
    let trimmed = prefix.trim_matches('/');
    trimmed.is_empty() || path_segments_ok(trimmed)
}

/// `a..b` is a name. `.`, `..`, an empty segment, NUL, and an absolute path are not.
fn path_segments_ok(path: &str) -> bool {
    if path.is_empty() || path.starts_with('/') || path.contains('\0') {
        return false;
    }
    path.split('/')
        .all(|part| !part.is_empty() && part != "." && part != "..")
}

impl S3Config {
    pub(crate) fn parse(value: &serde_json::Value) -> Result<Self, String> {
        let raw: RawS3Config = diavasi::runtime::parse_json(value, "config_json")?;
        let allow_http = raw.allow_http.unwrap_or(false);
        if let Some(endpoint) = &raw.endpoint {
            if endpoint.starts_with("http://") && !allow_http {
                return Err("config_json.allow_http must be true for an http endpoint".into());
            }
            if !endpoint.starts_with("http://") && !endpoint.starts_with("https://") {
                return Err("config_json.endpoint must be an http or https URL".into());
            }
        }
        Ok(Self {
            path_style: raw.path_style.unwrap_or(raw.endpoint.is_some()),
            endpoint: raw.endpoint,
            region: raw.region.unwrap_or_else(|| "us-east-1".into()),
            allow_http,
            ca_pem: raw.ca_pem,
        })
    }
}

impl FileConfig {
    pub(crate) fn parse(value: &serde_json::Value) -> Result<Self, String> {
        let raw: RawFileConfig = diavasi::runtime::parse_json(value, "config_json")?;
        let path = std::path::Path::new(&raw.root);
        if !path.is_absolute() {
            return Err("config_json.root must be an absolute path".into());
        }
        Ok(Self { root: raw.root })
    }
}

/// Static keys, or nothing when the secret is empty (the credential chain).
pub(crate) struct StaticKeys {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

pub(crate) fn parse_secret(secret: &[u8]) -> Result<Option<StaticKeys>, String> {
    if secret.is_empty() {
        return Ok(None);
    }
    let raw: RawSecret = serde_json::from_slice(secret)
        .map_err(|err| format!("s3 secret must be empty or JSON: {err}"))?;
    let access_key_id = raw
        .access_key_id
        .filter(|value| !value.is_empty())
        .ok_or("s3 secret requires access_key_id")?;
    let secret_access_key = raw
        .secret_access_key
        .filter(|value| !value.is_empty())
        .ok_or("s3 secret requires secret_access_key")?;
    Ok(Some(StaticKeys {
        access_key_id,
        secret_access_key,
        session_token: raw.session_token,
    }))
}
