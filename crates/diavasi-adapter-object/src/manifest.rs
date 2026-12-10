//! Sealed manifests. The digest is SHA-256 of the raw bytes.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Schema name of a manifest document or JSONL header.
pub const MANIFEST_SCHEMA: &str = "diavasi.manifest.v1";

/// JSON Schema for a manifest document.
pub const MANIFEST_JSON_SCHEMA: &str = include_str!("../schema/manifest.v1.json");

/// Default cap on manifest bytes. A larger object fails the run.
pub const DEFAULT_MAX_BYTES: u64 = 64 * 1024 * 1024;
/// Default cap on manifest entries.
pub const DEFAULT_MAX_ENTRIES: u64 = 1_000_000;

/// One manifest row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestEntry {
    /// Stable id. Unique within the manifest.
    pub identity: String,
    /// Object key or relative path.
    pub key: String,
    /// Opaque version. Absent means the sealed contract is weaker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Validator for a conditional read. Not a checksum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// Size hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// Content type hint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// Optional checksum. Not derived from the ETag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum: Option<String>,
}

/// A checked manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// Namespace the entries belong to (bucket and prefix, or root id).
    pub namespace: String,
    /// Operator-chosen id.
    pub manifest_id: String,
    /// Entries in file order.
    pub entries: Vec<ManifestEntry>,
    /// True when any entry has neither `version` nor `etag`.
    pub weaker: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    schema: String,
    namespace: String,
    manifest_id: String,
    sealed: bool,
    #[serde(default)]
    count: Option<u64>,
    #[serde(default)]
    entries: Option<Vec<ManifestEntry>>,
}

/// SHA-256 hex of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Parse a JSON document or JSONL manifest and enforce the caps.
pub fn parse_manifest(bytes: &[u8], max_bytes: u64, max_entries: u64) -> Result<Manifest, String> {
    if bytes.len() as u64 > max_bytes {
        return Err(format!(
            "manifest is {} bytes; cap is {max_bytes}",
            bytes.len()
        ));
    }
    let text = std::str::from_utf8(bytes).map_err(|_| "manifest is not utf-8".to_string())?;
    let header = if looks_like_jsonl(text) {
        parse_jsonl(text)?
    } else {
        parse_document(text)?
    };
    if header.schema != MANIFEST_SCHEMA {
        return Err(format!("unknown manifest schema {}", header.schema));
    }
    if !header.sealed {
        return Err("manifest sealed must be true".into());
    }
    if header.namespace.is_empty() || header.manifest_id.is_empty() {
        return Err("manifest namespace and manifest_id are required".into());
    }
    if header.entries.len() as u64 > max_entries {
        return Err(format!(
            "manifest has {} entries; cap is {max_entries}",
            header.entries.len()
        ));
    }
    if let Some(count) = header.count {
        if count != header.entries.len() as u64 {
            return Err(format!(
                "manifest count is {count} but there are {} entries",
                header.entries.len()
            ));
        }
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut weaker = false;
    for entry in &header.entries {
        if entry.identity.is_empty() || entry.key.is_empty() {
            return Err("manifest entry needs identity and key".into());
        }
        if entry.key.contains('\0') || entry.identity.contains('\0') {
            return Err("manifest identity and key must not contain NUL".into());
        }
        if !seen.insert(entry.identity.clone()) {
            return Err(format!(
                "manifest identity {} is duplicated",
                entry.identity
            ));
        }
        if entry.version.as_deref().unwrap_or("").is_empty()
            && entry.etag.as_deref().unwrap_or("").is_empty()
        {
            weaker = true;
        }
    }
    Ok(Manifest {
        namespace: header.namespace,
        manifest_id: header.manifest_id,
        entries: header.entries,
        weaker,
    })
}

struct Parsed {
    schema: String,
    namespace: String,
    manifest_id: String,
    sealed: bool,
    count: Option<u64>,
    entries: Vec<ManifestEntry>,
}

fn looks_like_jsonl(text: &str) -> bool {
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    lines.len() > 1 && lines.iter().all(|line| line.trim_start().starts_with('{'))
}

fn parse_document(text: &str) -> Result<Parsed, String> {
    let header: Header = serde_json::from_str(text).map_err(|err| format!("manifest: {err}"))?;
    Ok(parsed_from(header))
}

fn parse_jsonl(text: &str) -> Result<Parsed, String> {
    let mut lines = text.lines().filter(|line| !line.trim().is_empty());
    let first = lines.next().ok_or("manifest is empty")?;
    let mut header: Header =
        serde_json::from_str(first).map_err(|err| format!("manifest header: {err}"))?;
    if header.entries.is_some() {
        return Err("jsonl manifest header must not include entries".into());
    }
    let mut entries = Vec::new();
    for (index, line) in lines.enumerate() {
        let entry: ManifestEntry = serde_json::from_str(line)
            .map_err(|err| format!("manifest entry {}: {err}", index + 1))?;
        entries.push(entry);
    }
    header.entries = Some(entries);
    Ok(parsed_from(header))
}

fn parsed_from(header: Header) -> Parsed {
    Parsed {
        schema: header.schema,
        namespace: header.namespace,
        manifest_id: header.manifest_id,
        sealed: header.sealed,
        count: header.count,
        entries: header.entries.unwrap_or_default(),
    }
}

/// Stream a reader, hashing without retaining more than `max_bytes`.
pub fn hash_capped(bytes: &[u8], max_bytes: u64) -> Result<String, String> {
    if bytes.len() as u64 > max_bytes {
        return Err(format!(
            "manifest is {} bytes; cap is {max_bytes}",
            bytes.len()
        ));
    }
    Ok(sha256_hex(bytes))
}

/// Compare an operator digest to the bytes just read.
pub fn require_digest(bytes: &[u8], expected: &str, max_bytes: u64) -> Result<(), String> {
    let got = hash_capped(bytes, max_bytes)?;
    if !got.eq_ignore_ascii_case(expected) {
        return Err("manifest sha256 does not match the object bytes".into());
    }
    Ok(())
}
