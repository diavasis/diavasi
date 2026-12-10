//! Sealed manifests. The digest is SHA-256 of the raw bytes.
//!
//! The file source reads a descriptor. The S3 source reads an HTTP stream.
//! Both run entries through [`ManifestCheck`]. The delivery reader stays with
//! the source: one can seek, the other cannot be buffered into a `Vec`.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Schema name of a manifest document or JSONL header.
pub const MANIFEST_SCHEMA: &str = "diavasi.manifest.v1";

/// JSON Schema for a manifest document.
pub const MANIFEST_JSON_SCHEMA: &str = include_str!("../schema/manifest.v1.json");

/// Default cap on one manifest entry. The document is streamed, so this is not a cap on the whole file.
pub const DEFAULT_MAX_BYTES: u64 = 64 * 1024 * 1024;
/// Default cap on manifest entries.
pub const DEFAULT_MAX_ENTRIES: u64 = 1_000_000;

/// One manifest row.
///
/// ```json
/// {"identity": "docs/a.txt", "key": "docs/a.txt", "version": "1"}
/// ```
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

/// A checked manifest. The streaming readers do not build this; tests use it.
#[cfg(test)]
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
    /// Accepted so a header may carry it. The stream does not enforce it.
    #[serde(default)]
    #[allow(dead_code)]
    count: Option<u64>,
    #[serde(default)]
    entries: Option<Vec<ManifestEntry>>,
}

/// SHA-256 hex of `bytes`.
///
/// # Examples
///
/// ```
/// assert_eq!(
///     diavasi_adapter_object::sha256_hex(b""),
///     "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
/// );
/// ```
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Shared entry rules for the file and S3 check passes.
pub(crate) struct ManifestCheck {
    seen: HashSet<[u8; 16]>,
    count: u64,
    weaker: bool,
    max_entries: u64,
}

impl ManifestCheck {
    pub(crate) fn new(max_entries: u64) -> Self {
        Self {
            seen: HashSet::new(),
            count: 0,
            weaker: false,
            max_entries,
        }
    }

    /// Accept one entry. An empty identity, a duplicate, or a key outside
    /// `prefix` is an error. [`Self::weaker`] is set when the entry has
    /// neither version nor etag.
    pub(crate) fn push(&mut self, entry: &ManifestEntry, prefix: &str) -> Result<(), String> {
        self.count += 1;
        if self.count > self.max_entries {
            return Err(format!(
                "manifest has more than {} entries",
                self.max_entries
            ));
        }
        if entry.identity.is_empty() || entry.key.is_empty() {
            return Err("manifest entry needs identity and key".into());
        }
        let hash = identity_fingerprint(&entry.identity);
        if !self.seen.insert(hash) {
            return Err(format!(
                "manifest identity {} is duplicated",
                entry.identity
            ));
        }
        if !key_under_prefix(&entry.key, prefix) {
            return Err(format!("manifest key {} is outside the prefix", entry.key));
        }
        if entry.version.as_deref().unwrap_or("").is_empty()
            && entry.etag.as_deref().unwrap_or("").is_empty()
        {
            self.weaker = true;
        }
        Ok(())
    }

    pub(crate) fn weaker(&self) -> bool {
        self.weaker
    }
}

fn identity_fingerprint(identity: &str) -> [u8; 16] {
    let digest = Sha256::digest(identity.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

fn key_under_prefix(key: &str, prefix: &str) -> bool {
    if !path_key_ok(key) {
        return false;
    }
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        return true;
    }
    key == prefix || key.starts_with(&format!("{prefix}/"))
}

fn path_key_ok(key: &str) -> bool {
    !key.is_empty()
        && !key.starts_with('/')
        && !key.contains('\0')
        && key
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

/// Parse a JSON document or JSONL manifest and enforce the caps.
#[cfg(test)]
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

#[cfg(test)]
struct Parsed {
    schema: String,
    namespace: String,
    manifest_id: String,
    sealed: bool,
    count: Option<u64>,
    entries: Vec<ManifestEntry>,
}

#[cfg(test)]
fn looks_like_jsonl(text: &str) -> bool {
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    lines.len() > 1 && lines.iter().all(|line| line.trim_start().starts_with('{'))
}

#[cfg(test)]
fn parse_document(text: &str) -> Result<Parsed, String> {
    let header: Header = serde_json::from_str(text).map_err(|err| format!("manifest: {err}"))?;
    Ok(parsed_from(header))
}

#[cfg(test)]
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

#[cfg(test)]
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

/// Pulls one manifest entry at a time. The buffer holds the current entry, not the file.
pub struct EntryPump {
    buf: Vec<u8>,
    header_done: bool,
    past_entries: bool,
    header_complete: bool,
    leading: HeaderFields,
    finished: bool,
    /// Entries already returned.
    pub index: u64,
    /// Set once the header has been checked.
    pub namespace: Option<String>,
    pub(crate) jsonl: bool,
}

impl EntryPump {
    /// `jsonl` selects a header line plus one JSON object per line.
    pub fn new(jsonl: bool) -> Self {
        Self {
            buf: Vec::new(),
            header_done: false,
            past_entries: false,
            header_complete: false,
            leading: HeaderFields::default(),
            finished: false,
            index: 0,
            namespace: None,
            jsonl,
        }
    }

    /// Feed the next chunk. Completed entries are returned and dropped from the buffer.
    pub fn push(&mut self, chunk: &[u8], max_entry: u64) -> Result<Vec<ManifestEntry>, String> {
        if self.finished {
            return Ok(Vec::new());
        }
        self.buf.extend_from_slice(chunk);
        self.drain(max_entry, false)
    }

    /// End of the object. A partial entry is an error.
    pub fn finish(&mut self, max_entry: u64) -> Result<Vec<ManifestEntry>, String> {
        if self.finished {
            return Ok(Vec::new());
        }
        let entries = self.drain(max_entry, true)?;
        self.finished = true;
        if !self.buf.iter().all(u8::is_ascii_whitespace) {
            return Err("manifest ended inside an entry".into());
        }
        self.buf.clear();
        Ok(entries)
    }

    fn drain(&mut self, max_entry: u64, eof: bool) -> Result<Vec<ManifestEntry>, String> {
        let mut out = Vec::new();
        if self.jsonl {
            self.drain_jsonl(max_entry, eof, &mut out)?;
        } else {
            self.drain_json(max_entry, eof, &mut out)?;
        }
        Ok(out)
    }

    fn drain_jsonl(
        &mut self,
        max_entry: u64,
        eof: bool,
        out: &mut Vec<ManifestEntry>,
    ) -> Result<(), String> {
        while let Some(split) = self.buf.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = self.buf.drain(..=split).collect();
            self.take_line(&line, max_entry, out)?;
        }
        if eof && !self.buf.is_empty() {
            let line = std::mem::take(&mut self.buf);
            self.take_line(&line, max_entry, out)?;
        }
        if self.buf.len() as u64 > max_entry {
            return Err(format!("manifest entry exceeds {max_entry} bytes"));
        }
        Ok(())
    }

    fn take_line(
        &mut self,
        line: &[u8],
        max_entry: u64,
        out: &mut Vec<ManifestEntry>,
    ) -> Result<(), String> {
        if line.iter().all(u8::is_ascii_whitespace) {
            return Ok(());
        }
        if line.len() as u64 > max_entry {
            return Err(format!("manifest entry exceeds {max_entry} bytes"));
        }
        if !self.header_done {
            let header: Header =
                serde_json::from_slice(line).map_err(|err| format!("manifest header: {err}"))?;
            check_header(&header, true)?;
            self.namespace = Some(header.namespace);
            self.header_done = true;
            return Ok(());
        }
        let entry: ManifestEntry =
            serde_json::from_slice(line).map_err(|err| format!("manifest entry: {err}"))?;
        self.index += 1;
        out.push(entry);
        Ok(())
    }

    fn drain_json(
        &mut self,
        max_entry: u64,
        eof: bool,
        out: &mut Vec<ManifestEntry>,
    ) -> Result<(), String> {
        if !self.header_done {
            let Some(start) = find_entries_array(&self.buf) else {
                if self.buf.len() as u64 > max_entry {
                    return Err(format!("manifest header exceeds {max_entry} bytes"));
                }
                if eof {
                    return Err("manifest has no entries array".into());
                }
                return Ok(());
            };
            self.leading = fields_before_entries(&self.buf[..start])?;
            self.header_done = true;
            self.buf.drain(..start);
        }
        if self.past_entries {
            self.complete_trailer(eof)?;
            return Ok(());
        }
        loop {
            let trimmed = trim_start(&self.buf);
            if trimmed == self.buf.len() {
                self.buf.clear();
                break;
            }
            if self.buf[trimmed] == b']' {
                self.past_entries = true;
                self.buf.drain(..=trimmed);
                self.complete_trailer(eof)?;
                break;
            }
            if self.buf[trimmed] == b',' {
                self.buf.drain(..=trimmed);
                continue;
            }
            let Some(end) = json_object_end(&self.buf[trimmed..]) else {
                if (self.buf.len() - trimmed) as u64 > max_entry {
                    return Err(format!("manifest entry exceeds {max_entry} bytes"));
                }
                if eof {
                    return Err("manifest ended inside an entry".into());
                }
                break;
            };
            let object = &self.buf[trimmed..trimmed + end];
            let entry: ManifestEntry =
                serde_json::from_slice(object).map_err(|err| format!("manifest entry: {err}"))?;
            self.index += 1;
            out.push(entry);
            self.buf.drain(..trimmed + end);
        }
        Ok(())
    }

    /// Keys may follow the entries array. Hold them until the object closes,
    /// then check the header from both sides.
    fn complete_trailer(&mut self, eof: bool) -> Result<(), String> {
        if self.header_complete {
            if self.buf.iter().any(|byte| !byte.is_ascii_whitespace()) {
                return Err("trailing data after manifest".into());
            }
            if eof {
                self.finished = true;
                self.buf.clear();
            }
            return Ok(());
        }
        let Some(end) = closing_brace(&self.buf) else {
            if eof {
                return Err("manifest ended inside the header".into());
            }
            return Ok(());
        };
        let trailing = fields_after_entries(&self.buf[..=end])?;
        let header = merge_header(std::mem::take(&mut self.leading), trailing)?;
        check_header(&header, false)?;
        self.namespace = Some(header.namespace);
        self.header_complete = true;
        self.buf.drain(..=end);
        if self.buf.iter().any(|byte| !byte.is_ascii_whitespace()) {
            return Err("trailing data after manifest".into());
        }
        if eof {
            self.finished = true;
            self.buf.clear();
        }
        Ok(())
    }
}

fn check_header(header: &Header, jsonl: bool) -> Result<(), String> {
    if header.schema != MANIFEST_SCHEMA {
        return Err(format!("unknown manifest schema {}", header.schema));
    }
    if !header.sealed {
        return Err("manifest sealed must be true".into());
    }
    if header.namespace.is_empty() || header.manifest_id.is_empty() {
        return Err("manifest namespace and manifest_id are required".into());
    }
    if jsonl && header.entries.is_some() {
        return Err("jsonl manifest header must not include entries".into());
    }
    Ok(())
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeaderFields {
    #[serde(default)]
    schema: Option<String>,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    manifest_id: Option<String>,
    #[serde(default)]
    sealed: Option<bool>,
    #[serde(default)]
    count: Option<u64>,
}

fn fields_before_entries(prefix: &[u8]) -> Result<HeaderFields, String> {
    let text = std::str::from_utf8(prefix).map_err(|_| "manifest is not utf-8".to_string())?;
    let cut = text
        .rfind("\"entries\"")
        .ok_or("manifest has no entries array")?;
    let mut stub = text[..cut].trim_end().trim_end_matches(',').to_string();
    stub.push('}');
    serde_json::from_str(&stub).map_err(|err| format!("manifest: {err}"))
}

fn fields_after_entries(trailer: &[u8]) -> Result<HeaderFields, String> {
    let text = std::str::from_utf8(trailer).map_err(|_| "manifest is not utf-8".to_string())?;
    let close = text.rfind('}').ok_or("manifest ended inside the header")?;
    let interior = text[..close].trim().trim_start_matches(',').trim();
    let stub = format!("{{{interior}}}");
    serde_json::from_str(&stub).map_err(|err| format!("manifest: {err}"))
}

fn merge_header(lead: HeaderFields, trail: HeaderFields) -> Result<Header, String> {
    Ok(Header {
        schema: one_field("schema", lead.schema, trail.schema)?,
        namespace: one_field("namespace", lead.namespace, trail.namespace)?,
        manifest_id: one_field("manifest_id", lead.manifest_id, trail.manifest_id)?,
        sealed: one_field("sealed", lead.sealed, trail.sealed)?,
        count: match (lead.count, trail.count) {
            (Some(_), Some(_)) => return Err("manifest field count is duplicated".into()),
            (lead, trail) => lead.or(trail),
        },
        entries: None,
    })
}

fn one_field<T>(name: &str, lead: Option<T>, trail: Option<T>) -> Result<T, String> {
    match (lead, trail) {
        (Some(_), Some(_)) => Err(format!("manifest field {name} is duplicated")),
        (Some(value), None) | (None, Some(value)) => Ok(value),
        (None, None) => Err(format!("manifest is missing {name}")),
    }
}

/// Index of the `}` that closes the root object, in a buffer that starts just after the entries array.
fn closing_brace(buf: &[u8]) -> Option<usize> {
    let mut depth = 0i32;
    let mut in_string = false;
    let mut escape = false;
    for (index, byte) in buf.iter().enumerate() {
        if in_string {
            if escape {
                escape = false;
            } else if *byte == b'\\' {
                escape = true;
            } else if *byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' => depth += 1,
            b'}' if depth == 0 => return Some(index),
            b'}' => depth -= 1,
            _ => {}
        }
    }
    None
}

fn find_entries_array(buf: &[u8]) -> Option<usize> {
    let needle = b"\"entries\"";
    let pos = buf
        .windows(needle.len())
        .position(|window| window == needle)?;
    let mut rest = pos + needle.len();
    while rest < buf.len() && buf[rest].is_ascii_whitespace() {
        rest += 1;
    }
    if rest >= buf.len() || buf[rest] != b':' {
        return None;
    }
    rest += 1;
    while rest < buf.len() && buf[rest].is_ascii_whitespace() {
        rest += 1;
    }
    if rest >= buf.len() || buf[rest] != b'[' {
        return None;
    }
    Some(rest + 1)
}

fn trim_start(buf: &[u8]) -> usize {
    buf.iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(buf.len())
}

fn json_object_end(buf: &[u8]) -> Option<usize> {
    if buf.first() != Some(&b'{') {
        return None;
    }
    let mut depth = 0i32;
    let mut in_string = false;
    let mut escape = false;
    for (index, byte) in buf.iter().enumerate() {
        if in_string {
            if escape {
                escape = false;
            } else if *byte == b'\\' {
                escape = true;
            } else if *byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(index + 1);
                }
            }
            _ => {}
        }
    }
    None
}

/// A positioned manifest reader. Pages resume from `pump.index`; a rewind seeks to 0.
pub struct ManifestRead<R> {
    reader: R,
    /// Parser state. `index` is the next entry.
    pub pump: EntryPump,
    pending: std::collections::VecDeque<ManifestEntry>,
    hasher: Sha256,
    expected: String,
    eof: bool,
    max_entry: u64,
    delivered: u64,
}

impl<R: std::io::Read> ManifestRead<R> {
    /// Start at the beginning of `reader`.
    pub fn new(reader: R, jsonl: bool, expected: String, max_entry: u64) -> Self {
        Self {
            reader,
            pump: EntryPump::new(jsonl),
            pending: std::collections::VecDeque::new(),
            hasher: Sha256::new(),
            expected,
            eof: false,
            max_entry,
            delivered: 0,
        }
    }

    /// Index of the next entry [`Self::pull`] will return.
    pub fn delivered(&self) -> u64 {
        self.delivered
    }

    /// Next `n` entries. The digest is checked when the reader reaches EOF.
    pub fn pull(&mut self, n: usize) -> Result<Vec<ManifestEntry>, String> {
        while self.pending.len() < n && !self.eof {
            let mut buf = [0u8; 8 * 1024];
            let read = self.reader.read(&mut buf).map_err(|err| err.to_string())?;
            if read == 0 {
                self.eof = true;
                self.pending.extend(self.pump.finish(self.max_entry)?);
                let digest = hex::encode(self.hasher.clone().finalize());
                if !digest.eq_ignore_ascii_case(&self.expected) {
                    return Err("manifest sha256 does not match the object bytes".into());
                }
                break;
            }
            self.hasher.update(&buf[..read]);
            self.pending
                .extend(self.pump.push(&buf[..read], self.max_entry)?);
        }
        let take = n.min(self.pending.len());
        self.delivered += take as u64;
        Ok(self.pending.drain(..take).collect())
    }
}

impl<R: std::io::Read + std::io::Seek> ManifestRead<R> {
    /// Drop parsed state and read from the start again.
    pub fn rewind(&mut self) -> Result<(), String> {
        self.reader
            .seek(std::io::SeekFrom::Start(0))
            .map_err(|err| err.to_string())?;
        let jsonl = self.pump.jsonl;
        self.pump = EntryPump::new(jsonl);
        self.pending.clear();
        self.hasher = Sha256::new();
        self.eof = false;
        self.delivered = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::EntryPump;

    fn keys(bytes: &[u8]) -> Vec<String> {
        let mut pump = EntryPump::new(false);
        let mut entries = Vec::new();
        for chunk in bytes.chunks(5) {
            entries.extend(pump.push(chunk, 1024).unwrap());
        }
        entries.extend(pump.finish(1024).unwrap());
        assert_eq!(pump.namespace.as_deref(), Some("docs"));
        entries.into_iter().map(|entry| entry.key).collect()
    }

    #[test]
    fn entries_may_precede_the_other_header_keys() {
        let body = br#"{"entries":[{"identity":"a","key":"a","version":"1"}],"manifest_id":"m","namespace":"docs","schema":"diavasi.manifest.v1","sealed":true}"#;
        assert_eq!(keys(body), vec!["a".to_string()]);
    }

    #[test]
    fn entries_may_sit_between_header_keys() {
        let body = br#"{"schema":"diavasi.manifest.v1","entries":[{"identity":"a","key":"a","version":"1"}],"namespace":"docs","manifest_id":"m","sealed":true}"#;
        assert_eq!(keys(body), vec!["a".to_string()]);
    }

    #[test]
    fn entries_may_be_the_last_key() {
        let body = br#"{"schema":"diavasi.manifest.v1","namespace":"docs","manifest_id":"m","sealed":true,"entries":[{"identity":"a","key":"a","version":"1"}]}"#;
        assert_eq!(keys(body), vec!["a".to_string()]);
    }

    fn finish_err(bytes: &[u8]) -> String {
        let mut pump = EntryPump::new(false);
        let mut err = None;
        for chunk in bytes.chunks(8) {
            if let Err(message) = pump.push(chunk, 4096) {
                err = Some(message);
                break;
            }
        }
        err.unwrap_or_else(|| pump.finish(4096).unwrap_err())
    }

    #[test]
    fn a_bad_header_or_a_truncated_object_fails() {
        let missing = finish_err(br#"{"schema":"diavasi.manifest.v1","sealed":true}"#);
        assert!(missing.contains("entries"), "{missing}");
        let unsealed = finish_err(
            br#"{"schema":"diavasi.manifest.v1","namespace":"docs","manifest_id":"m","sealed":false,"entries":[]}"#,
        );
        assert!(unsealed.contains("sealed"), "{unsealed}");
        let unknown = finish_err(
            br#"{"schema":"nope","namespace":"docs","manifest_id":"m","sealed":true,"entries":[]}"#,
        );
        assert!(unknown.contains("unknown manifest schema"), "{unknown}");
        let truncated = finish_err(
            br#"{"schema":"diavasi.manifest.v1","namespace":"docs","manifest_id":"m","sealed":true,"entries":[{"identity":"a""#,
        );
        assert!(truncated.contains("inside"), "{truncated}");
        let mut jsonl = EntryPump::new(true);
        let header = br#"{"schema":"diavasi.manifest.v1","namespace":"docs","manifest_id":"m","sealed":true}"#;
        jsonl.push(header, 1024).unwrap();
        let line = b"\n{\"identity\":\"a\",\"key\":\"a\",\"version\":\"1\"}\n";
        let got = jsonl.push(line, 1024).unwrap();
        assert_eq!(got.len(), 1);
        jsonl.finish(1024).unwrap();
        let mut bad = EntryPump::new(true);
        let err = bad
            .push(
                b"{\"schema\":\"diavasi.manifest.v1\",\"sealed\":false}\n",
                1024,
            )
            .unwrap_err();
        assert!(err.contains("sealed") || err.contains("namespace"), "{err}");
    }
}
