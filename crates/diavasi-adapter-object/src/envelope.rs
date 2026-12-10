//! Reference envelope. The server sends this JSON. It does not send object bytes.

use serde::{Deserialize, Serialize};

/// Schema name carried on every envelope.
pub const ENVELOPE_SCHEMA: &str = "diavasi.object.v1";

/// JSON Schema for [`ObjectEnvelope`].
pub const ENVELOPE_JSON_SCHEMA: &str = include_str!("../schema/envelope.v1.json");

/// Where a worker can read the bytes. No credentials and no signed URL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Retrieval {
    /// An object in a bucket. `endpoint` is a hint for a non-AWS store.
    Object {
        /// Bucket name.
        bucket: String,
        /// Optional endpoint the operator configured. Absent for AWS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
    },
    /// A file under a named root. The host path is not included.
    File {
        /// Stable name from `source_spec.root_id`.
        root_id: String,
        /// Path relative to that root, using `/`.
        path: String,
    },
}

/// One object or file, as a reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectEnvelope {
    /// Always [`ENVELOPE_SCHEMA`].
    pub schema: String,
    /// Connection id that produced the reference.
    pub source_id: String,
    /// Object key or relative path.
    pub key: String,
    /// Identity under overwrite: key plus version, or the manifest entry id.
    pub identity: String,
    /// Opaque version. An ETag is a validator, not a checksum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Object size in bytes, when known. Not the payload size.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    /// Content type, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// Checksum supplied by the manifest or a content digest. Not an ETag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum: Option<String>,
    /// How to fetch the bytes.
    pub retrieval: Retrieval,
    /// True when a sealed entry had no version, so the contract is weaker.
    #[serde(default, skip_serializing_if = "is_false")]
    pub weaker: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Decode a payload produced by this adapter.
pub fn decode_envelope(bytes: &[u8]) -> Result<ObjectEnvelope, String> {
    let envelope: ObjectEnvelope =
        serde_json::from_slice(bytes).map_err(|err| format!("object envelope: {err}"))?;
    if envelope.schema != ENVELOPE_SCHEMA {
        return Err(format!("unknown envelope schema {}", envelope.schema));
    }
    if envelope.source_id.is_empty() || envelope.identity.is_empty() {
        return Err("object envelope is missing source_id or identity".into());
    }
    Ok(envelope)
}

pub(crate) fn encode_envelope(envelope: &ObjectEnvelope) -> Result<bytes::Bytes, String> {
    let bytes = serde_json::to_vec(envelope).map_err(|err| err.to_string())?;
    Ok(bytes::Bytes::from(bytes))
}

/// Identity bytes for the ledger. A NUL separates the key from the version so
/// versions of one key sort before the next key.
pub(crate) fn identity_bytes(key: &str, version: Option<&str>) -> Vec<u8> {
    let mut out = key.as_bytes().to_vec();
    if let Some(version) = version {
        out.push(0);
        out.extend_from_slice(version.as_bytes());
    }
    out
}

pub(crate) fn ordering_bytes(bytes: &[u8]) -> Result<diavasi::core::OrderingValue, String> {
    diavasi::core::OrderingValue::new(vec![diavasi::core::OrderingAtom::Bytes(bytes.to_vec())])
        .map_err(|err| err.to_string())
}

/// Relist and rewalk ordering: the key, then the version. The forward read
/// resumes by the first atom, so an overwrite of a key already passed is a
/// new identity the snapshot can schedule.
pub(crate) fn ordering_versioned(
    key: &str,
    version: Option<&str>,
) -> Result<diavasi::core::OrderingValue, String> {
    let mut atoms = vec![diavasi::core::OrderingAtom::Bytes(key.as_bytes().to_vec())];
    if let Some(version) = version {
        if !version.is_empty() {
            atoms.push(diavasi::core::OrderingAtom::Bytes(
                version.as_bytes().to_vec(),
            ));
        }
    }
    diavasi::core::OrderingValue::new(atoms).map_err(|err| err.to_string())
}

pub(crate) fn ordering_index(index: u64) -> diavasi::core::OrderingValue {
    diavasi::core::OrderingValue::single_u64(index)
}

#[cfg(test)]
mod tests {
    #[test]
    fn python_envelope_script_chooses_a_conditional_get() {
        let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../clients/notebook/work/object_envelope.py");
        let python = which("python3");
        let Some(python) = python else {
            if std::env::var("DIAVASI_REQUIRE_DB").as_deref() == Ok("1") {
                panic!("python3 is required to run the envelope script");
            }
            return;
        };
        let output = std::process::Command::new(python)
            .arg(&script)
            .output()
            .expect("run envelope script");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "get if_match"
        );
    }

    fn which(name: &str) -> Option<std::path::PathBuf> {
        std::env::var_os("PATH").and_then(|path| {
            std::env::split_paths(&path).find_map(|dir| {
                let candidate = dir.join(name);
                candidate.is_file().then_some(candidate)
            })
        })
    }
}
