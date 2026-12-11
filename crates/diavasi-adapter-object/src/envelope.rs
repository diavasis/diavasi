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
        ///
        /// A worker may use it as a hint for a non-AWS store. It is not a
        /// credential and not a signed URL. A worker that already knows the
        /// store can ignore it.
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

/// Identity without an embedded NUL. `version` is absent when the object has none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvelopeIdentity {
    /// Object key or relative path.
    pub key: String,
    /// Version or ETag. Absent when there is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

impl EnvelopeIdentity {
    pub(crate) fn new(key: impl Into<String>, version: Option<String>) -> Self {
        Self {
            key: key.into(),
            version: version.filter(|value| !value.is_empty()),
        }
    }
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
    /// Key and optional version. Ordering bytes still separate those with NUL.
    pub identity: EnvelopeIdentity,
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
    /// True when a sealed entry had neither version nor etag.
    ///
    /// The worker then does a weaker read (`get` or `open confined`) instead
    /// of treating the missing version as a mismatch. An object retrieval is
    /// `{"kind":"object","bucket":"diavasi"}`. A file retrieval is
    /// `{"kind":"file","root_id":"docs","path":"a.txt"}`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub weaker: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Decode a payload produced by this adapter.
///
/// # Examples
///
/// ```
/// use diavasi_adapter_object::decode_envelope;
/// let raw = br#"{"schema":"diavasi.object.v1","source_id":"docs","key":"a","identity":{"key":"a"},"retrieval":{"kind":"file","root_id":"docs","path":"a"}}"#;
/// let envelope = decode_envelope(raw).unwrap();
/// assert_eq!(envelope.key, "a");
/// assert!(envelope.identity.version.is_none());
/// assert!(!envelope.weaker);
/// ```
///
/// # Errors
///
/// Returns an error when the bytes are not an envelope, the schema is not
/// `diavasi.object.v1`, or `source_id` or `identity.key` is empty.
pub fn decode_envelope(bytes: &[u8]) -> Result<ObjectEnvelope, String> {
    let envelope: ObjectEnvelope =
        serde_json::from_slice(bytes).map_err(|err| format!("object envelope: {err}"))?;
    if envelope.schema != ENVELOPE_SCHEMA {
        return Err(format!("unknown envelope schema {}", envelope.schema));
    }
    if envelope.source_id.is_empty() || envelope.identity.key.is_empty() {
        return Err("object envelope is missing source_id or identity".into());
    }
    Ok(envelope)
}

pub(crate) fn encode_envelope(envelope: &ObjectEnvelope) -> Result<bytes::Bytes, String> {
    let bytes = serde_json::to_vec(envelope).map_err(|err| err.to_string())?;
    Ok(bytes::Bytes::from(bytes))
}

/// Byte form of an identity. A NUL separates the key from the version.
/// Ordering values use atoms; this blob stays so a key and a version are not
/// joined inside a JSON string.
#[cfg(test)]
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
    use super::*;

    #[test]
    fn encoded_envelope_matches_the_schema_and_keeps_nul_out_of_json() {
        let envelope = ObjectEnvelope {
            schema: ENVELOPE_SCHEMA.into(),
            source_id: "docs".into(),
            key: "docs/a.txt".into(),
            identity: EnvelopeIdentity::new("docs/a.txt", Some("\"9b2c\"".into())),
            version: Some("\"9b2c\"".into()),
            size: Some(5),
            content_type: None,
            checksum: None,
            retrieval: Retrieval::Object {
                bucket: "diavasi".into(),
                endpoint: None,
            },
            weaker: false,
        };
        let schema: serde_json::Value = serde_json::from_str(ENVELOPE_JSON_SCHEMA).unwrap();
        let value = serde_json::to_value(&envelope).unwrap();
        assert!(schema_ok(&value, &schema), "{value}");
        let identity = value.get("identity").unwrap();
        assert_eq!(identity.get("key").unwrap(), "docs/a.txt");
        assert_eq!(identity.get("version").unwrap(), "\"9b2c\"");
        assert!(!value.to_string().contains("\\u0000"));
        let bytes = identity_bytes("docs/a.txt", Some("\"9b2c\""));
        assert!(bytes.contains(&0));

        let mut bare = envelope;
        bare.identity = EnvelopeIdentity::new("docs/a.txt", None);
        bare.version = None;
        let bare_value = serde_json::to_value(&bare).unwrap();
        assert!(bare_value["identity"].get("version").is_none());
        assert!(schema_ok(&bare_value, &schema), "{bare_value}");
    }

    fn schema_ok(value: &serde_json::Value, schema: &serde_json::Value) -> bool {
        if let Some(expected) = schema.get("const") {
            return value == expected;
        }
        if let Some(branches) = schema.get("oneOf").and_then(|item| item.as_array()) {
            return branches.iter().any(|branch| schema_ok(value, branch));
        }
        let types: Vec<&str> = match schema.get("type") {
            Some(serde_json::Value::String(ty)) => vec![ty.as_str()],
            Some(serde_json::Value::Array(items)) => {
                items.iter().filter_map(|item| item.as_str()).collect()
            }
            _ => Vec::new(),
        };
        if !types.is_empty() && !types.iter().any(|ty| type_ok(value, ty)) {
            return false;
        }
        if let Some(min) = schema.get("minLength").and_then(|item| item.as_u64()) {
            if value.as_str().map(|text| text.len() as u64).unwrap_or(0) < min {
                return false;
            }
        }
        if let Some(props) = schema.get("properties").and_then(|item| item.as_object()) {
            let Some(object) = value.as_object() else {
                return false;
            };
            if schema
                .get("additionalProperties")
                .and_then(|item| item.as_bool())
                == Some(false)
                && object.keys().any(|key| !props.contains_key(key))
            {
                return false;
            }
            if props
                .iter()
                .any(|(key, sub)| object.get(key).is_some_and(|child| !schema_ok(child, sub)))
            {
                return false;
            }
            if let Some(required) = schema.get("required").and_then(|item| item.as_array()) {
                if required
                    .iter()
                    .any(|key| key.as_str().is_none_or(|name| !object.contains_key(name)))
                {
                    return false;
                }
            }
        }
        true
    }

    fn type_ok(value: &serde_json::Value, ty: &str) -> bool {
        match ty {
            "object" => value.is_object(),
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            "null" => value.is_null(),
            _ => false,
        }
    }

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
        use std::io::Write;
        let cases = [
            (object_envelope(true), "get if_match"),
            (object_envelope(false), "get weaker"),
            (file_envelope(true), "open confined"),
            (file_envelope(false), "open confined weaker"),
        ];
        for (payload, expect) in cases {
            let mut child = std::process::Command::new(&python)
                .arg(&script)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .expect("run envelope script");
            child
                .stdin
                .take()
                .expect("stdin")
                .write_all(&payload)
                .expect("write envelope");
            let output = child.wait_with_output().expect("wait envelope script");
            assert!(
                output.status.success(),
                "{}: {}",
                expect,
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                String::from_utf8_lossy(&output.stdout).trim(),
                expect,
                "{payload:?}"
            );
        }
    }

    fn object_envelope(versioned: bool) -> Vec<u8> {
        let mut body = serde_json::json!({
            "schema": "diavasi.object.v1",
            "source_id": "docs",
            "key": "docs/a.txt",
            "identity": {"key": "docs/a.txt"},
            "retrieval": {"kind": "object", "bucket": "diavasi"}
        });
        if versioned {
            body["version"] = serde_json::json!("etag");
            body["identity"]["version"] = serde_json::json!("etag");
        }
        serde_json::to_vec(&body).unwrap()
    }

    fn file_envelope(versioned: bool) -> Vec<u8> {
        let mut body = serde_json::json!({
            "schema": "diavasi.object.v1",
            "source_id": "docs",
            "key": "docs/a.txt",
            "identity": {"key": "docs/a.txt"},
            "retrieval": {"kind": "file", "path": "docs/a.txt"}
        });
        if versioned {
            body["version"] = serde_json::json!("etag");
            body["identity"]["version"] = serde_json::json!("etag");
        }
        serde_json::to_vec(&body).unwrap()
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
