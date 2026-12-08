use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::Path;

use hyper::StatusCode;
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::authoring::{digest, redirected};
use crate::gateway::{json_response, response, GatewayResponse};

const CHANGED: &str = "composition_benchmark_source_changed";
const UNAVAILABLE: &str = "composition_benchmark_attestation_unavailable";
const INVALID: &str = "composition_benchmark_request_invalid";
const PATH_INVALID: &str = "composition_benchmark_path_invalid";
const PATH_MESSAGE: &str = "Benchmark storage must remain inside its managed root";
const MAX_JSON_BYTES: u64 = 128 * 1024;
const MAX_PROVENANCE_BYTES: u64 = 8 * 1024 * 1024;
type Checked<T> = Result<T, &'static str>;

pub(crate) fn catalog(root: &Path) -> GatewayResponse {
    let root = root.join("outputs/app");
    let root = crate::catalog::display_path(&root).unwrap_or(root);
    let directory = root.join("benchmark_imports");
    let mut items = Vec::new();
    let mut unavailable = Vec::new();
    if directory.exists() {
        if confined(&root, &directory).is_err() {
            return catalog_error(StatusCode::CONFLICT, PATH_INVALID, PATH_MESSAGE);
        }
        let entries = fs::read_dir(&directory).and_then(|entries| {
            entries
                .map(|entry| entry.map(|entry| entry.path()))
                .collect::<io::Result<Vec<_>>>()
        });
        let mut entries = match entries {
            Ok(entries) => entries,
            Err(error) => {
                return catalog_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "composition_contract",
                    &error.to_string(),
                )
            }
        };
        entries.sort_by_cached_key(|path| {
            path.file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned()
        });
        for path in entries {
            if items.len() + unavailable.len() == 100 {
                break;
            }
            let Some(id) = path.file_name().and_then(|id| id.to_str()) else {
                continue;
            };
            if id.starts_with("benchmark-")
                && path.is_dir()
                && path.join("attestation.json").is_file()
            {
                match selection(&root, &path, id) {
                    Ok(item) => items.push(item),
                    Err(reason) => unavailable.push(json!({"benchmark_id":id,"reason":reason})),
                }
            }
        }
    }
    let reason = items
        .is_empty()
        .then_some("benchmark_attested_source_unavailable");
    json_response(&json!({"schema_version":"composition_benchmark_catalog.v1",
        "items":items,"unavailable":unavailable,"unavailable_reason":reason,"limit":100}))
}

fn catalog_error(status: StatusCode, code: &str, message: &str) -> GatewayResponse {
    response(
        status,
        "application/json",
        http_body_util::Full::new(bytes::Bytes::from(
            json!({"error":{"code":code,"message":message}}).to_string(),
        )),
    )
}

fn confined(root: &Path, path: &Path) -> Checked<()> {
    let relative = path.strip_prefix(root).map_err(|_| PATH_INVALID)?;
    let mut current = root.to_owned();
    for part in relative.components() {
        if !matches!(part, std::path::Component::Normal(_)) {
            return Err(PATH_INVALID);
        }
        current.push(part);
        if redirected(&current)
            || (current.exists()
                && crate::catalog::display_path(&current).is_ok_and(|resolved| resolved != current))
        {
            return Err(PATH_INVALID);
        }
    }
    Ok(())
}

fn io_reason(error: io::Error) -> &'static str {
    if error.kind() == io::ErrorKind::NotFound {
        UNAVAILABLE
    } else {
        CHANGED
    }
}

fn receipt(path: &Path, missing: &'static str) -> Checked<(Vec<u8>, Value)> {
    let metadata = path.metadata().map_err(io_reason)?;
    if !metadata.is_file() || metadata.len() > MAX_JSON_BYTES {
        return Err(missing);
    }
    let mut bytes = Vec::new();
    File::open(path)
        .map_err(io_reason)?
        .take(MAX_JSON_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(io_reason)?;
    if bytes.len() as u64 > MAX_JSON_BYTES {
        return Err(missing);
    }
    let raw = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
    let StrictValue(value) = serde_json::from_slice(raw).map_err(|_| CHANGED)?;
    Ok((bytes, value))
}

fn is_hash(value: &Value) -> bool {
    value
        .as_str()
        .and_then(|value| value.strip_prefix("sha256:"))
        .is_some_and(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

fn hash(bytes: &[u8]) -> String {
    format!("sha256:{}", digest(bytes))
}

fn fields(value: &Value, names: &[&str]) -> bool {
    value.as_object().is_some_and(|object| {
        object.len() == names.len() && names.iter().all(|name| object.contains_key(*name))
    })
}

fn bounded_text(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|text| !text.trim().is_empty() && text.chars().count() <= 128)
}

fn validate_evidence(evidence: &Value, source_hash: &str) -> Checked<()> {
    if !fields(
        evidence,
        &[
            "schema_version",
            "provenance_kind",
            "series_semantics",
            "valuation_currency",
            "calendar_id",
            "coverage_start_ms",
            "coverage_end_ms",
            "valid_until_by_row_id",
            "source_content_hash",
        ],
    ) {
        return Err(CHANGED);
    }
    if evidence["schema_version"] != "benchmark_certified_evidence.v1"
        || evidence["provenance_kind"] != "certified_local_evidence"
        || evidence["series_semantics"] != "passive_total_return"
        || !bounded_text(&evidence["valuation_currency"])
        || !bounded_text(&evidence["calendar_id"])
    {
        return Err(UNAVAILABLE);
    }
    let start = evidence["coverage_start_ms"].as_i64().ok_or(CHANGED)?;
    let end = evidence["coverage_end_ms"].as_i64().ok_or(CHANGED)?;
    let validity = evidence["valid_until_by_row_id"]
        .as_object()
        .ok_or(CHANGED)?;
    if start > end
        || !(1..=4096).contains(&validity.len())
        || validity.iter().any(|(id, time)| {
            id.is_empty()
                || id.chars().count() > 128
                || time.as_i64().is_none_or(|time| time < start)
        })
        || evidence["source_content_hash"] != source_hash
    {
        return Err(CHANGED);
    }
    Ok(())
}

fn verify_file(
    root: &Path,
    path: &Path,
    size: Option<u64>,
    expected: Option<&Value>,
) -> Checked<String> {
    confined(root, path)?;
    let mut file = File::open(path).map_err(io_reason)?;
    if size.is_some_and(|size| file.metadata().map_or(true, |meta| meta.len() != size)) {
        return Err(CHANGED);
    }
    let mut bytes = Sha256::new();
    let measured = io::copy(&mut file, &mut bytes).map_err(io_reason)?;
    let hash = format!("sha256:{:x}", bytes.finalize());
    if size.is_some_and(|size| measured != size)
        || expected.is_some_and(|expected| expected != &hash)
    {
        return Err(CHANGED);
    }
    Ok(hash)
}

fn selection(root: &Path, directory: &Path, id: &str) -> Checked<Value> {
    if !crate::read_side::valid_run_id(id) {
        return Err(INVALID);
    }
    let path = directory.join("attestation.json");
    confined(root, &path)?;
    let (raw, attestation) = receipt(&path, UNAVAILABLE)?;
    let roles = [
        ("source", "source.csv"),
        ("evidence", "evidence.json"),
        ("canonical", "canonical.parquet"),
        ("ingress_receipt", "ingress-receipt.json"),
    ];
    let allowed = [
        "schema_version",
        "benchmark_id",
        "evidence_content_hash",
        "provenance_kind",
        "files",
        "label",
        "certificate",
    ];
    if attestation
        .as_object()
        .is_none_or(|value| value.keys().any(|key| !allowed.contains(&key.as_str())))
        || attestation["schema_version"] != "benchmark_source_attestation.v1"
        || !matches!(
            attestation["provenance_kind"].as_str(),
            Some("certified_local_evidence" | "synthetic_test_vector")
        )
        || !fields(
            &attestation["files"],
            &["source", "evidence", "canonical", "ingress_receipt"],
        )
    {
        return Err(CHANGED);
    }
    if attestation["provenance_kind"] == "synthetic_test_vector" {
        return Err(UNAVAILABLE);
    }
    if attestation
        .get("label")
        .is_some_and(|label| !bounded_text(label))
        || !fields(&attestation["certificate"], &["receipt_id", "content_hash"])
        || !is_hash(&attestation["evidence_content_hash"])
    {
        return Err(CHANGED);
    }
    let directory_name = format!("benchmark_imports/{id}");
    let files = &attestation["files"];
    for (role, name) in roles {
        let record = &files[role];
        if !fields(
            record,
            &[
                "relative_path",
                "content_hash",
                "size_bytes",
                "row_count",
                "selected_rows",
            ],
        ) || record["relative_path"] != format!("{directory_name}/{name}")
            || !is_hash(&record["content_hash"])
            || ["size_bytes", "row_count", "selected_rows"]
                .iter()
                .any(|field| record[field].as_u64().is_none())
        {
            return Err(CHANGED);
        }
    }
    let evidence_path = directory.join("evidence.json");
    confined(root, &evidence_path)?;
    let (evidence_raw, evidence) = receipt(&evidence_path, CHANGED)?;
    let source_hash = verify_file(root, &directory.join("source.csv"), None, None)?;
    validate_evidence(&evidence, &source_hash)?;
    // Evidence and identity contain only strings, integers and objects.
    let evidence_hash = hash(&evidence_raw);
    if serde_json::to_vec(&evidence).map_err(|_| CHANGED)? != evidence_raw
        || attestation["evidence_content_hash"] != evidence_hash
    {
        return Err(CHANGED);
    }
    let certificate = &attestation["certificate"];
    let cert_id = certificate["receipt_id"]
        .as_str()
        .filter(|id| {
            (1..=96).contains(&id.len())
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        })
        .ok_or(CHANGED)?;
    if !is_hash(&certificate["content_hash"]) {
        return Err(CHANGED);
    }
    let identity = json!({"source_content_hash":source_hash,"evidence_content_hash":evidence_hash,
        "certificate_content_hash":certificate["content_hash"]});
    if id
        != format!(
            "benchmark-{}",
            digest(&serde_json::to_vec(&identity).map_err(|_| CHANGED)?)
        )
        || attestation["benchmark_id"] != id
    {
        return Err(CHANGED);
    }
    for (role, name) in roles {
        let record = &files[role];
        verify_file(
            root,
            &directory.join(name),
            record["size_bytes"].as_u64(),
            Some(&record["content_hash"]),
        )?;
    }
    verify_certificate(
        root,
        cert_id,
        certificate,
        &attestation,
        &source_hash,
        &evidence,
    )?;
    Ok(
        json!({"schema_version":"composition_benchmark_selection.v1",
        "benchmark":{"kind":"passive_total_return_price","benchmark_id":id,"attestation_content_hash":hash(&raw)},
        "label":attestation["label"],"provenance_kind":evidence["provenance_kind"],
        "valuation_currency":evidence["valuation_currency"],"calendar_id":evidence["calendar_id"],
        "coverage_start_ms":evidence["coverage_start_ms"],"coverage_end_ms":evidence["coverage_end_ms"]}),
    )
}

pub(crate) fn retained_selection(root: &Path, id: &str) -> Option<Value> {
    if redirected(root.parent()?) || redirected(root) || root.canonicalize().ok()? != root {
        return None;
    }
    let root = crate::catalog::display_path(root).ok()?;
    selection(&root, &root.join("benchmark_imports").join(id), id).ok()
}

fn verify_certificate(
    root: &Path,
    id: &str,
    certificate: &Value,
    attestation: &Value,
    source_hash: &str,
    evidence: &Value,
) -> Checked<()> {
    let directory = root.join("benchmark_evidence_registry").join(id);
    let path = directory.join("receipt.json");
    confined(root, &path)?;
    let (raw, record) = receipt(&path, UNAVAILABLE)?;
    if certificate["content_hash"] != hash(&raw)
        || !fields(
            &record,
            &[
                "schema_version",
                "receipt_id",
                "provenance_kind",
                "label",
                "source_content_hash",
                "evidence",
                "provenance_files",
            ],
        )
        || record["schema_version"] != "benchmark_certified_evidence.v1"
        || record["receipt_id"] != id
    {
        return Err(CHANGED);
    }
    if record["provenance_kind"] != "certified_local_evidence" {
        return Err(UNAVAILABLE);
    }
    if !bounded_text(&record["label"]) || record["source_content_hash"] != source_hash {
        return Err(CHANGED);
    }
    validate_evidence(&record["evidence"], source_hash)?;
    let references = record["provenance_files"]
        .as_array()
        .filter(|items| (1..=64).contains(&items.len()))
        .ok_or(CHANGED)?;
    let mut seen = HashSet::new();
    let mut remaining = MAX_PROVENANCE_BYTES;
    for reference in references {
        if !fields(reference, &["relative_path", "content_hash", "size_bytes"])
            || !is_hash(&reference["content_hash"])
        {
            return Err(CHANGED);
        }
        let relative = reference["relative_path"]
            .as_str()
            .filter(|path| {
                crate::read_side::relative_path(path)
                    && !path.starts_with('.')
                    && *path != "receipt.json"
            })
            .ok_or(CHANGED)?;
        let size = reference["size_bytes"].as_u64().ok_or(CHANGED)?;
        remaining = remaining.checked_sub(size).ok_or(CHANGED)?;
        if !seen.insert(relative) {
            return Err(CHANGED);
        }
        let path = directory.join(relative);
        confined(root, &path)?;
        if !path.is_file() {
            return Err(CHANGED);
        }
        verify_file(root, &path, Some(size), Some(&reference["content_hash"]))?;
    }
    if &record["evidence"] != evidence || record["label"] != attestation["label"] {
        return Err(CHANGED);
    }
    Ok(())
}

struct StrictValue(Value);

impl<'de> Deserialize<'de> for StrictValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StrictVisitor;
        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = Value;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("JSON with unique object keys")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
                let mut object = Map::new();
                while let Some((key, StrictValue(value))) = map.next_entry()? {
                    if object.insert(key, value).is_some() {
                        return Err(de::Error::custom("duplicate JSON key"));
                    }
                }
                Ok(Value::Object(object))
            }
            fn visit_seq<S: SeqAccess<'de>>(self, mut sequence: S) -> Result<Value, S::Error> {
                let mut array = Vec::new();
                while let Some(StrictValue(value)) = sequence.next_element()? {
                    array.push(value);
                }
                Ok(Value::Array(array))
            }
            fn visit_str<E: de::Error>(self, text: &str) -> Result<Value, E> {
                Ok(json!(text))
            }
            fn visit_i64<E: de::Error>(self, number: i64) -> Result<Value, E> {
                Ok(json!(number))
            }
            fn visit_u64<E: de::Error>(self, number: u64) -> Result<Value, E> {
                Ok(json!(number))
            }
            fn visit_f64<E: de::Error>(self, number: f64) -> Result<Value, E> {
                Ok(json!(number))
            }
            fn visit_bool<E: de::Error>(self, boolean: bool) -> Result<Value, E> {
                Ok(json!(boolean))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
                Ok(Value::Null)
            }
        }
        deserializer.deserialize_any(StrictVisitor).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certified_selection_checks_retained_hashes_and_provenance() {
        let temp = tempfile::tempdir().unwrap();
        let root = crate::catalog::display_path(temp.path()).unwrap();
        let source = b"passive total return source";
        let evidence = json!({
            "schema_version":"benchmark_certified_evidence.v1",
            "provenance_kind":"certified_local_evidence",
            "series_semantics":"passive_total_return",
            "valuation_currency":"USD","calendar_id":"XNYS",
            "coverage_start_ms":42,"coverage_end_ms":84,
            "valid_until_by_row_id":{"row-1":84},"source_content_hash":hash(source),
        });
        let evidence_raw = serde_json::to_vec(&evidence).unwrap();
        let certificate_path = root.join("benchmark_evidence_registry").join("fixture");
        fs::create_dir_all(&certificate_path).unwrap();
        let provenance = b"provider provenance";
        fs::write(certificate_path.join("provider.json"), provenance).unwrap();
        let receipt = serde_json::to_vec(&json!({
            "schema_version":"benchmark_certified_evidence.v1","receipt_id":"fixture",
            "provenance_kind":"certified_local_evidence","label":"Certified test source",
            "source_content_hash":hash(source),"evidence":evidence,
            "provenance_files":[{"relative_path":"provider.json","content_hash":hash(provenance),
                "size_bytes":provenance.len()}],
        }))
        .unwrap();
        fs::write(certificate_path.join("receipt.json"), &receipt).unwrap();
        let identity = json!({"source_content_hash":hash(source),"evidence_content_hash":hash(&evidence_raw),
            "certificate_content_hash":hash(&receipt)});
        let id = format!(
            "benchmark-{}",
            digest(&serde_json::to_vec(&identity).unwrap())
        );
        let package = root.join("benchmark_imports").join(&id);
        fs::create_dir_all(&package).unwrap();
        let files: Map<String, Value> = [
            ("source","source.csv",source.as_slice()),
            ("evidence","evidence.json",evidence_raw.as_slice()),
            ("canonical","canonical.parquet",b"verified payload"),
            ("ingress_receipt","ingress-receipt.json",b"{}"),
        ].into_iter().map(|(role, name, bytes)| {
            fs::write(package.join(name), bytes).unwrap();
            (role.into(), json!({"relative_path":format!("benchmark_imports/{id}/{name}"),
                "content_hash":hash(bytes),"size_bytes":bytes.len(),"row_count":1,"selected_rows":0}))
        }).collect();
        let attestation = serde_json::to_vec(&json!({
            "schema_version":"benchmark_source_attestation.v1","benchmark_id":id,
            "evidence_content_hash":hash(&evidence_raw),"provenance_kind":"certified_local_evidence",
            "label":"Certified test source","certificate":{"receipt_id":"fixture","content_hash":hash(&receipt)},
            "files":files,
        })).unwrap();
        fs::write(package.join("attestation.json"), &attestation).unwrap();
        assert_eq!(
            selection(&root, &package, &id).unwrap(),
            json!({
                "schema_version":"composition_benchmark_selection.v1",
                "benchmark":{"kind":"passive_total_return_price","benchmark_id":id,
                    "attestation_content_hash":hash(&attestation)},
                "label":"Certified test source","provenance_kind":"certified_local_evidence",
                "valuation_currency":"USD","calendar_id":"XNYS","coverage_start_ms":42,"coverage_end_ms":84,
            })
        );
        fs::write(certificate_path.join("provider.json"), b"changed").unwrap();
        assert_eq!(selection(&root, &package, &id), Err(CHANGED));
    }
}
