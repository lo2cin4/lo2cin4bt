use std::collections::HashSet;
use std::fs::{self, File};
use std::io;
use std::path::Path;

use hyper::StatusCode;
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::authoring::{digest, redirected};
use crate::gateway::{json_response, response, GatewayResponse};

mod import;
pub(crate) use import::{handle as import, PATH as IMPORT_PATH};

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
    import::selection(root, directory, id).map_err(|error| error.1)
}

pub(crate) fn retained_selection(root: &Path, id: &str) -> Option<Value> {
    if redirected(root.parent()?) || redirected(root) || root.canonicalize().ok()? != root {
        return None;
    }
    let root = crate::catalog::display_path(root).ok()?;
    selection(&root, &root.join("benchmark_imports").join(id), id).ok()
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
