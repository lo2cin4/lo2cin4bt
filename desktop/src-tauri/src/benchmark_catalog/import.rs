use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::time::Duration;

use http_body_util::{BodyExt, Limited};

use super::*;
use crate::{
    gateway::GatewayBody,
    strategy_compiler::{self, Compiler},
};

pub(crate) const PATH: &str = "/api/app/compositions/benchmarks/import";
const MAX_BODY: usize = 12 * 1024 * 1024;
const SYNTHETIC_LABEL: &str = "Synthetic passive total-return test vector";
const CERTIFIED: &str = "certified_local_evidence";
const SYNTHETIC: &str = "synthetic_test_vector";
const ENGINE: ImportError = ImportError(
    503,
    "composition_benchmark_engine_unavailable",
    "Benchmark import requires a current prebuilt Rust engine",
);
const FAILED: ImportError = ImportError(
    503,
    "composition_benchmark_import_failed",
    "Benchmark import failed; retained partial is retryable",
);
const BUSY: ImportError = ImportError(
    503,
    "composition_benchmark_import_busy",
    "Benchmark import coordination unavailable",
);
const CONFINEMENT: ImportError = ImportError(409, PATH_INVALID, PATH_MESSAGE);

#[derive(Debug, PartialEq)]
pub(super) struct ImportError(u16, pub(super) &'static str, &'static str);

impl ImportError {
    fn response(self) -> GatewayResponse {
        native(
            StatusCode::from_u16(self.0).unwrap(),
            &json!({"error":{"code":self.1,"message":self.2}}),
        )
    }
}

fn native(status: StatusCode, value: &Value) -> GatewayResponse {
    crate::read_side::native_response(status, bytes::Bytes::from(value.to_string()))
}

type Result<T> = std::result::Result<T, ImportError>;

fn invalid(message: &'static str) -> ImportError {
    ImportError(400, INVALID, message)
}

fn changed(message: &'static str) -> ImportError {
    ImportError(409, CHANGED, message)
}

fn unavailable(message: &'static str) -> ImportError {
    ImportError(409, UNAVAILABLE, message)
}

pub(crate) async fn handle(repo: &Path, body: GatewayBody) -> GatewayResponse {
    let Ok(body) = Limited::new(body, MAX_BODY).collect().await else {
        return ImportError(
            413,
            "composition_benchmark_import_budget",
            "Benchmark envelope exceeds 12MiB",
        )
        .response();
    };
    let bytes = body.to_bytes();
    let repo = repo.to_owned();
    match tokio::task::spawn_blocking(move || {
        let package = decode_envelope(&bytes)?;
        import_package(
            &repo,
            &package,
            || current_engine(&repo),
            |request| {
                Compiler::default()
                    .operation(&repo, "composition_benchmark_import", request)
                    .ok_or(FAILED)
            },
        )
    })
    .await
    {
        Ok(Ok(selection)) => native(StatusCode::OK, &selection),
        Ok(Err(error)) => error.response(),
        Err(_) => FAILED.response(),
    }
}

fn current_engine(repo: &Path) -> Result<()> {
    fn current(path: &Path, built: std::time::SystemTime) -> io::Result<bool> {
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let path = entry.path();
            let metadata = entry.metadata()?;
            if metadata.is_dir() {
                if !current(&path, built)? {
                    return Ok(false);
                }
            } else if (path.extension().is_some_and(|value| value == "rs")
                || matches!(
                    path.file_name().and_then(|value| value.to_str()),
                    Some("Cargo.toml" | "Cargo.lock")
                ))
                && metadata.modified()? > built
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
    let binary = strategy_compiler::executable(repo).ok_or(ENGINE)?;
    let built = binary
        .metadata()
        .and_then(|meta| meta.modified())
        .map_err(|_| ENGINE)?;
    let workspace = repo.join("rust/lo2cin4bt_core");
    let workspace = if workspace.is_dir() {
        workspace
    } else {
        std::env::current_dir()
            .map_err(|_| ENGINE)?
            .join("rust/lo2cin4bt_core")
    };
    for relative in ["Cargo.toml", "Cargo.lock"] {
        if workspace
            .join(relative)
            .metadata()
            .and_then(|meta| meta.modified())
            .map_err(|_| ENGINE)?
            > built
        {
            return Err(ENGINE);
        }
    }
    for relative in ["src", "vendor/serde_jcs-0.2.0"] {
        if !current(&workspace.join(relative), built).map_err(|_| ENGINE)? {
            return Err(ENGINE);
        }
    }
    Ok(())
}

fn decode_envelope(raw: &[u8]) -> Result<Value> {
    let invalid_json = || invalid("Invalid benchmark import JSON");
    // json.loads(bytes) accepts BOM-marked UTF-8, UTF-16 and UTF-32 and
    // identifies the latter two encodings by their leading zero bytes.
    let parsed = if let Some(raw) = raw.strip_prefix(b"\xef\xbb\xbf") {
        serde_json::from_slice(raw)
    } else if raw.starts_with(&[0xff, 0xfe, 0, 0])
        || raw.starts_with(&[0, 0, 0xfe, 0xff])
        || (raw.len() >= 4 && (raw[..3] == [0, 0, 0] || raw[1..4] == [0, 0, 0]))
    {
        let little = raw[0] != 0;
        let raw = if raw.starts_with(&[0xff, 0xfe]) || raw.starts_with(&[0, 0, 0xfe, 0xff]) {
            &raw[4..]
        } else {
            raw
        };
        if raw.len() % 4 != 0 {
            return Err(invalid_json());
        }
        let decoded: Option<String> = raw
            .chunks_exact(4)
            .map(|chunk| {
                let bytes = chunk.try_into().unwrap();
                char::from_u32(if little {
                    u32::from_le_bytes(bytes)
                } else {
                    u32::from_be_bytes(bytes)
                })
            })
            .collect();
        serde_json::from_str(&decoded.ok_or_else(invalid_json)?)
    } else if raw.starts_with(&[0xff, 0xfe])
        || raw.starts_with(&[0xfe, 0xff])
        || (raw.len() >= 2 && (raw[0] == 0 || raw[1] == 0))
    {
        let little = matches!(raw[1], 0 | 0xfe);
        let raw = if matches!(raw[0], 0xff | 0xfe) {
            &raw[2..]
        } else {
            raw
        };
        if raw.len() % 2 != 0 {
            return Err(invalid_json());
        }
        let words: Vec<_> = raw
            .chunks_exact(2)
            .map(|chunk| {
                let bytes = chunk.try_into().unwrap();
                if little {
                    u16::from_le_bytes(bytes)
                } else {
                    u16::from_be_bytes(bytes)
                }
            })
            .collect();
        serde_json::from_str(&String::from_utf16(&words).map_err(|_| invalid_json())?)
    } else {
        serde_json::from_slice(raw)
    };
    parsed.map_err(|_| invalid_json())
}

fn evidence_bytes(
    source: &[u8],
    evidence: &Value,
    synthetic: bool,
    malformed: fn(&'static str) -> ImportError,
) -> Result<Vec<u8>> {
    let mut expected = vec![
        "schema_version",
        "provenance_kind",
        "series_semantics",
        "valuation_currency",
        "calendar_id",
        "coverage_start_ms",
        "coverage_end_ms",
        "valid_until_by_row_id",
        "source_content_hash",
    ];
    let (schema, kind) = if synthetic {
        expected.push("fixture_id");
        ("benchmark_synthetic_evidence.v1", SYNTHETIC)
    } else {
        ("benchmark_certified_evidence.v1", CERTIFIED)
    };
    if !evidence.is_object() {
        return Err(malformed("Benchmark evidence must be an object"));
    }
    if !fields(evidence, &expected) {
        return Err(malformed("Benchmark evidence schema is not exact"));
    }
    if evidence["schema_version"] != schema || evidence["provenance_kind"] != kind {
        return Err(unavailable(
            "Benchmark evidence provenance is not qualified",
        ));
    }
    if evidence["series_semantics"] != "passive_total_return" {
        return Err(unavailable(
            "Only passive total-return evidence is admissible",
        ));
    }
    if !bounded_text(&evidence["valuation_currency"])
        || !bounded_text(&evidence["calendar_id"])
        || (synthetic && !bounded_text(&evidence["fixture_id"]))
    {
        return Err(unavailable(
            "Benchmark semantics, currency and calendar must be explicit",
        ));
    }
    if !is_hash(&evidence["source_content_hash"]) {
        return Err(malformed("Benchmark source hash is invalid"));
    }
    let validity = evidence["valid_until_by_row_id"]
        .as_object()
        .filter(|validity| {
            (1..=4096).contains(&validity.len())
                && validity
                    .keys()
                    .all(|id| !id.is_empty() && id.chars().count() <= 128)
        })
        .ok_or_else(|| malformed("Invalid per-row validity evidence"))?;
    let clocks = evidence["coverage_start_ms"]
        .as_i64()
        .zip(evidence["coverage_end_ms"].as_i64());
    if clocks.is_none_or(|(start, end)| {
        start > end
            || validity
                .values()
                .any(|time| time.as_i64().is_none_or(|time| time < start))
    }) {
        return Err(malformed("Invalid signed int64 UTC coverage or validity"));
    }
    if evidence["source_content_hash"] != hash(source) {
        return Err(changed(
            "Imported source hash does not match retained evidence",
        ));
    }
    let raw = serde_json::to_vec(evidence).map_err(|_| FAILED)?;
    if raw.len() > MAX_JSON_BYTES as usize {
        return Err(malformed("Benchmark evidence exceeds byte budget"));
    }
    Ok(raw)
}

fn check_path(root: &Path, path: &Path) -> Result<()> {
    confined(root, path).map_err(|_| CONFINEMENT)
}

fn source_csv(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|source| !source.is_empty() && source.len() <= MAX_PROVENANCE_BYTES as usize)
}

fn certificate_id(value: &Value) -> Option<&str> {
    value.as_str().filter(|id| {
        (1..=96).contains(&id.len())
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
    })
}

fn certified_evidence(root: &Path, source: &[u8], certificate: &Value) -> Result<(Value, Vec<u8>)> {
    let id = certificate_id(&certificate["receipt_id"])
        .filter(|_| {
            fields(certificate, &["receipt_id", "content_hash"])
                && is_hash(&certificate["content_hash"])
        })
        .ok_or_else(|| invalid("Certified evidence identity is invalid"))?;
    let directory = root.join("benchmark_evidence_registry").join(id);
    let path = directory.join("receipt.json");
    check_path(root, &path)?;
    let raw = read_bounded(&path, MAX_JSON_BYTES)
        .ok_or_else(|| unavailable("Certified benchmark receipt is unavailable"))?;
    if certificate["content_hash"] != hash(&raw) {
        return Err(changed("Certified benchmark receipt changed"));
    }
    let StrictValue(record) =
        serde_json::from_slice(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))
            .map_err(|_| changed("Certified benchmark receipt is malformed"))?;
    if !fields(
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
    ) || record["schema_version"] != "benchmark_certified_evidence.v1"
        || record["receipt_id"] != id
    {
        return Err(changed("Certified benchmark receipt schema is not exact"));
    }
    match record["provenance_kind"].as_str() {
        Some(CERTIFIED) => {}
        Some(SYNTHETIC) => {
            return Err(unavailable(
                "Synthetic benchmark requires isolated test admission",
            ))
        }
        _ => return Err(unavailable("Certified benchmark provenance is unknown")),
    }
    if !bounded_text(&record["label"]) || !is_hash(&record["source_content_hash"]) {
        return Err(changed("Certified benchmark receipt metadata is invalid"));
    }
    if record["source_content_hash"] != hash(source) {
        return Err(changed(
            "Certified benchmark source hash does not match upload",
        ));
    }
    let raw_evidence = evidence_bytes(source, &record["evidence"], false, changed)?;
    let references = record["provenance_files"]
        .as_array()
        .filter(|items| (1..=64).contains(&items.len()))
        .ok_or_else(|| changed("Certified provenance references are not bounded"))?;
    let mut seen = HashSet::new();
    let mut remaining = MAX_PROVENANCE_BYTES;
    for reference in references {
        if !fields(reference, &["relative_path", "content_hash", "size_bytes"]) {
            return Err(changed("Certified provenance reference role is unknown"));
        }
        let relative = reference["relative_path"]
            .as_str()
            .filter(|path| crate::read_side::relative_path(path) && !path.starts_with('.'))
            .ok_or_else(|| changed("Retained provenance path is not a confined relative path"))?;
        if relative == "receipt.json"
            || !seen.insert(relative)
            || !is_hash(&reference["content_hash"])
        {
            return Err(changed("Certified provenance reference is invalid"));
        }
        let size = reference["size_bytes"]
            .as_u64()
            .filter(|size| *size <= MAX_PROVENANCE_BYTES)
            .ok_or_else(|| changed("Certified provenance reference size is invalid"))?;
        remaining = remaining
            .checked_sub(size)
            .ok_or_else(|| changed("Certified provenance exceeds byte budget"))?;
        let path = directory.join(relative);
        check_path(root, &path)?;
        verify_file(root, &path, Some(size), Some(&reference["content_hash"]))
            .map_err(|_| changed("Certified provenance reference changed"))?;
    }
    Ok((record, raw_evidence))
}

fn validate<'a>(root: &Path, package: &'a Value) -> Result<(&'a str, Value, Vec<u8>)> {
    match package["schema_version"].as_str() {
        Some("composition_benchmark_import.v1") => {
            if !fields(
                package,
                &[
                    "schema_version",
                    "format",
                    "source_csv_utf8",
                    "evidence",
                    "evidence_content_hash",
                ],
            ) || package["format"] != "csv"
                || !package["source_csv_utf8"].is_string()
            {
                return Err(invalid("Invalid versioned CSV import envelope"));
            }
            let source = source_csv(&package["source_csv_utf8"])
                .filter(|_| is_hash(&package["evidence_content_hash"]))
                .ok_or_else(|| invalid("Missing benchmark evidence or exceeded byte budget"))?;
            let evidence = evidence_bytes(source.as_bytes(), &package["evidence"], true, invalid)?;
            if package["evidence_content_hash"] != hash(&evidence) {
                return Err(changed("Imported evidence hash does not match envelope"));
            }
            Err(unavailable(
                "Synthetic vectors require isolated test admission",
            ))
        }
        Some("composition_benchmark_import.v2") => {
            if !fields(
                package,
                &[
                    "schema_version",
                    "format",
                    "source_csv_utf8",
                    "certified_evidence",
                ],
            ) || package["format"] != "csv"
                || !package["source_csv_utf8"].is_string()
            {
                return Err(invalid("Invalid certified CSV import envelope"));
            }
            let source = source_csv(&package["source_csv_utf8"])
                .ok_or_else(|| invalid("Source exceeds the bounded upload budget"))?;
            let (record, evidence) =
                certified_evidence(root, source.as_bytes(), &package["certified_evidence"])?;
            Ok((source, record, evidence))
        }
        Some(_) => Err(invalid("Unsupported benchmark import schema")),
        None => Err(invalid("Invalid benchmark import envelope")),
    }
}

fn read_bounded(path: &Path, max: u64) -> Option<Vec<u8>> {
    let file = File::open(path).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut bytes = Vec::new();
    file.take(max + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= max).then_some(bytes)
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|_| FAILED)?;
    file.write_all(bytes)
        .and_then(|_| file.sync_all())
        .map_err(|_| FAILED)
}

const FILE_ROLES: [(&str, &str); 4] = [
    ("source", "source.csv"),
    ("evidence", "evidence.json"),
    ("canonical", "canonical.parquet"),
    ("ingress_receipt", "ingress-receipt.json"),
];

fn retained_io(error: io::Error) -> ImportError {
    if error.kind() == io::ErrorKind::NotFound {
        unavailable("Retained benchmark receipt is unavailable")
    } else {
        changed("Invalid retained benchmark receipt or evidence")
    }
}

pub(super) fn selection(root: &Path, directory: &Path, id: &str) -> Result<Value> {
    if !crate::read_side::valid_run_id(id) {
        return Err(invalid("Invalid immutable benchmark selection"));
    }
    let path = directory.join("attestation.json");
    check_path(root, &path)?;
    let raw = read_bounded(&path, MAX_JSON_BYTES)
        .ok_or_else(|| unavailable("Benchmark import has no complete admission receipt"))?;
    let StrictValue(receipt) =
        serde_json::from_slice(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))
            .map_err(|_| changed("Invalid retained benchmark receipt JSON"))?;
    let allowed = [
        "schema_version",
        "benchmark_id",
        "evidence_content_hash",
        "provenance_kind",
        "files",
        "label",
        "certificate",
    ];
    if receipt
        .as_object()
        .is_none_or(|value| value.keys().any(|key| !allowed.contains(&key.as_str())))
        || receipt["schema_version"] != "benchmark_source_attestation.v1"
        || !matches!(
            receipt["provenance_kind"].as_str(),
            Some(CERTIFIED | SYNTHETIC)
        )
        || !fields(
            &receipt["files"],
            &["source", "evidence", "canonical", "ingress_receipt"],
        )
    {
        return Err(changed("Invalid benchmark receipt schema or roles"));
    }
    if receipt["provenance_kind"] == SYNTHETIC {
        return Err(unavailable(
            "Synthetic benchmark is not a production source",
        ));
    }
    if receipt
        .get("label")
        .is_some_and(|label| !bounded_text(label))
    {
        return Err(changed("Invalid retained benchmark label"));
    }
    let certificate = &receipt["certificate"];
    let cert_fields = &["receipt_id", "content_hash"];
    if receipt
        .get("certificate")
        .is_some_and(|value| !fields(value, cert_fields))
    {
        return Err(changed("Invalid retained certified binding"));
    }
    if !fields(certificate, cert_fields) {
        return Err(changed("Certified benchmark receipt binding is missing"));
    }
    if !is_hash(&receipt["evidence_content_hash"]) {
        return Err(changed("Invalid retained evidence hash"));
    }
    for (role, name) in FILE_ROLES {
        let file = &receipt["files"][role];
        if !fields(
            file,
            &[
                "relative_path",
                "content_hash",
                "size_bytes",
                "row_count",
                "selected_rows",
            ],
        ) || file["relative_path"] != format!("benchmark_imports/{id}/{name}")
            || !is_hash(&file["content_hash"])
            || ["size_bytes", "row_count", "selected_rows"]
                .iter()
                .any(|key| file[key].as_u64().is_none())
        {
            return Err(changed("Invalid benchmark file reference"));
        }
    }
    let evidence_path = directory.join("evidence.json");
    check_path(root, &evidence_path)?;
    if evidence_path.metadata().map_err(retained_io)?.len() > MAX_JSON_BYTES {
        return Err(changed("Retained evidence exceeds byte budget"));
    }
    let evidence_raw = fs::read(evidence_path).map_err(retained_io)?;
    let StrictValue(evidence) = serde_json::from_slice(
        evidence_raw
            .strip_prefix(b"\xef\xbb\xbf")
            .unwrap_or(&evidence_raw),
    )
    .map_err(|_| changed("Invalid retained benchmark evidence JSON"))?;
    let source_path = directory.join("source.csv");
    check_path(root, &source_path)?;
    if source_path.metadata().map_err(retained_io)?.len() > MAX_PROVENANCE_BYTES {
        return Err(changed(
            "Imported source hash does not match retained evidence",
        ));
    }
    let source = fs::read(source_path).map_err(retained_io)?;
    if evidence_bytes(&source, &evidence, false, changed)? != evidence_raw {
        return Err(changed("Retained benchmark evidence is not canonical"));
    }
    let evidence_hash = hash(&evidence_raw);
    if receipt["evidence_content_hash"] != evidence_hash {
        return Err(changed("Retained benchmark evidence changed"));
    }
    if certificate_id(&certificate["receipt_id"]).is_none()
        || !is_hash(&certificate["content_hash"])
    {
        return Err(changed("Certified benchmark binding is invalid"));
    }
    if id != benchmark_id(&evidence, &evidence_hash, certificate)? || receipt["benchmark_id"] != id
    {
        return Err(changed("Retained benchmark identity changed"));
    }
    for (role, name) in FILE_ROLES {
        let file = &receipt["files"][role];
        let path = directory.join(name);
        check_path(root, &path)?;
        path.metadata().map_err(retained_io)?;
        verify_file(
            root,
            &path,
            file["size_bytes"].as_u64(),
            Some(&file["content_hash"]),
        )
        .map_err(|_| changed("Retained benchmark artifact changed"))?;
    }
    let (certified, _) = certified_evidence(root, &source, certificate)?;
    if certified["evidence"] != evidence || certified["label"] != receipt["label"] {
        return Err(changed("Certified benchmark binding changed"));
    }
    Ok(
        json!({"schema_version":"composition_benchmark_selection.v1",
        "benchmark":{"kind":"passive_total_return_price","benchmark_id":id,"attestation_content_hash":hash(&raw)},
        "label":receipt["label"],"provenance_kind":evidence["provenance_kind"],
        "valuation_currency":evidence["valuation_currency"],"calendar_id":evidence["calendar_id"],
        "coverage_start_ms":evidence["coverage_start_ms"],"coverage_end_ms":evidence["coverage_end_ms"]}),
    )
}

fn benchmark_id(evidence: &Value, evidence_hash: &str, certificate: &Value) -> Result<String> {
    let identity = json!({
        "source_content_hash":evidence["source_content_hash"],"evidence_content_hash":evidence_hash,
        "certificate_content_hash":certificate["content_hash"],
    });
    Ok(format!(
        "benchmark-{}",
        digest(&serde_json::to_vec(&identity).map_err(|_| FAILED)?)
    ))
}

fn recover_partial(root: &Path, imports: &Path, directory: &Path, id: &str) -> Result<()> {
    let base = root
        .ancestors()
        .find(|ancestor| {
            ancestor.join("AGENTS.md").is_file() && ancestor.join(".agent/AGENT.md").is_file()
        })
        .unwrap_or(root);
    let relative = directory.strip_prefix(base).map_err(|_| CONFINEMENT)?;
    let token = format!(
        "{}-{}",
        chrono::Local::now().format("%Y%m%d-%H%M%S%6f"),
        uuid::Uuid::new_v4().simple()
    );
    let destination = base.join(".trash").join(&token).join(relative);
    check_path(base, &destination)?;
    fs::create_dir_all(destination.parent().ok_or(CONFINEMENT)?).map_err(|_| FAILED)?;
    fs::rename(directory, &destination).map_err(|_| FAILED)?;
    write_new(&imports.join(format!("recovery-{token}.json")), &serde_json::to_vec(&json!({
        "source":directory,"recovery":destination,"reason":"uncommitted benchmark import retry","benchmark_id":id,
    })).map_err(|_| FAILED)?)
}

fn import_package(
    repo: &Path,
    package: &Value,
    check_engine: impl FnOnce() -> Result<()>,
    decode: impl FnOnce(Value) -> Result<Value>,
) -> Result<Value> {
    let app = repo.join("outputs/app");
    if redirected(&repo.join("outputs")) || redirected(&app) {
        return Err(CONFINEMENT);
    }
    let root = crate::catalog::display_path(&app).unwrap_or(app);
    let (source, record, evidence_raw) = validate(&root, package)?;
    let certificate = &package["certified_evidence"];
    let evidence = &record["evidence"];
    let evidence_hash = hash(&evidence_raw);
    let id = benchmark_id(evidence, &evidence_hash, certificate)?;
    let _lock = crate::artifact_coordination::package_lock(&root, &id, Duration::from_secs(150))
        .map_err(|_| BUSY)?;
    let (_, checked, _) = validate(&root, package)?;
    if checked != record {
        return Err(changed("Certified benchmark receipt changed"));
    }
    let imports = root.join("benchmark_imports");
    let directory = imports.join(&id);
    let attestation = directory.join("attestation.json");
    check_path(&root, &attestation)?;
    let select = || selection(&root, &directory, &id);
    if attestation.exists() {
        return select();
    }
    check_engine()?;
    fs::create_dir_all(&imports).map_err(|_| FAILED)?;
    if directory.exists() {
        recover_partial(&root, &imports, &directory, &id)?;
    }
    fs::create_dir(&directory).map_err(|_| FAILED)?;
    let source_path = directory.join("source.csv");
    write_new(&source_path, source.as_bytes())?;
    write_new(&directory.join("evidence.json"), &evidence_raw)?;
    let result = decode(
        json!({"row_ids":evidence["valid_until_by_row_id"].as_object().unwrap().keys().collect::<Vec<_>>(),
            "ingress":{
                "schema_version":"csv_market_data_ingress_request.v1","connector_id":"csv_rust_v1",
                "stream_role":"reference","mode":"reference_table",
                "source_identity":{"source_id":id,"provider_id":"csv","connector_id":"csv_rust_v1"},
                "source_path":source_path,
                "reference":{"feature_id":id,"source_calendar_id":evidence["calendar_id"],"timezone":"UTC",
                    "columns":{"event_timestamp":"event_timestamp","available_timestamp":"available_timestamp","symbol":"symbol",
                        "value":"value","source_session_label":"source_session_label","source_row_id":"source_row_id"},
                    "availability_identity":{"model":"explicit_column","lag":"PT0S","lag_semantics":"not_applicable_explicit_column",
                        "identity_component":"explicit_available_time","event_time_field":"event_timestamp",
                        "available_time_field":"available_timestamp","max_age":"P1D"}},
                "ingress_path":directory.join("canonical.parquet"),"batch_rows":4096,"max_decoded_batch_bytes":67108864,
                "cancellation":{"token_id":format!("benchmark-import-{}", &id[10..42]),"checkpoint":"between_batches"},
            }
        }),
    )?;
    write_new(
        &directory.join("ingress-receipt.json"),
        &serde_json::to_vec(&result["receipt"]).map_err(|_| FAILED)?,
    )?;
    match result["invalid"].as_str() {
        Some("row_budget") => return Err(invalid("Canonical benchmark exceeds row budget")),
        Some("row_ids") => {
            return Err(unavailable(
                "Per-row validity evidence does not match canonical rows",
            ))
        }
        _ => {}
    }
    let count = result["row_count"]
        .as_u64()
        .filter(|count| (1..=4096).contains(count))
        .ok_or(FAILED)?;
    let mut files = Map::new();
    for (role, name) in FILE_ROLES {
        let path = directory.join(name);
        let bytes = fs::read(&path).map_err(|_| FAILED)?;
        let rows = if role == "canonical" { count } else { 1 };
        files.insert(role.into(), json!({"relative_path":format!("benchmark_imports/{id}/{name}"),
            "content_hash":hash(&bytes),"size_bytes":bytes.len(),"row_count":rows,"selected_rows":rows}));
    }
    let mut receipt = json!({"schema_version":"benchmark_source_attestation.v1","benchmark_id":id,
        "evidence_content_hash":evidence_hash,"provenance_kind":CERTIFIED,"files":files,"certificate":certificate});
    if record["label"] != SYNTHETIC_LABEL {
        receipt["label"] = record["label"].clone();
    }
    let mut temporary = tempfile::NamedTempFile::new_in(&directory).map_err(|_| FAILED)?;
    serde_json::to_writer(temporary.as_file_mut(), &receipt).map_err(|_| FAILED)?;
    temporary.as_file().sync_all().map_err(|_| FAILED)?;
    temporary
        .persist_noclobber(&attestation)
        .map_err(|_| FAILED)?;
    select()
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::Full;

    fn package(repo: &Path) -> Value {
        let certificate = repo.join("outputs/app/benchmark_evidence_registry/local");
        fs::create_dir_all(&certificate).unwrap();
        fs::write(certificate.join("lineage.json"), b"{}").unwrap();
        let source = "fixture";
        let source_hash = hash(source.as_bytes());
        let receipt = json!({"schema_version":"benchmark_certified_evidence.v1",
            "receipt_id":"local","provenance_kind":CERTIFIED,"label":"Certified","source_content_hash":source_hash,
            "evidence":{"schema_version":"benchmark_certified_evidence.v1","provenance_kind":CERTIFIED,
                "series_semantics":"passive_total_return","valuation_currency":"USD","calendar_id":"calendar",
                "coverage_start_ms":0,"coverage_end_ms":2,"valid_until_by_row_id":{"r1":2},"source_content_hash":source_hash},
            "provenance_files":[{"relative_path":"lineage.json","content_hash":hash(b"{}"),"size_bytes":2}],
        }).to_string();
        fs::write(certificate.join("receipt.json"), &receipt).unwrap();
        json!({"schema_version":"composition_benchmark_import.v2","format":"csv",
            "source_csv_utf8":source,"certified_evidence":{"receipt_id":"local","content_hash":hash(receipt.as_bytes())}})
    }

    #[tokio::test]
    async fn budget_boundary_and_invalid_json_are_typed() {
        let repo = tempfile::tempdir().unwrap();
        for (size, status, code) in [
            (MAX_BODY, 400, INVALID),
            (MAX_BODY + 1, 413, "composition_benchmark_import_budget"),
        ] {
            let body = Full::new(bytes::Bytes::from(vec![b' '; size]))
                .map_err(|never| match never {})
                .boxed_unsync();
            let response = handle(repo.path(), body).await;
            assert_eq!(response.status().as_u16(), status);
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes).unwrap()["error"]["code"],
                code
            );
        }
        assert_eq!(decode_envelope(b"\xff\xfe{\0}\0").unwrap(), json!({}));
        assert_eq!(
            decode_envelope(b"{").unwrap_err(),
            invalid("Invalid benchmark import JSON")
        );
    }

    #[tokio::test]
    async fn seals_registers_and_deduplicates_certified_imports() {
        let repo = tempfile::tempdir().unwrap();
        let package = package(repo.path());
        let expected = import_package(
            repo.path(),
            &package,
            || Ok(()),
            |request| {
                fs::write(
                    request["ingress"]["ingress_path"].as_str().unwrap(),
                    b"canonical",
                )
                .unwrap();
                Ok(json!({"row_count":1,"receipt":{"result":{},"validation":{}}}))
            },
        )
        .unwrap();
        let id = expected["benchmark"]["benchmark_id"].as_str().unwrap();
        let package_dir = repo.path().join("outputs/app/benchmark_imports").join(id);
        let attestation = fs::read(package_dir.join("attestation.json")).unwrap();
        assert_eq!(
            expected["benchmark"]["attestation_content_hash"],
            hash(&attestation)
        );
        let dedup = || {
            import_package(
                repo.path(),
                &package,
                || panic!("dedup must precede engine lookup"),
                |_| panic!("dedup must not rewrite existing bytes"),
            )
        };
        assert_eq!(dedup().unwrap(), expected);
        let body = catalog(repo.path())
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["items"],
            json!([expected])
        );
        fs::write(package_dir.join("canonical.parquet"), b"tampered!").unwrap();
        assert_eq!(
            dedup().unwrap_err(),
            changed("Retained benchmark artifact changed")
        );
        let mut tampered = package;
        tampered["source_csv_utf8"] = json!("other");
        assert_eq!(
            validate(&repo.path().join("outputs/app"), &tampered).unwrap_err(),
            changed("Certified benchmark source hash does not match upload")
        );
    }
}
