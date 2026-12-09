//! Hash-bound benchmark source reader; no strategy allocation is run here.
use super::{io, source, FileRef, SavedSource};
use crate::composition::{BenchmarkObservation, CompositionRow};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Read;
use std::path::Path;

const RECEIPT_LIMIT: u64 = 128 * 1024;
const SOURCE_LIMIT: u64 = 8 * 1024 * 1024;
const EVIDENCE_LIMIT: u64 = 128 * 1024;
const INGRESS_LIMIT: u64 = 128 * 1024;
const CANONICAL_LIMIT: u64 = 64 * 1024 * 1024;
const ARTIFACT_ROLES: [&str; 4] = ["source", "evidence", "canonical", "ingress_receipt"];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SyntheticEvidence {
    schema_version: String,
    provenance_kind: String,
    fixture_id: String,
    series_semantics: String,
    valuation_currency: String,
    calendar_id: String,
    coverage_start_ms: i64,
    coverage_end_ms: i64,
    valid_until_by_row_id: BTreeMap<String, i64>,
    source_content_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CertifiedEvidence {
    schema_version: String,
    provenance_kind: String,
    series_semantics: String,
    valuation_currency: String,
    calendar_id: String,
    coverage_start_ms: i64,
    coverage_end_ms: i64,
    valid_until_by_row_id: BTreeMap<String, i64>,
    source_content_hash: String,
}

#[derive(Debug, Clone, Serialize)]
enum BenchmarkEvidence {
    Synthetic(SyntheticEvidence),
    Certified(CertifiedEvidence),
}

impl BenchmarkEvidence {
    fn provenance_kind(&self) -> &str {
        match self {
            Self::Synthetic(v) => &v.provenance_kind,
            Self::Certified(v) => &v.provenance_kind,
        }
    }
    fn source_content_hash(&self) -> &str {
        match self {
            Self::Synthetic(v) => &v.source_content_hash,
            Self::Certified(v) => &v.source_content_hash,
        }
    }
    fn series_semantics(&self) -> &str {
        match self {
            Self::Synthetic(v) => &v.series_semantics,
            Self::Certified(v) => &v.series_semantics,
        }
    }
    fn valuation_currency(&self) -> &str {
        match self {
            Self::Synthetic(v) => &v.valuation_currency,
            Self::Certified(v) => &v.valuation_currency,
        }
    }
    fn calendar_id(&self) -> &str {
        match self {
            Self::Synthetic(v) => &v.calendar_id,
            Self::Certified(v) => &v.calendar_id,
        }
    }
    fn coverage(&self) -> (i64, i64) {
        match self {
            Self::Synthetic(v) => (v.coverage_start_ms, v.coverage_end_ms),
            Self::Certified(v) => (v.coverage_start_ms, v.coverage_end_ms),
        }
    }
    fn validity(&self) -> &BTreeMap<String, i64> {
        match self {
            Self::Synthetic(v) => &v.valid_until_by_row_id,
            Self::Certified(v) => &v.valid_until_by_row_id,
        }
    }
    fn retained_label(&self) -> Option<&str> {
        match self {
            Self::Synthetic(v) => Some(v.fixture_id.as_str()),
            Self::Certified(_) => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CertificateBinding {
    receipt_id: String,
    content_hash: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyReceipt {
    schema_version: String,
    benchmark_id: String,
    evidence_content_hash: String,
    provenance_kind: String,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    certificate: Option<CertificateBinding>,
    files: BTreeMap<String, FileRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CertifiedProvenanceReference {
    relative_path: String,
    content_hash: String,
    size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CertifiedRegistryReceipt {
    schema_version: String,
    receipt_id: String,
    provenance_kind: String,
    label: String,
    source_content_hash: String,
    evidence: CertifiedEvidence,
    provenance_files: Vec<CertifiedProvenanceReference>,
}

#[derive(Debug, Clone)]
enum BenchmarkReceipt {
    Legacy(LegacyReceipt),
    Registry(CertifiedRegistryReceipt),
}

impl BenchmarkReceipt {
    fn benchmark_id(&self) -> &str {
        match self {
            Self::Legacy(v) => &v.benchmark_id,
            Self::Registry(v) => &v.receipt_id,
        }
    }
    fn evidence_content_hash(&self) -> &str {
        match self {
            Self::Legacy(v) => &v.evidence_content_hash,
            Self::Registry(_) => "",
        }
    }
    fn provenance_kind(&self) -> &str {
        match self {
            Self::Legacy(v) => &v.provenance_kind,
            Self::Registry(v) => &v.provenance_kind,
        }
    }
    fn label(&self) -> Option<&str> {
        match self {
            Self::Legacy(v) => v.label.as_deref(),
            Self::Registry(v) => Some(v.label.as_str()),
        }
    }
    fn source_content_hash(&self) -> Option<&str> {
        match self {
            Self::Legacy(_) => None,
            Self::Registry(v) => Some(v.source_content_hash.as_str()),
        }
    }
    fn certificate(&self) -> Option<&CertificateBinding> {
        match self {
            Self::Legacy(v) => v.certificate.as_ref(),
            Self::Registry(_) => None,
        }
    }
    fn files(&self) -> Option<&BTreeMap<String, FileRef>> {
        match self {
            Self::Legacy(v) => Some(&v.files),
            Self::Registry(_) => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IngressValidationStatement {
    schema_version: String,
    status: String,
    stream_role: String,
    batch_count: usize,
    row_count: usize,
    #[serde(default)]
    source_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct IngressReceiptWire {
    result: Value,
    validation: IngressValidationStatement,
}

fn parse_receipt_bytes(bytes: &[u8]) -> Result<BenchmarkReceipt, String> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|_| "composition_benchmark_attestation_invalid".to_owned())?;
    let schema = value
        .get("schema_version")
        .and_then(Value::as_str)
        .ok_or("composition_benchmark_attestation_invalid")?
        .to_owned();
    match schema.as_str() {
        "benchmark_source_attestation.v1" => {
            let receipt: LegacyReceipt = serde_json::from_value(value)
                .map_err(|_| "composition_benchmark_attestation_invalid")?;
            (receipt.schema_version == schema)
                .then_some(BenchmarkReceipt::Legacy(receipt))
                .ok_or("composition_benchmark_attestation_invalid".into())
        }
        "benchmark_certified_evidence.v1" => {
            let receipt: CertifiedRegistryReceipt = serde_json::from_value(value)
                .map_err(|_| "composition_benchmark_attestation_invalid")?;
            (receipt.schema_version == schema)
                .then_some(BenchmarkReceipt::Registry(receipt))
                .ok_or("composition_benchmark_attestation_invalid".into())
        }
        _ => Err("composition_benchmark_attestation_invalid".into()),
    }
}

fn parse_evidence_bytes(bytes: &[u8]) -> Result<BenchmarkEvidence, String> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|_| "composition_benchmark_metadata_invalid".to_owned())?;
    match value.get("schema_version").and_then(Value::as_str) {
        Some("benchmark_synthetic_evidence.v1") => {
            let evidence: SyntheticEvidence = serde_json::from_value(value)
                .map_err(|_| "composition_benchmark_metadata_invalid")?;
            (evidence.schema_version == "benchmark_synthetic_evidence.v1")
                .then_some(BenchmarkEvidence::Synthetic(evidence))
                .ok_or("composition_benchmark_metadata_invalid".into())
        }
        Some("benchmark_certified_evidence.v1") => {
            let evidence: CertifiedEvidence = serde_json::from_value(value)
                .map_err(|_| "composition_benchmark_metadata_invalid")?;
            (evidence.schema_version == "benchmark_certified_evidence.v1")
                .then_some(BenchmarkEvidence::Certified(evidence))
                .ok_or("composition_benchmark_metadata_invalid".into())
        }
        _ => Err("composition_benchmark_metadata_invalid".into()),
    }
}

fn is_sha256_hash(value: &str) -> bool {
    value.len() == 71
        && value.starts_with("sha256:")
        && value.as_bytes()[7..]
            .iter()
            .all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
fn validate_receipt_contract(
    value: &Value,
    benchmark_id: &str,
    evidence_hash: &str,
) -> Result<BenchmarkReceipt, String> {
    let receipt = parse_receipt_bytes(
        &serde_json::to_vec(value).map_err(|_| "composition_benchmark_attestation_invalid")?,
    )?;
    if receipt.benchmark_id() != benchmark_id
        || receipt.evidence_content_hash() != evidence_hash
        || !matches!(
            receipt.provenance_kind(),
            "synthetic_test_vector" | "certified_local_evidence"
        )
    {
        return Err("composition_benchmark_attestation_invalid".into());
    }
    validate_roles(
        receipt
            .files()
            .ok_or("composition_benchmark_attestation_invalid")?,
    )?;
    Ok(receipt)
}

fn validate_roles(files: &BTreeMap<String, FileRef>) -> Result<(), String> {
    let roles = files.keys().map(String::as_str).collect::<BTreeSet<_>>();
    let expected = ARTIFACT_ROLES.into_iter().collect::<BTreeSet<_>>();
    if roles != expected {
        return Err("composition_benchmark_attestation_roles_invalid".into());
    }
    Ok(())
}

pub(super) fn validate_selection(selection: &Value, kind: &str) -> Result<(), String> {
    let object = selection
        .as_object()
        .ok_or("composition_benchmark_request_invalid")?;
    if kind == "saved_strategy_nav" {
        let keys = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
        let identity = object
            .get("identity")
            .and_then(Value::as_object)
            .ok_or("composition_benchmark_request_invalid")?;
        let identity_keys = identity.keys().map(String::as_str).collect::<BTreeSet<_>>();
        if keys != ["kind", "identity"].into_iter().collect()
            || identity_keys
                != [
                    "run_id",
                    "candidate_id",
                    "result_hash",
                    "parameter_hash",
                    "data_version",
                ]
                .into_iter()
                .collect()
            || object.get("kind").and_then(Value::as_str) != Some(kind)
            || identity
                .values()
                .any(|value| value.as_str().is_none_or(|value| value.is_empty()))
        {
            return Err("composition_benchmark_request_invalid".into());
        }
    } else if kind == "passive_total_return_price" {
        let keys = object.keys().map(String::as_str).collect::<BTreeSet<_>>();
        if keys
            != ["kind", "benchmark_id", "attestation_content_hash"]
                .into_iter()
                .collect()
            || object.get("kind").and_then(Value::as_str) != Some(kind)
            || !object
                .get("benchmark_id")
                .and_then(Value::as_str)
                .is_some_and(io::safe_id)
            || !object
                .get("attestation_content_hash")
                .and_then(Value::as_str)
                .is_some_and(is_sha256_hash)
        {
            return Err("composition_benchmark_request_invalid".into());
        }
    }
    Ok(())
}

fn validate_canonical_counts(
    reference: &FileRef,
    actual_rows: usize,
    evidence_rows: usize,
) -> Result<(), String> {
    if reference.row_count != actual_rows
        || reference.selected_rows != actual_rows
        || evidence_rows != actual_rows
    {
        return Err("composition_benchmark_row_count_mismatch".into());
    }
    Ok(())
}

fn validate_ingress_statement(
    value: &Value,
    expected_source_id: &str,
    canonical_rows: usize,
) -> Result<(), String> {
    let statement: IngressValidationStatement = serde_json::from_value(value.clone())
        .map_err(|_| "composition_benchmark_ingress_invalid".to_owned())?;
    if statement.schema_version != "reference_ingress_validation_result.v1"
        || statement.status != "valid"
        || statement.stream_role != "reference"
        || statement.batch_count == 0
        || statement.batch_count > canonical_rows
        || statement.row_count != canonical_rows
        || statement
            .source_id
            .as_deref()
            .is_some_and(|id| id != expected_source_id)
    {
        return Err("composition_benchmark_ingress_invalid".into());
    }
    Ok(())
}

fn validate_ingress_receipt(
    bytes: &[u8],
    expected_source_id: &str,
    canonical: &FileRef,
) -> Result<(), String> {
    let wire: IngressReceiptWire = serde_json::from_slice(bytes)
        .map_err(|_| "composition_benchmark_ingress_invalid".to_owned())?;
    validate_ingress_statement(
        &serde_json::to_value(&wire.validation)
            .map_err(|_| "composition_benchmark_ingress_invalid")?,
        expected_source_id,
        canonical.row_count,
    )?;
    let result = wire
        .result
        .as_object()
        .ok_or("composition_benchmark_ingress_invalid")?;
    let allowed = [
        "schema_version",
        "connector_id",
        "provider_id",
        "stream_role",
        "source_hash",
        "ingress_artifact_hash",
        "ingress_path",
        "row_count",
        "batch_count",
        "batches",
        "output_contract",
        "peak_batch_rows",
        "peak_decoded_batch_bytes",
        "transport",
        "reference_metadata",
        "execution_stream",
        "session_model",
    ]
    .into_iter()
    .collect::<BTreeSet<_>>();
    let result_batch_count = result.get("batch_count").and_then(Value::as_u64);
    let batches = result
        .get("batches")
        .and_then(Value::as_array)
        .ok_or("composition_benchmark_ingress_invalid")?;
    if result.keys().any(|key| !allowed.contains(key.as_str()))
        || result.get("schema_version").and_then(Value::as_str)
            != Some("csv_market_data_ingress_result.v1")
        || result.get("connector_id").and_then(Value::as_str) != Some("csv_rust_v1")
        || result.get("provider_id").and_then(Value::as_str) != Some("csv")
        || result.get("stream_role").and_then(Value::as_str) != Some("reference")
        || result.get("row_count").and_then(Value::as_u64) != Some(canonical.row_count as u64)
        || result_batch_count != Some(wire.validation.batch_count as u64)
        || result_batch_count != Some(batches.len() as u64)
        || result_batch_count == Some(0)
        || result.get("ingress_artifact_hash").and_then(Value::as_str)
            != Some(canonical.content_hash.as_str())
    {
        return Err("composition_benchmark_ingress_invalid".into());
    }
    let mut batch_rows = 0usize;
    for batch in batches {
        if batch.get("source_id").and_then(Value::as_str) != Some(expected_source_id)
            || batch.get("stream_role").and_then(Value::as_str) != Some("reference")
        {
            return Err("composition_benchmark_ingress_invalid".into());
        }
        batch_rows = batch_rows
            .checked_add(
                batch
                    .get("row_count")
                    .and_then(Value::as_u64)
                    .ok_or("composition_benchmark_ingress_invalid")? as usize,
            )
            .ok_or("composition_benchmark_ingress_invalid")?;
    }
    if batch_rows != canonical.row_count {
        return Err("composition_benchmark_ingress_invalid".into());
    }
    Ok(())
}

fn validate_registry_certificate(
    root: &Path,
    binding: &CertificateBinding,
    source: &FileRef,
    evidence: &BenchmarkEvidence,
    retained_label: Option<&str>,
    cancelled: &dyn Fn() -> bool,
) -> Result<BTreeMap<String, String>, String> {
    if !io::safe_id(&binding.receipt_id) || !is_sha256_hash(&binding.content_hash) {
        return Err("composition_benchmark_registry_binding_invalid".into());
    }
    let path = root
        .join("benchmark_evidence_registry")
        .join(&binding.receipt_id)
        .join("receipt.json");
    let relative = path
        .strip_prefix(root)
        .map_err(|_| "composition_benchmark_registry_binding_invalid")?
        .to_string_lossy()
        .replace('\\', "/");
    let registry_ref = FileRef {
        relative_path: relative,
        content_hash: binding.content_hash.clone(),
        size_bytes: 0,
        row_count: 1,
        selected_rows: 1,
    };
    let registry_path = io::confined(root, &registry_ref.relative_path)?;
    let mut file =
        File::open(&registry_path).map_err(|_| "composition_benchmark_registry_binding_invalid")?;
    let actual_size = file
        .metadata()
        .map_err(|_| "composition_benchmark_registry_binding_invalid")?
        .len();
    if actual_size > RECEIPT_LIMIT || io::digest(&mut file, cancelled)? != binding.content_hash {
        return Err("composition_benchmark_registry_binding_invalid".into());
    }
    use std::io::{Seek, SeekFrom};
    file.seek(SeekFrom::Start(0))
        .map_err(|_| "composition_benchmark_registry_binding_invalid")?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|_| "composition_benchmark_registry_binding_invalid")?;
    let registry: CertifiedRegistryReceipt = serde_json::from_slice(&bytes)
        .map_err(|_| "composition_benchmark_registry_binding_invalid")?;
    let evidence_matches = matches!(
        evidence,
        BenchmarkEvidence::Certified(retained) if registry.evidence == *retained
    );
    if registry.schema_version != "benchmark_certified_evidence.v1"
        || registry.receipt_id != binding.receipt_id
        || registry.provenance_kind != "certified_local_evidence"
        || registry.label.trim().is_empty()
        || retained_label != Some(registry.label.as_str())
        || registry.source_content_hash != source.content_hash
        || evidence.provenance_kind() != "certified_local_evidence"
        || !evidence_matches
    {
        return Err("composition_benchmark_registry_binding_invalid".into());
    }
    if registry.provenance_files.is_empty() || registry.provenance_files.len() > 64 {
        return Err("composition_benchmark_registry_binding_invalid".into());
    }
    let directory = registry_path
        .parent()
        .ok_or("composition_benchmark_registry_binding_invalid")?;
    let mut total = 0u64;
    let mut seen = BTreeSet::new();
    let mut proofs = BTreeMap::from([(registry_ref.relative_path, binding.content_hash.clone())]);
    for reference in &registry.provenance_files {
        if reference.relative_path == "receipt.json"
            || !seen.insert(reference.relative_path.clone())
            || reference.size_bytes > RECEIPT_LIMIT
        {
            return Err("composition_benchmark_registry_binding_invalid".into());
        }
        total = total
            .checked_add(reference.size_bytes)
            .ok_or("composition_benchmark_registry_binding_invalid")?;
        if total > RECEIPT_LIMIT {
            return Err("composition_benchmark_registry_binding_invalid".into());
        }
        let path = io::confined(
            root,
            &format!(
                "benchmark_evidence_registry/{}/{}",
                binding.receipt_id, reference.relative_path
            ),
        )?;
        if path.parent() != Some(directory) {
            return Err("composition_benchmark_registry_binding_invalid".into());
        }
        let mut file =
            File::open(path).map_err(|_| "composition_benchmark_registry_binding_invalid")?;
        if file
            .metadata()
            .map_err(|_| "composition_benchmark_registry_binding_invalid")?
            .len()
            != reference.size_bytes
            || io::digest(&mut file, cancelled)? != reference.content_hash
        {
            return Err("composition_benchmark_registry_binding_invalid".into());
        }
        proofs.insert(
            format!(
                "benchmark_evidence_registry/{}/{}",
                binding.receipt_id, reference.relative_path
            ),
            reference.content_hash.clone(),
        );
    }
    Ok(proofs)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[expect(clippy::large_enum_variant, reason = "Keep the public variant payload type and its construction contract stable")]
pub enum BenchmarkDescriptor {
    SavedStrategyNav {
        selection: Value,
        source: SavedSource,
        package: FileRef,
    },
    PassiveTotalReturnPrice {
        selection: Value,
        attestation: FileRef,
    },
}

fn verified_bytes(
    root: &Path,
    reference: &FileRef,
    max_bytes: u64,
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<u8>, String> {
    if reference.size_bytes > max_bytes {
        return Err("composition_benchmark_metadata_budget".into());
    }
    let mut file =
        File::open(io::confined(root, &reference.relative_path)?).map_err(|e| e.to_string())?;
    if file.metadata().map_err(|e| e.to_string())?.len() != reference.size_bytes
        || io::digest(&mut file, cancelled)? != reference.content_hash
    {
        return Err("composition_benchmark_source_changed".into());
    }
    let mut bytes = Vec::new();
    use std::io::{Seek, SeekFrom};
    file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    Ok(bytes)
}

fn verified_json(
    root: &Path,
    reference: &FileRef,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let bytes = verified_bytes(root, reference, 16 * 1024 * 1024, cancelled)?;
    serde_json::from_slice(&bytes).map_err(|_| "composition_benchmark_metadata_invalid".into())
}

pub(super) fn evaluate(
    root: &Path,
    descriptor: &BenchmarkDescriptor,
    portfolio_sources: &[SavedSource],
    rows: &[CompositionRow],
    rf: f64,
    cancelled: &dyn Fn() -> bool,
) -> Result<(Value, Vec<super::Row>), String> {
    let mut budget = io::ReadBudget::default();
    let (
        selection,
        currency,
        calendar,
        observations,
        start,
        end,
        passive,
        proofs,
        provenance,
        label,
    ) = match descriptor {
        BenchmarkDescriptor::SavedStrategyNav {
            selection,
            source: saved,
            package,
        } => {
            validate_selection(selection, "saved_strategy_nav")?;
            let committed = verified_json(root, package, cancelled)?;
            if selection.get("kind").and_then(Value::as_str) != Some("saved_strategy_nav")
                || selection.get("identity")
                    != Some(&serde_json::to_value(&saved.identity).map_err(|e| e.to_string())?)
                || committed.get("run_id").and_then(Value::as_str)
                    != Some(saved.identity.run_id.as_str())
            {
                return Err("composition_benchmark_source_changed".into());
            }
            let source = source::load(root, saved, &mut budget, cancelled)?;
            let observations: Vec<_> = source
                .observations
                .iter()
                .map(|o| BenchmarkObservation {
                    event_time_ms: o.time_ms,
                    available_time_ms: o.time_ms,
                    valid_until_ms: o.valid_until_ms,
                    value: o.nav,
                })
                .collect();
            let start = observations
                .first()
                .ok_or("composition_benchmark_empty")?
                .available_time_ms;
            let end = observations.last().unwrap().valid_until_ms;
            let mut proofs: BTreeMap<_, _> = saved
                .tables
                .values()
                .map(|r| (r.relative_path.clone(), r.content_hash.clone()))
                .collect();
            proofs.insert(package.relative_path.clone(), package.content_hash.clone());
            (
                selection,
                source.valuation_currency,
                saved.calendar_id.clone(),
                observations,
                start,
                end,
                false,
                proofs,
                "saved_strategy_nav".to_owned(),
                "Saved strategy NAV comparator".to_owned(),
            )
        }
        BenchmarkDescriptor::PassiveTotalReturnPrice {
            selection,
            attestation,
        } => {
            validate_selection(selection, "passive_total_return_price")?;
            if selection.get("kind").and_then(Value::as_str) != Some("passive_total_return_price")
                || selection
                    .get("attestation_content_hash")
                    .and_then(Value::as_str)
                    != Some(attestation.content_hash.as_str())
            {
                return Err("composition_benchmark_source_changed".into());
            }
            let receipt_bytes = verified_bytes(root, attestation, RECEIPT_LIMIT, cancelled)?;
            let receipt = parse_receipt_bytes(&receipt_bytes)?;
            let benchmark_id = selection
                .get("benchmark_id")
                .and_then(Value::as_str)
                .ok_or("composition_benchmark_attestation_invalid")?;
            if receipt.benchmark_id() != benchmark_id
                || !matches!(
                    receipt.provenance_kind(),
                    "synthetic_test_vector" | "certified_local_evidence"
                )
            {
                return Err("composition_benchmark_attestation_invalid".into());
            }
            if matches!(&receipt, BenchmarkReceipt::Registry(_))
                && !attestation
                    .relative_path
                    .replace('\\', "/")
                    .contains("benchmark_evidence_registry/")
            {
                return Err("composition_benchmark_registry_binding_invalid".into());
            }
            let files = receipt
                .files()
                .ok_or("composition_benchmark_attestation_invalid")?;
            validate_roles(files)?;
            let parent = Path::new(&attestation.relative_path)
                .parent()
                .ok_or("composition_benchmark_path_invalid")?;
            if Path::new(&attestation.relative_path)
                .file_name()
                .and_then(|v| v.to_str())
                != Some("attestation.json")
                || parent.file_name().and_then(|v| v.to_str()) != Some(benchmark_id)
                || parent
                    .parent()
                    .and_then(|v| v.file_name())
                    .and_then(|v| v.to_str())
                    != Some("benchmark_imports")
            {
                return Err("composition_benchmark_path_invalid".into());
            }
            let mut proofs = BTreeMap::new();
            for (role, reference) in files {
                if Path::new(&reference.relative_path).parent() != Some(parent) {
                    return Err("composition_benchmark_path_invalid".into());
                }
                let limit = match role.as_str() {
                    "source" => SOURCE_LIMIT,
                    "evidence" => EVIDENCE_LIMIT,
                    "ingress_receipt" => INGRESS_LIMIT,
                    "canonical" => CANONICAL_LIMIT,
                    _ => return Err("composition_benchmark_attestation_roles_invalid".into()),
                };
                if role != "canonical" && (reference.row_count != 1 || reference.selected_rows != 1)
                {
                    return Err("composition_benchmark_row_count_mismatch".into());
                }
                let expected_name = match role.as_str() {
                    "source" => "source.csv",
                    "evidence" => "evidence.json",
                    "canonical" => "canonical.parquet",
                    "ingress_receipt" => "ingress-receipt.json",
                    _ => unreachable!(),
                };
                if Path::new(&reference.relative_path)
                    .file_name()
                    .and_then(|v| v.to_str())
                    != Some(expected_name)
                {
                    return Err("composition_benchmark_path_invalid".into());
                }
                let _ = verified_bytes(root, reference, limit, cancelled)?;
                proofs.insert(
                    reference.relative_path.clone(),
                    reference.content_hash.clone(),
                );
            }
            proofs.insert(
                attestation.relative_path.clone(),
                attestation.content_hash.clone(),
            );
            if receipt.evidence_content_hash() != files["evidence"].content_hash
                || receipt
                    .source_content_hash()
                    .is_some_and(|hash| hash != files["source"].content_hash)
            {
                return Err("composition_benchmark_attestation_unavailable".into());
            }
            let evidence_bytes =
                verified_bytes(root, &files["evidence"], EVIDENCE_LIMIT, cancelled)?;
            let evidence = parse_evidence_bytes(&evidence_bytes)?;
            if evidence.provenance_kind() != receipt.provenance_kind()
                || evidence.series_semantics() != "passive_total_return"
                || evidence.source_content_hash() != files["source"].content_hash
            {
                return Err("composition_benchmark_attestation_unavailable".into());
            }
            if evidence.provenance_kind() == "certified_local_evidence" {
                let binding = receipt
                    .certificate()
                    .ok_or("composition_benchmark_registry_binding_invalid")?;
                let certificate_proofs = validate_registry_certificate(
                    root,
                    binding,
                    &files["source"],
                    &evidence,
                    receipt.label(),
                    cancelled,
                )?;
                proofs.extend(certificate_proofs);
            } else if receipt.certificate().is_some() {
                return Err("composition_benchmark_registry_binding_invalid".into());
            }
            let currency = evidence.valuation_currency().to_owned();
            let calendar = evidence.calendar_id().to_owned();
            let (start, end) = evidence.coverage();
            if start > end {
                return Err("composition_benchmark_clock_missing".into());
            }
            let validity = evidence.validity();
            let label = receipt
                .label()
                .map(ToOwned::to_owned)
                .or_else(|| evidence.retained_label().map(ToOwned::to_owned))
                .ok_or("composition_benchmark_label_missing")?;
            let raw = io::read(root, &files["canonical"], None, &mut budget, cancelled)?;
            validate_canonical_counts(&files["canonical"], raw.len(), validity.len())?;
            validate_ingress_receipt(
                &verified_bytes(root, &files["ingress_receipt"], INGRESS_LIMIT, cancelled)?,
                benchmark_id,
                &files["canonical"],
            )?;
            let mut observations = Vec::with_capacity(raw.len());
            let mut seen = BTreeSet::new();
            for row in raw {
                let id = io::text(&row, "source_row_id")?;
                if !seen.insert(id.to_owned()) {
                    return Err("composition_benchmark_duplicate_row".into());
                }
                let valid_until_ms = *validity
                    .get(id)
                    .ok_or("composition_benchmark_clock_missing")?;
                observations.push(BenchmarkObservation {
                    event_time_ms: io::millis(&row, "event_timestamp")?,
                    available_time_ms: io::millis(&row, "available_timestamp")?,
                    valid_until_ms,
                    value: row
                        .get("value")
                        .and_then(Value::as_f64)
                        .ok_or("composition_benchmark_value_invalid")?,
                });
            }
            (
                selection,
                currency,
                calendar,
                observations,
                start,
                end,
                true,
                proofs,
                receipt.provenance_kind().to_owned(),
                label,
            )
        }
    };
    if currency.trim().is_empty()
        || portfolio_sources.is_empty()
        || portfolio_sources
            .iter()
            .any(|s| s.valuation_currency != currency)
    {
        return Err("composition_currency_not_comparable".into());
    }
    let result = crate::composition::compare_benchmark(
        rows,
        &observations,
        start,
        end,
        passive,
        rf,
        cancelled,
    )?;
    let alignment = result
        .alignment
        .iter()
        .map(|r| {
            serde_json::to_value(r)
                .map_err(|e| e.to_string())
                .and_then(|v| {
                    v.as_object()
                        .map(|o| o.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                        .ok_or("benchmark row invalid".into())
                })
        })
        .collect::<Result<Vec<super::Row>, String>>()?;
    Ok((
        json!({"selection":selection, "valuation_currency":currency, "calendar_id":calendar,
        "provenance_kind":provenance, "label":label,
        "availability_policy":"event_and_available_lte_endpoint_lte_valid_until_with_coverage.v1",
        "consumed_hashes":proofs,"comparison":result}),
        alignment,
    ))
}

#[cfg(test)]
mod reader_contract_tests {
    use super::*;

    fn file_ref(role: &str) -> Value {
        json!({
            "relative_path": format!("benchmark_evidence/abc/{role}"),
            "content_hash": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "size_bytes": 1,
            "row_count": 1,
            "selected_rows": 1
        })
    }

    fn legacy_receipt() -> Value {
        json!({
            "schema_version": "benchmark_source_attestation.v1",
            "benchmark_id": "benchmark-abc",
            "evidence_content_hash": "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "provenance_kind": "synthetic_test_vector",
            "files": {
                "source": file_ref("source.csv"),
                "evidence": file_ref("evidence.json"),
                "canonical": file_ref("canonical.parquet"),
                "ingress_receipt": file_ref("ingress-receipt.json")
            }
        })
    }

    fn evidence(kind: &str) -> Value {
        json!({
            "schema_version": if kind == "synthetic_test_vector" { "benchmark_synthetic_evidence.v1" } else { "benchmark_certified_evidence.v1" },
            "provenance_kind": kind,
            "fixture_id": "vector-27",
            "series_semantics": "passive_total_return",
            "valuation_currency": "USD",
            "calendar_id": "CRYPTO_24_7",
            "coverage_start_ms": 1,
            "coverage_end_ms": 2,
            "valid_until_by_row_id": {"r0": 3},
            "source_content_hash": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        })
    }

    #[test]
    fn strict_receipt_and_evidence_reject_unknown_fields() {
        let mut receipt = legacy_receipt();
        receipt["unknown_receipt_field"] = json!(true);
        assert!(parse_receipt_bytes(&serde_json::to_vec(&receipt).unwrap()).is_err());

        let mut evidence = evidence("synthetic_test_vector");
        evidence["unknown_evidence_field"] = json!(true);
        assert!(parse_evidence_bytes(&serde_json::to_vec(&evidence).unwrap()).is_err());
    }

    #[test]
    fn receipt_roles_hashes_and_row_counts_are_bound() {
        let mut receipt = legacy_receipt();
        receipt["files"]["forged_role"] = file_ref("forged");
        assert!(validate_receipt_contract(&receipt, "benchmark-abc", "sha256:cc").is_err());

        let mut receipt = legacy_receipt();
        receipt["files"]["source"]["content_hash"] = json!("sha256:forged");
        assert!(validate_receipt_contract(&receipt, "benchmark-abc", "sha256:cc").is_err());

        let mut reference = file_ref("canonical.parquet");
        reference["row_count"] = json!(2);
        reference["selected_rows"] = json!(1);
        let reference: FileRef = serde_json::from_value(reference).unwrap();
        assert!(validate_canonical_counts(&reference, 1, 1).is_err());
    }

    #[test]
    fn invalid_ingress_status_or_identity_is_rejected() {
        let ingress = json!({
            "schema_version": "reference_ingress_validation_result.v1",
            "status": "invalid",
            "stream_role": "reference",
            "row_count": 1,
            "batch_count": 1,
            "source_id": "forged"
        });
        assert!(validate_ingress_statement(&ingress, "benchmark-abc", 1).is_err());
    }

    #[test]
    fn certified_label_and_provenance_are_retained() {
        let receipt = json!({
            "schema_version": "benchmark_certified_evidence.v1",
            "receipt_id": "benchmark-abc",
            "provenance_kind": "certified_local_evidence",
            "label": "Desk certified total return",
            "source_content_hash": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "evidence": {
                "schema_version": "benchmark_certified_evidence.v1",
                "provenance_kind": "certified_local_evidence",
                "series_semantics": "passive_total_return",
                "valuation_currency": "USD",
                "calendar_id": "CRYPTO_24_7",
                "coverage_start_ms": 1,
                "coverage_end_ms": 2,
                "valid_until_by_row_id": {"r0": 3},
                "source_content_hash": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            },
            "provenance_files": [{
                "relative_path": "source.csv",
                "content_hash": "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "size_bytes": 1
            }]
        });
        let parsed = parse_receipt_bytes(&serde_json::to_vec(&receipt).unwrap()).unwrap();
        assert_eq!(parsed.label(), Some("Desk certified total return"));
        assert_eq!(parsed.provenance_kind(), "certified_local_evidence");
    }
}
