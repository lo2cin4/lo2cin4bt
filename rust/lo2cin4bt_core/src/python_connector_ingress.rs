use arrow_array::{Array, Float64Array, RecordBatch, StringArray, UInt64Array};
use arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

use crate::file_market_data_ingress::{
    canonical_execution_rows_live_bytes, canonical_reference_rows_live_bytes,
    execution_logical_fields, execution_record_batch, reference_logical_fields,
    reference_record_batch, CanonicalExecutionRow, CanonicalReferenceRow,
    FILE_INGRESS_MAX_BATCH_ROWS, FILE_INGRESS_MAX_DECODED_BATCH_BYTES,
};
use crate::market_data_kernel::logical_record_batch_hash;

const REQUEST_SCHEMA: &str = "python_connector_ingress_request.v1";
const RESULT_SCHEMA: &str = "python_connector_ingress_result.v1";
const RESULT_CONTRACT: &str = "lo2cin4bt.python_connector_ingress_result.v1";

#[derive(Debug, Error)]
#[error("{code}: {message}")]
pub struct PythonConnectorIngressError {
    code: &'static str,
    message: String,
}

impl PythonConnectorIngressError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn code(&self) -> &'static str {
        self.code
    }
}

type IngressResult<T> = Result<T, PythonConnectorIngressError>;

fn ohlcv_less_than(actual: f64, minimum: f64) -> bool {
    if !actual.is_finite() || !minimum.is_finite() {
        return true;
    }
    let scale = actual.abs().max(minimum.abs());
    let spacing = if scale == 0.0 {
        f64::from_bits(1)
    } else {
        f64::from_bits(scale.to_bits() + 1) - scale
    };
    minimum - actual > 8.0 * spacing
}

#[derive(Clone, Copy)]
enum ReferenceAvailability {
    SourceSessionClosePlusLag(i64),
    SourceBarClosePlusLag(i64),
    ExplicitColumn,
}

#[derive(Clone)]
struct Request {
    manifest_relative: String,
    expected_provider_id: String,
    expected_connector_id: String,
    expected_stream_role: String,
    expected_request_id: String,
    canonical_source_id: String,
    expected_transport_hash: String,
    expected_manifest_hash: String,
    scratch_root: PathBuf,
    ownership_token: String,
    output_root: PathBuf,
    destination_name: String,
    request_coverage: Option<Value>,
}

pub fn run_python_connector_ingress(input: Value) -> IngressResult<Value> {
    run_with_callbacks(input, |_| {}, |_| false)
}

pub fn run_python_connector_ingress_with_checkpoint<F>(
    input: Value,
    canceled: F,
) -> IngressResult<Value>
where
    F: FnMut(&Value) -> bool,
{
    run_with_callbacks(input, |_| {}, canceled)
}

pub fn run_python_connector_ingress_with_observer<F>(
    input: Value,
    observer: F,
) -> IngressResult<Value>
where
    F: FnMut(&Value),
{
    run_with_callbacks(input, observer, |_| false)
}

fn run_with_callbacks<O, C>(input: Value, mut observer: O, mut canceled: C) -> IngressResult<Value>
where
    O: FnMut(&Value),
    C: FnMut(&Value) -> bool,
{
    let request = parse_request(&input)?;
    let manifest_path = contained_existing_file(&request.scratch_root, &request.manifest_relative)?;
    let owner_root = manifest_path.parent().ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_scratch_path_invalid",
            "transport manifest must have an owned parent directory",
        )
    })?;
    if owner_root == request.scratch_root {
        return Err(PythonConnectorIngressError::new(
            "python_connector_scratch_path_invalid",
            "transport manifest may not be placed at the scratch root",
        ));
    }
    let manifest_bytes = read_bounded(&manifest_path, 8 * 1024 * 1024)?;
    if sha256(&manifest_bytes) != request.expected_manifest_hash {
        return Err(PythonConnectorIngressError::new(
            "python_connector_manifest_hash_mismatch",
            "transport manifest content hash does not match the request",
        ));
    }
    let manifest: Value = serde_json::from_slice(&manifest_bytes).map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_manifest_invalid",
            format!("transport manifest JSON is invalid: {error}"),
        )
    })?;
    let token_hash = text_at(&manifest, &["scratch", "ownership_token_hash"])?;
    if token_hash != sha256(request.ownership_token.as_bytes()) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_ownership_token_mismatch",
            "ownership token does not authorize this scratch tree",
        ));
    }

    let result = run_authorized(
        &request,
        &manifest,
        &manifest_bytes,
        &mut observer,
        &mut canceled,
    );
    let cleanup = remove_owned_tree(owner_root, &request.scratch_root);
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
    }
}

fn parse_request(input: &Value) -> IngressResult<Request> {
    if text(input, "schema_version")? != REQUEST_SCHEMA {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_invalid",
            "unsupported request schema",
        ));
    }
    let limits = input.get("resource_limits").ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_request_invalid",
            "resource_limits are required",
        )
    })?;
    if limits.get("batch_rows").and_then(Value::as_u64) != Some(FILE_INGRESS_MAX_BATCH_ROWS as u64)
        || limits.get("rust_live_bytes").and_then(Value::as_u64)
            != Some(FILE_INGRESS_MAX_DECODED_BATCH_BYTES as u64)
    {
        return Err(PythonConnectorIngressError::new(
            "python_connector_resource_limit_override",
            "Rust connector resource ceilings are fixed",
        ));
    }
    if text_at(input, &["cancellation", "checkpoint"])? != "between_batches_and_source_units"
        || text_at(input, &["cancellation", "token_id"])?.is_empty()
    {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_invalid",
            "cancellation contract is invalid",
        ));
    }
    let canonical_source_id = input
        .get("expected_canonical_source_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_canonical_source_identity_invalid",
                "canonical source identity must be text",
            )
        })?
        .to_string();
    if canonical_source_id.trim().is_empty() {
        return Err(PythonConnectorIngressError::new(
            "python_connector_canonical_source_identity_invalid",
            "canonical source identity must not be empty",
        ));
    }
    let destination_name = text(input, "destination_name")?.to_string();
    if !is_plain_name(&destination_name) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_destination_invalid",
            "destination_name must be a contained file name",
        ));
    }
    let ownership_token = text(input, "ownership_token")?.to_string();
    if ownership_token.len() < 32 {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_invalid",
            "ownership_token is too short",
        ));
    }
    let expected_request_id = text(input, "expected_request_id")?.to_string();
    if !is_plain_name(&expected_request_id) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_invalid",
            "expected_request_id must be a plain filename without path separators or drive prefixes",
        ));
    }
    Ok(Request {
        manifest_relative: text(input, "transport_manifest")?.to_string(),
        expected_provider_id: text(input, "expected_provider_id")?.to_string(),
        expected_connector_id: text(input, "expected_connector_id")?.to_string(),
        expected_stream_role: text(input, "expected_stream_role")?.to_string(),
        expected_request_id,
        canonical_source_id,
        expected_transport_hash: lower_hash(input, "expected_transport_content_hash")?,
        expected_manifest_hash: lower_hash(input, "expected_manifest_content_hash")?,
        scratch_root: PathBuf::from(text(input, "scratch_root")?),
        ownership_token,
        output_root: PathBuf::from(text(input, "output_root")?),
        destination_name,
        request_coverage: input.get("request_coverage").cloned(),
    })
}

fn run_authorized<O, C>(
    request: &Request,
    manifest: &Value,
    manifest_bytes: &[u8],
    observer: &mut O,
    canceled: &mut C,
) -> IngressResult<Value>
where
    O: FnMut(&Value),
    C: FnMut(&Value) -> bool,
{
    validate_manifest_identity(request, manifest)?;
    let destination = request.output_root.join(&request.destination_name);
    if destination.exists() {
        return Err(PythonConnectorIngressError::new(
            "python_connector_destination_collision",
            "destination already exists",
        ));
    }
    fs::create_dir_all(&request.output_root).map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_publish_failed",
            format!("cannot create output root: {error}"),
        )
    })?;
    let initial = json!({
        "semantics": "rust_validated_and_sealed",
        "sequence": 0,
        "validated_batches": 0,
        "validated_rows": 0,
        "through_source_unit_ordinal": 0,
        "through_timestamp": "1970-01-01T00:00:00Z"
    });
    if canceled(&initial) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_canceled",
            "ingress canceled before Arrow transport open",
        ));
    }

    let transport_relative = text_at(manifest, &["scratch", "contained_relative_path"])?;
    let transport_path = contained_existing_file(&request.scratch_root, transport_relative)?;
    let transport_hash = hash_file(&transport_path)?;
    if transport_hash != request.expected_transport_hash
        || text(manifest, "transport_content_hash")? != request.expected_transport_hash
    {
        return Err(PythonConnectorIngressError::new(
            "python_connector_content_hash_mismatch",
            "Arrow transport content hash does not match",
        ));
    }

    let file = File::open(&transport_path).map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_transport_unavailable",
            error.to_string(),
        )
    })?;
    let mut reader = StreamReader::try_new(file, None).map_err(|error| {
        PythonConnectorIngressError::new("python_connector_transport_invalid", error.to_string())
    })?;
    validate_physical_schema(
        reader.schema().as_ref(),
        &request.expected_stream_role,
        manifest,
    )?;

    let mut execution_rows = Vec::new();
    let mut reference_rows = Vec::new();
    let mut previous_execution: BTreeMap<String, (i64, NaiveDate)> = BTreeMap::new();
    let mut previous_reference: BTreeMap<String, i64> = BTreeMap::new();
    let mut progress_events = Vec::new();
    let mut peak_live = 1usize;
    let mut peak_pending_merge_rows = 1usize;
    let reference_availability = reference_availability(manifest)?;
    let source_calendar = text_at(manifest, &["request_identity", "source_calendar_id"])?;
    let mut decoded_batches = 0usize;
    let mut validated_rows = 0usize;

    for (sequence, decoded) in reader.by_ref().enumerate() {
        let batch = decoded.map_err(|error| {
            PythonConnectorIngressError::new(
                "python_connector_transport_invalid",
                error.to_string(),
            )
        })?;
        if batch.num_rows() == 0 || batch.num_rows() > FILE_INGRESS_MAX_BATCH_ROWS {
            return Err(PythonConnectorIngressError::new(
                "python_connector_resource_limit_exceeded",
                "Arrow batch row count is outside the fixed ceiling",
            ));
        }
        if batch
            .columns()
            .iter()
            .any(|column| column.null_count() != 0)
        {
            return Err(PythonConnectorIngressError::new(
                "python_connector_null_value",
                "native Arrow transport contains a null value",
            ));
        }
        let batch_bytes = batch.get_array_memory_size();
        if batch_bytes > FILE_INGRESS_MAX_DECODED_BATCH_BYTES {
            return Err(resource_error(
                "Rust live bytes exceed the fixed 64MiB ceiling",
            ));
        }
        let (through_ns, through_unit) = if request.expected_stream_role == "execution" {
            decode_execution_batch(
                &batch,
                request,
                source_calendar,
                manifest,
                &mut previous_execution,
                &mut execution_rows,
            )?
        } else {
            let result = decode_reference_batch(
                &batch,
                source_calendar,
                manifest,
                reference_availability,
                &mut previous_reference,
                &mut reference_rows,
            )?;
            peak_pending_merge_rows = peak_pending_merge_rows.max(result.2);
            (result.0, result.1)
        };
        let accumulated_bytes = if request.expected_stream_role == "execution" {
            canonical_execution_rows_live_bytes(&execution_rows)
        } else {
            canonical_reference_rows_live_bytes(&reference_rows)
        };
        let current_live = batch_bytes
            .checked_add(accumulated_bytes)
            .ok_or_else(|| resource_error("Rust live-byte accounting overflow"))?;
        peak_live = peak_live.max(current_live);
        if current_live > FILE_INGRESS_MAX_DECODED_BATCH_BYTES {
            return Err(resource_error(
                "Rust live bytes exceed the fixed 64MiB ceiling",
            ));
        }
        decoded_batches += 1;
        validated_rows += batch.num_rows();
        let progress = json!({
            "semantics": "rust_validated_and_sealed",
            "sequence": sequence,
            "validated_batches": decoded_batches,
            "validated_rows": validated_rows,
            "through_source_unit_ordinal": through_unit,
            "through_timestamp": format_ns(through_ns)
        });
        observer(&progress);
        progress_events.push(progress.clone());
        if canceled(&progress) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_canceled",
                "ingress canceled between Arrow batches/source units",
            ));
        }
    }
    if decoded_batches == 0 {
        return Err(PythonConnectorIngressError::new(
            "python_connector_transport_invalid",
            "Arrow stream contains no record batches",
        ));
    }

    if request.expected_stream_role == "reference" {
        reference_rows.sort_by(|left, right| {
            (
                left.event_ns,
                left.symbol.as_str(),
                left.source_row_id.as_str(),
            )
                .cmp(&(
                    right.event_ns,
                    right.symbol.as_str(),
                    right.source_row_id.as_str(),
                ))
        });
    } else {
        // Python providers commonly return multi-symbol frames symbol-major
        // (all QQQ rows, then all SQQQ rows).  The sealed v3 execution table
        // is canonicalized by event time, then symbol, then row identity so
        // replay never mistakes a valid multi-symbol frame for an out-of-order
        // single stream.
        execution_rows.sort_by(|left, right| {
            (
                left.event_ns,
                left.symbol.as_str(),
                left.source_row_id.as_str(),
            )
                .cmp(&(
                    right.event_ns,
                    right.symbol.as_str(),
                    right.source_row_id.as_str(),
                ))
        });
    }
    let (canonical_batch, rows_memory) = if request.expected_stream_role == "execution" {
        let memory = canonical_execution_rows_live_bytes(&execution_rows);
        (execution_record_batch(&execution_rows).map_err(publish_error)?, memory)
    } else {
        let memory = canonical_reference_rows_live_bytes(&reference_rows);
        (reference_record_batch(&reference_rows).map_err(publish_error)?, memory)
    };
    let final_live = rows_memory
        .checked_add(canonical_batch.get_array_memory_size())
        .ok_or_else(|| resource_error("Rust live-byte accounting overflow"))?;
    peak_live = peak_live.max(final_live);
    if peak_live > FILE_INGRESS_MAX_DECODED_BATCH_BYTES {
        return Err(resource_error(
            "Rust live bytes exceed the fixed 64MiB ceiling",
        ));
    }
    let fields = if request.expected_stream_role == "execution" {
        execution_logical_fields()
    } else {
        reference_logical_fields()
    };
    let logical_hash = logical_record_batch_hash(&canonical_batch, fields).map_err(|error| {
        PythonConnectorIngressError::new("python_connector_logical_hash_failed", error)
    })?;

    let staging = request.output_root.join(format!(
        ".{}.{}.tmp",
        request.destination_name, request.expected_request_id
    ));
    let staging_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staging)
        .map_err(|error| publish_error(format!("cannot create staging artifact: {error}")))?;
    let write_result = (|| -> IngressResult<()> {
        let properties = WriterProperties::builder()
            .set_created_by("lo2cin4bt-python-connector-ingress-v1".to_string())
            .build();
        let mut writer =
            ArrowWriter::try_new(staging_file, canonical_batch.schema(), Some(properties))
                .map_err(|error| publish_error(error.to_string()))?;
        writer
            .write(&canonical_batch)
            .map_err(|error| publish_error(error.to_string()))?;
        let file = writer
            .into_inner()
            .map_err(|error| publish_error(error.to_string()))?;
        file.sync_all()
            .map_err(|error| publish_error(error.to_string()))?;
        Ok(())
    })();
    if let Err(error) = write_result {
        let _ = fs::remove_file(&staging);
        return Err(error);
    }
    if destination.exists() {
        let _ = fs::remove_file(&staging);
        return Err(PythonConnectorIngressError::new(
            "python_connector_destination_collision",
            "destination appeared before atomic publish",
        ));
    }
    fs::rename(&staging, &destination).map_err(|error| {
        let _ = fs::remove_file(&staging);
        publish_error(format!("atomic publish failed: {error}"))
    })?;

    let artifact_hash = hash_file(&destination)?;
    let schema_value = canonical_schema_value(canonical_batch.schema().as_ref());
    let schema_hash =
        sha256(&serde_jcs::to_vec(&schema_value).map_err(|error| {
            publish_error(format!("cannot canonicalize output schema: {error}"))
        })?);
    let identity_hash = sha256(&serde_jcs::to_vec(&manifest["request_identity"]).map_err(
        |error| {
            PythonConnectorIngressError::new("python_connector_manifest_invalid", error.to_string())
        },
    )?);
    let final_progress = progress_events.last().cloned().expect("non-empty progress");
    let mut result = json!({
        "schema_version": RESULT_SCHEMA,
        "contract_id": RESULT_CONTRACT,
        "trust_state": "rust_validated",
        "status": "sealed",
        "provider_id": request.expected_provider_id,
        "connector_id": request.expected_connector_id,
        "stream_role": request.expected_stream_role,
        "request_id": request.expected_request_id,
        "output_contract": "market_data_ingress_batch.v1",
        "session_windows": manifest
            .pointer("/request_identity/session_windows")
            .cloned()
            .unwrap_or_else(|| Value::Array(Vec::new())),
        "source_identity": {
            "provider_id": request.expected_provider_id,
            "connector_id": request.expected_connector_id,
            "stream_role": request.expected_stream_role,
            "request_id": request.expected_request_id,
            "canonical_source_id": request.canonical_source_id,
            "source_calendar_id": source_calendar,
            "native_timezone": text_at(manifest, &["request_identity", "native_timezone"] )?,
            "request_identity_hash": identity_hash,
            "transport_manifest_content_hash": sha256(manifest_bytes),
            "transport_content_hash": transport_hash
        },
        "artifact": {
            "published_path": destination,
            "schema_hash": schema_hash,
            "content_hash": artifact_hash,
            "atomic_publish": true
        },
        "row_count": validated_rows,
        "batch_count": decoded_batches,
        "logical_rows_hash": logical_hash,
        "resource_usage": {
            "peak_rust_live_bytes": peak_live.max(1),
            "peak_pending_merge_rows": peak_pending_merge_rows.max(1),
            "limit_bytes": FILE_INGRESS_MAX_DECODED_BATCH_BYTES
        },
        "progress": final_progress
    });
    if let Some(coverage) = &request.request_coverage {
        result["request_coverage"] = coverage.clone();
    }
    Ok(result)
}

fn validate_manifest_identity(request: &Request, manifest: &Value) -> IngressResult<()> {
    if text(manifest, "schema_version")? != "python_connector_transport.v1"
        || text(manifest, "contract_id")? != "lo2cin4bt.python_connector_transport.v1"
        || text(manifest, "trust_state")? != "untrusted_python_transport"
        || text(manifest, "transport")? != "arrow_ipc_stream"
    {
        return Err(PythonConnectorIngressError::new(
            "python_connector_manifest_invalid",
            "transport authority fields are invalid",
        ));
    }
    if text(manifest, "provider_id")? != request.expected_provider_id {
        return Err(PythonConnectorIngressError::new(
            "python_connector_provider_identity_mismatch",
            "provider identity differs from the Rust request",
        ));
    }
    if text(manifest, "connector_id")? != request.expected_connector_id {
        return Err(PythonConnectorIngressError::new(
            "python_connector_identity_mismatch",
            "connector identity differs from the Rust request",
        ));
    }
    if text(manifest, "stream_role")? != request.expected_stream_role {
        return Err(PythonConnectorIngressError::new(
            "python_connector_role_mismatch",
            "stream role differs from the Rust request",
        ));
    }
    if text_at(manifest, &["request_identity", "request_id"])? != request.expected_request_id {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_identity_mismatch",
            "request identity differs from the Rust request",
        ));
    }
    let expected_connector = format!("{}_python_v1", request.expected_provider_id);
    if request.expected_connector_id != expected_connector {
        return Err(PythonConnectorIngressError::new(
            "python_connector_identity_mismatch",
            "provider and connector are not a certified pair",
        ));
    }
    let calendar = text_at(manifest, &["request_identity", "source_calendar_id"])?;
    validate_session_windows(manifest, calendar)?;
    validate_request_coverage(request, manifest)?;
    Ok(())
}

fn validate_request_coverage(request: &Request, manifest: &Value) -> IngressResult<()> {
    let manifest_coverage = manifest.pointer("/request_identity/request_coverage");
    match (&request.request_coverage, manifest_coverage) {
        (None, None) => Ok(()),
        (Some(_), None) | (None, Some(_)) => Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_missing",
            "request_coverage must be present in both ingress request and transport identity",
        )),
        (Some(expected), Some(actual)) => {
            if expected != actual {
                return Err(PythonConnectorIngressError::new(
                    "python_connector_request_coverage_mismatch",
                    "request_coverage differs between ingress request and transport identity",
                ));
            }
            validate_stream_request_coverage(actual)
        }
    }
}

fn validate_stream_request_coverage(value: &Value) -> IngressResult<()> {
    let object = value.as_object().ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "request_coverage stream must be an object",
        )
    })?;
    for key in object.keys() {
        if key != "declared_request_window" && key != "materialized_coverage" {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "request_coverage stream contains an unknown field",
            ));
        }
    }
    let window = object.get("declared_request_window").ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_missing",
            "request_coverage declared_request_window is required",
        )
    })?;
    validate_window_identity(window)?;
    if let Some(coverage) = object.get("materialized_coverage") {
        validate_materialized_coverage(coverage, window)?;
    }
    Ok(())
}

fn validate_window_identity(value: &Value) -> IngressResult<()> {
    let object = value.as_object().ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "declared_request_window must be an object",
        )
    })?;
    let fields = [
        "kind",
        "start",
        "end_exclusive",
        "boundary",
        "calendar_id",
        "timezone",
        "calendar_rules_version",
        "calendar_logical_rows_hash",
        "identity_hash",
    ];
    for key in object.keys() {
        if !fields.contains(&key.as_str()) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "declared_request_window contains an unknown field",
            ));
        }
    }
    for key in fields {
        if !object
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|text| !text.trim().is_empty())
        {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_missing",
                format!("declared_request_window {key} must be non-empty text"),
            ));
        }
    }
    if object.get("boundary").and_then(Value::as_str) != Some("left_closed_right_open") {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "declared_request_window boundary is invalid",
        ));
    }
    let kind = object
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let start = object
        .get("start")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let end = object
        .get("end_exclusive")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if kind == "instant" {
        let start_value = DateTime::parse_from_rfc3339(start).map_err(|_| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "declared_request_window instant start is not RFC3339",
            )
        })?;
        let end_value = DateTime::parse_from_rfc3339(end).map_err(|_| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "declared_request_window instant end_exclusive is not RFC3339",
            )
        })?;
        if start_value >= end_value {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "declared_request_window is not ordered",
            ));
        }
    } else if kind == "session_date" {
        let start_value = NaiveDate::parse_from_str(start, "%Y-%m-%d").map_err(|_| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "declared_request_window session_date start is invalid",
            )
        })?;
        let end_value = NaiveDate::parse_from_str(end, "%Y-%m-%d").map_err(|_| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "declared_request_window session_date end_exclusive is invalid",
            )
        })?;
        if start_value >= end_value {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "declared_request_window is not ordered",
            ));
        }
    } else {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "declared_request_window kind is unknown",
        ));
    }
    for key in ["calendar_logical_rows_hash", "identity_hash"] {
        let hash = object.get(key).and_then(Value::as_str).unwrap_or_default();
        if !is_lower_sha256(hash) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                format!("declared_request_window {key} is not a lowercase SHA-256 hash"),
            ));
        }
    }
    let mut canonical = value.clone();
    canonical
        .as_object_mut()
        .expect("window object")
        .remove("identity_hash");
    let expected = sha256(&serde_jcs::to_vec(&canonical).map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            error.to_string(),
        )
    })?);
    if object.get("identity_hash").and_then(Value::as_str) != Some(expected.as_str()) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_hash_mismatch",
            "declared_request_window identity_hash does not match canonical content",
        ));
    }
    Ok(())
}

fn validate_materialized_coverage(value: &Value, window: &Value) -> IngressResult<()> {
    let object = value.as_object().ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "materialized_coverage must be an object",
        )
    })?;
    let fields = [
        "coverage_kind",
        "calendar_identity",
        "requested_window_identity_hash",
        "session_window_table",
        "session_window_table_logical_hash",
        "first_session_label",
        "last_session_label",
        "session_count",
        "row_count",
        "coverage_identity_hash",
    ];
    for key in object.keys() {
        if !fields.contains(&key.as_str()) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "materialized_coverage contains an unknown field",
            ));
        }
    }
    for key in fields {
        if !object.contains_key(key) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_missing",
                format!("materialized_coverage {key} is required"),
            ));
        }
    }
    if object.get("coverage_kind").and_then(Value::as_str) != Some("session_windows") {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "materialized_coverage coverage_kind is unknown",
        ));
    }
    let calendar = object
        .get("calendar_identity")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "materialized_coverage calendar_identity must be an object",
            )
        })?;
    let window_object = window.as_object().expect("validated window object");
    for (coverage_key, window_key) in [
        ("calendar_id", "calendar_id"),
        ("timezone", "timezone"),
        ("calendar_rules_version", "calendar_rules_version"),
        ("logical_rows_hash", "calendar_logical_rows_hash"),
    ] {
        if calendar.get(coverage_key) != window_object.get(window_key) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_mismatch",
                "materialized_coverage calendar identity differs from request window",
            ));
        }
    }
    let requested_hash = object
        .get("requested_window_identity_hash")
        .and_then(Value::as_str);
    if requested_hash != window_object.get("identity_hash").and_then(Value::as_str) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_mismatch",
            "materialized_coverage requested window identity differs",
        ));
    }
    let table = object
        .get("session_window_table")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if table.trim().is_empty()
        || !is_lower_sha256(
            object
                .get("session_window_table_logical_hash")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        )
    {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "materialized_coverage table identity is invalid",
        ));
    }
    let sessions = object
        .get("session_count")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "session_count must be non-negative",
            )
        })?;
    let rows = object
        .get("row_count")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "row_count must be non-negative",
            )
        })?;
    let first = object.get("first_session_label").and_then(Value::as_str);
    let last = object.get("last_session_label").and_then(Value::as_str);
    if sessions == 0 {
        if first.is_some() || last.is_some() || rows != 0 {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "all-closed coverage must have null labels and zero rows",
            ));
        }
    } else {
        let first = first.ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "non-empty coverage requires first session label",
            )
        })?;
        let last = last.ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "non-empty coverage requires last session label",
            )
        })?;
        validate_coverage_label(first, window_object)?;
        validate_coverage_label(last, window_object)?;
        if first > last {
            return Err(PythonConnectorIngressError::new(
                "python_connector_request_coverage_invalid",
                "coverage session labels are not ordered",
            ));
        }
    }
    if !is_lower_sha256(
        object
            .get("coverage_identity_hash")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    ) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "coverage_identity_hash is invalid",
        ));
    }
    let mut canonical = value.clone();
    canonical
        .as_object_mut()
        .expect("coverage object")
        .remove("coverage_identity_hash");
    let expected = sha256(&serde_jcs::to_vec(&canonical).map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            error.to_string(),
        )
    })?);
    if object.get("coverage_identity_hash").and_then(Value::as_str) != Some(expected.as_str()) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_hash_mismatch",
            "coverage_identity_hash does not match canonical content",
        ));
    }
    Ok(())
}

fn parse_window_boundary_date(raw: &str) -> Option<NaiveDate> {
    if raw.len() == 10 && raw.is_ascii() {
        if let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
            return Some(date);
        }
    }
    DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|dt| dt.with_timezone(&Utc).date_naive())
}

fn validate_coverage_label(
    label: &str,
    window: &serde_json::Map<String, Value>,
) -> IngressResult<()> {
    let date = NaiveDate::parse_from_str(label, "%Y-%m-%d").map_err(|_| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "coverage session label is not YYYY-MM-DD",
        )
    })?;
    let start_text = window
        .get("start")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let end_text = window
        .get("end_exclusive")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let start = parse_window_boundary_date(start_text).ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "coverage window start is invalid",
        )
    })?;
    let end = parse_window_boundary_date(end_text).ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_request_coverage_invalid",
            "coverage window end is invalid",
        )
    })?;
    if date < start || date >= end {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_coverage_mismatch",
            "coverage session label exceeds request window",
        ));
    }
    Ok(())
}

fn is_lower_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn validate_session_windows(manifest: &Value, calendar: &str) -> IngressResult<()> {
    if !matches!(calendar, "XNYS" | "XKRX" | "CRYPTO_24_7") {
        return Err(PythonConnectorIngressError::new(
            "python_connector_calendar_unsupported",
            format!("calendar {calendar} has no certified session-window consumer"),
        ));
    }
    let windows = manifest
        .pointer("/request_identity/session_windows")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_metadata_missing",
                "request identity must carry an explicit session_windows array",
            )
        })?;
    let request_window = manifest
        .pointer("/request_identity/window")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_metadata_missing",
                "request window is required with session_windows metadata",
            )
        })?;
    let window_start = request_window
        .get("start")
        .and_then(Value::as_str)
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.date_naive())
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_invalid",
                "request window start is not RFC3339",
            )
        })?;
    let window_end = request_window
        .get("end_exclusive")
        .and_then(Value::as_str)
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.date_naive())
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_invalid",
                "request window end_exclusive is not RFC3339",
            )
        })?;
    if window_start >= window_end {
        return Err(PythonConnectorIngressError::new(
            "python_connector_calendar_session_invalid",
            "request window is not ordered",
        ));
    }
    let mut previous: Option<String> = None;
    let mut seen = BTreeSet::new();
    for (index, window) in windows.iter().enumerate() {
        let object = window.as_object().ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_invalid",
                format!("session_windows[{index}] must be an object for {calendar}"),
            )
        })?;
        let label = object
            .get("session_label")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                PythonConnectorIngressError::new(
                    "python_connector_calendar_session_invalid",
                    format!("session_windows[{index}] has no session_label"),
                )
            })?;
        let parsed_label = NaiveDate::parse_from_str(label, "%Y-%m-%d").map_err(|_| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_invalid",
                format!("session_windows[{index}] label is not YYYY-MM-DD"),
            )
        })?;
        if !seen.insert(label.to_string()) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_calendar_session_duplicate",
                format!("duplicate session label {label}"),
            ));
        }
        if previous.as_deref().is_some_and(|prior| label <= prior) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_calendar_session_order",
                "session_windows labels must be strictly ascending",
            ));
        }
        let open = object
            .get("open_timestamp")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                PythonConnectorIngressError::new(
                    "python_connector_calendar_session_invalid",
                    format!("session {label} has no open timestamp"),
                )
            })?;
        let close = object
            .get("close_timestamp")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                PythonConnectorIngressError::new(
                    "python_connector_calendar_session_invalid",
                    format!("session {label} has no close timestamp"),
                )
            })?;
        let open_ns = DateTime::parse_from_rfc3339(open)
            .ok()
            .and_then(|value| value.timestamp_nanos_opt())
            .ok_or_else(|| {
                PythonConnectorIngressError::new(
                    "python_connector_calendar_session_invalid",
                    format!("session {label} open timestamp is invalid"),
                )
            })?;
        let close_ns = DateTime::parse_from_rfc3339(close)
            .ok()
            .and_then(|value| value.timestamp_nanos_opt())
            .ok_or_else(|| {
                PythonConnectorIngressError::new(
                    "python_connector_calendar_session_invalid",
                    format!("session {label} close timestamp is invalid"),
                )
            })?;
        if open_ns >= close_ns {
            return Err(PythonConnectorIngressError::new(
                "python_connector_calendar_session_invalid",
                format!("session {label} open must precede close"),
            ));
        }
        if parsed_label.to_string() != label {
            return Err(PythonConnectorIngressError::new(
                "python_connector_calendar_session_invalid",
                format!("session {label} has a non-canonical label"),
            ));
        }
        if parsed_label < window_start || parsed_label >= window_end {
            return Err(PythonConnectorIngressError::new(
                "python_connector_calendar_session_mismatch",
                format!("session {label} is outside the declared request window"),
            ));
        }
        previous = Some(label.to_string());
    }
    Ok(())
}

fn validate_physical_schema(schema: &Schema, role: &str, manifest: &Value) -> IngressResult<()> {
    let expected: Vec<(&str, DataType)> = if role == "execution" {
        vec![
            ("source_unit_id", DataType::Utf8),
            ("source_unit_ordinal", DataType::UInt64),
            ("symbol", DataType::Utf8),
            ("native_event_key", DataType::Utf8),
            ("open", DataType::Float64),
            ("high", DataType::Float64),
            ("low", DataType::Float64),
            ("close", DataType::Float64),
            ("volume", DataType::Float64),
            ("native_row_ordinal", DataType::UInt64),
        ]
    } else if manifest.pointer("/request_identity/availability_assumption/model")
        == Some(&Value::String("explicit_column".to_string()))
    {
        vec![
            ("source_unit_id", DataType::Utf8),
            ("source_unit_ordinal", DataType::UInt64),
            ("feature_id", DataType::Utf8),
            ("symbol", DataType::Utf8),
            ("native_event_key", DataType::Utf8),
            ("native_available_key", DataType::Utf8),
            ("value", DataType::Float64),
            ("availability_evidence", DataType::Utf8),
            ("native_row_ordinal", DataType::UInt64),
        ]
    } else {
        vec![
            ("source_unit_id", DataType::Utf8),
            ("source_unit_ordinal", DataType::UInt64),
            ("feature_id", DataType::Utf8),
            ("symbol", DataType::Utf8),
            ("native_event_key", DataType::Utf8),
            ("value", DataType::Float64),
            ("availability_evidence", DataType::Utf8),
            ("native_row_ordinal", DataType::UInt64),
        ]
    };
    if schema.fields().len() != expected.len()
        || schema
            .fields()
            .iter()
            .zip(expected.iter())
            .any(|(field, (name, data_type))| {
                field.name() != *name || field.data_type() != data_type || field.is_nullable()
            })
    {
        return Err(PythonConnectorIngressError::new(
            "python_connector_physical_schema_mismatch",
            "Arrow physical field order/type/nullability is not canonical",
        ));
    }
    let manifest_schema = manifest
        .pointer("/native_payload/physical_schema")
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_manifest_invalid",
                "native physical schema is missing",
            )
        })?;
    let actual = transport_schema_value(schema);
    if manifest_schema != &actual {
        return Err(PythonConnectorIngressError::new(
            "python_connector_physical_schema_mismatch",
            "manifest physical schema differs from Arrow IPC schema",
        ));
    }
    let hash = sha256(&serde_jcs::to_vec(&actual).map_err(|error| {
        PythonConnectorIngressError::new("python_connector_manifest_invalid", error.to_string())
    })?);
    if text_at(manifest, &["scratch", "manifest_schema_hash"])? != hash {
        return Err(PythonConnectorIngressError::new(
            "python_connector_physical_schema_mismatch",
            "manifest physical schema hash differs",
        ));
    }
    Ok(())
}

fn decode_execution_batch(
    batch: &RecordBatch,
    request: &Request,
    calendar: &str,
    manifest: &Value,
    previous: &mut BTreeMap<String, (i64, NaiveDate)>,
    rows: &mut Vec<CanonicalExecutionRow>,
) -> IngressResult<(i64, u64)> {
    let unit_ids = strings(batch, 0)?;
    let units = uint64s(batch, 1)?;
    let symbols = strings(batch, 2)?;
    let keys = strings(batch, 3)?;
    let open = floats(batch, 4)?;
    let high = floats(batch, 5)?;
    let low = floats(batch, 6)?;
    let close = floats(batch, 7)?;
    let volume = floats(batch, 8)?;
    let ordinals = uint64s(batch, 9)?;
    let bar_spec = manifest
        .pointer("/request_identity/bar_spec")
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_manifest_invalid",
                "execution bar_spec is missing from request identity",
            )
        })?;
    let unit = text(bar_spec, "unit")?;
    let step = bar_spec
        .get("step")
        .and_then(Value::as_u64)
        .filter(|value| *value > 0)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_manifest_invalid",
                "execution bar_spec step is invalid",
            )
        })?;
    let intraday_interval_ns = match unit {
        "minute" => Some(step.saturating_mul(60).saturating_mul(1_000_000_000)),
        "hour" => Some(step.saturating_mul(3_600).saturating_mul(1_000_000_000)),
        "day" => None,
        _ => {
            return Err(PythonConnectorIngressError::new(
                "python_connector_time_invalid",
                "execution bar_spec unit is unsupported",
            ))
        }
    };
    let mut through = i64::MIN;
    let mut through_unit = 0;
    for row in 0..batch.num_rows() {
        let symbol = symbols.value(row);
        let key = keys.value(row);
        let (event_ns, date, session_label) = if unit == "day" {
            let date = NaiveDate::parse_from_str(key, "%Y-%m-%d").map_err(|_| {
                PythonConnectorIngressError::new(
                    "python_connector_time_invalid",
                    "daily native_event_key must use YYYY-MM-DD",
                )
            })?;
            (
                session_close_ns(date, calendar, manifest)?,
                date,
                key.to_string(),
            )
        } else {
            let timestamp = DateTime::parse_from_rfc3339(key).map_err(|_| {
                PythonConnectorIngressError::new(
                    "python_connector_time_invalid",
                    "intraday native_event_key must use an RFC3339 timestamp",
                )
            })?;
            let event_ns = timestamp.timestamp_nanos_opt().ok_or_else(|| {
                PythonConnectorIngressError::new(
                    "python_connector_time_invalid",
                    "intraday event timestamp is out of range",
                )
            })?;
            let date = timestamp.with_timezone(&Utc).date_naive();
            (event_ns, date, date.to_string())
        };
        if let Some((prior_ns, prior_date)) = previous.get(symbol) {
            if event_ns == *prior_ns {
                return Err(PythonConnectorIngressError::new(
                    "duplicate_timestamp",
                    "duplicate event timestamp for symbol",
                ));
            }
            if event_ns < *prior_ns {
                return Err(PythonConnectorIngressError::new(
                    "out_of_order",
                    "event timestamps are out of order for symbol",
                ));
            }
            // Daily continuity is validated later against the sealed official
            // exchange-session table. Weekdays are not a calendar authority:
            // treating them as one rejects legitimate exchange holidays and
            // can also accept exchange-specific closures incorrectly.
            if let Some(interval_ns) = intraday_interval_ns {
                if date == *prior_date && event_ns - *prior_ns != interval_ns as i64 {
                    return Err(PythonConnectorIngressError::new(
                        "missing_bar",
                        "intraday event stream has a missing bar",
                    ));
                }
            }
        }
        let (o, h, l, c, v) = (
            open.value(row),
            high.value(row),
            low.value(row),
            close.value(row),
            volume.value(row),
        );
        if ![o, h, l, c, v].into_iter().all(f64::is_finite)
            || ohlcv_less_than(h, o.max(c).max(l))
            || ohlcv_less_than(o.min(c).min(h), l)
            || v < 0.0
        {
            return Err(PythonConnectorIngressError::new(
                "ohlcv_invariant_violation",
                "native OHLCV values violate canonical invariants",
            ));
        }
        through = through.max(event_ns);
        through_unit = through_unit.max(units.value(row));
        rows.push(CanonicalExecutionRow {
            source_row_id: format!("{}:{}", unit_ids.value(row), ordinals.value(row)),
            stream_id: request.canonical_source_id.clone(),
            symbol: symbol.to_string(),
            session_label,
            event_ns,
            available_ns: event_ns,
            open: o,
            high: h,
            low: l,
            close: c,
            volume: v,
        });
        previous.insert(symbol.to_string(), (event_ns, date));
    }
    Ok((through, through_unit))
}

fn decode_reference_batch(
    batch: &RecordBatch,
    calendar: &str,
    manifest: &Value,
    availability: ReferenceAvailability,
    previous: &mut BTreeMap<String, i64>,
    rows: &mut Vec<CanonicalReferenceRow>,
) -> IngressResult<(i64, u64, usize)> {
    let unit_ids = strings(batch, 0)?;
    let units = uint64s(batch, 1)?;
    let features = strings(batch, 2)?;
    let symbols = strings(batch, 3)?;
    let keys = strings(batch, 4)?;
    let explicit = matches!(availability, ReferenceAvailability::ExplicitColumn);
    let available_keys = explicit.then(|| strings(batch, 5)).transpose()?;
    let value_index = if explicit { 6 } else { 5 };
    let evidence_index = if explicit { 7 } else { 6 };
    let ordinal_index = if explicit { 8 } else { 7 };
    let values = floats(batch, value_index)?;
    let evidence = strings(batch, evidence_index)?;
    let ordinals = uint64s(batch, ordinal_index)?;
    let mut through = i64::MIN;
    let mut through_unit = 0;
    let mut pending_symbols = BTreeSet::new();
    for row in 0..batch.num_rows() {
        let symbol = symbols.value(row);
        let key = keys.value(row);
        let expected_evidence = match availability {
            ReferenceAvailability::ExplicitColumn => "explicit_available_time",
            ReferenceAvailability::SourceSessionClosePlusLag(_) => "source_session_close",
            ReferenceAvailability::SourceBarClosePlusLag(_) => "source_bar_close",
        };
        if evidence.value(row) != expected_evidence || !values.value(row).is_finite() {
            return Err(PythonConnectorIngressError::new(
                "python_connector_reference_value_invalid",
                "reference value or availability evidence is invalid",
            ));
        }
        let (event_ns, session_label) = if let Ok(date) = NaiveDate::parse_from_str(key, "%Y-%m-%d")
        {
            (
                session_close_ns(date, calendar, manifest)?,
                date.to_string(),
            )
        } else {
            let timestamp = DateTime::parse_from_rfc3339(key).map_err(|_| {
                PythonConnectorIngressError::new(
                    "python_connector_time_invalid",
                    "reference native_event_key must use YYYY-MM-DD or RFC3339",
                )
            })?;
            let event_ns = timestamp.timestamp_nanos_opt().ok_or_else(|| {
                PythonConnectorIngressError::new(
                    "python_connector_time_invalid",
                    "reference event timestamp is out of range",
                )
            })?;
            let date = timestamp.with_timezone(&Utc).date_naive();
            (event_ns, date.to_string())
        };
        if let Some(prior_ns) = previous.get(symbol) {
            if event_ns == *prior_ns {
                return Err(PythonConnectorIngressError::new(
                    "duplicate_timestamp",
                    "duplicate reference timestamp for symbol",
                ));
            }
            if event_ns < *prior_ns {
                return Err(PythonConnectorIngressError::new(
                    "out_of_order",
                    "reference timestamps are out of order for symbol",
                ));
            }
        }
        let available_ns = match availability {
            ReferenceAvailability::SourceSessionClosePlusLag(lag_ns)
            | ReferenceAvailability::SourceBarClosePlusLag(lag_ns) => {
                event_ns.checked_add(lag_ns).ok_or_else(|| {
                    PythonConnectorIngressError::new(
                        "python_connector_time_invalid",
                        "reference availability timestamp overflow",
                    )
                })?
            }
            ReferenceAvailability::ExplicitColumn => {
                let raw = available_keys
                    .as_ref()
                    .expect("explicit availability column")
                    .value(row);
                DateTime::parse_from_rfc3339(raw)
                    .ok()
                    .and_then(|timestamp| timestamp.timestamp_nanos_opt())
                    .filter(|value| *value >= event_ns)
                    .ok_or_else(|| {
                        PythonConnectorIngressError::new(
                            "python_connector_time_invalid",
                            "explicit reference available time must be RFC3339 and not precede event time",
                        )
                    })?
            }
        };
        through = through.max(available_ns);
        through_unit = through_unit.max(units.value(row));
        pending_symbols.insert(symbol);
        rows.push(CanonicalReferenceRow {
            feature_id: features.value(row).to_string(),
            symbol: symbol.to_string(),
            value: values.value(row),
            event_ns,
            available_ns,
            source_session_label: session_label,
            source_row_id: format!("{}:{}", unit_ids.value(row), ordinals.value(row)),
        });
        previous.insert(symbol.to_string(), event_ns);
    }
    Ok((through, through_unit, pending_symbols.len()))
}

fn reference_availability(manifest: &Value) -> IngressResult<ReferenceAvailability> {
    if text(manifest, "stream_role")? != "reference" {
        return Ok(ReferenceAvailability::SourceSessionClosePlusLag(0));
    }
    let assumption = manifest
        .pointer("/request_identity/availability_assumption")
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_availability_invalid",
                "reference availability assumption is missing",
            )
        })?;
    let model = text(assumption, "model")?;
    if model == "explicit_column" {
        if text(assumption, "lag")? != "PT0S"
            || text(assumption, "lag_semantics")? != "not_applicable_explicit_column"
            || text(assumption, "identity_component")? != "explicit_available_time"
            || text(assumption, "event_time_field")? != "native_event_key"
            || text(assumption, "available_time_field")? != "native_available_key"
        {
            return Err(PythonConnectorIngressError::new(
                "python_connector_availability_invalid",
                "explicit reference availability identity is invalid",
            ));
        }
        return Ok(ReferenceAvailability::ExplicitColumn);
    }
    let bar_close = match model {
        "source_session_close_plus_lag"
            if text(assumption, "lag_semantics")? == "elapsed_after_source_session_close" =>
        {
            false
        }
        "source_bar_close_plus_lag"
            if text(assumption, "lag_semantics")? == "elapsed_after_source_bar_close" =>
        {
            true
        }
        _ => {
            return Err(PythonConnectorIngressError::new(
                "python_connector_availability_invalid",
                "reference availability model is unsupported",
            ));
        }
    };
    let value = assumption
        .pointer("/lag/value")
        .and_then(Value::as_i64)
        .filter(|value| *value >= 0)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_availability_invalid",
                "availability lag value is invalid",
            )
        })?;
    let multiplier = match text_at(assumption, &["lag", "unit"])? {
        "second" => 1_000_000_000,
        "minute" => 60 * 1_000_000_000,
        "hour" => 60 * 60 * 1_000_000_000,
        _ => {
            return Err(PythonConnectorIngressError::new(
                "python_connector_availability_invalid",
                "availability lag unit is unsupported",
            ))
        }
    };
    value
        .checked_mul(multiplier)
        .map(|lag_ns| {
            if bar_close {
                ReferenceAvailability::SourceBarClosePlusLag(lag_ns)
            } else {
                ReferenceAvailability::SourceSessionClosePlusLag(lag_ns)
            }
        })
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_availability_invalid",
                "availability lag overflows nanoseconds",
            )
        })
}

fn session_close_ns(date: NaiveDate, calendar: &str, manifest: &Value) -> IngressResult<i64> {
    let windows = manifest
        .pointer("/request_identity/session_windows")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_metadata_missing",
                "session_windows metadata is required for session-aligned rows",
            )
        })?;
    let label = date.to_string();
    let window = windows
        .iter()
        .find(|window| window.get("session_label").and_then(Value::as_str) == Some(label.as_str()))
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_missing",
                format!("session {label} is not present in supplied calendar {calendar}"),
            )
        })?;
    let close = window
        .get("close_timestamp")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_calendar_session_invalid",
                format!("session {label} has no close timestamp"),
            )
        })
        .and_then(|value| {
            DateTime::parse_from_rfc3339(value)
                .ok()
                .and_then(|timestamp| timestamp.timestamp_nanos_opt())
                .ok_or_else(|| {
                    PythonConnectorIngressError::new(
                        "python_connector_calendar_session_invalid",
                        format!("session {label} close timestamp is invalid"),
                    )
                })
        })?;
    Ok(close)
}

fn strings(batch: &RecordBatch, index: usize) -> IngressResult<&StringArray> {
    batch.column(index).as_any().downcast_ref().ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_physical_schema_mismatch",
            "expected Utf8 array",
        )
    })
}

fn uint64s(batch: &RecordBatch, index: usize) -> IngressResult<&UInt64Array> {
    batch.column(index).as_any().downcast_ref().ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_physical_schema_mismatch",
            "expected UInt64 array",
        )
    })
}

fn floats(batch: &RecordBatch, index: usize) -> IngressResult<&Float64Array> {
    batch.column(index).as_any().downcast_ref().ok_or_else(|| {
        PythonConnectorIngressError::new(
            "python_connector_physical_schema_mismatch",
            "expected Float64 array",
        )
    })
}

fn contained_existing_file(root: &Path, relative: &str) -> IngressResult<PathBuf> {
    let relative_path = Path::new(relative);
    if relative_path.is_absolute()
        || relative_path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(PythonConnectorIngressError::new(
            "python_connector_scratch_path_invalid",
            "scratch path must contain normal relative components only",
        ));
    }
    let mut current = root.to_path_buf();
    for component in relative_path.components() {
        let Component::Normal(name) = component else {
            unreachable!()
        };
        current.push(name);
        let metadata = fs::symlink_metadata(&current).map_err(|error| {
            PythonConnectorIngressError::new(
                "python_connector_scratch_path_invalid",
                format!("scratch component is unavailable: {error}"),
            )
        })?;
        if metadata.file_type().is_symlink() || is_reparse(&metadata) {
            return Err(PythonConnectorIngressError::new(
                "python_connector_scratch_symlink_forbidden",
                "scratch path contains a symlink or reparse point",
            ));
        }
    }
    if !current.is_file() {
        return Err(PythonConnectorIngressError::new(
            "python_connector_scratch_path_invalid",
            "scratch target is not a regular file",
        ));
    }
    Ok(current)
}

fn remove_owned_tree(owner_root: &Path, scratch_root: &Path) -> IngressResult<()> {
    if owner_root == scratch_root || !owner_root.starts_with(scratch_root) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_scratch_cleanup_refused",
            "owned cleanup target is outside the scratch root",
        ));
    }
    validate_tree_no_links(owner_root)?;
    fs::remove_dir_all(owner_root).map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_scratch_cleanup_failed",
            format!("owned scratch cleanup failed: {error}"),
        )
    })
}

fn validate_tree_no_links(path: &Path) -> IngressResult<()> {
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_scratch_cleanup_failed",
            error.to_string(),
        )
    })?;
    if metadata.file_type().is_symlink() || is_reparse(&metadata) {
        return Err(PythonConnectorIngressError::new(
            "python_connector_scratch_symlink_forbidden",
            "owned scratch contains a symlink or reparse point",
        ));
    }
    if metadata.is_dir() {
        for entry in fs::read_dir(path).map_err(|error| {
            PythonConnectorIngressError::new(
                "python_connector_scratch_cleanup_failed",
                error.to_string(),
            )
        })? {
            validate_tree_no_links(
                &entry
                    .map_err(|error| {
                        PythonConnectorIngressError::new(
                            "python_connector_scratch_cleanup_failed",
                            error.to_string(),
                        )
                    })?
                    .path(),
            )?;
        }
    }
    Ok(())
}

#[cfg(windows)]
fn is_reparse(metadata: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    metadata.file_attributes() & 0x400 != 0
}

#[cfg(not(windows))]
fn is_reparse(_: &fs::Metadata) -> bool {
    false
}

fn read_bounded(path: &Path, limit: usize) -> IngressResult<Vec<u8>> {
    let metadata = path.metadata().map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_transport_unavailable",
            error.to_string(),
        )
    })?;
    if metadata.len() > limit as u64 {
        return Err(resource_error("manifest exceeds its byte ceiling"));
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    File::open(path)
        .and_then(|mut file| file.read_to_end(&mut bytes))
        .map_err(|error| {
            PythonConnectorIngressError::new(
                "python_connector_transport_unavailable",
                error.to_string(),
            )
        })?;
    Ok(bytes)
}

fn hash_file(path: &Path) -> IngressResult<String> {
    let mut hasher = Sha256::new();
    let mut file = File::open(path).map_err(|error| {
        PythonConnectorIngressError::new(
            "python_connector_transport_unavailable",
            error.to_string(),
        )
    })?;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).map_err(|error| {
            PythonConnectorIngressError::new(
                "python_connector_transport_unavailable",
                error.to_string(),
            )
        })?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn transport_schema_value(schema: &Schema) -> Value {
    Value::Array(
        schema
            .fields()
            .iter()
            .map(|field| {
                json!({
                    "name": field.name(),
                    "arrow_type": match field.data_type() {
                        DataType::Utf8 => "utf8",
                        DataType::UInt64 => "uint64",
                        DataType::Float64 => "float64",
                        _ => "unsupported",
                    },
                    "nullable": field.is_nullable()
                })
            })
            .collect(),
    )
}

fn canonical_schema_value(schema: &Schema) -> Value {
    Value::Array(
        schema
            .fields()
            .iter()
            .map(|field: &std::sync::Arc<Field>| {
                json!({
                    "name": field.name(),
                    "arrow_type": format!("{:?}", field.data_type()),
                    "nullable": field.is_nullable()
                })
            })
            .collect(),
    )
}

fn text<'a>(value: &'a Value, field: &str) -> IngressResult<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_request_invalid",
                format!("{field} is required"),
            )
        })
}

fn text_at<'a>(value: &'a Value, path: &[&str]) -> IngressResult<&'a str> {
    let mut current = value;
    for field in path {
        current = current.get(*field).ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_manifest_invalid",
                format!("{} is required", path.join(".")),
            )
        })?;
    }
    current
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| {
            PythonConnectorIngressError::new(
                "python_connector_manifest_invalid",
                format!("{} must be non-empty text", path.join(".")),
            )
        })
}

fn lower_hash(value: &Value, field: &str) -> IngressResult<String> {
    let hash = text(value, field)?;
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(PythonConnectorIngressError::new(
            "python_connector_request_invalid",
            format!("{field} must be a lowercase SHA-256 hash"),
        ));
    }
    Ok(hash.to_string())
}

fn is_plain_name(value: &str) -> bool {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains('/')
        || value.contains('\\')
        || value.contains(':')
        || value.contains('\0')
        || value.contains("..")
    {
        return false;
    }
    let path = Path::new(value);
    !path.is_absolute()
        && path.components().count() == 1
        && matches!(path.components().next(), Some(Component::Normal(_)))
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn format_ns(ns: i64) -> String {
    DateTime::<Utc>::from_timestamp(
        ns.div_euclid(1_000_000_000),
        ns.rem_euclid(1_000_000_000) as u32,
    )
    .expect("validated timestamp")
    .to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn publish_error(message: impl Into<String>) -> PythonConnectorIngressError {
    PythonConnectorIngressError::new("python_connector_publish_failed", message)
}

fn resource_error(message: impl Into<String>) -> PythonConnectorIngressError {
    PythonConnectorIngressError::new("python_connector_resource_limit_exceeded", message)
}

#[cfg(test)]
mod wave2a_tests {
    use super::*;
    use arrow_ipc::writer::StreamWriter;
    use std::sync::Arc;

    #[test]
    fn h10_parse_request_rejects_path_traversal_expected_request_id() {
        let base_req = |req_id: &str| {
            json!({
                "schema_version": REQUEST_SCHEMA,
                "resource_limits": {
                    "batch_rows": FILE_INGRESS_MAX_BATCH_ROWS,
                    "rust_live_bytes": FILE_INGRESS_MAX_DECODED_BATCH_BYTES
                },
                "cancellation": {
                    "checkpoint": "between_batches_and_source_units",
                    "token_id": "tok-1"
                },
                "expected_canonical_source_id": "src-1",
                "destination_name": "out.parquet",
                "ownership_token": "a".repeat(32),
                "transport_manifest": "run/manifest.json",
                "expected_provider_id": "yfinance",
                "expected_connector_id": "yfinance_python_v1",
                "expected_stream_role": "execution",
                "expected_request_id": req_id,
                "expected_transport_content_hash": "a".repeat(64),
                "expected_manifest_content_hash": "b".repeat(64),
                "scratch_root": "/tmp/scratch",
                "output_root": "/tmp/out"
            })
        };
        assert!(parse_request(&base_req("req_001")).is_ok());
        for bad in ["../escape", "a/b", "a\\b", "C:evil", "..", ""] {
            assert!(
                parse_request(&base_req(bad)).is_err(),
                "expected_request_id {bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn h10_validate_coverage_label_handles_short_and_non_ascii_dates_without_panic() {
        let mut window = serde_json::Map::new();
        window.insert("start".to_string(), json!("2024-1-1"));
        window.insert("end_exclusive".to_string(), json!("2024-1-5"));
        assert!(validate_coverage_label("2024-01-02", &window).is_err());

        window.insert("start".to_string(), json!("日本語日期"));
        window.insert("end_exclusive".to_string(), json!("2024-01-10"));
        assert!(validate_coverage_label("2024-01-02", &window).is_err());

        window.insert("start".to_string(), json!("2024-01-01T00:00:00Z"));
        window.insert("end_exclusive".to_string(), json!("2024-01-10T00:00:00Z"));
        assert!(validate_coverage_label("2024-01-02", &window).is_ok());
    }

    #[test]
    fn h10_incremental_memory_cap_rejects_oversized_batch_before_full_accumulation() {
        // Construct a single Arrow IPC batch whose StringArray exceeds 64MiB
        // (via wide string rows) and verify run_python_connector_ingress
        // rejects it immediately during streaming ingestion.
        let tmp = tempfile::tempdir().unwrap();
        let scratch_root = tmp.path().join("scratch");
        let owner_dir = scratch_root.join("owned");
        let output_root = tmp.path().join("out");
        fs::create_dir_all(&owner_dir).unwrap();
        fs::create_dir_all(&output_root).unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("source_unit_id", DataType::Utf8, false),
            Field::new("source_unit_ordinal", DataType::UInt64, false),
            Field::new("feature_id", DataType::Utf8, false),
            Field::new("symbol", DataType::Utf8, false),
            Field::new("native_event_key", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
            Field::new("availability_evidence", DataType::Utf8, false),
            Field::new("native_row_ordinal", DataType::UInt64, false),
        ]));
        // 40 rows x 1 MiB string = 40 MiB per batch; 2 batches = 80 MiB > 64 MiB ceiling!
        let big_unit = "u".repeat(1024 * 1024);
        let make_batch = |start_idx: u64| {
            let n = 40usize;
            let unit_ids: Vec<&str> = vec![big_unit.as_str(); n];
            let units: Vec<u64> = (start_idx..start_idx + n as u64).collect();
            let features = vec!["f1"; n];
            let symbols = vec!["SYM"; n];
            let keys: Vec<String> = (0..n)
                .map(|i| {
                    let secs = 1_704_067_200 + (start_idx as i64 + i as i64) * 60;
                    DateTime::<Utc>::from_timestamp(secs, 0)
                        .unwrap()
                        .to_rfc3339_opts(SecondsFormat::Secs, true)
                })
                .collect();
            let values = vec![1.0; n];
            let evidence = vec!["source_bar_close"; n];
            let ordinals: Vec<u64> = (start_idx..start_idx + n as u64).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(unit_ids)),
                    Arc::new(UInt64Array::from(units)),
                    Arc::new(StringArray::from(features)),
                    Arc::new(StringArray::from(symbols)),
                    Arc::new(StringArray::from(keys)),
                    Arc::new(Float64Array::from(values)),
                    Arc::new(StringArray::from(evidence)),
                    Arc::new(UInt64Array::from(ordinals)),
                ],
            )
            .unwrap()
        };
        let transport_path = owner_dir.join("transport.arrows");
        {
            let file = File::create(&transport_path).unwrap();
            let mut writer = StreamWriter::try_new(file, &schema).unwrap();
            writer.write(&make_batch(1)).unwrap();
            writer.write(&make_batch(41)).unwrap();
            writer.finish().unwrap();
        }
        let transport_hash = hash_file(&transport_path).unwrap();
        let token = "t".repeat(32);
        let physical_schema = transport_schema_value(&schema);
        let schema_hash = sha256(&serde_jcs::to_vec(&physical_schema).unwrap());
        let manifest = json!({
            "schema_version": "python_connector_transport.v1",
            "contract_id": "lo2cin4bt.python_connector_transport.v1",
            "trust_state": "untrusted_python_transport",
            "transport": "arrow_ipc_stream",
            "provider_id": "yfinance",
            "connector_id": "yfinance_python_v1",
            "stream_role": "reference",
            "transport_content_hash": transport_hash,
            "scratch": {
                "ownership_token_hash": sha256(token.as_bytes()),
                "contained_relative_path": "owned/transport.arrows",
                "manifest_schema_hash": schema_hash
            },
            "native_payload": {
                "physical_schema": physical_schema
            },
            "request_identity": {
                "request_id": "req_mem_cap",
                "source_calendar_id": "CRYPTO_24_7",
                "native_timezone": "UTC",
                "window": {
                    "start": "2024-01-01T00:00:00Z",
                    "end_exclusive": "2024-01-03T00:00:00Z"
                },
                "session_windows": [{
                    "session_label": "2024-01-01",
                    "open_timestamp": "2024-01-01T00:00:00Z",
                    "close_timestamp": "2024-01-02T00:00:00Z"
                }],
                "availability_assumption": {
                    "model": "source_bar_close_plus_lag",
                    "lag_semantics": "elapsed_after_source_bar_close",
                    "lag": {"value": 0, "unit": "second"}
                }
            }
        });
        let manifest_path = owner_dir.join("manifest.json");
        let manifest_bytes = serde_json::to_vec(&manifest).unwrap();
        fs::write(&manifest_path, &manifest_bytes).unwrap();
        let manifest_hash = sha256(&manifest_bytes);

        let mut observed_batches = 0usize;
        let err = run_python_connector_ingress_with_observer(
            json!({
                "schema_version": REQUEST_SCHEMA,
                "resource_limits": {
                    "batch_rows": FILE_INGRESS_MAX_BATCH_ROWS,
                    "rust_live_bytes": FILE_INGRESS_MAX_DECODED_BATCH_BYTES
                },
                "cancellation": {
                    "checkpoint": "between_batches_and_source_units",
                    "token_id": "tok-1"
                },
                "expected_canonical_source_id": "src-1",
                "destination_name": "out.parquet",
                "ownership_token": token,
                "transport_manifest": "owned/manifest.json",
                "expected_provider_id": "yfinance",
                "expected_connector_id": "yfinance_python_v1",
                "expected_stream_role": "reference",
                "expected_request_id": "req_mem_cap",
                "expected_transport_content_hash": transport_hash,
                "expected_manifest_content_hash": manifest_hash,
                "scratch_root": scratch_root.to_string_lossy(),
                "output_root": output_root.to_string_lossy()
            }),
            |_| observed_batches += 1,
        )
        .unwrap_err();
        assert_eq!(err.code(), "python_connector_resource_limit_exceeded");
        // Rejected on batch 1 (immediately on accumulation exceeding 64MiB) before batch 2 completes!
        assert!(observed_batches <= 1);
    }

    #[test]
    fn m9_decode_reference_batch_orders_by_utc_epoch_nanos() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_unit_id", DataType::Utf8, false),
            Field::new("source_unit_ordinal", DataType::UInt64, false),
            Field::new("feature_id", DataType::Utf8, false),
            Field::new("symbol", DataType::Utf8, false),
            Field::new("native_event_key", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
            Field::new("availability_evidence", DataType::Utf8, false),
            Field::new("native_row_ordinal", DataType::UInt64, false),
        ]));
        // 10:00+02:00 (08:00Z) < 09:00:00Z < 09:00:00.5Z (all strictly ascending in UTC nanos,
        // even though lexicographically "10:00+02:00" > "09:00:00Z" and "09:00:00.5Z" < "09:00:00Z"!)
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["u1", "u1", "u1"])),
                Arc::new(UInt64Array::from(vec![1, 1, 1])),
                Arc::new(StringArray::from(vec!["f1", "f1", "f1"])),
                Arc::new(StringArray::from(vec!["SYM", "SYM", "SYM"])),
                Arc::new(StringArray::from(vec![
                    "2024-01-02T10:00:00+02:00",
                    "2024-01-02T09:00:00Z",
                    "2024-01-02T09:00:00.5Z",
                ])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
                Arc::new(StringArray::from(vec![
                    "source_bar_close",
                    "source_bar_close",
                    "source_bar_close",
                ])),
                Arc::new(UInt64Array::from(vec![1, 2, 3])),
            ],
        )
        .unwrap();
        let manifest = json!({"request_identity": {"session_windows": []}});
        let mut previous = BTreeMap::new();
        let mut rows = Vec::new();
        decode_reference_batch(
            &batch,
            "CRYPTO_24_7",
            &manifest,
            ReferenceAvailability::SourceBarClosePlusLag(0),
            &mut previous,
            &mut rows,
        )
        .unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows[0].event_ns < rows[1].event_ns && rows[1].event_ns < rows[2].event_ns);
    }
}
