use arrow_array::RecordBatch;
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use csv::{Reader, ReaderBuilder, StringRecord};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::Builder as TempDirBuilder;
use thiserror::Error;

use crate::engine_request::parse_external_feature_max_age_ns;
use crate::file_market_data_ingress::{
    execution_logical_fields as shared_execution_logical_fields,
    execution_record_batch as shared_execution_record_batch,
    execution_schema as shared_execution_schema,
    reference_logical_fields as shared_reference_logical_fields,
    reference_record_batch as shared_reference_record_batch,
    reference_schema as shared_reference_schema, CanonicalExecutionRow as ExecutionRow,
    CanonicalReferenceRow as ReferenceRow,
};
use crate::market_data_kernel::{
    logical_record_batch_hash, ExecutionTimeResolver, LogicalField, SessionWindowAuthorityInput,
};

const CSV_CONNECTOR_ID: &str = "csv_rust_v1";
const CSV_REQUEST_SCHEMA: &str = "csv_market_data_ingress_request.v1";
const CSV_RESULT_SCHEMA: &str = "csv_market_data_ingress_result.v1";
const INGRESS_SCHEMA: &str = "market_data_ingress_batch.v1";
const INGRESS_CONTRACT: &str = "lo2cin4bt.market_data_ingress_batch.v1";
const MAX_BATCH_ROWS: usize = 8_192;
const MAX_DECODED_BATCH_BYTES: usize = 64 * 1024 * 1024;
const EXECUTION_COLUMNS: [&str; 11] = [
    "source_row_id",
    "execution_stream_id",
    "symbol",
    "session_label",
    "event_timestamp",
    "available_timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
];
const REFERENCE_COLUMNS: [&str; 7] = [
    "feature_id",
    "symbol",
    "value",
    "event_timestamp",
    "available_timestamp",
    "source_session_label",
    "source_row_id",
];

#[derive(Debug, Error)]
#[error("{code}: {message}")]
pub struct CsvMarketDataIngressError {
    pub code: &'static str,
    pub message: String,
}

impl CsvMarketDataIngressError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

type CsvResult<T> = Result<T, CsvMarketDataIngressError>;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvSourceIdentity {
    pub source_id: String,
    pub provider_id: String,
    pub connector_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CsvFieldPath {
    pub path: String,
    pub format: String,
    pub time_column: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvCancellation {
    pub token_id: String,
    pub checkpoint: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvReferenceColumns {
    pub event_timestamp: String,
    pub available_timestamp: String,
    pub symbol: String,
    pub value: String,
    pub source_session_label: String,
    pub source_row_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvAvailabilityIdentity {
    pub model: String,
    pub lag: String,
    pub lag_semantics: String,
    pub identity_component: String,
    pub event_time_field: String,
    pub available_time_field: String,
    pub max_age: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CsvReferenceSpec {
    pub feature_id: String,
    pub source_calendar_id: String,
    pub timezone: String,
    pub columns: CsvReferenceColumns,
    pub availability_identity: CsvAvailabilityIdentity,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvReferenceWindow {
    pub start: String,
    pub end_exclusive: String,
    pub boundary: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CsvMarketDataIngressInput {
    pub schema_version: String,
    pub connector_id: String,
    pub stream_role: String,
    pub mode: String,
    pub source_identity: CsvSourceIdentity,
    #[serde(default)]
    pub symbols: Vec<String>,
    #[serde(default)]
    pub field_paths: BTreeMap<String, CsvFieldPath>,
    #[serde(default)]
    pub execution_stream: Value,
    #[serde(default)]
    pub session_model: Value,
    #[serde(default)]
    pub session_window_authority: Option<SessionWindowAuthorityInput>,
    #[serde(default)]
    pub source_path: Option<String>,
    #[serde(default)]
    pub reference: Option<CsvReferenceSpec>,
    #[serde(default)]
    pub window: Option<CsvReferenceWindow>,
    pub ingress_path: String,
    pub batch_rows: usize,
    pub max_decoded_batch_bytes: usize,
    pub cancellation: CsvCancellation,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvTimeRange {
    pub basis: String,
    pub timestamp_resolution: String,
    pub end_exclusive_rule: String,
    pub start: String,
    pub end_exclusive: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvIngressPayload {
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub feature_id: Option<String>,
    pub columns: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvReferenceSourceMetadata {
    pub kind: String,
    pub path: String,
    pub event_time_column: String,
    pub available_time_column: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvReferenceMetadata {
    pub source: CsvReferenceSourceMetadata,
    pub source_calendar_id: String,
    pub timezone: String,
    pub columns: CsvReferenceColumns,
    pub availability_identity: CsvAvailabilityIdentity,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvIngressProgress {
    pub rows_completed_semantics: String,
    pub rows_completed: usize,
    pub pages_completed: usize,
    pub source_unit_kind: String,
    pub source_unit_id: String,
    pub source_unit_ordinal: usize,
    pub through_timestamp: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CsvIngressBatch {
    pub schema_version: String,
    pub contract_id: String,
    pub batch_id: String,
    pub source_id: String,
    pub stream_role: String,
    pub provider_id: String,
    pub connector_id: String,
    pub transport: String,
    pub sequence: usize,
    pub row_count: usize,
    pub time_range: CsvTimeRange,
    pub payload: CsvIngressPayload,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_metadata: Option<CsvReferenceMetadata>,
    pub source_hash: String,
    pub progress: CsvIngressProgress,
    pub cancellation: CsvCancellation,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CsvMarketDataIngressResult {
    pub schema_version: String,
    pub connector_id: String,
    pub transport: String,
    pub output_contract: String,
    pub ingress_path: String,
    pub ingress_artifact_hash: String,
    pub source_hash: String,
    pub row_count: usize,
    pub batch_count: usize,
    pub peak_batch_rows: usize,
    pub peak_decoded_batch_bytes: usize,
    pub batches: Vec<CsvIngressBatch>,
    pub execution_stream: Value,
    pub session_model: Value,
}

struct WideSource {
    field: String,
    reader: Reader<File>,
}

pub fn run_csv_market_data_ingress(
    input: CsvMarketDataIngressInput,
) -> CsvResult<CsvMarketDataIngressResult> {
    run_csv_market_data_ingress_with_checkpoint(input, |_| false)
}

pub fn run_csv_market_data_ingress_with_checkpoint<F>(
    input: CsvMarketDataIngressInput,
    mut canceled: F,
) -> CsvResult<CsvMarketDataIngressResult>
where
    F: FnMut(&CsvIngressProgress) -> bool,
{
    validate_common_request(&input)?;
    match (input.stream_role.as_str(), input.mode.as_str()) {
        ("execution", "wide_ohlcv") => run_execution(input, &mut canceled),
        ("reference", "reference_table") => run_reference(input, &mut canceled),
        _ => Err(CsvMarketDataIngressError::new(
            "csv_mode_invalid",
            "stream_role and mode do not name a supported CSV ingress",
        )),
    }
}

fn validate_common_request(input: &CsvMarketDataIngressInput) -> CsvResult<()> {
    if input.schema_version != CSV_REQUEST_SCHEMA
        || input.connector_id != CSV_CONNECTOR_ID
        || input.source_identity.connector_id != CSV_CONNECTOR_ID
    {
        return Err(CsvMarketDataIngressError::new(
            "csv_request_contract_invalid",
            "CSV request identity does not match csv_rust_v1",
        ));
    }
    if input.batch_rows == 0 || input.batch_rows > MAX_BATCH_ROWS {
        return Err(CsvMarketDataIngressError::new(
            "csv_batch_rows_limit_exceeded",
            format!("batch_rows must be between 1 and {MAX_BATCH_ROWS}"),
        ));
    }
    if input.max_decoded_batch_bytes != MAX_DECODED_BATCH_BYTES {
        return Err(CsvMarketDataIngressError::new(
            "csv_decoded_batch_limit_invalid",
            format!(
                "max_decoded_batch_bytes must equal the server ceiling {MAX_DECODED_BATCH_BYTES}"
            ),
        ));
    }
    if input.cancellation.token_id.trim().is_empty()
        || input.cancellation.checkpoint != "between_batches"
    {
        return Err(CsvMarketDataIngressError::new(
            "csv_cancellation_contract_invalid",
            "CSV cancellation requires a token and between_batches checkpoint",
        ));
    }
    let output = Path::new(&input.ingress_path);
    if output.exists() {
        return Err(CsvMarketDataIngressError::new(
            "csv_ingress_target_exists",
            "ingress_path already exists",
        ));
    }
    if output.file_name().is_none() {
        return Err(CsvMarketDataIngressError::new(
            "csv_ingress_path_invalid",
            "ingress_path must name a file",
        ));
    }
    Ok(())
}

fn run_execution<F>(
    input: CsvMarketDataIngressInput,
    canceled: &mut F,
) -> CsvResult<CsvMarketDataIngressResult>
where
    F: FnMut(&CsvIngressProgress) -> bool,
{
    let expected_fields = ["close", "high", "low", "open", "volume"]
        .into_iter()
        .map(str::to_string)
        .collect::<BTreeSet<_>>();
    if input.field_paths.keys().cloned().collect::<BTreeSet<_>>() != expected_fields
        || input.symbols.is_empty()
        || input.symbols.iter().any(|symbol| symbol.trim().is_empty())
    {
        return Err(CsvMarketDataIngressError::new(
            "csv_field_manifest_invalid",
            "wide_ohlcv requires exactly open, high, low, close and volume plus symbols",
        ));
    }
    if input
        .field_paths
        .values()
        .any(|source| source.format != "csv")
    {
        return Err(CsvMarketDataIngressError::new(
            "csv_mixed_source_format",
            "wide_ohlcv field_paths must all use format=csv",
        ));
    }
    preflight_source_files(
        input
            .field_paths
            .values()
            .map(|source| source.path.as_str()),
    )?;
    let source_hash = hash_execution_sources(&input)?;
    let mut sources = open_wide_sources(&input)?;
    let row_key_kind = required_text(&input.execution_stream, "row_key_kind")?;
    let stream_id = required_text(&input.execution_stream, "stream_id")?.to_string();
    let session_window_authority = input.session_window_authority.as_ref().ok_or_else(|| {
        CsvMarketDataIngressError::new(
            "csv_session_window_authority_missing",
            "execution CSV ingress requires versioned session-window authority",
        )
    })?;
    let time_resolver = ExecutionTimeResolver::new(
        &input.execution_stream,
        &input.session_model,
        session_window_authority,
    )
    .map_err(|error| CsvMarketDataIngressError::new("csv_execution_time_invalid", error))?;
    let output = PathBuf::from(&input.ingress_path);
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| {
        CsvMarketDataIngressError::new("csv_ingress_path_invalid", error.to_string())
    })?;
    let scratch = TempDirBuilder::new()
        .prefix(".csv-rust-ingress-")
        .tempdir_in(parent)
        .map_err(|error| {
            CsvMarketDataIngressError::new("csv_scratch_create_failed", error.to_string())
        })?;
    let staged = scratch.path().join("ingress.parquet");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| {
            CsvMarketDataIngressError::new("csv_scratch_create_failed", error.to_string())
        })?;
    let schema = execution_schema();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(input.batch_rows))
        .set_max_row_group_bytes(Some(MAX_DECODED_BATCH_BYTES))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error.to_string()))?;
    let mut pending = Vec::with_capacity(input.batch_rows);
    let mut pending_decoded_bytes = 0usize;
    let mut peak_decoded_batch_bytes = 0usize;
    let mut peak_batch_rows = 0usize;
    let mut batches = Vec::new();
    let mut rows_completed = 0usize;
    let mut previous_key_ns: Option<i64> = None;
    let mut source_row_ordinal = 0usize;

    loop {
        let records = read_synchronized_records(&mut sources)?;
        let Some(records) = records else { break };
        let row_decoded_bytes = records
            .iter()
            .flat_map(|record| record.iter())
            .try_fold(0usize, |total, value| total.checked_add(value.len()))
            .ok_or_else(|| {
                CsvMarketDataIngressError::new(
                    "csv_decoded_batch_limit_exceeded",
                    "decoded CSV byte accounting overflow",
                )
            })?;
        if row_decoded_bytes > MAX_DECODED_BATCH_BYTES {
            return Err(CsvMarketDataIngressError::new(
                "csv_decoded_batch_limit_exceeded",
                "one synchronized CSV source row exceeds 64MiB",
            ));
        }
        let row_key = records[0].get(0).unwrap_or_default().to_string();
        if row_key.trim().is_empty() {
            return Err(CsvMarketDataIngressError::new(
                "csv_row_key_invalid",
                "CSV row key is empty",
            ));
        }
        for record in &records[1..] {
            if record.get(0) != Some(row_key.as_str()) {
                return Err(CsvMarketDataIngressError::new(
                    "csv_row_key_mismatch",
                    "wide OHLCV source row keys diverge",
                ));
            }
        }
        let (raw_session_label, raw_event_ns) = parse_execution_row_key(row_key_kind, &row_key)?;
        validate_row_key_order_ns(previous_key_ns, raw_event_ns)?;
        let resolved_time = time_resolver
            .resolve(&raw_session_label, raw_event_ns)
            .map_err(|error| CsvMarketDataIngressError::new("csv_execution_time_invalid", error))?;
        previous_key_ns = Some(raw_event_ns);
        source_row_ordinal += 1;

        if !pending.is_empty()
            && (pending.len() + input.symbols.len() > input.batch_rows
                || pending_decoded_bytes + row_decoded_bytes > MAX_DECODED_BATCH_BYTES)
        {
            flush_execution_batch(
                &mut writer,
                &mut pending,
                &input,
                &source_hash,
                &mut batches,
                &mut rows_completed,
                &mut peak_batch_rows,
                &mut peak_decoded_batch_bytes,
                pending_decoded_bytes,
                canceled,
            )?;
            pending_decoded_bytes = 0;
        }
        pending_decoded_bytes = pending_decoded_bytes
            .checked_add(row_decoded_bytes)
            .ok_or_else(|| {
                CsvMarketDataIngressError::new(
                    "csv_decoded_batch_limit_exceeded",
                    "decoded CSV byte accounting overflow",
                )
            })?;
        for (symbol_index, symbol) in input.symbols.iter().enumerate() {
            let values = field_values(&sources, &records, symbol_index + 1)?;
            let volume = parse_volume(values[4])?;
            pending.push(ExecutionRow {
                source_row_id: format!(
                    "{}:{source_row_ordinal}:{}",
                    input.source_identity.source_id, symbol
                ),
                stream_id: stream_id.clone(),
                symbol: symbol.clone(),
                session_label: resolved_time.session_label.clone(),
                event_ns: resolved_time.event_ns,
                available_ns: resolved_time.available_ns,
                open: values[0],
                high: values[1],
                low: values[2],
                close: values[3],
                volume,
            });
            if pending.len() == input.batch_rows {
                flush_execution_batch(
                    &mut writer,
                    &mut pending,
                    &input,
                    &source_hash,
                    &mut batches,
                    &mut rows_completed,
                    &mut peak_batch_rows,
                    &mut peak_decoded_batch_bytes,
                    pending_decoded_bytes,
                    canceled,
                )?;
                pending_decoded_bytes = 0;
            }
        }
    }
    if source_row_ordinal == 0 {
        return Err(CsvMarketDataIngressError::new(
            "csv_missing_data",
            "wide OHLCV sources contain no data rows",
        ));
    }
    if !pending.is_empty() {
        flush_execution_batch(
            &mut writer,
            &mut pending,
            &input,
            &source_hash,
            &mut batches,
            &mut rows_completed,
            &mut peak_batch_rows,
            &mut peak_decoded_batch_bytes,
            pending_decoded_bytes,
            canceled,
        )?;
    }
    writer
        .finish()
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error.to_string()))?;
    publish_staged(&staged, &output)?;
    finalize_result(
        input,
        source_hash,
        rows_completed,
        peak_batch_rows,
        peak_decoded_batch_bytes,
        batches,
    )
}

fn run_reference<F>(
    input: CsvMarketDataIngressInput,
    canceled: &mut F,
) -> CsvResult<CsvMarketDataIngressResult>
where
    F: FnMut(&CsvIngressProgress) -> bool,
{
    let source_path = input.source_path.as_deref().ok_or_else(|| {
        CsvMarketDataIngressError::new("csv_reference_contract_invalid", "source_path is required")
    })?;
    let reference = input.reference.as_ref().ok_or_else(|| {
        CsvMarketDataIngressError::new("csv_reference_contract_invalid", "reference is required")
    })?;
    if reference.availability_identity.model != "explicit_column"
        || reference.availability_identity.event_time_field != "event_timestamp"
        || reference.availability_identity.available_time_field != "available_timestamp"
    {
        return Err(CsvMarketDataIngressError::new(
            "csv_reference_contract_invalid",
            "reference availability identity must be explicit and canonical",
        ));
    }
    parse_external_feature_max_age_ns(&reference.availability_identity.max_age).map_err(
        |code| {
            CsvMarketDataIngressError::new(
                code,
                "reference availability max_age is outside the supported duration domain",
            )
        },
    )?;
    preflight_source_files(std::iter::once(source_path))?;
    let source_hash = hash_files([("reference", source_path)])?;
    let mut reader = ReaderBuilder::new()
        .flexible(false)
        .from_path(source_path)
        .map_err(|error| CsvMarketDataIngressError::new("csv_parse_failed", error.to_string()))?;
    let headers = reader
        .headers()
        .map_err(|error| CsvMarketDataIngressError::new("csv_parse_failed", error.to_string()))?
        .clone();
    let columns = &reference.columns;
    let event_index = reference_header_index(&headers, &columns.event_timestamp)?;
    let available_index = reference_header_index(&headers, &columns.available_timestamp)?;
    let symbol_index = if columns.symbol == "__feature_id__" {
        None
    } else {
        Some(reference_header_index(&headers, &columns.symbol)?)
    };
    let value_index = reference_header_index(&headers, &columns.value)?;
    let session_index = if columns.source_session_label == "__event_date__" {
        None
    } else {
        Some(reference_header_index(
            &headers,
            &columns.source_session_label,
        )?)
    };
    let row_id_index = if columns.source_row_id == "__row_ordinal__" {
        None
    } else {
        Some(reference_header_index(&headers, &columns.source_row_id)?)
    };
    let source_window = input
        .window
        .as_ref()
        .map(|window| {
            if window.boundary != "left_closed_right_open" {
                return Err(CsvMarketDataIngressError::new(
                    "csv_reference_contract_invalid",
                    "reference window boundary must be left_closed_right_open",
                ));
            }
            let start = parse_reference_timestamp(&window.start)?;
            let end = parse_reference_timestamp(&window.end_exclusive)?;
            if start >= end {
                return Err(CsvMarketDataIngressError::new(
                    "csv_reference_contract_invalid",
                    "reference window must be ordered",
                ));
            }
            Ok((start, end))
        })
        .transpose()?;

    let output = PathBuf::from(&input.ingress_path);
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| {
        CsvMarketDataIngressError::new("csv_ingress_path_invalid", error.to_string())
    })?;
    let scratch = TempDirBuilder::new()
        .prefix(".csv-rust-ingress-")
        .tempdir_in(parent)
        .map_err(|error| {
            CsvMarketDataIngressError::new("csv_scratch_create_failed", error.to_string())
        })?;
    let staged = scratch.path().join("ingress.parquet");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| {
            CsvMarketDataIngressError::new("csv_scratch_create_failed", error.to_string())
        })?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(input.batch_rows))
        .set_max_row_group_bytes(Some(MAX_DECODED_BATCH_BYTES))
        .build();
    let mut writer = ArrowWriter::try_new(file, reference_schema(), Some(properties))
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error.to_string()))?;
    let mut pending = Vec::with_capacity(input.batch_rows);
    let mut pending_decoded_bytes = 0usize;
    let mut peak_decoded_batch_bytes = 0usize;
    let mut peak_batch_rows = 0usize;
    let mut rows_completed = 0usize;
    let mut batches = Vec::new();
    let mut seen_row_ids = BTreeSet::new();
    let mut previous_event: Option<i64> = None;
    for raw in reader.records() {
        let record = raw.map_err(|error| {
            CsvMarketDataIngressError::new("csv_parse_failed", error.to_string())
        })?;
        let decoded_bytes = record
            .iter()
            .try_fold(0usize, |total, value| total.checked_add(value.len()))
            .ok_or_else(|| {
                CsvMarketDataIngressError::new(
                    "csv_decoded_batch_limit_exceeded",
                    "decoded CSV byte accounting overflow",
                )
            })?;
        if decoded_bytes > MAX_DECODED_BATCH_BYTES {
            return Err(CsvMarketDataIngressError::new(
                "csv_decoded_batch_limit_exceeded",
                "one reference CSV row exceeds 64MiB",
            ));
        }
        let raw_event = record_value(&record, event_index)?;
        let event_ns = parse_reference_timestamp(raw_event)?;
        if let Some((start, end)) = source_window {
            if event_ns < start || event_ns >= end {
                continue;
            }
        }
        if !pending.is_empty()
            && (pending.len() == input.batch_rows
                || pending_decoded_bytes.saturating_add(decoded_bytes) > MAX_DECODED_BATCH_BYTES)
        {
            flush_reference_batch(
                &mut writer,
                &mut pending,
                &input,
                reference,
                source_path,
                &source_hash,
                &mut batches,
                &mut rows_completed,
                &mut peak_batch_rows,
                &mut peak_decoded_batch_bytes,
                pending_decoded_bytes,
                canceled,
            )?;
            pending_decoded_bytes = 0;
        }
        pending_decoded_bytes = pending_decoded_bytes
            .checked_add(decoded_bytes)
            .ok_or_else(|| {
                CsvMarketDataIngressError::new(
                    "csv_decoded_batch_limit_exceeded",
                    "decoded CSV byte accounting overflow",
                )
            })?;
        let available_ns = parse_reference_timestamp(record_value(&record, available_index)?)?;
        if available_ns < event_ns {
            return Err(CsvMarketDataIngressError::new(
                "csv_reference_availability_invalid",
                "reference available_timestamp precedes event_timestamp",
            ));
        }
        if previous_event.is_some_and(|previous| event_ns < previous) {
            return Err(CsvMarketDataIngressError::new(
                "csv_out_of_order_row_key",
                "reference event timestamps are out of order",
            ));
        }
        previous_event = Some(event_ns);
        let row_id = row_id_index
            .map(|index| record_value(&record, index).map(str::to_string))
            .transpose()?
            .unwrap_or_else(|| {
                format!(
                    "{}:{}",
                    reference.feature_id,
                    rows_completed + pending.len() + 1
                )
            });
        if !seen_row_ids.insert(row_id.clone()) {
            return Err(CsvMarketDataIngressError::new(
                "csv_duplicate_row_key",
                "reference source_row_id is duplicated",
            ));
        }
        let value = parse_number(record_value(&record, value_index)?, "value")?;
        pending.push(ReferenceRow {
            feature_id: reference.feature_id.clone(),
            symbol: symbol_index
                .map(|index| record_value(&record, index).map(str::to_string))
                .transpose()?
                .unwrap_or_else(|| reference.feature_id.clone()),
            value,
            event_ns,
            available_ns,
            source_session_label: session_index
                .map(|index| record_value(&record, index).map(str::to_string))
                .transpose()?
                .unwrap_or_else(|| raw_event.chars().take(10).collect()),
            source_row_id: row_id,
        });
        if pending.len() == input.batch_rows {
            flush_reference_batch(
                &mut writer,
                &mut pending,
                &input,
                reference,
                source_path,
                &source_hash,
                &mut batches,
                &mut rows_completed,
                &mut peak_batch_rows,
                &mut peak_decoded_batch_bytes,
                pending_decoded_bytes,
                canceled,
            )?;
            pending_decoded_bytes = 0;
        }
    }
    if !pending.is_empty() {
        flush_reference_batch(
            &mut writer,
            &mut pending,
            &input,
            reference,
            source_path,
            &source_hash,
            &mut batches,
            &mut rows_completed,
            &mut peak_batch_rows,
            &mut peak_decoded_batch_bytes,
            pending_decoded_bytes,
            canceled,
        )?;
    }
    if rows_completed == 0 {
        return Err(CsvMarketDataIngressError::new(
            "csv_missing_data",
            "reference CSV contains no data rows",
        ));
    }
    writer
        .finish()
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error.to_string()))?;
    publish_staged(&staged, &output)?;
    finalize_result(
        input,
        source_hash,
        rows_completed,
        peak_batch_rows,
        peak_decoded_batch_bytes,
        batches,
    )
}

fn open_wide_sources(input: &CsvMarketDataIngressInput) -> CsvResult<Vec<WideSource>> {
    let mut sources = Vec::with_capacity(5);
    for field in ["open", "high", "low", "close", "volume"] {
        let source = &input.field_paths[field];
        let mut reader = ReaderBuilder::new()
            .flexible(false)
            .from_path(&source.path)
            .map_err(|error| {
                CsvMarketDataIngressError::new("csv_parse_failed", error.to_string())
            })?;
        let headers = reader
            .headers()
            .map_err(|error| CsvMarketDataIngressError::new("csv_parse_failed", error.to_string()))?
            .clone();
        if headers.get(0) != Some(source.time_column.as_str()) {
            return Err(CsvMarketDataIngressError::new(
                "csv_time_header_mismatch",
                format!("{field} first header does not match time_column"),
            ));
        }
        let actual_symbols = headers.iter().skip(1).collect::<Vec<_>>();
        let expected_symbols = input.symbols.iter().map(String::as_str).collect::<Vec<_>>();
        if actual_symbols != expected_symbols {
            let actual_set = actual_symbols.iter().copied().collect::<BTreeSet<_>>();
            let expected_set = expected_symbols.iter().copied().collect::<BTreeSet<_>>();
            let code = if actual_set == expected_set {
                "csv_symbol_order_mismatch"
            } else {
                "csv_symbol_set_mismatch"
            };
            return Err(CsvMarketDataIngressError::new(
                code,
                format!("{field} symbols do not match the declared order"),
            ));
        }
        sources.push(WideSource {
            field: field.to_string(),
            reader,
        });
    }
    Ok(sources)
}

fn read_synchronized_records(sources: &mut [WideSource]) -> CsvResult<Option<Vec<StringRecord>>> {
    let mut records = Vec::with_capacity(sources.len());
    let mut present = 0usize;
    for source in sources {
        let mut record = StringRecord::new();
        let has_record = source.reader.read_record(&mut record).map_err(|error| {
            CsvMarketDataIngressError::new("csv_parse_failed", error.to_string())
        })?;
        if has_record {
            present += 1;
            records.push(record);
        } else {
            records.push(StringRecord::new());
        }
    }
    if present == 0 {
        Ok(None)
    } else if present != records.len() {
        Err(CsvMarketDataIngressError::new(
            "csv_row_key_mismatch",
            "wide OHLCV source row counts diverge",
        ))
    } else {
        Ok(Some(records))
    }
}

fn field_values(
    sources: &[WideSource],
    records: &[StringRecord],
    column: usize,
) -> CsvResult<[f64; 5]> {
    let mut values = [0.0; 5];
    for (index, (source, record)) in sources.iter().zip(records).enumerate() {
        let value = parse_number(record_value(record, column)?, &source.field)?;
        if index < 4 && value <= 0.0 {
            return Err(CsvMarketDataIngressError::new(
                "csv_numeric_invalid",
                format!("{} price must be positive and finite", source.field),
            ));
        }
        values[index] = value;
    }
    Ok(values)
}

#[allow(clippy::too_many_arguments)]
fn flush_execution_batch<F>(
    writer: &mut ArrowWriter<File>,
    rows: &mut Vec<ExecutionRow>,
    input: &CsvMarketDataIngressInput,
    _source_hash: &str,
    batches: &mut Vec<CsvIngressBatch>,
    rows_completed: &mut usize,
    peak_batch_rows: &mut usize,
    peak_decoded_batch_bytes: &mut usize,
    decoded_bytes: usize,
    canceled: &mut F,
) -> CsvResult<()>
where
    F: FnMut(&CsvIngressProgress) -> bool,
{
    let batch = execution_batch(rows)?;
    let batch_source_hash =
        logical_record_batch_hash(&batch, execution_logical_fields()).map_err(|error| {
            CsvMarketDataIngressError::new("csv_ingress_logical_hash_failed", error)
        })?;
    let batch_memory = batch.get_array_memory_size();
    let actual_decoded = decoded_bytes.max(batch_memory);
    if actual_decoded > MAX_DECODED_BATCH_BYTES {
        return Err(CsvMarketDataIngressError::new(
            "csv_decoded_batch_limit_exceeded",
            "decoded Arrow batch exceeds 64MiB",
        ));
    }
    writer
        .write(&batch)
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error.to_string()))?;
    writer
        .flush()
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error.to_string()))?;
    let sequence = batches.len();
    *rows_completed += rows.len();
    *peak_batch_rows = (*peak_batch_rows).max(rows.len());
    *peak_decoded_batch_bytes = (*peak_decoded_batch_bytes).max(actual_decoded);
    let metadata = ingress_batch(
        input,
        &batch_source_hash,
        sequence,
        rows.len(),
        rows.len(),
        rows.first().unwrap().event_ns,
        rows.iter().map(|row| row.event_ns).max().unwrap(),
        rows.iter().map(|row| row.available_ns).max().unwrap(),
        CsvIngressPayload {
            kind: "execution_ohlcv_bars".to_string(),
            feature_id: None,
            columns: EXECUTION_COLUMNS
                .iter()
                .map(|value| (*value).to_string())
                .collect(),
        },
        None,
    );
    let progress = metadata.progress.clone();
    batches.push(metadata);
    rows.clear();
    if canceled(&progress) {
        return Err(CsvMarketDataIngressError::new(
            "csv_canceled_between_batches",
            "CSV ingress canceled at the between_batches checkpoint",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn flush_reference_batch<F>(
    writer: &mut ArrowWriter<File>,
    rows: &mut Vec<ReferenceRow>,
    input: &CsvMarketDataIngressInput,
    reference: &CsvReferenceSpec,
    source_path: &str,
    _source_hash: &str,
    batches: &mut Vec<CsvIngressBatch>,
    rows_completed: &mut usize,
    peak_batch_rows: &mut usize,
    peak_decoded_batch_bytes: &mut usize,
    decoded_bytes: usize,
    canceled: &mut F,
) -> CsvResult<()>
where
    F: FnMut(&CsvIngressProgress) -> bool,
{
    let batch = reference_batch(rows)?;
    let batch_source_hash =
        logical_record_batch_hash(&batch, reference_logical_fields()).map_err(|error| {
            CsvMarketDataIngressError::new("csv_ingress_logical_hash_failed", error)
        })?;
    let actual_decoded = decoded_bytes.max(batch.get_array_memory_size());
    if actual_decoded > MAX_DECODED_BATCH_BYTES {
        return Err(CsvMarketDataIngressError::new(
            "csv_decoded_batch_limit_exceeded",
            "decoded Arrow batch exceeds 64MiB",
        ));
    }
    writer
        .write(&batch)
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error.to_string()))?;
    writer
        .flush()
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error.to_string()))?;
    let sequence = batches.len();
    *rows_completed += rows.len();
    *peak_batch_rows = (*peak_batch_rows).max(rows.len());
    *peak_decoded_batch_bytes = (*peak_decoded_batch_bytes).max(actual_decoded);
    let reference_metadata = CsvReferenceMetadata {
        source: CsvReferenceSourceMetadata {
            kind: "local_file".to_string(),
            path: source_path.to_string(),
            event_time_column: reference.columns.event_timestamp.clone(),
            available_time_column: reference.columns.available_timestamp.clone(),
        },
        source_calendar_id: reference.source_calendar_id.clone(),
        timezone: reference.timezone.clone(),
        columns: reference.columns.clone(),
        availability_identity: reference.availability_identity.clone(),
    };
    let metadata = ingress_batch(
        input,
        &batch_source_hash,
        sequence,
        rows.len(),
        rows.len(),
        rows.first().unwrap().event_ns,
        rows.iter().map(|row| row.event_ns).max().unwrap(),
        rows.iter().map(|row| row.available_ns).max().unwrap(),
        CsvIngressPayload {
            kind: "scalar_reference_rows".to_string(),
            feature_id: Some(reference.feature_id.clone()),
            columns: REFERENCE_COLUMNS
                .iter()
                .map(|value| (*value).to_string())
                .collect(),
        },
        Some(reference_metadata),
    );
    let progress = metadata.progress.clone();
    batches.push(metadata);
    rows.clear();
    if canceled(&progress) {
        return Err(CsvMarketDataIngressError::new(
            "csv_canceled_between_batches",
            "CSV ingress canceled at the between_batches checkpoint",
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn ingress_batch(
    input: &CsvMarketDataIngressInput,
    source_hash: &str,
    sequence: usize,
    rows_completed: usize,
    row_count: usize,
    start_ns: i64,
    end_ns: i64,
    through_ns: i64,
    payload: CsvIngressPayload,
    reference_metadata: Option<CsvReferenceMetadata>,
) -> CsvIngressBatch {
    CsvIngressBatch {
        schema_version: INGRESS_SCHEMA.to_string(),
        contract_id: INGRESS_CONTRACT.to_string(),
        batch_id: format!("{}-{sequence:06}", input.source_identity.source_id),
        source_id: input.source_identity.source_id.clone(),
        stream_role: input.stream_role.clone(),
        provider_id: input.source_identity.provider_id.clone(),
        connector_id: CSV_CONNECTOR_ID.to_string(),
        transport: "arrow_record_batch".to_string(),
        sequence,
        row_count,
        time_range: CsvTimeRange {
            basis: "event_timestamp".to_string(),
            timestamp_resolution: "microsecond".to_string(),
            end_exclusive_rule: "max_event_plus_one_resolution_unit".to_string(),
            start: format_timestamp(start_ns),
            end_exclusive: format_timestamp(end_ns + 1_000),
        },
        payload,
        reference_metadata,
        source_hash: source_hash.to_string(),
        progress: CsvIngressProgress {
            rows_completed_semantics: "batch_completed".to_string(),
            rows_completed,
            pages_completed: sequence + 1,
            source_unit_kind: "file_chunk".to_string(),
            source_unit_id: format!(
                "{}-chunk-{:06}",
                input.source_identity.source_id,
                sequence + 1
            ),
            source_unit_ordinal: sequence + 1,
            through_timestamp: format_timestamp(through_ns),
        },
        cancellation: input.cancellation.clone(),
    }
}

fn execution_batch(rows: &[ExecutionRow]) -> CsvResult<RecordBatch> {
    shared_execution_record_batch(rows)
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error))
}

fn reference_batch(rows: &[ReferenceRow]) -> CsvResult<RecordBatch> {
    shared_reference_record_batch(rows)
        .map_err(|error| CsvMarketDataIngressError::new("csv_publish_failed", error))
}

fn execution_schema() -> Arc<arrow_schema::Schema> {
    shared_execution_schema()
}

fn reference_schema() -> Arc<arrow_schema::Schema> {
    shared_reference_schema()
}

fn execution_logical_fields() -> Vec<LogicalField> {
    shared_execution_logical_fields()
}

fn reference_logical_fields() -> Vec<LogicalField> {
    shared_reference_logical_fields()
}

fn finalize_result(
    input: CsvMarketDataIngressInput,
    source_hash: String,
    row_count: usize,
    peak_batch_rows: usize,
    peak_decoded_batch_bytes: usize,
    batches: Vec<CsvIngressBatch>,
) -> CsvResult<CsvMarketDataIngressResult> {
    let ingress_artifact_hash = hash_file(Path::new(&input.ingress_path))?;
    Ok(CsvMarketDataIngressResult {
        schema_version: CSV_RESULT_SCHEMA.to_string(),
        connector_id: CSV_CONNECTOR_ID.to_string(),
        transport: "arrow_record_batch".to_string(),
        output_contract: INGRESS_SCHEMA.to_string(),
        ingress_path: input.ingress_path,
        ingress_artifact_hash,
        source_hash,
        row_count,
        batch_count: batches.len(),
        peak_batch_rows,
        peak_decoded_batch_bytes,
        batches,
        execution_stream: input.execution_stream,
        session_model: input.session_model,
    })
}

fn publish_staged(staged: &Path, output: &Path) -> CsvResult<()> {
    fs::rename(staged, output).map_err(|error| {
        CsvMarketDataIngressError::new(
            "csv_publish_failed",
            format!("atomic ingress publish failed: {error}"),
        )
    })
}

fn preflight_source_files<'a>(paths: impl Iterator<Item = &'a str>) -> CsvResult<()> {
    for raw in paths {
        let path = Path::new(raw);
        if !path.is_file() {
            return Err(CsvMarketDataIngressError::new(
                "csv_source_unavailable",
                format!("CSV source is unavailable: {raw}"),
            ));
        }
    }
    Ok(())
}

fn hash_execution_sources(input: &CsvMarketDataIngressInput) -> CsvResult<String> {
    let pairs = ["open", "high", "low", "close", "volume"]
        .into_iter()
        .map(|field| (field, input.field_paths[field].path.as_str()));
    hash_files(pairs)
}

fn hash_files<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> CsvResult<String> {
    let mut hasher = Sha256::new();
    hasher.update(b"lo2cin4bt.csv-source-set.v1\0");
    for (identity, raw_path) in pairs {
        hasher.update((identity.len() as u64).to_be_bytes());
        hasher.update(identity.as_bytes());
        let mut file = File::open(raw_path).map_err(|error| {
            CsvMarketDataIngressError::new("csv_source_unavailable", error.to_string())
        })?;
        let mut buffer = [0u8; 64 * 1024];
        loop {
            let read = file.read(&mut buffer).map_err(|error| {
                CsvMarketDataIngressError::new("csv_source_unavailable", error.to_string())
            })?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn hash_file(path: &Path) -> CsvResult<String> {
    let mut file = File::open(path).map_err(|error| {
        CsvMarketDataIngressError::new("csv_source_unavailable", error.to_string())
    })?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).map_err(|error| {
            CsvMarketDataIngressError::new("csv_source_unavailable", error.to_string())
        })?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn required_text<'a>(value: &'a Value, field: &str) -> CsvResult<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .ok_or_else(|| {
            CsvMarketDataIngressError::new(
                "csv_execution_contract_invalid",
                format!("execution_stream.{field} is required"),
            )
        })
}

fn record_value(record: &StringRecord, index: usize) -> CsvResult<&str> {
    record.get(index).ok_or_else(|| {
        CsvMarketDataIngressError::new("csv_parse_failed", "CSV record is shorter than its header")
    })
}

fn reference_header_index(headers: &StringRecord, name: &str) -> CsvResult<usize> {
    headers
        .iter()
        .position(|header| header == name)
        .ok_or_else(|| {
            CsvMarketDataIngressError::new(
                "csv_reference_header_invalid",
                format!("reference CSV is missing {name}"),
            )
        })
}

fn parse_number(raw: &str, field: &str) -> CsvResult<f64> {
    let value = raw.parse::<f64>().map_err(|_| {
        CsvMarketDataIngressError::new("csv_numeric_invalid", format!("{field} is not numeric"))
    })?;
    if !value.is_finite() {
        return Err(CsvMarketDataIngressError::new(
            "csv_numeric_invalid",
            format!("{field} must be finite"),
        ));
    }
    Ok(value)
}

fn parse_volume(raw: f64) -> CsvResult<f64> {
    if !raw.is_finite() || raw < 0.0 {
        return Err(CsvMarketDataIngressError::new(
            "csv_volume_invalid",
            "volume must be finite and non-negative",
        ));
    }
    Ok(raw)
}

fn validate_row_key_order_ns(previous_ns: Option<i64>, current_ns: i64) -> CsvResult<()> {
    if let Some(previous) = previous_ns {
        if current_ns == previous {
            return Err(CsvMarketDataIngressError::new(
                "csv_duplicate_row_key",
                "CSV row key is duplicated",
            ));
        }
        if current_ns < previous {
            return Err(CsvMarketDataIngressError::new(
                "csv_out_of_order_row_key",
                "CSV row keys are out of order",
            ));
        }
    }
    Ok(())
}

fn parse_execution_row_key(kind: &str, raw: &str) -> CsvResult<(String, i64)> {
    match kind {
        "session_label" => {
            let date = NaiveDate::parse_from_str(raw, "%Y-%m-%d").map_err(|_| {
                CsvMarketDataIngressError::new(
                    "csv_row_key_invalid",
                    "session_label row keys must use YYYY-MM-DD",
                )
            })?;
            let event_ns = date
                .and_hms_opt(0, 0, 0)
                .and_then(|dt| dt.and_utc().timestamp_nanos_opt())
                .ok_or_else(|| {
                    CsvMarketDataIngressError::new(
                        "csv_row_key_invalid",
                        "session_label timestamp is out of nanosecond range",
                    )
                })?;
            Ok((raw.to_string(), event_ns))
        }
        "event_timestamp" => {
            let event_ns = parse_timestamp(raw)?;
            let date = DateTime::<Utc>::from_timestamp(
                event_ns.div_euclid(1_000_000_000),
                event_ns.rem_euclid(1_000_000_000) as u32,
            )
            .ok_or_else(|| {
                CsvMarketDataIngressError::new("csv_row_key_invalid", "timestamp is out of range")
            })?;
            Ok((date.format("%Y-%m-%d").to_string(), event_ns))
        }
        _ => Err(CsvMarketDataIngressError::new(
            "csv_execution_contract_invalid",
            "row_key_kind must be session_label or event_timestamp",
        )),
    }
}

fn parse_timestamp(raw: &str) -> CsvResult<i64> {
    DateTime::parse_from_rfc3339(raw)
        .map_err(|_| {
            CsvMarketDataIngressError::new(
                "csv_row_key_invalid",
                "timestamp must be an RFC3339 value with an offset",
            )
        })?
        .timestamp_nanos_opt()
        .ok_or_else(|| {
            CsvMarketDataIngressError::new("csv_row_key_invalid", "timestamp is out of range")
        })
}

fn parse_reference_timestamp(raw: &str) -> CsvResult<i64> {
    if let Ok(timestamp) = DateTime::parse_from_rfc3339(raw) {
        return timestamp.timestamp_nanos_opt().ok_or_else(|| {
            CsvMarketDataIngressError::new(
                "csv_row_key_invalid",
                "reference timestamp is out of range",
            )
        });
    }
    NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .and_then(|value| value.and_utc().timestamp_nanos_opt())
        .ok_or_else(|| {
            CsvMarketDataIngressError::new(
                "csv_row_key_invalid",
                "reference timestamp must be RFC3339 or YYYY-MM-DD",
            )
        })
}

fn format_timestamp(ns: i64) -> String {
    DateTime::<Utc>::from_timestamp(
        ns.div_euclid(1_000_000_000),
        ns.rem_euclid(1_000_000_000) as u32,
    )
    .unwrap()
    .to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

#[cfg(test)]
mod wave2a_tests {
    use super::*;

    #[test]
    fn h11_rejects_nan_inf_nonpositive_prices_negative_volume_and_out_of_range_date() {
        assert!(parse_number("NaN", "open").is_err());
        assert!(parse_number("inf", "value").is_err());
        assert!(parse_number("-inf", "close").is_err());
        assert!(parse_volume(-0.1).is_err());
        assert!(parse_volume(f64::NAN).is_err());
        assert_eq!(parse_volume(0.0).unwrap(), 0.0);

        // Out-of-range date 1600-01-01 must return Err, not panic on timestamp_nanos_opt().unwrap()!
        let err = parse_execution_row_key("session_label", "1600-01-01").unwrap_err();
        assert_eq!(err.code, "csv_row_key_invalid");

        // Negative / zero price rejected in field_values (indices 0..4).
        let tmp = tempfile::tempdir().unwrap();
        let make_src = |name: &str, body: &str| {
            let p = tmp.path().join(name);
            fs::write(&p, body).unwrap();
            WideSource {
                field: name.trim_end_matches(".csv").to_string(),
                reader: ReaderBuilder::new().from_path(&p).unwrap(),
            }
        };
        let sources = vec![
            make_src("open.csv", "date,A\n2024-01-02,-1.0\n"),
            make_src("high.csv", "date,A\n2024-01-02,10.0\n"),
            make_src("low.csv", "date,A\n2024-01-02,1.0\n"),
            make_src("close.csv", "date,A\n2024-01-02,5.0\n"),
            make_src("volume.csv", "date,A\n2024-01-02,100.0\n"),
        ];
        let records = vec![
            StringRecord::from(vec!["2024-01-02", "-1.0"]),
            StringRecord::from(vec!["2024-01-02", "10.0"]),
            StringRecord::from(vec!["2024-01-02", "1.0"]),
            StringRecord::from(vec!["2024-01-02", "5.0"]),
            StringRecord::from(vec!["2024-01-02", "100.0"]),
        ];
        assert_eq!(
            field_values(&sources, &records, 1).unwrap_err().code,
            "csv_numeric_invalid"
        );
    }

    #[test]
    fn m9_row_key_order_compares_parsed_utc_nanos_for_mixed_offsets_and_fractional_seconds() {
        let (_, t0) =
            parse_execution_row_key("event_timestamp", "2024-01-02T10:00:00+02:00").unwrap();
        let (_, t1) = parse_execution_row_key("event_timestamp", "2024-01-02T09:00:00Z").unwrap();
        let (_, t2) =
            parse_execution_row_key("event_timestamp", "2024-01-02T09:00:00.5Z").unwrap();
        validate_row_key_order_ns(None, t0).unwrap();
        validate_row_key_order_ns(Some(t0), t1).unwrap();
        validate_row_key_order_ns(Some(t1), t2).unwrap();
        assert_eq!(
            validate_row_key_order_ns(Some(t2), t1).unwrap_err().code,
            "csv_out_of_order_row_key"
        );
        // Same UTC instant written with different offsets is a duplicate!
        let (_, t0_z) = parse_execution_row_key("event_timestamp", "2024-01-02T08:00:00Z").unwrap();
        assert_eq!(
            validate_row_key_order_ns(Some(t0), t0_z).unwrap_err().code,
            "csv_duplicate_row_key"
        );
    }

    #[test]
    fn m10_csv_reference_window_filter_excludes_skipped_rows_from_decoded_bytes() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("ref.csv");
        let padding = "x".repeat(500);
        let mut csv = String::from("event_timestamp,available_timestamp,symbol,value,source_session_label,source_row_id\n");
        for i in 0..20 {
            csv.push_str(&format!(
                "2023-01-{:02}T00:00:00Z,2023-01-{:02}T00:00:00Z,SYM,1.0,2023-01-{:02},skip-{i}-{padding}\n",
                i + 1,
                i + 1,
                i + 1
            ));
        }
        csv.push_str("2024-01-02T00:00:00Z,2024-01-02T00:00:00Z,SYM,42.0,2024-01-02,keep-1\n");
        fs::write(&src, &csv).unwrap();
        let out = tmp.path().join("out.parquet");
        let result = run_csv_market_data_ingress(CsvMarketDataIngressInput {
            schema_version: CSV_REQUEST_SCHEMA.to_string(),
            connector_id: CSV_CONNECTOR_ID.to_string(),
            stream_role: "reference".to_string(),
            mode: "reference_table".to_string(),
            source_identity: CsvSourceIdentity {
                source_id: "f1".to_string(),
                provider_id: "csv".to_string(),
                connector_id: CSV_CONNECTOR_ID.to_string(),
            },
            symbols: vec![],
            field_paths: BTreeMap::new(),
            execution_stream: Value::Null,
            session_model: Value::Null,
            session_window_authority: None,
            source_path: Some(src.to_string_lossy().into_owned()),
            reference: Some(CsvReferenceSpec {
                feature_id: "f1".to_string(),
                source_calendar_id: "XNYS".to_string(),
                timezone: "UTC".to_string(),
                columns: CsvReferenceColumns {
                    event_timestamp: "event_timestamp".to_string(),
                    available_timestamp: "available_timestamp".to_string(),
                    symbol: "symbol".to_string(),
                    value: "value".to_string(),
                    source_session_label: "source_session_label".to_string(),
                    source_row_id: "source_row_id".to_string(),
                },
                availability_identity: CsvAvailabilityIdentity {
                    model: "explicit_column".to_string(),
                    lag: "PT0S".to_string(),
                    lag_semantics: "not_applicable_explicit_column".to_string(),
                    identity_component: "explicit_available_time".to_string(),
                    event_time_field: "event_timestamp".to_string(),
                    available_time_field: "available_timestamp".to_string(),
                    max_age: "P7D".to_string(),
                },
            }),
            window: Some(CsvReferenceWindow {
                start: "2024-01-01T00:00:00Z".to_string(),
                end_exclusive: "2024-01-10T00:00:00Z".to_string(),
                boundary: "left_closed_right_open".to_string(),
            }),
            ingress_path: out.to_string_lossy().into_owned(),
            batch_rows: 10,
            max_decoded_batch_bytes: MAX_DECODED_BATCH_BYTES,
            cancellation: CsvCancellation {
                token_id: "tok".to_string(),
                checkpoint: "between_batches".to_string(),
            },
        })
        .unwrap();
        assert_eq!(result.row_count, 1);
        // The 20 skipped rows had >10,000 bytes of padding; peak decoded bytes
        // for the single kept row must be well below 10,000 bytes.
        assert!(result.peak_decoded_batch_bytes < 5_000);
    }
}
