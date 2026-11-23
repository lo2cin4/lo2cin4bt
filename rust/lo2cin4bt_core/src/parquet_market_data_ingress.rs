use arrow_array::{
    Array, Date32Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    LargeStringArray, RecordBatch, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, Duration, NaiveDate, SecondsFormat, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use tempfile::Builder as TempDirBuilder;
use thiserror::Error;

use crate::csv_market_data_ingress::{
    CsvCancellation, CsvFieldPath, CsvIngressBatch, CsvIngressPayload, CsvIngressProgress,
    CsvMarketDataIngressResult, CsvReferenceMetadata, CsvReferenceSourceMetadata, CsvReferenceSpec,
    CsvSourceIdentity, CsvTimeRange,
};
use crate::file_market_data_ingress::{
    canonical_execution_rows_live_bytes, canonical_reference_rows_live_bytes,
    execution_logical_fields, execution_record_batch, execution_schema, reference_logical_fields,
    reference_record_batch, reference_schema, CanonicalExecutionRow, CanonicalReferenceRow,
    FileIngressEvent, FileIngressLiveByteLedger, FileIngressLiveMemory,
    FILE_INGRESS_MAX_BATCH_ROWS, FILE_INGRESS_MAX_DECODED_BATCH_BYTES,
};
use crate::market_data_kernel::{
    logical_record_batch_hash, ExecutionTimeResolver, SessionWindowAuthorityInput,
};

const PARQUET_CONNECTOR_ID: &str = "parquet_rust_v1";
const PARQUET_REQUEST_SCHEMA: &str = "parquet_market_data_ingress_request.v1";
const PARQUET_RESULT_SCHEMA: &str = "parquet_market_data_ingress_result.v1";
const WIDE_FIELDS: [&str; 5] = ["open", "high", "low", "close", "volume"];

#[derive(Debug, Error)]
#[error("{code}: {message}")]
pub struct ParquetMarketDataIngressError {
    pub code: &'static str,
    pub message: String,
}

impl ParquetMarketDataIngressError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

type ParquetResult<T> = Result<T, ParquetMarketDataIngressError>;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ParquetMarketDataIngressInput {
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
    pub ingress_path: String,
    pub batch_rows: usize,
    pub max_decoded_batch_bytes: usize,
    pub cancellation: CsvCancellation,
}

pub type ParquetMarketDataIngressResult = CsvMarketDataIngressResult;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TimePhysicalType {
    Utf8,
    Date32,
    Timestamp(TimeUnit),
}

pub fn run_parquet_market_data_ingress(
    input: ParquetMarketDataIngressInput,
) -> ParquetResult<ParquetMarketDataIngressResult> {
    run_parquet_market_data_ingress_with_observer_and_checkpoint(input, |_| {}, |_| false)
}

pub fn run_parquet_market_data_ingress_with_checkpoint<F>(
    input: ParquetMarketDataIngressInput,
    canceled: F,
) -> ParquetResult<ParquetMarketDataIngressResult>
where
    F: FnMut(&crate::csv_market_data_ingress::CsvIngressProgress) -> bool,
{
    run_parquet_market_data_ingress_with_observer_and_checkpoint(input, |_| {}, canceled)
}

pub fn run_parquet_market_data_ingress_with_observer<F>(
    input: ParquetMarketDataIngressInput,
    observer: F,
) -> ParquetResult<ParquetMarketDataIngressResult>
where
    F: FnMut(&FileIngressEvent),
{
    run_parquet_market_data_ingress_with_observer_and_checkpoint(input, observer, |_| false)
}

fn run_parquet_market_data_ingress_with_observer_and_checkpoint<O, C>(
    input: ParquetMarketDataIngressInput,
    mut observer: O,
    mut canceled: C,
) -> ParquetResult<ParquetMarketDataIngressResult>
where
    O: FnMut(&FileIngressEvent),
    C: FnMut(&crate::csv_market_data_ingress::CsvIngressProgress) -> bool,
{
    validate_request(&input)?;
    observer(&FileIngressEvent::PreflightStarted);
    let sources = preflight(&input)?;
    observer(&FileIngressEvent::AllSourcesPreflighted);

    let output = Path::new(&input.ingress_path);
    if output.exists() {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_atomic_publish_failed",
            "ingress_path already exists",
        ));
    }
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
    })?;
    observer(&FileIngressEvent::DecodeStarted);
    let scratch = TempDirBuilder::new()
        .prefix(".parquet-rust-ingress-")
        .tempdir_in(parent)
        .map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
        })?;
    observer(&FileIngressEvent::ScratchCreated {
        path: scratch.path().to_string_lossy().into_owned(),
    });

    let staged = scratch.path().join("ingress.parquet");
    let result = match input.stream_role.as_str() {
        "execution" => run_execution(&input, &sources, &staged, &mut canceled)?,
        "reference" => run_reference(&input, &sources[0], &staged, &mut canceled)?,
        _ => unreachable!("validated stream role"),
    };
    observer(&FileIngressEvent::PublishStarted);
    fs::rename(&staged, output).map_err(|error| {
        ParquetMarketDataIngressError::new(
            "parquet_atomic_publish_failed",
            format!("atomic ingress publish failed: {error}"),
        )
    })?;
    finalize_result(&input, result)
}

fn validate_request(input: &ParquetMarketDataIngressInput) -> ParquetResult<()> {
    if input.schema_version != PARQUET_REQUEST_SCHEMA
        || input.connector_id != PARQUET_CONNECTOR_ID
        || input.source_identity.connector_id != PARQUET_CONNECTOR_ID
    {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_validation_contract_invalid",
            "request identity does not match parquet_rust_v1",
        ));
    }
    if input.batch_rows == 0 || input.batch_rows > FILE_INGRESS_MAX_BATCH_ROWS {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_batch_rows_limit_exceeded",
            format!("batch_rows must be between 1 and {FILE_INGRESS_MAX_BATCH_ROWS}"),
        ));
    }
    if input.max_decoded_batch_bytes != FILE_INGRESS_MAX_DECODED_BATCH_BYTES {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_decoded_batch_limit_invalid",
            "max_decoded_batch_bytes must equal the internal 64MiB ceiling",
        ));
    }
    if input.cancellation.token_id.trim().is_empty()
        || input.cancellation.checkpoint != "between_batches"
    {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_validation_contract_invalid",
            "cancellation requires a token and between_batches checkpoint",
        ));
    }
    match (input.stream_role.as_str(), input.mode.as_str()) {
        ("execution", "wide_ohlcv") | ("reference", "reference_table") => Ok(()),
        _ => Err(ParquetMarketDataIngressError::new(
            "parquet_validation_contract_invalid",
            "unsupported stream_role/mode",
        )),
    }
}

struct PreflightSource {
    path: PathBuf,
    schema: arrow_schema::SchemaRef,
}

fn preflight(input: &ParquetMarketDataIngressInput) -> ParquetResult<Vec<PreflightSource>> {
    if input.stream_role == "execution" {
        let expected = WIDE_FIELDS
            .into_iter()
            .map(str::to_string)
            .collect::<BTreeSet<_>>();
        if input.field_paths.keys().cloned().collect::<BTreeSet<_>>() != expected
            || input.symbols.is_empty()
        {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_field_manifest_invalid",
                "wide execution requires five OHLCV fields and symbols",
            ));
        }
        let mut sources = Vec::with_capacity(5);
        let mut time_type = None;
        let mut aggregate_window_bytes = 0usize;
        for field in WIDE_FIELDS {
            let source = &input.field_paths[field];
            if source.format != "parquet" {
                return Err(ParquetMarketDataIngressError::new(
                    "parquet_field_manifest_invalid",
                    "all execution fields must use format=parquet",
                ));
            }
            let path = PathBuf::from(&source.path);
            let file = File::open(&path).map_err(|error| {
                ParquetMarketDataIngressError::new("parquet_source_unavailable", error.to_string())
            })?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|error| {
                ParquetMarketDataIngressError::new("parquet_footer_invalid", error.to_string())
            })?;
            let schema = builder.schema().clone();
            validate_execution_schema(&schema, source, &input.symbols, field, &mut time_type)?;
            if let Some(group) = builder.metadata().row_groups().first() {
                let rows = usize::try_from(group.num_rows())
                    .unwrap_or(usize::MAX)
                    .max(1);
                let bytes = usize::try_from(group.total_byte_size()).unwrap_or(usize::MAX);
                aggregate_window_bytes = aggregate_window_bytes
                    .saturating_add(bytes.saturating_mul(input.batch_rows.min(rows)) / rows);
            }
            sources.push(PreflightSource { path, schema });
        }
        if aggregate_window_bytes > FILE_INGRESS_MAX_DECODED_BATCH_BYTES {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_decoded_batch_limit_exceeded",
                "aligned live decoded source window exceeds 64MiB",
            ));
        }
        Ok(sources)
    } else {
        let path = input.source_path.as_deref().ok_or_else(|| {
            ParquetMarketDataIngressError::new(
                "parquet_validation_contract_invalid",
                "reference source_path is required",
            )
        })?;
        let reference = input.reference.as_ref().ok_or_else(|| {
            ParquetMarketDataIngressError::new(
                "parquet_validation_contract_invalid",
                "reference contract is required",
            )
        })?;
        let file = File::open(path).map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_source_unavailable", error.to_string())
        })?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_footer_invalid", error.to_string())
        })?;
        let schema = builder.schema().clone();
        let required = [
            reference.columns.event_timestamp.as_str(),
            reference.columns.available_timestamp.as_str(),
            reference.columns.symbol.as_str(),
            reference.columns.value.as_str(),
            reference.columns.source_session_label.as_str(),
            reference.columns.source_row_id.as_str(),
        ];
        if required
            .iter()
            .any(|name| schema.field_with_name(name).is_err())
        {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_field_manifest_invalid",
                "reference mapped column is missing",
            ));
        }
        for time_col in [
            reference.columns.event_timestamp.as_str(),
            reference.columns.available_timestamp.as_str(),
        ] {
            let field = schema.field_with_name(time_col).map_err(|error| {
                ParquetMarketDataIngressError::new("parquet_field_manifest_invalid", error.to_string())
            })?;
            time_physical_type(field.data_type())?;
        }
        Ok(vec![PreflightSource {
            path: PathBuf::from(path),
            schema,
        }])
    }
}

fn validate_execution_schema(
    schema: &arrow_schema::Schema,
    source: &CsvFieldPath,
    symbols: &[String],
    field: &str,
    expected_time: &mut Option<TimePhysicalType>,
) -> ParquetResult<()> {
    let names = schema
        .fields()
        .iter()
        .map(|value| value.name())
        .collect::<Vec<_>>();
    let mut expected_names = vec![&source.time_column];
    expected_names.extend(symbols);
    if names != expected_names {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_field_manifest_invalid",
            format!("{field} columns do not match declared time/symbol order"),
        ));
    }
    let physical = time_physical_type(schema.field(0).data_type())?;
    if let Some(expected) = expected_time {
        if *expected != physical {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_time_physical_type_mismatch",
                "execution source time physical types differ",
            ));
        }
    } else {
        *expected_time = Some(physical);
    }
    for value in schema.fields().iter().skip(1) {
        validate_numeric_type(value.data_type(), field == "volume")?;
    }
    Ok(())
}

fn time_physical_type(data_type: &DataType) -> ParquetResult<TimePhysicalType> {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 => Ok(TimePhysicalType::Utf8),
        DataType::Date32 => Ok(TimePhysicalType::Date32),
        DataType::Timestamp(unit, timezone)
            if timezone.as_deref().is_some_and(|value| value == "UTC") =>
        {
            Ok(TimePhysicalType::Timestamp(*unit))
        }
        _ => Err(ParquetMarketDataIngressError::new(
            "parquet_schema_invalid",
            "time column must be UTF-8, date32, or UTC timestamp",
        )),
    }
}

fn validate_numeric_type(data_type: &DataType, volume: bool) -> ParquetResult<()> {
    let primitive = matches!(
        data_type,
        DataType::Float32
            | DataType::Float64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    );
    if primitive {
        return Ok(());
    }
    let nested = matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Map(_, _)
            | DataType::Struct(_)
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
    );
    Err(ParquetMarketDataIngressError::new(
        if nested {
            "parquet_nested_type_unsupported"
        } else {
            "parquet_schema_invalid"
        },
        if volume {
            "volume physical type is unsupported"
        } else {
            "price physical type is unsupported"
        },
    ))
}

struct DirectRunResult {
    source_hash: String,
    row_count: usize,
    peak_batch_rows: usize,
    peak_decoded_batch_bytes: usize,
    batches: Vec<CsvIngressBatch>,
}

struct SourceCursor {
    reader: parquet::arrow::arrow_reader::ParquetRecordBatchReader,
    batch: Option<RecordBatch>,
    row: usize,
    previous_key_ns: Option<i64>,
}

impl SourceCursor {
    fn new(source: &PreflightSource, batch_rows: usize) -> ParquetResult<Self> {
        let file = File::open(&source.path).map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_source_unavailable", error.to_string())
        })?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|error| {
                ParquetMarketDataIngressError::new("parquet_footer_invalid", error.to_string())
            })?
            .with_batch_size(batch_rows)
            .build()
            .map_err(|error| {
                ParquetMarketDataIngressError::new("parquet_decode_failed", error.to_string())
            })?;
        Ok(Self {
            reader,
            batch: None,
            row: 0,
            previous_key_ns: None,
        })
    }

    fn ensure_row(&mut self) -> ParquetResult<bool> {
        while self
            .batch
            .as_ref()
            .is_none_or(|batch| self.row >= batch.num_rows())
        {
            self.batch = self.reader.next().transpose().map_err(|error| {
                ParquetMarketDataIngressError::new("parquet_decode_failed", error.to_string())
            })?;
            self.row = 0;
            if self.batch.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn live_bytes(&self) -> usize {
        self.batch
            .as_ref()
            .map(RecordBatch::get_array_memory_size)
            .unwrap_or(0)
    }

    fn take_execution_row(
        &mut self,
        field: &str,
        row_key_kind: &str,
    ) -> ParquetResult<DecodedFieldRow> {
        let batch = self.batch.as_ref().expect("cursor was primed");
        let key = execution_time_value(batch.column(0).as_ref(), self.row, row_key_kind)?;
        if key.trim().is_empty() {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_schema_invalid",
                "row key is empty",
            ));
        }
        let (raw_session_label, key_ns) = parse_execution_row_key(row_key_kind, &key)?;
        validate_row_key_order_ns(self.previous_key_ns, key_ns)?;
        self.previous_key_ns = Some(key_ns);
        let values = batch
            .columns()
            .iter()
            .skip(1)
            .map(|array| {
                if field == "volume" {
                    volume_value(array.as_ref(), self.row).map(DecodedNumber::Volume)
                } else {
                    price_value(array.as_ref(), self.row).map(DecodedNumber::Price)
                }
            })
            .collect::<ParquetResult<Vec<_>>>()?;
        self.row += 1;
        Ok(DecodedFieldRow {
            key,
            key_ns,
            raw_session_label,
            values,
        })
    }

    fn peek_execution_key_ns(&mut self, row_key_kind: &str) -> ParquetResult<Option<i64>> {
        if !self.ensure_row()? {
            return Ok(None);
        }
        let batch = self.batch.as_ref().expect("cursor was primed");
        let key = execution_time_value(batch.column(0).as_ref(), self.row, row_key_kind)?;
        parse_execution_row_key(row_key_kind, &key).map(|(_, ns)| Some(ns))
    }
}

#[derive(Clone, Copy)]
enum DecodedNumber {
    Price(f64),
    Volume(f64),
}

struct DecodedFieldRow {
    key: String,
    key_ns: i64,
    raw_session_label: String,
    values: Vec<DecodedNumber>,
}

fn reserve_live_bytes(
    ledger: &mut FileIngressLiveByteLedger,
    component: FileIngressLiveMemory,
    bytes: usize,
) -> ParquetResult<()> {
    ledger.reserve(component, bytes).map_err(|attempted| {
        ParquetMarketDataIngressError::new(
            "parquet_decoded_batch_limit_exceeded",
            format!("aggregate live decoded bytes {attempted} exceed 64MiB"),
        )
    })
}

fn decoded_field_rows_live_bytes(rows: &Vec<DecodedFieldRow>) -> usize {
    rows.capacity()
        .saturating_mul(std::mem::size_of::<DecodedFieldRow>())
        .saturating_add(rows.iter().fold(0usize, |total, row| {
            total
                .saturating_add(row.key.capacity())
                .saturating_add(row.raw_session_label.capacity())
                .saturating_add(
                    row.values
                        .capacity()
                        .saturating_mul(std::mem::size_of::<DecodedNumber>()),
                )
        }))
}

fn previous_key_live_bytes(cursors: &[SourceCursor], global_previous: Option<i64>) -> usize {
    cursors
        .len()
        .saturating_add(usize::from(global_previous.is_some()))
        .saturating_mul(std::mem::size_of::<i64>())
}

fn run_execution<C>(
    input: &ParquetMarketDataIngressInput,
    sources: &[PreflightSource],
    staged: &Path,
    canceled: &mut C,
) -> ParquetResult<DirectRunResult>
where
    C: FnMut(&CsvIngressProgress) -> bool,
{
    let mut cursors = sources
        .iter()
        .map(|source| SourceCursor::new(source, input.batch_rows))
        .collect::<ParquetResult<Vec<_>>>()?;
    let source_hash = hash_execution_sources(input)?;
    let row_key_kind = required_text(&input.execution_stream, "row_key_kind")?;
    let stream_id = required_text(&input.execution_stream, "stream_id")?.to_string();
    let authority = input.session_window_authority.as_ref().ok_or_else(|| {
        ParquetMarketDataIngressError::new(
            "parquet_validation_contract_invalid",
            "execution requires session-window authority",
        )
    })?;
    let resolver =
        ExecutionTimeResolver::new(&input.execution_stream, &input.session_model, authority)
            .map_err(|error| {
                ParquetMarketDataIngressError::new("parquet_execution_time_invalid", error)
            })?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(staged)
        .map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
        })?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(input.batch_rows))
        .set_max_row_group_bytes(Some(FILE_INGRESS_MAX_DECODED_BATCH_BYTES))
        .build();
    let mut writer =
        ArrowWriter::try_new(file, execution_schema(), Some(properties)).map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
        })?;
    let mut pending = Vec::with_capacity(input.batch_rows);
    let mut live_bytes = FileIngressLiveByteLedger::new(FILE_INGRESS_MAX_DECODED_BATCH_BYTES);
    reserve_live_bytes(
        &mut live_bytes,
        FileIngressLiveMemory::PendingCanonicalRows,
        canonical_execution_rows_live_bytes(&pending),
    )?;
    let mut batches = Vec::new();
    let mut row_ordinal = 0usize;
    let mut previous_key_ns: Option<i64> = None;
    let mut peak_batch_rows = 0usize;

    loop {
        let available = cursors
            .iter_mut()
            .map(SourceCursor::ensure_row)
            .collect::<ParquetResult<Vec<_>>>()?;
        let live_source_bytes = cursors.iter().map(SourceCursor::live_bytes).sum::<usize>();
        reserve_live_bytes(
            &mut live_bytes,
            FileIngressLiveMemory::SourceDecodedBuffers,
            live_source_bytes,
        )?;
        if available.iter().all(|value| !value) {
            break;
        }
        if available.iter().any(|value| !value) {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_row_alignment_mismatch",
                "execution source row counts differ",
            ));
        }
        let decoded = cursors
            .iter_mut()
            .zip(WIDE_FIELDS)
            .map(|(cursor, field)| cursor.take_execution_row(field, row_key_kind))
            .collect::<ParquetResult<Vec<_>>>()?;
        reserve_live_bytes(
            &mut live_bytes,
            FileIngressLiveMemory::CurrentDecodedRows,
            decoded_field_rows_live_bytes(&decoded),
        )?;
        reserve_live_bytes(
            &mut live_bytes,
            FileIngressLiveMemory::CurrentAndPreviousKeys,
            previous_key_live_bytes(&cursors, previous_key_ns),
        )?;
        let key_ns = decoded[0].key_ns;
        let raw_session_label = decoded[0].raw_session_label.clone();
        if decoded.iter().skip(1).any(|row| row.key_ns != key_ns) {
            for (index, row) in decoded.iter().enumerate() {
                if row.key_ns > key_ns {
                    if let Some(next_ns) = cursors[index].peek_execution_key_ns(row_key_kind)? {
                        if next_ns < row.key_ns {
                            return Err(ParquetMarketDataIngressError::new(
                                "parquet_out_of_order_row_key",
                                "source row keys are out of order",
                            ));
                        }
                    }
                }
            }
            return Err(ParquetMarketDataIngressError::new(
                "parquet_row_alignment_mismatch",
                "execution source row keys differ",
            ));
        }
        validate_row_key_order_ns(previous_key_ns, key_ns)?;
        previous_key_ns = Some(key_ns);
        let resolved = resolver
            .resolve(&raw_session_label, key_ns)
            .map_err(|error| {
                ParquetMarketDataIngressError::new("parquet_execution_time_invalid", error)
            })?;
        let live_key_bytes = previous_key_live_bytes(&cursors, previous_key_ns)
            .saturating_add(decoded[0].key.capacity())
            .saturating_add(raw_session_label.capacity())
            .saturating_add(resolved.session_label.capacity());
        reserve_live_bytes(
            &mut live_bytes,
            FileIngressLiveMemory::CurrentAndPreviousKeys,
            live_key_bytes,
        )?;
        row_ordinal += 1;
        for (symbol_index, symbol) in input.symbols.iter().enumerate() {
            let price = |field_index: usize| match decoded[field_index].values[symbol_index] {
                DecodedNumber::Price(value) => value,
                DecodedNumber::Volume(_) => unreachable!("validated field order"),
            };
            let volume = match decoded[4].values[symbol_index] {
                DecodedNumber::Volume(value) => value,
                DecodedNumber::Price(_) => unreachable!("validated field order"),
            };
            pending.push(CanonicalExecutionRow {
                source_row_id: format!(
                    "{}:{row_ordinal}:{symbol}",
                    input.source_identity.source_id
                ),
                stream_id: stream_id.clone(),
                symbol: symbol.clone(),
                session_label: resolved.session_label.clone(),
                event_ns: resolved.event_ns,
                available_ns: resolved.available_ns,
                open: price(0),
                high: price(1),
                low: price(2),
                close: price(3),
                volume,
            });
            reserve_live_bytes(
                &mut live_bytes,
                FileIngressLiveMemory::PendingCanonicalRows,
                canonical_execution_rows_live_bytes(&pending),
            )?;
            if pending.len() == input.batch_rows {
                flush_execution(
                    &mut writer,
                    &mut pending,
                    input,
                    &mut batches,
                    &mut peak_batch_rows,
                    &mut live_bytes,
                    canceled,
                )?;
            }
        }
        live_bytes.release(FileIngressLiveMemory::CurrentDecodedRows);
        reserve_live_bytes(
            &mut live_bytes,
            FileIngressLiveMemory::CurrentAndPreviousKeys,
            previous_key_live_bytes(&cursors, previous_key_ns),
        )?;
    }
    if !pending.is_empty() {
        flush_execution(
            &mut writer,
            &mut pending,
            input,
            &mut batches,
            &mut peak_batch_rows,
            &mut live_bytes,
            canceled,
        )?;
    }
    if row_ordinal == 0 {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_decode_failed",
            "execution sources contain no rows",
        ));
    }
    writer.finish().map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
    })?;
    Ok(DirectRunResult {
        source_hash,
        row_count: batches.iter().map(|batch| batch.row_count).sum(),
        peak_batch_rows,
        peak_decoded_batch_bytes: live_bytes.peak(),
        batches,
    })
}

#[allow(clippy::too_many_arguments)]
fn flush_execution<C>(
    writer: &mut ArrowWriter<File>,
    rows: &mut Vec<CanonicalExecutionRow>,
    input: &ParquetMarketDataIngressInput,
    batches: &mut Vec<CsvIngressBatch>,
    peak_batch_rows: &mut usize,
    live_bytes: &mut FileIngressLiveByteLedger,
    canceled: &mut C,
) -> ParquetResult<()>
where
    C: FnMut(&CsvIngressProgress) -> bool,
{
    let batch = execution_record_batch(rows).map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error)
    })?;
    reserve_live_bytes(
        live_bytes,
        FileIngressLiveMemory::OutputArrowBatch,
        batch.get_array_memory_size(),
    )?;
    let logical_hash = logical_record_batch_hash(&batch, execution_logical_fields())
        .map_err(|error| ParquetMarketDataIngressError::new("parquet_decode_failed", error))?;
    writer.write(&batch).map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
    })?;
    writer.flush().map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
    })?;
    drop(batch);
    live_bytes.release(FileIngressLiveMemory::OutputArrowBatch);
    let sequence = batches.len();
    let row_count = rows.len();
    *peak_batch_rows = (*peak_batch_rows).max(row_count);
    let metadata = ingress_batch(
        input,
        &logical_hash,
        sequence,
        row_count,
        rows[0].event_ns,
        rows.iter().map(|row| row.event_ns).max().unwrap(),
        rows.iter().map(|row| row.available_ns).max().unwrap(),
        CsvIngressPayload {
            kind: "execution_ohlcv_bars".to_string(),
            feature_id: None,
            columns: [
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
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
        },
        None,
    );
    let progress = metadata.progress.clone();
    batches.push(metadata);
    rows.clear();
    reserve_live_bytes(
        live_bytes,
        FileIngressLiveMemory::PendingCanonicalRows,
        canonical_execution_rows_live_bytes(rows),
    )?;
    if canceled(&progress) {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_canceled_between_batches",
            "Parquet ingress canceled between complete output batches",
        ));
    }
    Ok(())
}

fn run_reference<C>(
    input: &ParquetMarketDataIngressInput,
    source: &PreflightSource,
    staged: &Path,
    canceled: &mut C,
) -> ParquetResult<DirectRunResult>
where
    C: FnMut(&CsvIngressProgress) -> bool,
{
    let reference = input.reference.as_ref().unwrap();
    let source_path = input.source_path.as_ref().unwrap();
    let source_hash = hash_file(Path::new(source_path))?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(staged)
        .map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
        })?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(input.batch_rows))
        .set_max_row_group_bytes(Some(FILE_INGRESS_MAX_DECODED_BATCH_BYTES))
        .build();
    let mut writer =
        ArrowWriter::try_new(file, reference_schema(), Some(properties)).map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
        })?;
    let source_file = File::open(&source.path).map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_source_unavailable", error.to_string())
    })?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(source_file)
        .map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_footer_invalid", error.to_string())
        })?
        .with_batch_size(input.batch_rows)
        .build()
        .map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_decode_failed", error.to_string())
        })?;
    let indexes = reference_indexes(&source.schema, reference)?;
    let mut live_bytes = FileIngressLiveByteLedger::new(FILE_INGRESS_MAX_DECODED_BATCH_BYTES);
    let mut batches = Vec::new();
    let mut peak_batch_rows = 0usize;
    let mut seen_row_ids = BTreeSet::new();
    let mut previous_event: Option<i64> = None;
    for source_batch in reader {
        let source_batch = source_batch.map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_decode_failed", error.to_string())
        })?;
        if source_batch.num_rows() == 0 {
            continue;
        }
        reserve_live_bytes(
            &mut live_bytes,
            FileIngressLiveMemory::SourceDecodedBuffers,
            source_batch.get_array_memory_size(),
        )?;
        let mut rows = Vec::with_capacity(source_batch.num_rows());
        reserve_live_bytes(
            &mut live_bytes,
            FileIngressLiveMemory::PendingCanonicalRows,
            canonical_reference_rows_live_bytes(&rows),
        )?;
        for row in 0..source_batch.num_rows() {
            let event = time_value(source_batch.column(indexes[0]).as_ref(), row)?;
            let available = time_value(source_batch.column(indexes[1]).as_ref(), row)?;
            let event_ns = parse_timestamp(&event)?;
            let available_ns = parse_timestamp(&available)?;
            if available_ns < event_ns {
                return Err(ParquetMarketDataIngressError::new(
                    "parquet_reference_availability_invalid",
                    "reference available_timestamp precedes event_timestamp",
                ));
            }
            if previous_event.is_some_and(|previous| event_ns < previous) {
                return Err(ParquetMarketDataIngressError::new(
                    "parquet_out_of_order_row_key",
                    "reference event timestamps are out of order",
                ));
            }
            previous_event = Some(event_ns);
            let source_row_id = string_value(source_batch.column(indexes[5]).as_ref(), row)?;
            if !seen_row_ids.insert(source_row_id.clone()) {
                return Err(ParquetMarketDataIngressError::new(
                    "parquet_duplicate_row_key",
                    "reference source_row_id is duplicated",
                ));
            }
            rows.push(CanonicalReferenceRow {
                feature_id: reference.feature_id.clone(),
                symbol: string_value(source_batch.column(indexes[2]).as_ref(), row)?,
                value: price_value(source_batch.column(indexes[3]).as_ref(), row)?,
                event_ns,
                available_ns,
                source_session_label: string_value(source_batch.column(indexes[4]).as_ref(), row)?,
                source_row_id,
            });
            reserve_live_bytes(
                &mut live_bytes,
                FileIngressLiveMemory::PendingCanonicalRows,
                canonical_reference_rows_live_bytes(&rows),
            )?;
        }
        flush_reference(
            &mut writer,
            &rows,
            input,
            &mut batches,
            &mut peak_batch_rows,
            &mut live_bytes,
            canceled,
        )?;
        drop(rows);
        live_bytes.release(FileIngressLiveMemory::PendingCanonicalRows);
        drop(source_batch);
        live_bytes.release(FileIngressLiveMemory::SourceDecodedBuffers);
    }
    if batches.is_empty() {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_decode_failed",
            "reference source contains no rows",
        ));
    }
    writer.finish().map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
    })?;
    Ok(DirectRunResult {
        source_hash,
        row_count: batches.iter().map(|batch| batch.row_count).sum(),
        peak_batch_rows,
        peak_decoded_batch_bytes: live_bytes.peak(),
        batches,
    })
}

#[allow(clippy::too_many_arguments)]
fn flush_reference<C>(
    writer: &mut ArrowWriter<File>,
    rows: &[CanonicalReferenceRow],
    input: &ParquetMarketDataIngressInput,
    batches: &mut Vec<CsvIngressBatch>,
    peak_batch_rows: &mut usize,
    live_bytes: &mut FileIngressLiveByteLedger,
    canceled: &mut C,
) -> ParquetResult<()>
where
    C: FnMut(&CsvIngressProgress) -> bool,
{
    if rows.is_empty() {
        return Ok(());
    }
    let batch = reference_record_batch(rows).map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error)
    })?;
    reserve_live_bytes(
        live_bytes,
        FileIngressLiveMemory::OutputArrowBatch,
        batch.get_array_memory_size(),
    )?;
    let logical_hash = logical_record_batch_hash(&batch, reference_logical_fields())
        .map_err(|error| ParquetMarketDataIngressError::new("parquet_decode_failed", error))?;
    writer.write(&batch).map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
    })?;
    writer.flush().map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_atomic_publish_failed", error.to_string())
    })?;
    drop(batch);
    live_bytes.release(FileIngressLiveMemory::OutputArrowBatch);
    let sequence = batches.len();
    *peak_batch_rows = (*peak_batch_rows).max(rows.len());
    let reference = input.reference.as_ref().unwrap();
    let metadata = ingress_batch(
        input,
        &logical_hash,
        sequence,
        rows.len(),
        rows[0].event_ns,
        rows.iter().map(|row| row.event_ns).max().unwrap(),
        rows.iter().map(|row| row.available_ns).max().unwrap(),
        CsvIngressPayload {
            kind: "scalar_reference_rows".to_string(),
            feature_id: Some(reference.feature_id.clone()),
            columns: [
                "feature_id",
                "symbol",
                "value",
                "event_timestamp",
                "available_timestamp",
                "source_session_label",
                "source_row_id",
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
        },
        Some(CsvReferenceMetadata {
            source: CsvReferenceSourceMetadata {
                kind: "local_file".to_string(),
                path: input.source_path.clone().unwrap(),
                event_time_column: reference.columns.event_timestamp.clone(),
                available_time_column: reference.columns.available_timestamp.clone(),
            },
            source_calendar_id: reference.source_calendar_id.clone(),
            timezone: reference.timezone.clone(),
            columns: reference.columns.clone(),
            availability_identity: reference.availability_identity.clone(),
        }),
    );
    let progress = metadata.progress.clone();
    batches.push(metadata);
    if canceled(&progress) {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_canceled_between_batches",
            "Parquet ingress canceled between complete output batches",
        ));
    }
    Ok(())
}

fn finalize_result(
    input: &ParquetMarketDataIngressInput,
    result: DirectRunResult,
) -> ParquetResult<ParquetMarketDataIngressResult> {
    Ok(CsvMarketDataIngressResult {
        schema_version: PARQUET_RESULT_SCHEMA.to_string(),
        connector_id: PARQUET_CONNECTOR_ID.to_string(),
        transport: "arrow_record_batch".to_string(),
        output_contract: "market_data_ingress_batch.v1".to_string(),
        ingress_path: input.ingress_path.clone(),
        ingress_artifact_hash: hash_file(Path::new(&input.ingress_path))?,
        source_hash: result.source_hash,
        row_count: result.row_count,
        batch_count: result.batches.len(),
        peak_batch_rows: result.peak_batch_rows,
        peak_decoded_batch_bytes: result.peak_decoded_batch_bytes,
        batches: result.batches,
        execution_stream: input.execution_stream.clone(),
        session_model: input.session_model.clone(),
    })
}

#[allow(clippy::too_many_arguments)]
fn ingress_batch(
    input: &ParquetMarketDataIngressInput,
    source_hash: &str,
    sequence: usize,
    row_count: usize,
    start_ns: i64,
    end_ns: i64,
    through_ns: i64,
    payload: CsvIngressPayload,
    reference_metadata: Option<CsvReferenceMetadata>,
) -> CsvIngressBatch {
    CsvIngressBatch {
        schema_version: "market_data_ingress_batch.v1".to_string(),
        contract_id: "lo2cin4bt.market_data_ingress_batch.v1".to_string(),
        batch_id: format!("{}-{sequence:06}", input.source_identity.source_id),
        source_id: input.source_identity.source_id.clone(),
        stream_role: input.stream_role.clone(),
        provider_id: input.source_identity.provider_id.clone(),
        connector_id: PARQUET_CONNECTOR_ID.to_string(),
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
            rows_completed: row_count,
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

fn execution_time_value(
    array: &dyn Array,
    row: usize,
    row_key_kind: &str,
) -> ParquetResult<String> {
    let value = time_value(array, row)?;
    if row_key_kind == "session_label" && matches!(array.data_type(), DataType::Timestamp(_, _)) {
        let timestamp = DateTime::parse_from_rfc3339(&value).map_err(|_| {
            ParquetMarketDataIngressError::new(
                "parquet_schema_invalid",
                "timestamp row key is invalid",
            )
        })?;
        return Ok(timestamp.format("%Y-%m-%d").to_string());
    }
    Ok(value)
}

fn reference_indexes(
    schema: &arrow_schema::Schema,
    reference: &CsvReferenceSpec,
) -> ParquetResult<[usize; 6]> {
    let names = [
        reference.columns.event_timestamp.as_str(),
        reference.columns.available_timestamp.as_str(),
        reference.columns.symbol.as_str(),
        reference.columns.value.as_str(),
        reference.columns.source_session_label.as_str(),
        reference.columns.source_row_id.as_str(),
    ];
    let indexes = names
        .into_iter()
        .map(|name| schema.index_of(name))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_field_manifest_invalid", error.to_string())
        })?;
    Ok(indexes.try_into().expect("six mapped reference columns"))
}

fn required_text<'a>(value: &'a Value, field: &str) -> ParquetResult<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .ok_or_else(|| {
            ParquetMarketDataIngressError::new(
                "parquet_validation_contract_invalid",
                format!("execution_stream.{field} is required"),
            )
        })
}

fn validate_row_key_order_ns(previous_ns: Option<i64>, current_ns: i64) -> ParquetResult<()> {
    if let Some(previous) = previous_ns {
        if current_ns == previous {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_duplicate_row_key",
                "row key is duplicated",
            ));
        }
        if current_ns < previous {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_out_of_order_row_key",
                "row keys are out of order",
            ));
        }
    }
    Ok(())
}

fn parse_execution_row_key(kind: &str, raw: &str) -> ParquetResult<(String, i64)> {
    match kind {
        "session_label" => {
            let date = NaiveDate::parse_from_str(raw, "%Y-%m-%d").map_err(|_| {
                ParquetMarketDataIngressError::new(
                    "parquet_schema_invalid",
                    "session label must use YYYY-MM-DD",
                )
            })?;
            let event_ns = date
                .and_hms_opt(0, 0, 0)
                .and_then(|dt| dt.and_utc().timestamp_nanos_opt())
                .ok_or_else(|| {
                    ParquetMarketDataIngressError::new(
                        "parquet_schema_invalid",
                        "session label timestamp is out of nanosecond range",
                    )
                })?;
            Ok((raw.to_string(), event_ns))
        }
        "event_timestamp" => {
            let event_ns = parse_timestamp(raw)?;
            let event = DateTime::<Utc>::from_timestamp(
                event_ns.div_euclid(1_000_000_000),
                event_ns.rem_euclid(1_000_000_000) as u32,
            )
            .ok_or_else(|| {
                ParquetMarketDataIngressError::new(
                    "parquet_schema_invalid",
                    "timestamp is out of range",
                )
            })?;
            Ok((event.format("%Y-%m-%d").to_string(), event_ns))
        }
        _ => Err(ParquetMarketDataIngressError::new(
            "parquet_validation_contract_invalid",
            "row_key_kind must be session_label or event_timestamp",
        )),
    }
}

fn parse_timestamp(raw: &str) -> ParquetResult<i64> {
    DateTime::parse_from_rfc3339(raw)
        .map_err(|_| {
            ParquetMarketDataIngressError::new(
                "parquet_schema_invalid",
                "timestamp must be RFC3339 with offset",
            )
        })?
        .timestamp_nanos_opt()
        .ok_or_else(|| {
            ParquetMarketDataIngressError::new(
                "parquet_schema_invalid",
                "timestamp is out of range",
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

fn hash_execution_sources(input: &ParquetMarketDataIngressInput) -> ParquetResult<String> {
    let mut hasher = Sha256::new();
    for field in WIDE_FIELDS {
        hasher.update(field.as_bytes());
        hasher.update([0]);
        hash_file_into(&mut hasher, Path::new(&input.field_paths[field].path))?;
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn hash_file(path: &Path) -> ParquetResult<String> {
    let mut hasher = Sha256::new();
    hash_file_into(&mut hasher, path)?;
    Ok(format!("{:x}", hasher.finalize()))
}

fn hash_file_into(hasher: &mut Sha256, path: &Path) -> ParquetResult<()> {
    let mut file = File::open(path).map_err(|error| {
        ParquetMarketDataIngressError::new("parquet_source_unavailable", error.to_string())
    })?;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).map_err(|error| {
            ParquetMarketDataIngressError::new("parquet_source_unavailable", error.to_string())
        })?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(())
}

fn string_value(array: &dyn Array, row: usize) -> ParquetResult<String> {
    if array.is_null(row) {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_missing_value",
            "null scalar is not allowed",
        ));
    }
    match array.data_type() {
        DataType::Utf8 => Ok(array
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(row)
            .to_string()),
        DataType::LargeUtf8 => Ok(array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap()
            .value(row)
            .to_string()),
        _ => Err(ParquetMarketDataIngressError::new(
            "parquet_schema_invalid",
            "mapped text column must be UTF-8",
        )),
    }
}

fn time_value(array: &dyn Array, row: usize) -> ParquetResult<String> {
    if array.is_null(row) {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_missing_value",
            "null time is not allowed",
        ));
    }
    match array.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => string_value(array, row),
        DataType::Date32 => {
            let days = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap()
                .value(row);
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
            epoch
                .checked_add_signed(Duration::days(i64::from(days)))
                .map(|value| value.format("%Y-%m-%d").to_string())
                .ok_or_else(|| {
                    ParquetMarketDataIngressError::new(
                        "parquet_schema_invalid",
                        "date32 is out of range",
                    )
                })
        }
        DataType::Timestamp(unit, timezone)
            if timezone.as_deref() == Some("UTC") =>
        {
            let value = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .unwrap()
                    .value(row)
                    .checked_mul(1_000_000_000),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap()
                    .value(row)
                    .checked_mul(1_000_000),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .value(row)
                    .checked_mul(1_000),
                TimeUnit::Nanosecond => Some(
                    array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap()
                        .value(row),
                ),
            }
            .ok_or_else(|| {
                ParquetMarketDataIngressError::new(
                    "parquet_schema_invalid",
                    "timestamp is out of range",
                )
            })?;
            DateTime::<Utc>::from_timestamp(
                value.div_euclid(1_000_000_000),
                value.rem_euclid(1_000_000_000) as u32,
            )
            .map(|value| value.to_rfc3339_opts(SecondsFormat::AutoSi, true))
            .ok_or_else(|| {
                ParquetMarketDataIngressError::new(
                    "parquet_schema_invalid",
                    "timestamp is out of range",
                )
            })
        }
        _ => Err(ParquetMarketDataIngressError::new(
            "parquet_schema_invalid",
            "unsupported time physical type",
        )),
    }
}

fn price_value(array: &dyn Array, row: usize) -> ParquetResult<f64> {
    if array.is_null(row) {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_missing_value",
            "null numeric value is not allowed",
        ));
    }
    let (value, integer_exact) = numeric_f64(array, row)?;
    if !value.is_finite() {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_non_finite_value",
            "numeric value must be finite",
        ));
    }
    if !integer_exact {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_numeric_conversion_ambiguous",
            "integer price cannot be represented exactly as float64",
        ));
    }
    Ok(value)
}

fn volume_value(array: &dyn Array, row: usize) -> ParquetResult<f64> {
    if array.is_null(row) {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_missing_value",
            "null volume is not allowed",
        ));
    }
    let (value, integer_exact) = numeric_f64(array, row)?;
    if !value.is_finite() {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_non_finite_value",
            "volume must be finite",
        ));
    }
    if value < 0.0 {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_volume_negative",
            "volume must be non-negative",
        ));
    }
    if !integer_exact {
        return Err(ParquetMarketDataIngressError::new(
            "parquet_numeric_conversion_ambiguous",
            "integer volume cannot be represented exactly as float64",
        ));
    }
    Ok(value)
}

fn numeric_f64(array: &dyn Array, row: usize) -> ParquetResult<(f64, bool)> {
    match array.data_type() {
        DataType::Float32 => Ok((
            f64::from(
                array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap()
                    .value(row),
            ),
            true,
        )),
        DataType::Float64 => Ok((
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(row),
            true,
        )),
        _ => {
            let (integer, _) = integer_i128(array, row)?;
            let exact =
                (-9_007_199_254_740_992_i128..=9_007_199_254_740_992_i128).contains(&integer);
            Ok((integer as f64, exact))
        }
    }
}

fn integer_i128(array: &dyn Array, row: usize) -> ParquetResult<(i128, bool)> {
    macro_rules! signed {
        ($ty:ty) => {
            i128::from(array.as_any().downcast_ref::<$ty>().unwrap().value(row))
        };
    }
    macro_rules! unsigned {
        ($ty:ty) => {
            i128::from(array.as_any().downcast_ref::<$ty>().unwrap().value(row))
        };
    }
    let value = match array.data_type() {
        DataType::Int8 => signed!(Int8Array),
        DataType::Int16 => signed!(Int16Array),
        DataType::Int32 => signed!(Int32Array),
        DataType::Int64 => signed!(Int64Array),
        DataType::UInt8 => unsigned!(UInt8Array),
        DataType::UInt16 => unsigned!(UInt16Array),
        DataType::UInt32 => unsigned!(UInt32Array),
        DataType::UInt64 => unsigned!(UInt64Array),
        _ => {
            return Err(ParquetMarketDataIngressError::new(
                "parquet_schema_invalid",
                "numeric physical type is unsupported",
            ));
        }
    };
    Ok((value, true))
}

#[cfg(test)]
mod wave2a_tests {
    use super::*;
    use crate::csv_market_data_ingress::{CsvAvailabilityIdentity, CsvReferenceColumns};
    use arrow_array::ArrayRef;
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    fn make_ref_input(src: &Path, out: &Path) -> ParquetMarketDataIngressInput {
        ParquetMarketDataIngressInput {
            schema_version: PARQUET_REQUEST_SCHEMA.to_string(),
            connector_id: PARQUET_CONNECTOR_ID.to_string(),
            stream_role: "reference".to_string(),
            mode: "reference_table".to_string(),
            source_identity: CsvSourceIdentity {
                source_id: "f1".to_string(),
                provider_id: "parquet".to_string(),
                connector_id: PARQUET_CONNECTOR_ID.to_string(),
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
            ingress_path: out.to_string_lossy().into_owned(),
            batch_rows: 10,
            max_decoded_batch_bytes: FILE_INGRESS_MAX_DECODED_BATCH_BYTES,
            cancellation: CsvCancellation {
                token_id: "tok".to_string(),
                checkpoint: "between_batches".to_string(),
            },
        }
    }

    #[test]
    fn h11_out_of_range_date_empty_flush_and_reference_guards() {
        // 1. Out-of-range date 1600-01-01 must return Err, not panic.
        assert_eq!(
            parse_execution_row_key("session_label", "1600-01-01")
                .unwrap_err()
                .code,
            "parquet_schema_invalid"
        );

        // 2. flush_reference handles empty rows safely without rows[0] panic.
        let tmp = tempfile::tempdir().unwrap();
        let staged = tmp.path().join("empty_flush.parquet");
        let input = make_ref_input(&tmp.path().join("src.parquet"), &tmp.path().join("out.parquet"));
        let mut writer =
            ArrowWriter::try_new(File::create(&staged).unwrap(), reference_schema(), None).unwrap();
        let mut batches = Vec::new();
        let mut peak = 0usize;
        let mut ledger = FileIngressLiveByteLedger::new(FILE_INGRESS_MAX_DECODED_BATCH_BYTES);
        flush_reference(
            &mut writer,
            &[],
            &input,
            &mut batches,
            &mut peak,
            &mut ledger,
            &mut |_| false,
        )
        .unwrap();
        assert!(batches.is_empty());

        // 3. Lookahead (available < event), out-of-order, duplicate source_row_id,
        //    and non-UTC Timestamp column are all rejected in reference mode.
        let write_ref_parquet = |path: &Path,
                                 tz: Option<&str>,
                                 events: Vec<i64>,
                                 avails: Vec<i64>,
                                 row_ids: Vec<&str>| {
            let ts_type = DataType::Timestamp(
                TimeUnit::Nanosecond,
                tz.map(Arc::<str>::from),
            );
            let schema = Arc::new(Schema::new(vec![
                Field::new("event_timestamp", ts_type.clone(), false),
                Field::new("available_timestamp", ts_type, false),
                Field::new("symbol", DataType::Utf8, false),
                Field::new("value", DataType::Float64, false),
                Field::new("source_session_label", DataType::Utf8, false),
                Field::new("source_row_id", DataType::Utf8, false),
            ]));
            let ev_arr: ArrayRef = match tz {
                Some(z) => Arc::new(TimestampNanosecondArray::from(events).with_timezone(z)),
                None => Arc::new(TimestampNanosecondArray::from(events)),
            };
            let av_arr: ArrayRef = match tz {
                Some(z) => Arc::new(TimestampNanosecondArray::from(avails).with_timezone(z)),
                None => Arc::new(TimestampNanosecondArray::from(avails)),
            };
            let n = row_ids.len();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    ev_arr,
                    av_arr,
                    Arc::new(StringArray::from(vec!["SYM"; n])) as ArrayRef,
                    Arc::new(Float64Array::from(vec![1.0; n])) as ArrayRef,
                    Arc::new(StringArray::from(vec!["2024-01-02"; n])) as ArrayRef,
                    Arc::new(StringArray::from(row_ids)) as ArrayRef,
                ],
            )
            .unwrap();
            let mut w = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
        };

        let t0 = 1_704_153_600_000_000_000i64;
        let t1 = t0 + 60_000_000_000i64;

        // Lookahead: available < event
        let lookahead_src = tmp.path().join("lookahead.parquet");
        write_ref_parquet(&lookahead_src, Some("UTC"), vec![t1], vec![t0], vec!["r1"]);
        let err = run_parquet_market_data_ingress(make_ref_input(
            &lookahead_src,
            &tmp.path().join("out_la.parquet"),
        ))
        .unwrap_err();
        assert_eq!(err.code, "parquet_reference_availability_invalid");

        // Out-of-order events
        let ooo_src = tmp.path().join("ooo.parquet");
        write_ref_parquet(
            &ooo_src,
            Some("UTC"),
            vec![t1, t0],
            vec![t1, t0],
            vec!["r1", "r2"],
        );
        let err = run_parquet_market_data_ingress(make_ref_input(
            &ooo_src,
            &tmp.path().join("out_ooo.parquet"),
        ))
        .unwrap_err();
        assert_eq!(err.code, "parquet_out_of_order_row_key");

        // Duplicate source_row_id
        let dup_src = tmp.path().join("dup.parquet");
        write_ref_parquet(
            &dup_src,
            Some("UTC"),
            vec![t0, t1],
            vec![t0, t1],
            vec!["r1", "r1"],
        );
        let err = run_parquet_market_data_ingress(make_ref_input(
            &dup_src,
            &tmp.path().join("out_dup.parquet"),
        ))
        .unwrap_err();
        assert_eq!(err.code, "parquet_duplicate_row_key");

        // Non-UTC / naive Timestamp rejected
        let naive_src = tmp.path().join("naive.parquet");
        write_ref_parquet(&naive_src, None, vec![t0], vec![t0], vec!["r1"]);
        let err = run_parquet_market_data_ingress(make_ref_input(
            &naive_src,
            &tmp.path().join("out_naive.parquet"),
        ))
        .unwrap_err();
        assert_eq!(err.code, "parquet_schema_invalid");

        // Direct time_value rejects non-UTC Timestamp
        let non_utc_arr = TimestampNanosecondArray::from(vec![t0]).with_timezone("America/New_York");
        assert_eq!(time_value(&non_utc_arr, 0).unwrap_err().code, "parquet_schema_invalid");
    }

    #[test]
    fn m9_parquet_row_key_order_compares_utc_nanos() {
        let (_, t0) =
            parse_execution_row_key("event_timestamp", "2024-01-02T10:00:00+02:00").unwrap();
        let (_, t1) = parse_execution_row_key("event_timestamp", "2024-01-02T09:00:00Z").unwrap();
        let (_, t2) =
            parse_execution_row_key("event_timestamp", "2024-01-02T09:00:00.25Z").unwrap();
        validate_row_key_order_ns(None, t0).unwrap();
        validate_row_key_order_ns(Some(t0), t1).unwrap();
        validate_row_key_order_ns(Some(t1), t2).unwrap();
        assert_eq!(
            validate_row_key_order_ns(Some(t2), t1).unwrap_err().code,
            "parquet_out_of_order_row_key"
        );
    }
}
