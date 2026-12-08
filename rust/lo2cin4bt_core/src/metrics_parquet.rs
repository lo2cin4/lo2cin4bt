use crate::arrow_table::{ArrowColumn, ArrowTable, StringColumn, read_parquet as read_arrow_parquet};
use arrow_schema::{DataType, TimeUnit};
use arrow_array::BooleanArray;
#[cfg(test)]
use crate::arrow_table::{df, write_parquet as write_arrow_parquet};
use std::fs::File;
use std::path::Path;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use thiserror::Error;

use crate::metrics::{run_metrics_batch, MetricsBatchInput, MetricsBatchSummary};

#[derive(Debug, Clone, Deserialize)]
pub struct MetricsParquetInput {
    pub parquet_path: String,
    #[serde(default)]
    pub benchmark_parquet_path: Option<String>,
    #[serde(default)]
    pub benchmark_symbol: Option<String>,
    pub time_unit: usize,
    pub risk_free_rate: f64,
    #[serde(default)]
    pub time_contract: Option<MetricsTimeContract>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MetricsTimeContract {
    pub schema_version: String,
    pub event_time: String,
    pub session_label: String,
    pub available_at: String,
    pub timezone: String,
    pub calendar: String,
    pub grain: String,
    pub join_key: String,
    pub projection: String,
    pub periods_per_year: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsPreflightSummary {
    pub status: &'static str,
    pub schema_version: &'static str,
    pub source_rows: usize,
    pub benchmark_rows: usize,
    pub grain: String,
    pub join_key: String,
    pub time_contract: Option<MetricsTimeContract>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
}

#[derive(Debug, Error)]
pub enum MetricsParquetError {
    #[error("failed to read parquet: {0}")]
    Read(String),
    #[error("parquet metrics input requires Equity_value")]
    MissingEquity,
    #[error("parquet metrics input requires Backtest_id")]
    MissingBacktestId,
    #[error("parquet metrics input requires Session_label")]
    MissingSessionLabel,
    #[error("parquet column is incomplete or non-finite: {0}")]
    InvalidColumn(String),
    #[error("parquet contains no rows")]
    Empty,
    #[error("failed to compute metrics from parquet: {0}")]
    Metrics(String),
    #[error("benchmark parquet is invalid: {0}")]
    InvalidBenchmark(String),
    #[error("metrics time contract is invalid: {0}")]
    InvalidTimeContract(String),
}

pub fn run_metrics_parquet(
    input: MetricsParquetInput,
) -> Result<MetricsBatchSummary, MetricsParquetError> {
    let time_contract = require_time_contract(&input)?;
    let df = read_metrics_parquet(&input.parquet_path)?;
    metrics_from_dataframe(&input, &df, time_contract)
}

fn metrics_from_dataframe(input: &MetricsParquetInput, df: &ArrowTable, time_contract: &MetricsTimeContract) -> Result<MetricsBatchSummary, MetricsParquetError> {
    let benchmark = match input.benchmark_parquet_path.as_deref() {
        Some(path) => Some(read_benchmark_parquet(
            path,
            input.benchmark_symbol.as_deref().unwrap_or(""),
        )?),
        None => None,
    };
    metrics_from_dataframe_with_benchmark(input, df, time_contract, benchmark.as_ref())
}

fn metrics_from_dataframe_with_benchmark(input: &MetricsParquetInput, df: &ArrowTable, time_contract: &MetricsTimeContract, benchmark: Option<&ArrowTable>) -> Result<MetricsBatchSummary, MetricsParquetError> {
    let benchmark_symbol = input.benchmark_symbol.as_deref().unwrap_or("");
    let periods_per_year =
        validate_time_contract(df, benchmark, time_contract, input.time_unit)?;
    let batch = metrics_batch_from_dataframe(
        df,
        benchmark,
        benchmark_symbol,
        time_contract,
        periods_per_year,
        input.risk_free_rate,
    )?;
    run_metrics_batch(batch).map_err(|exc| MetricsParquetError::Metrics(exc.to_string()))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsParquetFilesInput {
    pub metrics: MetricsParquetInput,
    pub parquet_filename: String,
    pub metadata_filename: String,
}

fn metrics_file_hash(path: &Path) -> Result<String, MetricsParquetError> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut file = File::open(path).map_err(|error| MetricsParquetError::Read(error.to_string()))?;
    let mut buffer = [0_u8; 65536];
    let mut hash = Sha256::new();
    loop {
        let count = file.read(&mut buffer).map_err(|error| MetricsParquetError::Read(error.to_string()))?;
        if count == 0 { break; }
        hash.update(&buffer[..count]);
    }
    Ok(format!("sha256:{:x}", hash.finalize()))
}

// Preserve every source column and row while bounding decoded financial input
// to one contiguous candidate. Footer statistics never establish identity.
fn visit_candidate_frames(
    path: &Path,
    mut visit: impl FnMut(&str, &ArrowTable) -> Result<(), MetricsParquetError>,
) -> Result<usize, MetricsParquetError> {
    use arrow_array::{Array, LargeStringArray, StringArray, StringViewArray};
    use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
    use parquet::file::properties::WriterProperties;
    let fail = |error: String| MetricsParquetError::Read(error);
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(|error| fail(error.to_string()))?)
        .map_err(|error| fail(error.to_string()))?;
    let schema = builder.schema().clone();
    let id_column = schema.index_of("Backtest_id").map_err(|_| MetricsParquetError::MissingBacktestId)?;
    let expected_rows = usize::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| fail("metrics source row count is invalid".into()))?;
    let reader = builder.with_batch_size(8192).build().map_err(|error| fail(error.to_string()))?;
    let mut seen = HashSet::new();
    let mut current: Option<(String, tempfile::NamedTempFile, ArrowWriter<File>)> = None;
    let finish = |candidate: (String, tempfile::NamedTempFile, ArrowWriter<File>), visit: &mut dyn FnMut(&str, &ArrowTable) -> Result<(), MetricsParquetError>| {
        let (id, shard, writer) = candidate;
        writer.close().map_err(|error| fail(error.to_string()))?;
        shard.as_file().sync_all().map_err(|error| fail(error.to_string()))?;
        let frame = read_metrics_parquet(&shard.path().to_string_lossy())?;
        visit(&id, &frame)
    };
    let mut rows = 0usize;
    for batch in reader {
        let batch = batch.map_err(|error| fail(error.to_string()))?;
        let array = batch.column(id_column);
        let identity = |index: usize| -> Result<&str, MetricsParquetError> {
            if array.is_null(index) {
                return Err(MetricsParquetError::InvalidColumn("Backtest_id".into()));
            }
            let value = if let Some(values) = array.as_any().downcast_ref::<StringArray>() {
                values.value(index)
            } else if let Some(values) = array.as_any().downcast_ref::<LargeStringArray>() {
                values.value(index)
            } else if let Some(values) = array.as_any().downcast_ref::<StringViewArray>() {
                values.value(index)
            } else {
                return Err(fail("Backtest_id must be a string column".into()));
            };
            if value.trim().is_empty() {
                return Err(MetricsParquetError::InvalidColumn("Backtest_id".into()));
            }
            Ok(value)
        };
        let mut offset = 0;
        while offset < batch.num_rows() {
            let id = identity(offset)?;
            let mut end = offset + 1;
            while end < batch.num_rows() && identity(end)? == id { end += 1; }
            if current.as_ref().map(|candidate| candidate.0.as_str()) != Some(id) {
                if let Some(candidate) = current.take() { finish(candidate, &mut visit)?; }
                if !seen.insert(id.to_string()) {
                    return Err(MetricsParquetError::Metrics(format!("duplicate Backtest_id group: {id}")));
                }
                let shard = tempfile::NamedTempFile::new().map_err(|error| fail(error.to_string()))?;
                let properties = WriterProperties::builder().set_max_row_group_row_count(Some(8192)).build();
                let writer = ArrowWriter::try_new(shard.reopen().map_err(|error| fail(error.to_string()))?, schema.clone(), Some(properties))
                    .map_err(|error| fail(error.to_string()))?;
                current = Some((id.to_string(), shard, writer));
            }
            current.as_mut().unwrap().2.write(&batch.slice(offset, end - offset))
                .map_err(|error| fail(error.to_string()))?;
            offset = end;
        }
        rows = rows.checked_add(batch.num_rows()).ok_or_else(|| fail("metrics row count overflow".into()))?;
    }
    if let Some(candidate) = current.take() { finish(candidate, &mut visit)?; }
    if rows == 0 { return Err(MetricsParquetError::Empty); }
    if rows != expected_rows { return Err(fail("metrics source row count differs".into())); }
    Ok(rows)
}

fn metrics_output_dataframe(df: &ArrowTable, summary: &mut MetricsBatchSummary) -> Result<ArrowTable, MetricsParquetError> {
    let fail = |error: String| MetricsParquetError::Read(error);
    summary.enriched_rows.sort_by_key(|row| row.row_index);
    if summary.enriched_rows.len() != df.height() || summary.enriched_rows.iter().enumerate().any(|(index, row)| index != row.row_index) {
        return Err(fail("metrics enrichment row identity differs".into()));
    }
    let columns = ["Time", "Session_label", "Equity_value", "Backtest_id"].iter().filter_map(|name| df.column(name).ok().map(ArrowColumn::metrics_output_column)).collect::<Vec<_>>();
    let mut output = ArrowTable::new(df.height(), columns).map_err(|error| fail(error.to_string()))?;
    output.with_column(ArrowColumn::from_values("Drawdown", summary.enriched_rows.iter().map(|row| row.drawdown).collect::<Vec<_>>())).map_err(|error| fail(error.to_string()))?;
    for (name, values) in [
        ("BAH_Equity", summary.enriched_rows.iter().map(|row| row.bah_equity).collect::<Vec<_>>()),
        ("BAH_Return", summary.enriched_rows.iter().map(|row| row.bah_return).collect::<Vec<_>>()),
        ("BAH_Drawdown", summary.enriched_rows.iter().map(|row| row.bah_drawdown).collect::<Vec<_>>()),
    ] { output.with_column(ArrowColumn::from_values(name, values)).map_err(|error| fail(error.to_string()))?; }
    Ok(output)
}

fn metrics_metadata_rows(summary: &MetricsBatchSummary) -> Result<Vec<serde_json::Value>, MetricsParquetError> {
    summary.metrics.iter().map(|row| {
        let mut value = serde_json::to_value(row).map_err(|error| MetricsParquetError::Read(error.to_string()))?;
        value["Annualization"] = serde_json::to_value(&summary.annualization).map_err(|error| MetricsParquetError::Read(error.to_string()))?;
        value["Metrics_kernel"] = serde_json::json!("rust_metrics_parquet_v1");
        Ok(value)
    }).collect()
}

/// Publish the exact existing metrics kernel output without a row-sized JSON reply.
pub fn run_metrics_parquet_files(input: MetricsParquetFilesInput) -> Result<serde_json::Value, MetricsParquetError> {
    use std::io::Write;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties, file::metadata::KeyValue};
    use serde_json::json;
    let fail = |message: String| MetricsParquetError::Read(message);
    for (filename, extension) in [(&input.parquet_filename, ".parquet"), (&input.metadata_filename, ".json")] {
        if filename.is_empty() || filename.contains(['/', '\\', ':', '\0']) || !filename.ends_with(extension) || Path::new(filename).components().count() != 1 {
            return Err(fail("metrics output requires a contained filename".into()));
        }
    }
    let source = Path::new(&input.metrics.parquet_path).canonicalize().map_err(|error| fail(error.to_string()))?;
    let root = source.parent().and_then(Path::parent).ok_or_else(|| fail("metrics source has no managed root".into()))?;
    let output_dir = root.join("metricstracker");
    std::fs::create_dir_all(&output_dir).map_err(|error| fail(error.to_string()))?;
    let canonical_output = output_dir.canonicalize().map_err(|error| fail(error.to_string()))?;
    if canonical_output.parent() != Some(root) { return Err(fail("metrics output escaped its managed root".into())); }
    let parquet_path = output_dir.join(&input.parquet_filename);
    let metadata_path = output_dir.join(&input.metadata_filename);
    if parquet_path.exists() || metadata_path.exists() { return Err(fail("metrics output already exists".into())); }
    let source_hash = metrics_file_hash(&source)?;
    let time_contract = require_time_contract(&input.metrics)?;
    let benchmark = match input.metrics.benchmark_parquet_path.as_deref() {
        Some(path) => Some(read_benchmark_parquet(path, input.metrics.benchmark_symbol.as_deref().unwrap_or(""))?),
        None => None,
    };
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&source).map_err(|error| fail(error.to_string()))?).map_err(|error| fail(error.to_string()))?;
    let metadata: Vec<_> = reader.schema().metadata().iter()
        .filter(|(key, _)| !matches!(key.as_str(), "batch_metadata" | "ARROW:schema"))
        .map(|(key, value)| KeyValue::new(key.clone(), Some(value.clone())))
        .collect();
    drop(reader);
    let parquet_file = tempfile::NamedTempFile::new_in(&output_dir).map_err(|error| fail(error.to_string()))?;
    let mut parquet_writer = None;
    let mut metadata_rows = Vec::new();
    let source_rows = visit_candidate_frames(&source, |id, df| {
        let mut summary = metrics_from_dataframe_with_benchmark(&input.metrics, df, time_contract, benchmark.as_ref())?;
        if summary.metrics.len() != 1 || summary.metrics[0].backtest_id != id {
            return Err(fail("metrics candidate identity differs".into()));
        }
        let output = metrics_output_dataframe(df, &mut summary)?;
        if parquet_writer.is_none() {
            let properties = WriterProperties::builder()
                .set_compression(Compression::ZSTD(Default::default()))
                .set_key_value_metadata(Some(metadata.clone()))
                .set_max_row_group_row_count(Some(8192))
                .build();
            parquet_writer = Some(ArrowWriter::try_new(
                parquet_file.reopen().map_err(|error| fail(error.to_string()))?,
                output.schema().clone(),
                Some(properties),
            ).map_err(|error| fail(error.to_string()))?);
        }
        for batch in output.batches() {
            parquet_writer.as_mut().unwrap().write(&batch.map_err(MetricsParquetError::Read)?)
                .map_err(|error| fail(error.to_string()))?;
        }
        metadata_rows.extend(metrics_metadata_rows(&summary)?);
        Ok(())
    })?;
    let parquet_writer = parquet_writer.ok_or(MetricsParquetError::Empty)?;
    parquet_writer.close().map_err(|error| fail(error.to_string()))?;
    parquet_file.as_file().sync_all().map_err(|error| fail(error.to_string()))?;
    let written = ParquetRecordBatchReaderBuilder::try_new(parquet_file.reopen().map_err(|error| fail(error.to_string()))?)
        .map_err(|error| fail(error.to_string()))?;
    if written.metadata().file_metadata().num_rows() != source_rows as i64 {
        return Err(fail("metrics output row count differs".into()));
    }
    drop(written);
    let mut metadata_file = tempfile::NamedTempFile::new_in(&output_dir).map_err(|error| fail(error.to_string()))?;
    metadata_file.write_all(&serde_json::to_vec_pretty(&metadata_rows).map_err(|error| fail(error.to_string()))?).map_err(|error| fail(error.to_string()))?;
    metadata_file.as_file().sync_all().map_err(|error| fail(error.to_string()))?;
    if metrics_file_hash(&source)? != source_hash { return Err(fail("metrics source changed during publication".into())); }
    let parquet_hash = metrics_file_hash(parquet_file.path())?;
    let metadata_hash = metrics_file_hash(metadata_file.path())?;
    parquet_file.persist_noclobber(&parquet_path).map_err(|error| fail(error.to_string()))?;
    metadata_file.persist_noclobber(&metadata_path).map_err(|error| fail(error.to_string()))?;
    Ok(json!({"schema_version":"metrics_files.v1", "parquet_path":parquet_path, "metadata_path":metadata_path, "source_path":source, "source_hash":source_hash, "parquet_hash":parquet_hash, "metadata_hash":metadata_hash, "source_rows":source_rows, "candidate_count":metadata_rows.len()}))
}

/// Validate the canonical metrics handoff without entering the heavy metrics
/// kernel.  The Python side only builds and forwards the typed contract;
/// Rust remains the authority for key identity, coverage, and projection.
pub fn preflight_metrics_parquet(input: MetricsParquetInput) -> MetricsPreflightSummary {
    match preflight_metrics_parquet_checked(&input) {
        Ok((source_rows, benchmark_rows, contract)) => MetricsPreflightSummary {
            status: "compatible",
            schema_version: "metrics_preflight.v1",
            source_rows,
            benchmark_rows,
            grain: contract.grain.clone(),
            join_key: contract.join_key.clone(),
            time_contract: Some(contract),
            error_code: None,
            cause: None,
        },
        Err((code, cause)) => MetricsPreflightSummary {
            status: "rejected",
            schema_version: "metrics_preflight.v1",
            source_rows: 0,
            benchmark_rows: 0,
            grain: String::new(),
            join_key: String::new(),
            time_contract: input.time_contract.clone(),
            error_code: Some(code),
            cause: Some(cause),
        },
    }
}

fn preflight_metrics_parquet_checked(
    input: &MetricsParquetInput,
) -> Result<(usize, usize, MetricsTimeContract), (&'static str, String)> {
    let contract = require_time_contract(input)
        .map_err(|error| (preflight_error_code(&error), error.to_string()))?
        .clone();
    let source_path = Path::new(&input.parquet_path);
    let source_hash = metrics_file_hash(source_path)
        .map_err(|error| ("metrics_preflight.source_invalid", error.to_string()))?;
    let benchmark = match input.benchmark_parquet_path.as_deref() {
        Some(path) => Some(
            read_benchmark_parquet(path, input.benchmark_symbol.as_deref().unwrap_or("")).map_err(
                |error| {
                    (
                        "metrics_preflight.benchmark_schema_invalid",
                        error.to_string(),
                    )
                },
            )?,
        ),
        None => None,
    };
    let source_rows = visit_candidate_frames(source_path, |_, source| {
        validate_time_contract(source, benchmark.as_ref(), &contract, input.time_unit)?;
        if let Some(benchmark) = benchmark.as_ref() {
            validate_benchmark_coverage(source, benchmark,
                input.benchmark_symbol.as_deref().unwrap_or(""), &contract)?;
        }
        Ok(())
    }).map_err(|error| (preflight_error_code(&error), error.to_string()))?;
    if metrics_file_hash(source_path).map_err(|error| ("metrics_preflight.source_invalid", error.to_string()))? != source_hash {
        return Err(("metrics_preflight.source_invalid", "metrics source changed during preflight".into()));
    }
    Ok((
        source_rows,
        benchmark.map_or(0, |frame| frame.height()),
        contract,
    ))
}

fn preflight_error_code(error: &MetricsParquetError) -> &'static str {
    let message = error.to_string();
    if message.contains("metrics_time_contract.v1 is required") {
        "metrics_preflight.time_contract_missing"
    } else if message.contains("periods_per_year") {
        "metrics_preflight.periods_authority_conflict"
    } else if message.contains("grain, join_key and projection") {
        "metrics_preflight.grain_mismatch"
    } else if message.contains("coverage") || message.contains("cover every") {
        "metrics_preflight.benchmark_coverage_mismatch"
    } else if message.contains("schema_version") {
        "metrics_preflight.time_contract_schema_unknown"
    } else if matches!(error, MetricsParquetError::InvalidTimeContract(_)) {
        "metrics_preflight.time_contract_invalid"
    } else {
        "metrics_preflight.invalid_input"
    }
}

fn require_time_contract(
    input: &MetricsParquetInput,
) -> Result<&MetricsTimeContract, MetricsParquetError> {
    input.time_contract.as_ref().ok_or_else(|| {
        MetricsParquetError::InvalidTimeContract("metrics_time_contract.v1 is required".to_string())
    })
}

fn validate_benchmark_coverage(
    source: &ArrowTable,
    benchmark: &ArrowTable,
    benchmark_symbol: &str,
    contract: &MetricsTimeContract,
) -> Result<(), MetricsParquetError> {
    if benchmark_symbol.trim().is_empty() {
        return Err(MetricsParquetError::InvalidBenchmark(
            "benchmark_symbol is required for coverage validation".to_string(),
        ));
    }
    let source_keys = contract_time_keys(source, contract, false)?;
    let benchmark_keys = contract_time_keys(benchmark, contract, true)?;
    let values =
        required_complete_numeric_column(benchmark, benchmark_symbol)?.ok_or_else(|| {
            MetricsParquetError::InvalidBenchmark(format!(
                "symbol column {benchmark_symbol} is missing"
            ))
        })?;
    if values.iter().any(|value| *value <= 0.0) {
        return Err(MetricsParquetError::InvalidBenchmark(
            "benchmark prices must be positive".to_string(),
        ));
    }
    let mut benchmark_set = HashSet::with_capacity(benchmark_keys.len());
    for key in benchmark_keys {
        if !benchmark_set.insert(key.clone()) {
            return Err(MetricsParquetError::InvalidBenchmark(format!(
                "duplicate benchmark {} key: {key}",
                contract.join_key
            )));
        }
    }
    if contract.grain == "event" {
        let candidate_ids = source
            .column("Backtest_id")
            .map_err(|_| MetricsParquetError::MissingBacktestId)?
            .str()
            .map_err(|error| MetricsParquetError::Read(error.to_string()))?;
        let mut source_set = HashSet::with_capacity(source_keys.len());
        for (candidate_id, key) in candidate_ids.iter().zip(&source_keys) {
            let candidate_id = candidate_id
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| MetricsParquetError::InvalidColumn("Backtest_id".to_string()))?;
            if !source_set.insert((candidate_id, key)) {
                return Err(MetricsParquetError::InvalidTimeContract(
                    "event grain contains duplicate event_time keys within a candidate".to_string(),
                ));
            }
        }
    }
    if source_keys.iter().any(|key| !benchmark_set.contains(key)) {
        return Err(MetricsParquetError::InvalidBenchmark(
            "benchmark prices do not cover every strategy timestamp".to_string(),
        ));
    }
    Ok(())
}

fn read_metrics_parquet(path: &str) -> Result<ArrowTable, MetricsParquetError> {
    let file =
        File::open(Path::new(path)).map_err(|exc| MetricsParquetError::Read(exc.to_string()))?;
    read_arrow_parquet(file)
        .map_err(|exc| MetricsParquetError::Read(exc.to_string()))
}

fn canonical_benchmark_session_label(
    filtered: &ArrowTable,
) -> Result<Option<ArrowColumn>, MetricsParquetError> {
    // Reference rows carry the market session identity separately from the
    // provider event timestamp.  The latter can be a different UTC date for
    // the same session, so it is only a compatibility fallback for older
    // bundles that have no session identity column.
    let column_name = if filtered.column("source_session_label").is_ok() {
        "source_session_label"
    } else if filtered.column("session_label").is_ok() {
        "session_label"
    } else {
        return Ok(None);
    };
    let mut time = filtered
        .column(column_name)
        .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?
        .clone();
    if matches!(column_name, "source_session_label" | "session_label") {
        let casted = time
            .cast(&DataType::Utf8)
            .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?;
        let values = casted
            .str()
            .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?;
        if values
            .iter()
            .any(|value| value.map(|item| item.trim().is_empty()).unwrap_or(true))
        {
            return Err(MetricsParquetError::InvalidBenchmark(
                "benchmark session identity is missing".to_string(),
            ));
        }
    }
    time.rename("Session_label");
    Ok(Some(time))
}

fn canonical_benchmark_frame(
    filtered: &ArrowTable,
    value_column: &str,
    symbol: &str,
) -> Result<ArrowTable, MetricsParquetError> {
    let mut event_time = filtered
        .column("event_timestamp")
        .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?
        .clone();
    event_time.rename("Event_time");
    let session_label = canonical_benchmark_session_label(filtered)?;
    let mut value = filtered
        .column(value_column)
        .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?
        .clone();
    value.rename(symbol);
    let mut columns = vec![event_time];
    if let Some(session_label) = session_label {
        columns.push(session_label);
    }
    columns.push(value);
    ArrowTable::new(filtered.height(), columns)
        .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))
}

pub(crate) fn read_benchmark_parquet(path: &str, symbol: &str) -> Result<ArrowTable, MetricsParquetError> {
    let df = read_metrics_parquet(path)?;
    if df.column("event_timestamp").is_ok()
        && df.column("symbol").is_ok()
        && df.column("close").is_ok()
    {
        if symbol.trim().is_empty() {
            return Err(MetricsParquetError::InvalidBenchmark(
                "benchmark_symbol is required for canonical execution rows".to_string(),
            ));
        }
        let symbols = df
            .column("symbol")
            .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?
            .str()
            .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?;
        let mask = BooleanArray::from_iter(
            symbols
                .iter()
                .map(|value| value.map(|item| item == symbol).unwrap_or(false)),
        );
        let filtered = df
            .filter(&mask)
            .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?;
        return canonical_benchmark_frame(&filtered, "close", symbol);
    }
    if df.column("event_timestamp").is_ok()
        && df.column("symbol").is_ok()
        && df.column("value").is_ok()
    {
        if symbol.trim().is_empty() {
            return Err(MetricsParquetError::InvalidBenchmark(
                "benchmark_symbol is required for canonical reference rows".to_string(),
            ));
        }
        let symbols = df
            .column("symbol")
            .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?
            .str()
            .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?;
        let mask = BooleanArray::from_iter(
            symbols
                .iter()
                .map(|value| value.map(|item| item == symbol).unwrap_or(false)),
        );
        let filtered = df
            .filter(&mask)
            .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?;
        return canonical_benchmark_frame(&filtered, "value", symbol);
    }
    Ok(df)
}

fn metrics_batch_from_dataframe(
    df: &ArrowTable,
    benchmark_df: Option<&ArrowTable>,
    benchmark_symbol: &str,
    time_contract: &MetricsTimeContract,
    periods_per_year: usize,
    risk_free_rate: f64,
) -> Result<MetricsBatchInput, MetricsParquetError> {
    let row_count = df.height();
    if row_count == 0 {
        return Err(MetricsParquetError::Empty);
    }

    let equity = required_complete_numeric_column(df, "Equity_value")?
        .ok_or(MetricsParquetError::MissingEquity)?;
    if equity.iter().any(|value| *value <= 0.0) {
        return Err(MetricsParquetError::InvalidColumn(
            "Equity_value must be positive".to_string(),
        ));
    }
    let backtest_id_values = df.column("Backtest_id")
        .map_err(|_| MetricsParquetError::MissingBacktestId)?
        .str()
        .map_err(|exc| MetricsParquetError::Read(format!("Backtest_id: {exc}")))?;
    let session_labels =
        string_column(df, "Session_label")?.ok_or(MetricsParquetError::MissingSessionLabel)?;
    let (backtest_ids, group_start, group_end) = group_boundaries(backtest_id_values)?;

    let close = required_complete_numeric_column(df, "Close")?;
    if close
        .as_ref()
        .is_some_and(|values| values.iter().any(|value| *value <= 0.0))
    {
        return Err(MetricsParquetError::InvalidColumn(
            "Close must be positive".to_string(),
        ));
    }
    let embedded_bah = required_complete_numeric_column(df, "BAH_Equity")?;
    if embedded_bah
        .as_ref()
        .is_some_and(|values| values.iter().any(|value| *value <= 0.0))
    {
        return Err(MetricsParquetError::InvalidColumn(
            "BAH_Equity must be positive".to_string(),
        ));
    }
    let bah_equity = if let Some(values) = embedded_bah {
        values
    } else if let Some(benchmark) = benchmark_df {
        if benchmark_symbol.trim().is_empty() {
            return Err(MetricsParquetError::InvalidBenchmark(
                "benchmark_symbol is required when benchmark_parquet_path is set".to_string(),
            ));
        }
        build_external_bah_equity(
            df,
            benchmark,
            benchmark_symbol,
            &equity,
            &group_start,
            &group_end,
            time_contract,
        )?
    } else if let Some(close_values) = close.as_deref() {
        build_bah_equity(&equity, close_values, &group_start, &group_end)
    } else {
        // A strategy without a configured benchmark (and without a single
        // close series from which one can be derived) still needs a complete
        // metrics artifact.  Use its own equity as a neutral reference rather
        // than manufacturing NaN benchmark values that make the entire
        // metrics stage fail.  The output remains explicit: no external
        // benchmark was supplied, so benchmark-relative figures are neutral.
        equity.clone()
    };

    Ok(MetricsBatchInput {
        time_unit: periods_per_year,
        risk_free_rate,
        backtest_ids,
        equity,
        bah_equity,
        session_labels,
        close: close
            .map(|values| values.into_iter().map(Some).collect())
            .unwrap_or_default(),
        trade_actions: numeric_column(df, "Trade_action")?.unwrap_or_default(),
        trade_returns: numeric_column(df, "Trade_return")?.unwrap_or_default(),
        position_size: numeric_column(df, "Position_size")?.unwrap_or_default(),
        group_start,
        group_end,
    })
}

pub(crate) fn build_external_bah_equity(
    source: &ArrowTable,
    benchmark: &ArrowTable,
    benchmark_symbol: &str,
    equity: &[f64],
    starts: &[usize],
    ends: &[usize],
    time_contract: &MetricsTimeContract,
) -> Result<Vec<f64>, MetricsParquetError> {
    let source_times = contract_time_keys(source, time_contract, false)?;
    let benchmark_times = contract_time_keys(benchmark, time_contract, true)?;
    let benchmark_values = required_complete_numeric_column(benchmark, benchmark_symbol)?
        .ok_or_else(|| {
            MetricsParquetError::InvalidBenchmark(format!(
                "symbol column {benchmark_symbol} is missing"
            ))
        })?;
    if benchmark_values.iter().any(|value| *value <= 0.0) {
        return Err(MetricsParquetError::InvalidBenchmark(format!(
            "symbol column {benchmark_symbol} must contain positive prices"
        )));
    }
    if benchmark_times.len() != benchmark_values.len() {
        return Err(MetricsParquetError::InvalidBenchmark(
            "Time and symbol columns have different lengths".to_string(),
        ));
    }
    let mut price_by_time = HashMap::with_capacity(benchmark_times.len());
    for (key, value) in benchmark_times.into_iter().zip(benchmark_values) {
        if price_by_time.insert(key.clone(), value).is_some() {
            return Err(MetricsParquetError::InvalidBenchmark(format!(
                "duplicate benchmark {} key: {key}",
                time_contract.join_key
            )));
        }
    }
    let mut out = vec![f64::NAN; equity.len()];
    for (&start, &end) in starts.iter().zip(ends.iter()) {
        let base_equity = equity.get(start).copied();
        let base_price = source_times
            .get(start)
            .and_then(|time| price_by_time.get(time))
            .copied();
        for (idx, output) in out.iter_mut().enumerate().take(end).skip(start) {
            let current_price = source_times
                .get(idx)
                .and_then(|time| price_by_time.get(time))
                .copied();
            *output = match (base_equity, base_price, current_price) {
                (Some(first_equity), Some(first_price), Some(price))
                    if first_price.is_finite() && first_price != 0.0 && price.is_finite() =>
                {
                    first_equity * price / first_price
                }
                _ => {
                    return Err(MetricsParquetError::InvalidBenchmark(
                        "benchmark prices do not cover every strategy timestamp".to_string(),
                    ))
                }
            };
        }
    }
    Ok(out)
}

fn validate_time_contract(
    source: &ArrowTable,
    benchmark: Option<&ArrowTable>,
    contract: &MetricsTimeContract,
    requested_periods_per_year: usize,
) -> Result<usize, MetricsParquetError> {
    if contract.schema_version != "metrics_time_contract.v1" {
        return Err(MetricsParquetError::InvalidTimeContract(
            "schema_version must be metrics_time_contract.v1".to_string(),
        ));
    }
    if contract.event_time.trim().is_empty()
        || contract.session_label.trim().is_empty()
        || contract.available_at.trim().is_empty()
        || contract.timezone.trim().is_empty()
        || contract.calendar.trim().is_empty()
    {
        return Err(MetricsParquetError::InvalidTimeContract(
            "event_time, session_label, available_at, timezone and calendar are required"
                .to_string(),
        ));
    }
    if contract.periods_per_year == 0 {
        return Err(MetricsParquetError::InvalidTimeContract(
            "periods_per_year must be positive".to_string(),
        ));
    }
    if contract.periods_per_year != requested_periods_per_year {
        return Err(MetricsParquetError::InvalidTimeContract(format!(
            "periods_per_year authority {} disagrees with request {}",
            contract.periods_per_year, requested_periods_per_year
        )));
    }
    let expected = match (contract.grain.as_str(), contract.join_key.as_str()) {
        ("session", "session_label")
            if contract.projection == "last_accepted_equity_per_session" =>
        {
            true
        }
        ("event", "event_time") if contract.projection == "exact_event" => true,
        _ => false,
    };
    if !expected {
        return Err(MetricsParquetError::InvalidTimeContract(
            "grain, join_key and projection are incompatible".to_string(),
        ));
    }
    if source.column(&contract.event_time).is_err()
        || source.column(&contract.session_label).is_err()
    {
        return Err(MetricsParquetError::InvalidTimeContract(
            "source is missing event_time or session_label".to_string(),
        ));
    }
    if let Some(benchmark) = benchmark {
        let keys = contract_time_keys(benchmark, contract, true)?;
        if keys.is_empty() {
            return Err(MetricsParquetError::InvalidTimeContract(
                "benchmark has no canonical join keys".to_string(),
            ));
        }
        let mut unique = HashSet::with_capacity(keys.len());
        for key in keys {
            if !unique.insert(key.clone()) {
                return Err(MetricsParquetError::InvalidTimeContract(format!(
                    "duplicate benchmark {} key: {key}",
                    contract.join_key
                )));
            }
        }
    }
    Ok(contract.periods_per_year)
}

// Keep full RFC3339 range (including leap seconds) without a per-row formatted
// allocation. Typed Timestamp inputs still retain their checked nanosecond guard.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ContractTimeKey {
    Session(String),
    Event(DateTime<Utc>),
}

impl std::fmt::Display for ContractTimeKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Session(label) => formatter.write_str(label),
            Self::Event(time) => formatter.write_str(
                &time.to_rfc3339_opts(SecondsFormat::Nanos, true),
            ),
        }
    }
}

fn contract_time_keys(
    df: &ArrowTable,
    contract: &MetricsTimeContract,
    benchmark: bool,
) -> Result<Vec<ContractTimeKey>, MetricsParquetError> {
    match contract.join_key.as_str() {
        "session_label" => {
            let column = if benchmark {
                "Session_label"
            } else {
                contract.session_label.as_str()
            };
            session_label_keys(df, column).map(|keys| {
                keys.into_iter().map(ContractTimeKey::Session).collect()
            })
        }
        "event_time" => {
            let column = if benchmark {
                if df.column("Event_time").is_ok() {
                    "Event_time"
                } else {
                    "Time"
                }
            } else {
                contract.event_time.as_str()
            };
            event_time_keys(df, column)
        }
        _ => Err(MetricsParquetError::InvalidTimeContract(
            "join_key is unsupported".to_string(),
        )),
    }
}

fn session_label_keys(
    df: &ArrowTable,
    column_name: &str,
) -> Result<Vec<String>, MetricsParquetError> {
    let column = df
        .column(column_name)
        .map_err(|_| {
            MetricsParquetError::InvalidTimeContract(format!(
                "session label column {column_name} is missing"
            ))
        })?
        .cast(&DataType::Utf8)
        .map_err(|error| MetricsParquetError::InvalidTimeContract(error.to_string()))?;
    let values = column
        .str()
        .map_err(|error| MetricsParquetError::InvalidTimeContract(error.to_string()))?;
    values
        .iter()
        .map(|value| {
            let key = value
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    MetricsParquetError::InvalidTimeContract(
                        "session label contains an empty value".to_string(),
                    )
                })?;
            if !valid_session_label(key) {
                return Err(MetricsParquetError::InvalidTimeContract(format!(
                    "session label is not YYYY-MM-DD: {key}"
                )));
            }
            Ok(key.to_string())
        })
        .collect()
}

fn valid_session_label(label: &str) -> bool {
    if label.len() != 10
        || label.as_bytes()[4] != b'-'
        || label.as_bytes()[7] != b'-'
        || !label
            .chars()
            .enumerate()
            .all(|(position, value)| matches!(position, 4 | 7) || value.is_ascii_digit())
    {
        return false;
    }
    let Ok(year) = label[0..4].parse::<u32>() else {
        return false;
    };
    let Ok(month) = label[5..7].parse::<u32>() else {
        return false;
    };
    let Ok(day) = label[8..10].parse::<u32>() else {
        return false;
    };
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=max_day).contains(&day)
}

fn event_time_keys(df: &ArrowTable, column_name: &str) -> Result<Vec<ContractTimeKey>, MetricsParquetError> {
    let column = df.column(column_name).map_err(|_| {
        MetricsParquetError::InvalidTimeContract(format!(
            "event time column {column_name} is missing"
        ))
    })?;
    if let DataType::Timestamp(_, timezone) = column.dtype() {
        if timezone.is_none() {
            return Err(MetricsParquetError::InvalidTimeContract(format!(
                "event time column {column_name} has no timezone"
            )));
        }
        let (unit, physical) = match column.dtype() {
            DataType::Timestamp(unit, _) => {
                let physical = column
                    .cast(&DataType::Int64)
                    .map_err(|error| MetricsParquetError::InvalidTimeContract(error.to_string()))?;
                (*unit, physical)
            }
            _ => unreachable!(),
        };
        let values = physical
            .i64()
            .map_err(|error| MetricsParquetError::InvalidTimeContract(error.to_string()))?;
        let multiplier = match unit {
            TimeUnit::Nanosecond => 1_i64,
            TimeUnit::Microsecond => 1_000_i64,
            TimeUnit::Millisecond => 1_000_000_i64,
            TimeUnit::Second => 1_000_000_000_i64,
        };
        return values
            .iter()
            .map(|value| {
                let value = value.ok_or_else(|| {
                    MetricsParquetError::InvalidTimeContract(
                        "event time contains an empty value".to_string(),
                    )
                })?;
                let nanos = value.checked_mul(multiplier).ok_or_else(|| {
                    MetricsParquetError::InvalidTimeContract(
                        "event time timestamp overflows nanoseconds".to_string(),
                    )
                })?;
                Ok(ContractTimeKey::Event(DateTime::<Utc>::from_timestamp_nanos(nanos)))
            })
            .collect();
    }
    let casted = column
        .cast(&DataType::Utf8)
        .map_err(|error| MetricsParquetError::InvalidTimeContract(error.to_string()))?;
    let values = casted
        .str()
        .map_err(|error| MetricsParquetError::InvalidTimeContract(error.to_string()))?;
    values
        .iter()
        .map(|value| {
            let raw = value
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    MetricsParquetError::InvalidTimeContract(
                        "event time contains an empty value".to_string(),
                    )
                })?;
            let parsed = DateTime::parse_from_rfc3339(raw).map_err(|_| {
                MetricsParquetError::InvalidTimeContract(format!(
                    "event time is not timezone-aware RFC3339: {raw}"
                ))
            })?;
            Ok(ContractTimeKey::Event(parsed.with_timezone(&Utc)))
        })
        .collect()
}

fn numeric_column(
    df: &ArrowTable,
    name: &str,
) -> Result<Option<Vec<Option<f64>>>, MetricsParquetError> {
    let Ok(column) = df.column(name) else {
        return Ok(None);
    };
    let casted = column
        .cast(&DataType::Float64)
        .map_err(|exc| MetricsParquetError::Read(format!("{name}: {exc}")))?;
    let values = casted
        .f64()
        .map_err(|exc| MetricsParquetError::Read(format!("{name}: {exc}")))?
        .iter()
        .map(|value| value.filter(|item| item.is_finite()))
        .collect();
    Ok(Some(values))
}

fn required_complete_numeric_column(
    df: &ArrowTable,
    name: &str,
) -> Result<Option<Vec<f64>>, MetricsParquetError> {
    let Ok(column) = df.column(name) else {
        return Ok(None);
    };
    let casted = column.cast(&DataType::Float64)
        .map_err(|exc| MetricsParquetError::Read(format!("{name}: {exc}")))?;
    let values = casted.f64()
        .map_err(|exc| MetricsParquetError::Read(format!("{name}: {exc}")))?;
    values
        .iter()
        .map(|value| value.filter(|item| item.is_finite())
            .ok_or_else(|| MetricsParquetError::InvalidColumn(name.to_string())))
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

fn string_column(df: &ArrowTable, name: &str) -> Result<Option<Vec<String>>, MetricsParquetError> {
    let Ok(column) = df.column(name) else {
        return Ok(None);
    };
    let strings = column
        .str()
        .map_err(|exc| MetricsParquetError::Read(format!("{name}: {exc}")))?;
    Ok(Some(
        strings
            .iter()
            .map(|value| {
                value
                    .filter(|item| !item.trim().is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| MetricsParquetError::InvalidColumn(name.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?,
    ))
}

type BacktestGroupBoundaries = (Vec<String>, Vec<usize>, Vec<usize>);

fn group_boundaries(
    backtest_id_values: &StringColumn,
) -> Result<BacktestGroupBoundaries, MetricsParquetError> {
    let mut ids = Vec::new();
    let mut starts = Vec::new();
    let mut ends = Vec::new();
    let mut current_id = None;
    for (idx, value) in backtest_id_values.iter().enumerate() {
        let next_id = value.filter(|item| !item.trim().is_empty())
            .ok_or_else(|| MetricsParquetError::InvalidColumn("Backtest_id".to_string()))?;
        if current_id != Some(next_id) {
            if current_id.is_some() { ends.push(idx); }
            starts.push(idx);
            ids.push(next_id.to_string());
            current_id = Some(next_id);
        }
    }
    if current_id.is_some() { ends.push(backtest_id_values.len()); }
    Ok((ids, starts, ends))
}

fn build_bah_equity(equity: &[f64], close: &[f64], starts: &[usize], ends: &[usize]) -> Vec<f64> {
    let mut out = vec![f64::NAN; equity.len()];
    for (&start, &end) in starts.iter().zip(ends.iter()) {
        let base_equity = equity[start];
        let base_close = close[start];
        for (idx, output) in out.iter_mut().enumerate().take(end).skip(start) {
            *output = base_equity * close[idx] / base_close;
        }
    }
    out
}

#[cfg(test)]
mod candidate_event_coverage_tests {
    use super::*;

    fn saved_input(root: &Path, frame: &mut ArrowTable, benchmark_frame: Option<&ArrowTable>) -> MetricsParquetInput {
        let directory = root.join("portfolio");
        std::fs::create_dir(&directory).unwrap();
        let source_path = directory.join("source.parquet");
        write_arrow_parquet(File::create(&source_path).unwrap(), frame).unwrap();
        let benchmark_path = benchmark_frame.map(|data| {
            let path = root.join("benchmark.parquet");
            write_arrow_parquet(File::create(&path).unwrap(), data).unwrap();
            path.to_string_lossy().into_owned()
        });
        MetricsParquetInput { parquet_path: source_path.to_string_lossy().into_owned(),
            benchmark_parquet_path: benchmark_path, benchmark_symbol: Some("BTCUSDT".into()),
            time_unit: 525600, risk_free_rate: 0.04, time_contract: Some(contract()) }
    }

    fn files_request(input: MetricsParquetInput) -> MetricsParquetFilesInput {
        MetricsParquetFilesInput { metrics: input,
            parquet_filename: "metrics.parquet".into(), metadata_filename: "metrics.json".into() }
    }

    fn assert_streamed_parity(mut frame: ArrowTable, benchmark_frame: Option<&ArrowTable>) {
        let root = tempfile::tempdir().unwrap();
        let input = saved_input(root.path(), &mut frame, benchmark_frame);
        let original_hash = metrics_file_hash(Path::new(&input.parquet_path)).unwrap();
        let mut eager = run_metrics_parquet(input.clone()).unwrap();
        let expected_metadata = metrics_metadata_rows(&eager).unwrap();
        let expected = metrics_output_dataframe(&frame, &mut eager).unwrap();
        let preflight = preflight_metrics_parquet(input.clone());
        assert_eq!(preflight.status, "compatible");
        assert_eq!(preflight.source_rows, frame.height());
        let published = run_metrics_parquet_files(files_request(input.clone())).unwrap();
        let output = read_metrics_parquet(published["parquet_path"].as_str().unwrap()).unwrap();
        assert!(output.equals_missing(&expected));
        let metadata: serde_json::Value = serde_json::from_slice(&std::fs::read(published["metadata_path"].as_str().unwrap()).unwrap()).unwrap();
        assert_eq!(metadata, serde_json::to_value(expected_metadata).unwrap());
        assert_eq!(published["source_rows"], frame.height());
        assert_eq!(published["source_hash"], original_hash);
        assert_eq!(published["source_path"], Path::new(&input.parquet_path).canonicalize().unwrap().to_string_lossy().as_ref());
        assert_eq!(metrics_file_hash(Path::new(&input.parquet_path)).unwrap(), original_hash);
    }

    #[test]
    fn bounded_files_equal_eager_candidate_metrics_and_every_output_value() {
        let mut frame = source(&["a:parameter_matrix:fixed", "a:parameter_matrix:fixed", "b:parameter_matrix:fixed", "b:parameter_matrix:fixed"]);
        frame.with_column(ArrowColumn::from_values("Session_label", ["2024-01-01"; 4])).unwrap();
        frame.with_column(ArrowColumn::from_values("Equity_value", [100.0, 110.0, 100.0, 95.0])).unwrap();
        assert_streamed_parity(frame, Some(&benchmark()));
    }

    #[test]
    fn bounded_group_crosses_reader_batch_without_resetting_financial_series() {
        let count = 8201;
        let ids = std::iter::repeat_n("a:parameter_matrix:fixed", count)
            .chain(std::iter::repeat_n("b:parameter_matrix:fixed", 7)).collect::<Vec<_>>();
        let frame = df!("Backtest_id" => ids, "Time" => (0..count+7).map(|i| i as i64).collect::<Vec<_>>(),
            "Session_label" => vec!["2024-01-01"; count+7],
            "Equity_value" => (0..count+7).map(|i| 100.0+i as f64/100.0).collect::<Vec<_>>()).unwrap();
        assert_streamed_parity(frame, None);
    }

    #[test]
    fn bounded_preflight_and_files_reject_recurring_candidate_without_publication() {
        let root = tempfile::tempdir().unwrap();
        let mut frame = source(&["a:parameter_matrix:fixed", "a:parameter_matrix:fixed", "b:parameter_matrix:fixed", "a:parameter_matrix:fixed"]);
        frame.with_column(ArrowColumn::from_values("Session_label", ["2024-01-01"; 4])).unwrap();
        frame.with_column(ArrowColumn::from_values("Equity_value", [100.0; 4])).unwrap();
        let input = saved_input(root.path(), &mut frame, None);
        let preflight = preflight_metrics_parquet(input.clone());
        assert_eq!(preflight.status, "rejected");
        assert!(preflight.cause.unwrap().contains("duplicate Backtest_id group"));
        assert!(matches!(run_metrics_parquet_files(files_request(input)),
            Err(MetricsParquetError::Metrics(message)) if message.contains("duplicate Backtest_id group")));
        assert!(!root.path().join("metricstracker/metrics.parquet").exists());
        assert!(!root.path().join("metricstracker/metrics.json").exists());
    }

    #[test]
    fn bounded_reader_rejects_null_and_empty_candidate_identity() {
        for bad in [None, Some(""), Some(" \t ")] {
            let root = tempfile::tempdir().unwrap();
            let mut frame = df!("Backtest_id" => [Some("a:parameter_matrix:fixed"), bad],
                "Time" => [0_i64, 1], "Session_label" => ["2024-01-01"; 2], "Equity_value" => [100.0; 2]).unwrap();
            let input = saved_input(root.path(), &mut frame, None);
            let preflight = preflight_metrics_parquet(input.clone());
            assert_eq!(preflight.status, "rejected");
            assert!(preflight.cause.unwrap().contains("Backtest_id"));
            assert!(matches!(run_metrics_parquet_files(files_request(input)),
                Err(MetricsParquetError::InvalidColumn(name)) if name == "Backtest_id"));
            assert!(!root.path().join("metricstracker/metrics.parquet").exists());
        }
    }

    #[test]
    fn later_candidate_missing_benchmark_fails_closed_after_first_candidate() {
        let root = tempfile::tempdir().unwrap();
        let mut frame = source(&["a:parameter_matrix:fixed", "a:parameter_matrix:fixed", "b:parameter_matrix:fixed", "b:parameter_matrix:fixed"]);
        frame.with_column(ArrowColumn::from_values("Time", ["2024-01-01T00:00:00Z", "2024-01-01T00:01:00Z", "2024-01-02T00:00:00Z", "2024-01-02T00:01:00Z"])).unwrap();
        frame.with_column(ArrowColumn::from_values("Session_label", ["2024-01-01"; 4])).unwrap();
        frame.with_column(ArrowColumn::from_values("Equity_value", [100.0; 4])).unwrap();
        let input = saved_input(root.path(), &mut frame, Some(&benchmark()));
        let source_hash = metrics_file_hash(Path::new(&input.parquet_path)).unwrap();
        let preflight = preflight_metrics_parquet(input.clone());
        assert_eq!(preflight.status, "rejected");
        assert_eq!(preflight.error_code, Some("metrics_preflight.benchmark_coverage_mismatch"));
        assert!(preflight.cause.unwrap().contains("do not cover every strategy timestamp"));
        assert!(matches!(run_metrics_parquet_files(files_request(input.clone())),
            Err(MetricsParquetError::InvalidBenchmark(message)) if message.contains("do not cover every strategy timestamp")));
        assert!(!root.path().join("metricstracker/metrics.parquet").exists());
        assert!(!root.path().join("metricstracker/metrics.json").exists());
        assert_eq!(metrics_file_hash(Path::new(&input.parquet_path)).unwrap(), source_hash);
    }

    #[test]
    fn long_repeated_identity_is_owned_only_at_group_boundaries() {
        let id = format!("{}:parameter_matrix:fixed", "strategy".repeat(40));
        let values = ArrowColumn::from_values("Backtest_id",
            std::iter::repeat_n(id.as_str(), 100_000)
                .chain(std::iter::repeat_n("other:parameter_matrix:fixed", 3)));
        let (ids, starts, ends) = group_boundaries(values.str().unwrap()).unwrap();
        assert_eq!(ids, vec![id, "other:parameter_matrix:fixed".to_string()]);
        assert_eq!(starts, vec![0, 100_000]);
        assert_eq!(ends, vec![100_000, 100_003]);
    }

    #[test]
    fn borrowed_group_identity_rejects_null_and_trim_empty() {
        for bad in [None, Some(""), Some(" \t ")] {
            let values = ArrowColumn::from_values("Backtest_id",
                [Some("a:parameter_matrix:fixed"), bad]);
            assert!(matches!(group_boundaries(values.str().unwrap()), Err(MetricsParquetError::InvalidColumn(_))));
        }
    }

    #[test]
    fn recurring_noncontiguous_candidate_remains_rejected_by_metrics() {
        let frame = df!("Backtest_id" => ["a:parameter_matrix:fixed", "b:parameter_matrix:fixed", "a:parameter_matrix:fixed"],
            "Session_label" => ["2024-01-01"; 3], "Equity_value" => [100.0; 3]).unwrap();
        let batch = metrics_batch_from_dataframe(&frame, None, "", &contract(), 365, 0.0).unwrap();
        assert_eq!(batch.group_start, vec![0, 1, 2]);
        assert!(matches!(run_metrics_batch(batch), Err(crate::metrics::MetricsError::DuplicateBacktestId(_))));
    }

    #[test]
    fn complete_numeric_direct_cast_preserves_missing_and_invalid_contract() {
        let valid = df!("value" => [1_i64, 2, 3]).unwrap();
        assert_eq!(required_complete_numeric_column(&valid, "value").unwrap(), Some(vec![1.0, 2.0, 3.0]));
        assert_eq!(required_complete_numeric_column(&valid, "missing").unwrap(), None);
        for bad in [None, Some(f64::NAN), Some(f64::INFINITY), Some(f64::NEG_INFINITY)] {
            let frame = df!("value" => [Some(1.0), bad]).unwrap();
            assert!(matches!(required_complete_numeric_column(&frame, "value"), Err(MetricsParquetError::InvalidColumn(_))));
        }
    }

    fn contract() -> MetricsTimeContract {
        MetricsTimeContract {
            schema_version: "metrics_time_contract.v1".into(),
            event_time: "Time".into(),
            session_label: "Session_label".into(),
            available_at: "bar_close".into(),
            timezone: "UTC".into(),
            calendar: "24/7".into(),
            grain: "event".into(),
            join_key: "event_time".into(),
            projection: "exact_event".into(),
            periods_per_year: 525600,
        }
    }

    fn source(ids: &[&str]) -> ArrowTable {
        df!(
            "Backtest_id" => ids,
            "Time" => ["2024-01-01T00:00:00Z", "2024-01-01T00:01:00Z",
                       "2024-01-01T00:00:00Z", "2024-01-01T00:01:00Z"]
        ).unwrap()
    }

    fn benchmark() -> ArrowTable {
        df!("Time" => ["2024-01-01T00:00:00Z", "2024-01-01T00:01:00Z"],
            "BTCUSDT" => [100.0, 101.0]).unwrap()
    }

    #[test]
    fn accepts_shared_timestamps_across_candidates() {
        validate_benchmark_coverage(&source(&["a", "a", "b", "b"]),
            &benchmark(), "BTCUSDT", &contract()).unwrap();
    }

    #[test]
    fn rejects_duplicate_timestamp_within_candidate() {
        assert!(matches!(validate_benchmark_coverage(&source(&["a", "a", "a", "a"]),
            &benchmark(), "BTCUSDT", &contract()), Err(MetricsParquetError::InvalidTimeContract(_))));
    }

    #[test]
    fn rejects_duplicate_benchmark_timestamp() {
        let duplicate = df!("Time" => ["2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z"],
            "BTCUSDT" => [100.0, 101.0]).unwrap();
        assert!(matches!(validate_benchmark_coverage(&source(&["a", "a", "b", "b"]),
            &duplicate, "BTCUSDT", &contract()), Err(MetricsParquetError::InvalidBenchmark(_))));
    }

    #[test]
    fn rejects_uncovered_timestamp() {
        let incomplete = benchmark().slice(0, 1);
        assert!(matches!(validate_benchmark_coverage(&source(&["a", "a", "b", "b"]),
            &incomplete, "BTCUSDT", &contract()), Err(MetricsParquetError::InvalidBenchmark(_))));
    }

    #[test]
    fn rejects_empty_candidate_identity() {
        assert!(matches!(validate_benchmark_coverage(&source(&["a", "a", "", ""]),
            &benchmark(), "BTCUSDT", &contract()), Err(MetricsParquetError::InvalidColumn(_))));
    }

    #[test]
    fn rejects_missing_candidate_identity() {
        let mut frame = source(&["a", "a", "b", "b"]);
        frame.drop_in_place("Backtest_id").unwrap();
        assert!(matches!(validate_benchmark_coverage(&frame,
            &benchmark(), "BTCUSDT", &contract()), Err(MetricsParquetError::MissingBacktestId)));
    }

    #[test]
    fn compact_event_keys_preserve_canonical_range_precision_and_leap_seconds() {
        let values = [
            "1600-01-01T00:00:00.123456789Z",
            "2500-01-01T00:00:00Z",
            "2024-01-01T01:00:00.000000001+01:00",
            "2016-12-31T23:59:60Z",
        ];
        let frame = df!("Time" => values).unwrap();
        let keys = event_time_keys(&frame, "Time").unwrap();
        for (key, raw) in keys.iter().zip(values) {
            let old = DateTime::parse_from_rfc3339(raw).unwrap().with_timezone(&Utc)
                .to_rfc3339_opts(SecondsFormat::Nanos, true);
            assert_eq!(key.to_string(), old);
            assert!(matches!(key, ContractTimeKey::Event(_)));
        }
        let equivalent = df!("Time" => ["2024-01-01T00:00:00.000000001Z"]).unwrap();
        assert_eq!(keys[2], event_time_keys(&equivalent, "Time").unwrap()[0]);
        let non_leap = df!("Time" => ["2017-01-01T00:00:00Z"]).unwrap();
        assert_ne!(keys[3], event_time_keys(&non_leap, "Time").unwrap()[0]);
    }

    #[test]
    fn compact_event_keys_keep_null_malformed_timezone_and_typed_overflow_guards() {
        for values in [vec![None], vec![Some("")], vec![Some("2024-01-01T00:00:00")], vec![Some("bad")]] {
            let frame = df!("Time" => values).unwrap();
            assert!(matches!(event_time_keys(&frame, "Time"), Err(MetricsParquetError::InvalidTimeContract(_))));
        }
        for (timezone, expected) in [
            (None, "has no timezone"),
            (Some("UTC".into()), "overflows nanoseconds"),
        ] {
            let values = ArrowColumn::from_values("Time", [i64::MAX])
                .cast(&DataType::Timestamp(TimeUnit::Millisecond, timezone)).unwrap();
            let frame = ArrowTable::new(1, vec![values]).unwrap();
            let error = event_time_keys(&frame, "Time").unwrap_err().to_string();
            assert!(error.contains(expected), "expected {expected}: {error}; dtype={:?}", frame.column("Time").unwrap().dtype());
        }
    }

    #[test]
    fn combined_metrics_equal_individual_candidate_metrics() {
        let mut frame = source(&["a", "a", "b", "b"]);
        frame.with_column(ArrowColumn::from_values("Session_label", ["2024-01-01"; 4])).unwrap();
        frame.with_column(ArrowColumn::from_values("Backtest_id", ["a:parameter_matrix:fixed", "a:parameter_matrix:fixed", "b:parameter_matrix:fixed", "b:parameter_matrix:fixed"])).unwrap();
        frame.with_column(ArrowColumn::from_values("Equity_value", [100.0, 110.0, 100.0, 95.0])).unwrap();
        let calculate = |data: &ArrowTable| {
            let batch = metrics_batch_from_dataframe(data, Some(&benchmark()), "BTCUSDT", &contract(), 525600, 0.0).unwrap();
            serde_json::to_value(run_metrics_batch(batch).unwrap()).unwrap()
        };
        let combined = calculate(&frame);
        for index in 0..2 {
            let individual = calculate(&frame.slice(index * 2, 2));
            assert_eq!(combined["metrics"][index], individual["metrics"][0]);
        }
    }
}
