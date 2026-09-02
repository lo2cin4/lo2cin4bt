use std::fs::File;
use std::path::Path;

use chrono::{DateTime, SecondsFormat, Utc};
use polars::io::parquet::read::ParquetReader;
use polars::prelude::*;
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
    let benchmark = match input.benchmark_parquet_path.as_deref() {
        Some(path) => Some(read_benchmark_parquet(
            path,
            input.benchmark_symbol.as_deref().unwrap_or(""),
        )?),
        None => None,
    };
    let benchmark_symbol = input.benchmark_symbol.as_deref().unwrap_or("");
    let periods_per_year =
        validate_time_contract(&df, benchmark.as_ref(), time_contract, input.time_unit)?;
    let batch = metrics_batch_from_dataframe(
        &df,
        benchmark.as_ref(),
        benchmark_symbol,
        time_contract,
        periods_per_year,
        input.risk_free_rate,
    )?;
    run_metrics_batch(batch).map_err(|exc| MetricsParquetError::Metrics(exc.to_string()))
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
    let source = read_metrics_parquet(&input.parquet_path)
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
    validate_time_contract(&source, benchmark.as_ref(), &contract, input.time_unit)
        .map_err(|error| (preflight_error_code(&error), error.to_string()))?;
    if let Some(benchmark) = benchmark.as_ref() {
        validate_benchmark_coverage(
            &source,
            benchmark,
            input.benchmark_symbol.as_deref().unwrap_or(""),
            &contract,
        )
        .map_err(|error| (preflight_error_code(&error), error.to_string()))?;
    }
    Ok((
        source.height(),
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
    source: &DataFrame,
    benchmark: &DataFrame,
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
        let mut source_set = HashSet::with_capacity(source_keys.len());
        for key in &source_keys {
            if !source_set.insert(key.clone()) {
                return Err(MetricsParquetError::InvalidTimeContract(
                    "event grain contains duplicate event_time keys".to_string(),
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

fn read_metrics_parquet(path: &str) -> Result<DataFrame, MetricsParquetError> {
    let file =
        File::open(Path::new(path)).map_err(|exc| MetricsParquetError::Read(exc.to_string()))?;
    ParquetReader::new(file)
        .finish()
        .map_err(|exc| MetricsParquetError::Read(exc.to_string()))
}

fn canonical_benchmark_session_label(
    filtered: &DataFrame,
) -> Result<Option<Column>, MetricsParquetError> {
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
            .cast(&DataType::String)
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
    time.rename("Session_label".into());
    Ok(Some(time))
}

fn canonical_benchmark_frame(
    filtered: &DataFrame,
    value_column: &str,
    symbol: &str,
) -> Result<DataFrame, MetricsParquetError> {
    let mut event_time = filtered
        .column("event_timestamp")
        .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?
        .clone();
    event_time.rename("Event_time".into());
    let session_label = canonical_benchmark_session_label(filtered)?;
    let mut value = filtered
        .column(value_column)
        .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))?
        .clone();
    value.rename(symbol.into());
    let mut columns = vec![event_time];
    if let Some(session_label) = session_label {
        columns.push(session_label);
    }
    columns.push(value);
    DataFrame::new(filtered.height(), columns)
        .map_err(|error| MetricsParquetError::InvalidBenchmark(error.to_string()))
}

fn read_benchmark_parquet(path: &str, symbol: &str) -> Result<DataFrame, MetricsParquetError> {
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
        let mask = BooleanChunked::from_iter(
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
        let mask = BooleanChunked::from_iter(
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
    df: &DataFrame,
    benchmark_df: Option<&DataFrame>,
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
    let backtest_id_values =
        string_column(df, "Backtest_id")?.ok_or(MetricsParquetError::MissingBacktestId)?;
    let session_labels =
        string_column(df, "Session_label")?.ok_or(MetricsParquetError::MissingSessionLabel)?;
    let (backtest_ids, group_start, group_end) = group_boundaries(&backtest_id_values, row_count);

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

fn build_external_bah_equity(
    source: &DataFrame,
    benchmark: &DataFrame,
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
    source: &DataFrame,
    benchmark: Option<&DataFrame>,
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

fn contract_time_keys(
    df: &DataFrame,
    contract: &MetricsTimeContract,
    benchmark: bool,
) -> Result<Vec<String>, MetricsParquetError> {
    match contract.join_key.as_str() {
        "session_label" => {
            let column = if benchmark {
                "Session_label"
            } else {
                contract.session_label.as_str()
            };
            session_label_keys(df, column)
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
    df: &DataFrame,
    column_name: &str,
) -> Result<Vec<String>, MetricsParquetError> {
    let column = df
        .column(column_name)
        .map_err(|_| {
            MetricsParquetError::InvalidTimeContract(format!(
                "session label column {column_name} is missing"
            ))
        })?
        .cast(&DataType::String)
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

fn event_time_keys(df: &DataFrame, column_name: &str) -> Result<Vec<String>, MetricsParquetError> {
    let column = df.column(column_name).map_err(|_| {
        MetricsParquetError::InvalidTimeContract(format!(
            "event time column {column_name} is missing"
        ))
    })?;
    if let DataType::Datetime(_, timezone) = column.dtype() {
        if timezone.is_none() {
            return Err(MetricsParquetError::InvalidTimeContract(format!(
                "event time column {column_name} has no timezone"
            )));
        }
        let (unit, physical) = match column.dtype() {
            DataType::Datetime(unit, _) => {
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
            TimeUnit::Nanoseconds => 1_i64,
            TimeUnit::Microseconds => 1_000_i64,
            TimeUnit::Milliseconds => 1_000_000_i64,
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
                Ok(DateTime::<Utc>::from_timestamp_nanos(nanos)
                    .to_rfc3339_opts(SecondsFormat::Nanos, true))
            })
            .collect();
    }
    let casted = column
        .cast(&DataType::String)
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
            Ok(parsed
                .with_timezone(&Utc)
                .to_rfc3339_opts(SecondsFormat::Nanos, true))
        })
        .collect()
}

fn numeric_column(
    df: &DataFrame,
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
    df: &DataFrame,
    name: &str,
) -> Result<Option<Vec<f64>>, MetricsParquetError> {
    let Some(values) = numeric_column(df, name)? else {
        return Ok(None);
    };
    values
        .into_iter()
        .map(|value| value.ok_or_else(|| MetricsParquetError::InvalidColumn(name.to_string())))
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

fn string_column(df: &DataFrame, name: &str) -> Result<Option<Vec<String>>, MetricsParquetError> {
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

fn group_boundaries(
    backtest_id_values: &[String],
    row_count: usize,
) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut ids = Vec::new();
    let mut starts = Vec::new();
    let mut ends = Vec::new();
    let mut current_id = backtest_id_values[0].clone();
    ids.push(current_id.clone());
    starts.push(0);
    for (idx, next_id) in backtest_id_values
        .iter()
        .enumerate()
        .take(row_count)
        .skip(1)
    {
        if next_id != &current_id {
            ends.push(idx);
            starts.push(idx);
            ids.push(next_id.clone());
            current_id = next_id.clone();
        }
    }
    ends.push(row_count);
    (ids, starts, ends)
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
