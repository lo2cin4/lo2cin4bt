//! Binance Spot kline ingress.
//!
//! Binance is deliberately kept as one provider-specific edge connector.  It
//! only fetches and decodes the provider's twelve-field kline payload; the
//! shared execution schema, quality checks, hashes and atomic artifact rules
//! remain in the Rust ingress kernel.

use chrono::{DateTime, Duration, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tempfile::Builder as TempDirBuilder;
use thiserror::Error;

use crate::file_market_data_ingress::{
    execution_logical_fields, execution_record_batch, execution_schema, reference_record_batch,
    reference_schema, CanonicalExecutionRow, CanonicalReferenceRow, FileIngressLiveByteLedger,
    FileIngressLiveMemory, FILE_INGRESS_MAX_BATCH_ROWS, FILE_INGRESS_MAX_DECODED_BATCH_BYTES,
};
use crate::market_data_kernel::LogicalRecordBatchHasher;

pub const MAX_KLINES_PER_REQUEST: usize = 1000;
const BINANCE_PARALLEL_REQUESTS: usize = 8;
pub const BINANCE_MAX_ATTEMPTS: usize = 3;
pub const BINANCE_BATCH_ROWS: usize = FILE_INGRESS_MAX_BATCH_ROWS;
pub const BINANCE_MAX_LIVE_BYTES: usize = FILE_INGRESS_MAX_DECODED_BATCH_BYTES;
pub const BINANCE_KLINE_FIELDS: [&str; 12] = [
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time",
    "quote_asset_volume",
    "trade_count",
    "taker_buy_base_volume",
    "taker_buy_quote_volume",
    "ignore",
];
const BINANCE_ENDPOINT: &str = "https://api.binance.com/api/v3/klines";
/// Binance Spot omits intervals with no trades.  Those intervals are valid
/// market time, so the Rust edge fills them with a zero-volume, unchanged
/// close candle after at least one real candle has established a price.
const BINANCE_EMPTY_INTERVAL_POLICY: &str = "carry_last_close_zero_volume_v1";

const BINANCE_INTERVALS: [(&str, i64); 15] = [
    ("1s", 1),
    ("1m", 60),
    ("3m", 180),
    ("5m", 300),
    ("15m", 900),
    ("30m", 1800),
    ("1h", 3600),
    ("2h", 7200),
    ("4h", 14400),
    ("6h", 21600),
    ("8h", 28800),
    ("12h", 43200),
    ("1d", 86400),
    ("3d", 259200),
    ("1w", 604800),
];

#[derive(Debug, Error, PartialEq, Eq)]
pub enum BinanceHttpError {
    #[error("binance_http_bad_request")]
    BadRequest,
    #[error("binance_http_not_found")]
    NotFound,
    #[error("binance_http_rate_limited")]
    RateLimited,
    #[error("binance_http_server_error")]
    ServerError,
    #[error("binance_retry_exhausted")]
    RetryExhausted,
    #[error("binance_network_error: {0}")]
    Network(String),
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum BinanceKlineError {
    #[error("binance interval is unsupported")]
    UnsupportedInterval,
    #[error("binance kline window is invalid")]
    InvalidWindow,
    #[error("binance kline payload is invalid")]
    InvalidPayload,
    #[error("binance kline has an invalid field count")]
    InvalidFieldCount,
    #[error("binance kline timestamp is invalid")]
    InvalidTimestamp,
    #[error("binance kline contains a non-finite value")]
    NonFiniteValue,
    #[error("binance kline OHLCV invariant is invalid")]
    InvalidOhlcv,
    #[error("binance kline timestamps have mixed order")]
    MixedOrder,
    #[error("binance kline timestamps contain duplicates")]
    DuplicateTimestamp,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum BinanceIngressError {
    #[error("binance request contract is invalid: {0}")]
    InvalidRequest(String),
    #[error("binance HTTP request failed: {0}")]
    Http(#[from] BinanceHttpError),
    #[error("binance kline payload failed validation: {0}")]
    Kline(#[from] BinanceKlineError),
    #[error("binance kline interval is missing at {0}")]
    MissingKline(DateTime<Utc>),
    #[error("binance kline timestamps are out of order at {0}")]
    OutOfOrder(DateTime<Utc>),
    #[error("binance ingress resource limit exceeded: attempted {attempted} bytes")]
    ResourceLimit { attempted: usize },
    #[error("binance canceled at between_batches")]
    Canceled,
    #[error("binance shared canonical validation failed: {0}")]
    SharedValidation(String),
    #[error("binance batch sink failed: {0}")]
    Sink(String),
    #[error("binance artifact publish failed: {0}")]
    Publish(String),
    #[error("binance artifact target already exists")]
    TargetExists,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BinanceKline {
    pub open_time: DateTime<Utc>,
    pub close_time: DateTime<Utc>,
    pub low: f64,
    pub high: f64,
    pub open: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinanceKlineWindow {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinanceHttpResponse {
    pub status: u16,
    pub body: String,
    pub retry_after_seconds: Option<u64>,
}

pub trait BinanceKlineTransport {
    fn fetch_klines(
        &mut self,
        symbol: &str,
        window: &BinanceKlineWindow,
        interval: &str,
    ) -> Result<BinanceHttpResponse, BinanceHttpError>;

    /// Optional bounded parallel page fetch.  Test transports keep the
    /// sequential default; the certified HTTP transport opts in with cloned
    /// clients while the caller still processes pages in canonical order.
    fn fetch_klines_parallel(
        &mut self,
        _symbol: &str,
        _windows: &[BinanceKlineWindow],
        _interval: &str,
        _max_attempts: usize,
    ) -> Result<Option<Vec<(BinanceHttpResponse, usize)>>, BinanceIngressError> {
        Ok(None)
    }
}

/// The only network connector for Binance Spot.  The endpoint family is
/// fixed; callers cannot silently switch host, API or frequency.
pub struct BinanceReqwestTransport {
    client: reqwest::blocking::Client,
}

impl BinanceReqwestTransport {
    pub fn new() -> Result<Self, BinanceHttpError> {
        let client = reqwest::blocking::Client::builder()
            // Bound each provider page independently.  The outer CLI deadline
            // covers the whole historical request; this prevents one stalled
            // HTTP connection from consuming that entire budget.
            .timeout(StdDuration::from_secs(30))
            .build()
            .map_err(|error| BinanceHttpError::Network(error.to_string()))?;
        Ok(Self { client })
    }
}

impl BinanceKlineTransport for BinanceReqwestTransport {
    fn fetch_klines(
        &mut self,
        symbol: &str,
        window: &BinanceKlineWindow,
        interval: &str,
    ) -> Result<BinanceHttpResponse, BinanceHttpError> {
        let start_ms = window.start.timestamp_millis();
        let end_ms = window.end.timestamp_millis();
        let response = self
            .client
            .get(BINANCE_ENDPOINT)
            .query(&[
                ("symbol", symbol.to_string()),
                ("interval", interval.to_string()),
                ("startTime", start_ms.to_string()),
                ("endTime", end_ms.to_string()),
                ("limit", MAX_KLINES_PER_REQUEST.to_string()),
            ])
            .send()
            .map_err(|error| BinanceHttpError::Network(error.to_string()))?;
        let retry_after_seconds = response
            .headers()
            .get("Retry-After")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok());
        let status = response.status().as_u16();
        let body = response
            .text()
            .map_err(|error| BinanceHttpError::Network(error.to_string()))?;
        Ok(BinanceHttpResponse {
            status,
            body,
            retry_after_seconds,
        })
    }

    fn fetch_klines_parallel(
        &mut self,
        symbol: &str,
        windows: &[BinanceKlineWindow],
        interval: &str,
        max_attempts: usize,
    ) -> Result<Option<Vec<(BinanceHttpResponse, usize)>>, BinanceIngressError> {
        let handles = windows
            .iter()
            .cloned()
            .map(|window| {
                let client = self.client.clone();
                let symbol = symbol.to_string();
                let interval = interval.to_string();
                std::thread::spawn(move || {
                    let mut transport = BinanceReqwestTransport { client };
                    fetch_page_with_retry(&mut transport, &symbol, &window, &interval, max_attempts)
                })
            })
            .collect::<Vec<_>>();
        let mut responses = Vec::with_capacity(handles.len());
        for handle in handles {
            let response = handle.join().map_err(|_| {
                BinanceIngressError::Http(BinanceHttpError::Network(
                    "parallel Binance page worker panicked".to_string(),
                ))
            })??;
            responses.push(response);
        }
        Ok(Some(responses))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinanceCancellation {
    pub token_id: String,
    pub checkpoint: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinanceIngressProgress {
    pub pages_completed: usize,
    pub total_pages: usize,
    pub rows_completed: usize,
    pub through_timestamp: Option<DateTime<Utc>>,
    pub checkpoint: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinanceMarketDataIngressInput {
    pub symbol: String,
    pub source_identity: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub interval: String,
    pub batch_rows: usize,
    pub max_live_bytes: usize,
    pub max_attempts: usize,
    pub cancellation: BinanceCancellation,
}

/// A bounded multi-symbol request.  Each symbol is fetched through the same
/// Binance connector and then sealed into one canonical Rust artifact; the
/// Python layer never joins provider results.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinanceMultiMarketDataIngressInput {
    pub symbols: Vec<String>,
    pub source_identity: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub interval: String,
    pub batch_rows: usize,
    pub max_live_bytes: usize,
    pub max_attempts: usize,
    pub cancellation: BinanceCancellation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinanceMultiMarketDataIngressResult {
    pub schema_version: String,
    pub contract_id: String,
    pub provider_id: String,
    pub connector_id: String,
    pub output_contract: String,
    pub ingress_path: Option<String>,
    pub atomic_publish: bool,
    pub source_identity: String,
    pub symbols: Vec<String>,
    pub pages_completed: usize,
    pub rows_completed: usize,
    pub batch_count: usize,
    pub attempts_total: usize,
    pub peak_live_bytes: usize,
    pub source_hash: String,
    pub logical_rows_hash: String,
    pub cancellation: BinanceCancellation,
    pub validation_state: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinanceMarketDataIngressResult {
    pub schema_version: String,
    pub contract_id: String,
    pub provider_id: String,
    pub connector_id: String,
    pub output_contract: String,
    pub ingress_path: Option<String>,
    pub atomic_publish: bool,
    pub source_identity: String,
    pub pages_completed: usize,
    pub rows_completed: usize,
    pub batch_count: usize,
    pub attempts_total: usize,
    pub peak_live_bytes: usize,
    pub source_hash: String,
    pub logical_rows_hash: String,
    pub cancellation: BinanceCancellation,
    pub validation_state: String,
}

pub const BINANCE_INGRESS_SCHEMA: &str = "market_data_ingress_batch.v1";
pub const BINANCE_INGRESS_CONTRACT: &str = "lo2cin4bt.market_data_ingress_batch.v1";
pub const BINANCE_PROVIDER_ID: &str = "binance";
pub const BINANCE_CONNECTOR_ID: &str = "binance_rust_v1";

pub fn run_binance_market_data_ingress<T, O>(
    input: BinanceMarketDataIngressInput,
    transport: &mut T,
    observer: O,
    output_path: impl AsRef<Path>,
) -> Result<BinanceMarketDataIngressResult, BinanceIngressError>
where
    T: BinanceKlineTransport,
    O: FnMut(&BinanceIngressProgress) -> bool,
{
    let output = output_path.as_ref().to_path_buf();
    if output.exists() {
        return Err(BinanceIngressError::TargetExists);
    }
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let scratch = TempDirBuilder::new()
        .prefix(".binance-rust-ingress-")
        .tempdir_in(parent)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let staged = scratch.path().join("binance.parquet");
    let schema = execution_schema();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(BINANCE_BATCH_ROWS))
        .set_max_row_group_bytes(Some(BINANCE_MAX_LIVE_BYTES))
        .build();
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    writer.append_key_value_metadata(KeyValue::new(
        "provider_id".to_string(),
        Some(BINANCE_PROVIDER_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "connector_id".to_string(),
        Some(BINANCE_CONNECTOR_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "source_identity".to_string(),
        Some(input.source_identity.clone()),
    ));
    let canonical_input = input.clone();
    let mut output_ledger = FileIngressLiveByteLedger::new(BINANCE_MAX_LIVE_BYTES);
    let mut result =
        run_binance_market_data_ingress_with_observer(input, transport, observer, |batch| {
            let rows = canonical_execution_rows(&canonical_input, &batch)?;
            let record_batch = execution_record_batch(&rows)?;
            let bytes = record_batch.get_array_memory_size();
            output_ledger
                .reserve(FileIngressLiveMemory::OutputArrowBatch, bytes)
                .map_err(|attempted| {
                    format!("binance output Arrow batch exceeds 64MiB: {attempted}")
                })?;
            let result = writer
                .write(&record_batch)
                .map_err(|error| error.to_string());
            output_ledger.release(FileIngressLiveMemory::OutputArrowBatch);
            result
        })?;
    result.peak_live_bytes = result.peak_live_bytes.max(output_ledger.peak());
    writer.append_key_value_metadata(KeyValue::new(
        "logical_rows_hash".to_string(),
        Some(result.logical_rows_hash.clone()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "atomic_publish".to_string(),
        Some("true".to_string()),
    ));
    writer
        .close()
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    fs::rename(&staged, &output)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    result.ingress_path = Some(output.to_string_lossy().into_owned());
    result.atomic_publish = true;
    result.validation_state = "rust_validated_and_sealed".to_string();
    Ok(result)
}

/// Fetch through the same certified Binance connector while sealing the
/// configured independent benchmark/reference stream in the canonical scalar
/// reference schema.  The network path is shared with execution ingress;
/// only the final Arrow projection changes with the declared stream role.
pub fn run_binance_market_data_reference_ingress<T, O>(
    input: BinanceMarketDataIngressInput,
    feature_id: String,
    transport: &mut T,
    observer: O,
    output_path: impl AsRef<Path>,
) -> Result<BinanceMarketDataIngressResult, BinanceIngressError>
where
    T: BinanceKlineTransport,
    O: FnMut(&BinanceIngressProgress) -> bool,
{
    let output = output_path.as_ref().to_path_buf();
    if output.exists() {
        return Err(BinanceIngressError::TargetExists);
    }
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let scratch = TempDirBuilder::new()
        .prefix(".binance-rust-reference-ingress-")
        .tempdir_in(parent)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let staged = scratch.path().join("binance-reference.parquet");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let mut writer = ArrowWriter::try_new(file, reference_schema(), None)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let canonical_input = input.clone();
    let mut result =
        run_binance_market_data_ingress_with_observer(input, transport, observer, |batch| {
            let rows = canonical_execution_rows(&canonical_input, &batch)
                .map_err(|error| error.to_string())?;
            let reference_rows = rows
                .iter()
                .map(|row| CanonicalReferenceRow {
                    feature_id: feature_id.clone(),
                    symbol: row.symbol.clone(),
                    value: row.close,
                    event_ns: row.event_ns,
                    available_ns: row.available_ns,
                    source_session_label: row.session_label.clone(),
                    source_row_id: row.source_row_id.clone(),
                })
                .collect::<Vec<_>>();
            let record_batch = reference_record_batch(&reference_rows)?;
            writer
                .write(&record_batch)
                .map_err(|error| error.to_string())
        })?;
    writer
        .close()
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    fs::rename(&staged, &output)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    result.ingress_path = Some(output.to_string_lossy().into_owned());
    result.atomic_publish = true;
    result.validation_state = "rust_validated_and_sealed_reference".to_string();
    Ok(result)
}

/// Run the single certified Binance connector for several symbols and seal a
/// single canonical execution artifact.  Per-symbol temporary artifacts are
/// read in bounded Arrow batches and removed with the contained scratch
/// directory before the final file is atomically published.
pub fn run_binance_market_data_ingress_multi<T, O>(
    input: BinanceMultiMarketDataIngressInput,
    transport: &mut T,
    mut observer: O,
    output_path: impl AsRef<Path>,
) -> Result<BinanceMultiMarketDataIngressResult, BinanceIngressError>
where
    T: BinanceKlineTransport,
    O: FnMut(&BinanceIngressProgress) -> bool,
{
    validate_multi_ingress_request(&input)?;
    let output = output_path.as_ref().to_path_buf();
    if output.exists() {
        return Err(BinanceIngressError::TargetExists);
    }
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let scratch = TempDirBuilder::new()
        .prefix(".binance-rust-multi-ingress-")
        .tempdir_in(parent)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let staged = scratch.path().join("binance-multi.parquet");
    let expected_per_symbol = ((input.end - input.start).num_seconds()
        / interval_seconds(&input.interval).ok_or_else(|| {
            BinanceIngressError::InvalidRequest("unsupported interval".to_string())
        })?) as usize;
    let expected_rows = expected_per_symbol.saturating_mul(input.symbols.len());
    let mut logical_hasher =
        LogicalRecordBatchHasher::new(execution_logical_fields(), expected_rows)
            .map_err(BinanceIngressError::SharedValidation)?;
    let mut source_hasher = Sha256::new();
    source_hasher.update(b"lo2cin4bt.binance-multi-source.v1\0");
    source_hasher.update((input.source_identity.len() as u64).to_be_bytes());
    source_hasher.update(input.source_identity.as_bytes());
    for symbol in &input.symbols {
        source_hasher.update((symbol.len() as u64).to_be_bytes());
        source_hasher.update(symbol.as_bytes());
    }
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(BINANCE_BATCH_ROWS))
        .set_max_row_group_bytes(Some(BINANCE_MAX_LIVE_BYTES))
        .build();
    let schema = execution_schema();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    writer.append_key_value_metadata(KeyValue::new(
        "provider_id".to_string(),
        Some(BINANCE_PROVIDER_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "connector_id".to_string(),
        Some(BINANCE_CONNECTOR_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "source_identity".to_string(),
        Some(input.source_identity.clone()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "symbols".to_string(),
        Some(
            serde_json::to_string(&input.symbols)
                .map_err(|error| BinanceIngressError::Publish(error.to_string()))?,
        ),
    ));

    let mut pages_completed = 0usize;
    let mut rows_completed = 0usize;
    let mut batch_count = 0usize;
    let mut attempts_total = 0usize;
    let mut peak_live_bytes = 0usize;
    for (index, symbol) in input.symbols.iter().enumerate() {
        let symbol_output = scratch.path().join(format!("symbol-{index}.parquet"));
        let single = BinanceMarketDataIngressInput {
            symbol: symbol.clone(),
            source_identity: input.source_identity.clone(),
            start: input.start,
            end: input.end,
            interval: input.interval.clone(),
            batch_rows: input.batch_rows,
            max_live_bytes: input.max_live_bytes,
            max_attempts: input.max_attempts,
            cancellation: input.cancellation.clone(),
        };
        let result = run_binance_market_data_ingress(
            single,
            transport,
            |progress| observer(progress),
            &symbol_output,
        )?;
        source_hasher.update(result.source_hash.as_bytes());
        pages_completed = pages_completed.saturating_add(result.pages_completed);
        rows_completed = rows_completed.saturating_add(result.rows_completed);
        batch_count = batch_count.saturating_add(result.batch_count);
        attempts_total = attempts_total.saturating_add(result.attempts_total);
        peak_live_bytes = peak_live_bytes.max(result.peak_live_bytes);
        let file = std::fs::File::open(&symbol_output)
            .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|error| BinanceIngressError::Publish(error.to_string()))?
            .with_batch_size(input.batch_rows)
            .build()
            .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
        for batch in reader {
            let batch = batch.map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
            logical_hasher
                .update_batch(&batch)
                .map_err(BinanceIngressError::SharedValidation)?;
            writer
                .write(&batch)
                .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
        }
    }
    if rows_completed != expected_rows {
        return Err(BinanceIngressError::SharedValidation(format!(
            "multi-symbol row count mismatch: expected {expected_rows}, found {rows_completed}"
        )));
    }
    let logical_rows_hash = logical_hasher.finish();
    let source_hash = format!("{:x}", source_hasher.finalize());
    writer.append_key_value_metadata(KeyValue::new(
        "source_hash".to_string(),
        Some(source_hash.clone()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "logical_rows_hash".to_string(),
        Some(logical_rows_hash.clone()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "atomic_publish".to_string(),
        Some("true".to_string()),
    ));
    writer
        .close()
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    fs::rename(&staged, &output)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    Ok(BinanceMultiMarketDataIngressResult {
        schema_version: BINANCE_INGRESS_SCHEMA.to_string(),
        contract_id: BINANCE_INGRESS_CONTRACT.to_string(),
        provider_id: BINANCE_PROVIDER_ID.to_string(),
        connector_id: BINANCE_CONNECTOR_ID.to_string(),
        output_contract: BINANCE_INGRESS_CONTRACT.to_string(),
        ingress_path: Some(output.to_string_lossy().into_owned()),
        atomic_publish: true,
        source_identity: input.source_identity,
        symbols: input.symbols,
        pages_completed,
        rows_completed,
        batch_count,
        attempts_total,
        peak_live_bytes,
        source_hash,
        logical_rows_hash,
        cancellation: input.cancellation,
        validation_state: "rust_validated_and_sealed".to_string(),
    })
}

fn validate_multi_ingress_request(
    input: &BinanceMultiMarketDataIngressInput,
) -> Result<(), BinanceIngressError> {
    if input.symbols.is_empty() {
        return Err(BinanceIngressError::InvalidRequest(
            "symbols must not be empty".to_string(),
        ));
    }
    let mut unique = std::collections::HashSet::new();
    for symbol in &input.symbols {
        if !unique.insert(symbol)
            || symbol.trim().is_empty()
            || !symbol.chars().all(|c| c.is_ascii_alphanumeric())
        {
            return Err(BinanceIngressError::InvalidRequest(
                "symbols must be non-empty unique Binance identifiers".to_string(),
            ));
        }
    }
    let single = BinanceMarketDataIngressInput {
        symbol: input.symbols[0].clone(),
        source_identity: input.source_identity.clone(),
        start: input.start,
        end: input.end,
        interval: input.interval.clone(),
        batch_rows: input.batch_rows,
        max_live_bytes: input.max_live_bytes,
        max_attempts: input.max_attempts,
        cancellation: input.cancellation.clone(),
    };
    validate_ingress_request(&single)
}

struct BinanceAppendContext<'a, S> {
    input: &'a BinanceMarketDataIngressInput,
    pending: &'a mut Vec<BinanceKline>,
    logical_hasher: &'a mut LogicalRecordBatchHasher,
    sink: &'a mut S,
    rows_completed: &'a mut usize,
    batch_count: &'a mut usize,
    pending_bytes: &'a mut usize,
    ledger: &'a mut FileIngressLiveByteLedger,
}

fn append_binance_kline<S>(
    kline: BinanceKline,
    context: BinanceAppendContext<'_, S>,
) -> Result<(), BinanceIngressError>
where
    S: FnMut(Vec<BinanceKline>) -> Result<(), String>,
{
    *context.pending_bytes = context
        .pending_bytes
        .saturating_add(size_of::<BinanceKline>());
    context.pending.push(kline);
    context
        .ledger
        .reserve(
            FileIngressLiveMemory::PendingCanonicalRows,
            size_of::<BinanceKline>(),
        )
        .map_err(|attempted| BinanceIngressError::ResourceLimit { attempted })?;
    if context.pending.len() == context.input.batch_rows {
        flush_batch(
            context.pending,
            context.input,
            context.logical_hasher,
            context.sink,
            context.rows_completed,
            context.batch_count,
            context.pending_bytes,
            context.ledger,
        )?;
    }
    Ok(())
}

pub fn run_binance_market_data_ingress_with_observer<T, O, S>(
    input: BinanceMarketDataIngressInput,
    transport: &mut T,
    mut observer: O,
    mut sink: S,
) -> Result<BinanceMarketDataIngressResult, BinanceIngressError>
where
    T: BinanceKlineTransport,
    O: FnMut(&BinanceIngressProgress) -> bool,
    S: FnMut(Vec<BinanceKline>) -> Result<(), String>,
{
    validate_ingress_request(&input)?;
    let interval_seconds = interval_seconds(&input.interval)
        .ok_or_else(|| BinanceIngressError::InvalidRequest("unsupported interval".to_string()))?;
    let windows = plan_binance_kline_windows(input.start, input.end, interval_seconds)?;
    let mut ledger = FileIngressLiveByteLedger::new(BINANCE_MAX_LIVE_BYTES);
    let mut pending = Vec::with_capacity(input.batch_rows.min(BINANCE_BATCH_ROWS));
    let mut source_hasher = Sha256::new();
    hash_binance_request_identity(&mut source_hasher, &input, interval_seconds);
    let expected_rows = ((input.end - input.start).num_seconds() / interval_seconds) as usize;
    let mut logical_hasher =
        LogicalRecordBatchHasher::new(execution_logical_fields(), expected_rows)
            .map_err(BinanceIngressError::SharedValidation)?;
    let mut pending_bytes = 0usize;
    let mut pages_completed = 0usize;
    let mut rows_completed = 0usize;
    let mut batch_count = 0usize;
    let mut attempts_total = 0usize;
    let mut last_timestamp = None;
    let mut last_close: Option<f64> = None;

    for window_chunk in windows.chunks(BINANCE_PARALLEL_REQUESTS) {
        let fetched = match transport.fetch_klines_parallel(
            &input.symbol,
            window_chunk,
            &input.interval,
            input.max_attempts,
        )? {
            Some(responses) => responses,
            None => window_chunk
                .iter()
                .map(|window| {
                    fetch_page_with_retry(
                        transport,
                        &input.symbol,
                        window,
                        &input.interval,
                        input.max_attempts,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?,
        };
        for (window, (response, attempts)) in window_chunk.iter().zip(fetched) {
            attempts_total += attempts;
            ledger
                .reserve(
                    FileIngressLiveMemory::SourceDecodedBuffers,
                    response.body.len(),
                )
                .map_err(|attempted| BinanceIngressError::ResourceLimit { attempted })?;
            source_hasher.update(response.body.as_bytes());
            let rows = decode_binance_kline_page(
                &response.body,
                window.start,
                window.end,
                interval_seconds,
            )?;
            if rows.is_empty() && last_close.is_none() {
                return Err(BinanceIngressError::MissingKline(window.start));
            }
            let decoded_bytes = rows.capacity().saturating_mul(size_of::<BinanceKline>());
            ledger
                .reserve(FileIngressLiveMemory::CurrentDecodedRows, decoded_bytes)
                .map_err(|attempted| BinanceIngressError::ResourceLimit { attempted })?;
            let mut expected = window.start;
            for kline in rows {
                if kline.open_time < expected {
                    return Err(BinanceIngressError::OutOfOrder(kline.open_time));
                }
                while expected < kline.open_time {
                    let close = last_close.ok_or(BinanceIngressError::MissingKline(expected))?;
                    append_binance_kline(
                        BinanceKline {
                            open_time: expected,
                            close_time: expected + Duration::seconds(interval_seconds),
                            open: close,
                            high: close,
                            low: close,
                            close,
                            volume: 0.0,
                        },
                        BinanceAppendContext {
                            input: &input,
                            pending: &mut pending,
                            logical_hasher: &mut logical_hasher,
                            sink: &mut sink,
                            rows_completed: &mut rows_completed,
                            batch_count: &mut batch_count,
                            pending_bytes: &mut pending_bytes,
                            ledger: &mut ledger,
                        },
                    )?;
                    expected += Duration::seconds(interval_seconds);
                    last_close = Some(close);
                }
                if kline.open_time != expected {
                    return Err(BinanceIngressError::MissingKline(expected));
                }
                append_binance_kline(
                    kline.clone(),
                    BinanceAppendContext {
                        input: &input,
                        pending: &mut pending,
                        logical_hasher: &mut logical_hasher,
                        sink: &mut sink,
                        rows_completed: &mut rows_completed,
                        batch_count: &mut batch_count,
                        pending_bytes: &mut pending_bytes,
                        ledger: &mut ledger,
                    },
                )?;
                expected += Duration::seconds(interval_seconds);
                last_timestamp = Some(kline.open_time);
                last_close = Some(kline.close);
            }
            if expected < window.end {
                let close = last_close.ok_or(BinanceIngressError::MissingKline(expected))?;
                while expected < window.end {
                    append_binance_kline(
                        BinanceKline {
                            open_time: expected,
                            close_time: expected + Duration::seconds(interval_seconds),
                            open: close,
                            high: close,
                            low: close,
                            close,
                            volume: 0.0,
                        },
                        BinanceAppendContext {
                            input: &input,
                            pending: &mut pending,
                            logical_hasher: &mut logical_hasher,
                            sink: &mut sink,
                            rows_completed: &mut rows_completed,
                            batch_count: &mut batch_count,
                            pending_bytes: &mut pending_bytes,
                            ledger: &mut ledger,
                        },
                    )?;
                    expected += Duration::seconds(interval_seconds);
                    last_timestamp = Some(expected - Duration::seconds(interval_seconds));
                    last_close = Some(close);
                }
            }
            ledger.release(FileIngressLiveMemory::CurrentDecodedRows);
            ledger.release(FileIngressLiveMemory::SourceDecodedBuffers);
            if !pending.is_empty() {
                flush_batch(
                    &mut pending,
                    &input,
                    &mut logical_hasher,
                    &mut sink,
                    &mut rows_completed,
                    &mut batch_count,
                    &mut pending_bytes,
                    &mut ledger,
                )?;
            }
            pages_completed += 1;
            let progress = BinanceIngressProgress {
                pages_completed,
                total_pages: windows.len(),
                rows_completed,
                through_timestamp: last_timestamp,
                checkpoint: "between_batches".to_string(),
            };
            if observer(&progress) {
                return Err(BinanceIngressError::Canceled);
            }
        }
    }
    Ok(BinanceMarketDataIngressResult {
        schema_version: BINANCE_INGRESS_SCHEMA.to_string(),
        contract_id: BINANCE_INGRESS_CONTRACT.to_string(),
        provider_id: BINANCE_PROVIDER_ID.to_string(),
        connector_id: BINANCE_CONNECTOR_ID.to_string(),
        output_contract: BINANCE_INGRESS_CONTRACT.to_string(),
        ingress_path: None,
        atomic_publish: false,
        source_identity: input.source_identity,
        pages_completed,
        rows_completed,
        batch_count,
        attempts_total,
        peak_live_bytes: ledger.peak(),
        source_hash: format!("{:x}", source_hasher.finalize()),
        logical_rows_hash: logical_hasher.finish(),
        cancellation: input.cancellation,
        validation_state: "rust_validated".to_string(),
    })
}

#[allow(clippy::too_many_arguments)]
fn flush_batch<S>(
    pending: &mut Vec<BinanceKline>,
    input: &BinanceMarketDataIngressInput,
    logical_hasher: &mut LogicalRecordBatchHasher,
    sink: &mut S,
    rows_completed: &mut usize,
    batch_count: &mut usize,
    pending_bytes: &mut usize,
    ledger: &mut FileIngressLiveByteLedger,
) -> Result<(), BinanceIngressError>
where
    S: FnMut(Vec<BinanceKline>) -> Result<(), String>,
{
    let batch = std::mem::replace(
        pending,
        Vec::with_capacity(input.batch_rows.min(BINANCE_BATCH_ROWS)),
    );
    let rows =
        canonical_execution_rows(input, &batch).map_err(BinanceIngressError::SharedValidation)?;
    let record_batch =
        execution_record_batch(&rows).map_err(BinanceIngressError::SharedValidation)?;
    logical_hasher
        .update_batch(&record_batch)
        .map_err(BinanceIngressError::SharedValidation)?;
    *rows_completed += batch.len();
    sink(batch).map_err(BinanceIngressError::Sink)?;
    *batch_count += 1;
    *pending_bytes = 0;
    ledger.release(FileIngressLiveMemory::PendingCanonicalRows);
    Ok(())
}

fn hash_binance_request_identity(
    hasher: &mut Sha256,
    input: &BinanceMarketDataIngressInput,
    interval_seconds: i64,
) {
    hasher.update(b"lo2cin4bt.binance-source.v1\0");
    for value in [
        input.symbol.as_bytes(),
        input.source_identity.as_bytes(),
        input.interval.as_bytes(),
    ] {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value);
    }
    hasher.update(
        input
            .start
            .timestamp_nanos_opt()
            .unwrap_or_default()
            .to_be_bytes(),
    );
    hasher.update(
        input
            .end
            .timestamp_nanos_opt()
            .unwrap_or_default()
            .to_be_bytes(),
    );
    hasher.update(interval_seconds.to_be_bytes());
    hasher.update(BINANCE_EMPTY_INTERVAL_POLICY.as_bytes());
}

fn canonical_execution_rows(
    input: &BinanceMarketDataIngressInput,
    rows: &[BinanceKline],
) -> Result<Vec<CanonicalExecutionRow>, String> {
    interval_seconds(&input.interval).ok_or_else(|| "unsupported interval".to_string())?;
    let stream_id = input.source_identity.clone();
    rows.iter()
        .map(|row| {
            // The public Binance request declares `bar_close` semantics.  A
            // provider kline is identified by its open time at the edge, but
            // the shared execution contract must expose the completed bar's
            // close timestamp as both event and availability time.  Keeping
            // the open timestamp here makes the sealed artifact fail the
            // runtime lifecycle check before the first bar is evaluated.
            let event_ns = row
                .close_time
                .timestamp_nanos_opt()
                .ok_or_else(|| "kline timestamp is outside nanosecond range".to_string())?;
            let available_ns = event_ns;
            Ok(CanonicalExecutionRow {
                source_row_id: format!("{}:{}:{}", input.source_identity, input.symbol, event_ns),
                stream_id: stream_id.clone(),
                symbol: input.symbol.clone(),
                session_label: row.open_time.date_naive().to_string(),
                event_ns,
                available_ns,
                open: row.open,
                high: row.high,
                low: row.low,
                close: row.close,
                volume: row.volume,
            })
        })
        .collect()
}

fn validate_ingress_request(
    input: &BinanceMarketDataIngressInput,
) -> Result<(), BinanceIngressError> {
    let interval_seconds = interval_seconds(&input.interval)
        .ok_or_else(|| BinanceIngressError::InvalidRequest("unsupported interval".to_string()))?;
    if input.symbol.trim().is_empty()
        || !input.symbol.chars().all(|c| c.is_ascii_alphanumeric())
        || input.source_identity.trim().is_empty()
    {
        return Err(BinanceIngressError::InvalidRequest(
            "symbol and source_identity are required".to_string(),
        ));
    }
    if input.start >= input.end
        || input.start.timestamp() % interval_seconds != 0
        || input.end.timestamp() % interval_seconds != 0
    {
        return Err(BinanceIngressError::InvalidRequest(
            "start/end must be aligned half-open UTC window".to_string(),
        ));
    }
    if input.batch_rows == 0 || input.batch_rows > BINANCE_BATCH_ROWS {
        return Err(BinanceIngressError::InvalidRequest(
            "batch_rows must not exceed 8192".to_string(),
        ));
    }
    if input.max_live_bytes != BINANCE_MAX_LIVE_BYTES {
        return Err(BinanceIngressError::InvalidRequest(
            "max_live_bytes must equal 64 * 1024 * 1024".to_string(),
        ));
    }
    if input.max_attempts == 0 || input.max_attempts > BINANCE_MAX_ATTEMPTS {
        return Err(BinanceIngressError::InvalidRequest(
            "max_attempts must be between 1 and 3".to_string(),
        ));
    }
    if input.cancellation.token_id.trim().is_empty()
        || input.cancellation.checkpoint != "between_batches"
    {
        return Err(BinanceIngressError::InvalidRequest(
            "cancellation requires a token and between_batches checkpoint".to_string(),
        ));
    }
    Ok(())
}

fn fetch_page_with_retry<T: BinanceKlineTransport>(
    transport: &mut T,
    symbol: &str,
    window: &BinanceKlineWindow,
    interval: &str,
    max_attempts: usize,
) -> Result<(BinanceHttpResponse, usize), BinanceIngressError> {
    for attempt in 1..=max_attempts {
        let response = match transport.fetch_klines(symbol, window, interval) {
            Ok(response) => response,
            Err(error) if is_retryable_http_error(&error) && attempt < max_attempts => continue,
            Err(error) if is_retryable_http_error(&error) => {
                return Err(BinanceIngressError::Http(BinanceHttpError::RetryExhausted));
            }
            Err(error) => return Err(BinanceIngressError::Http(error)),
        };
        if response.body.len() > BINANCE_MAX_LIVE_BYTES {
            return Err(BinanceIngressError::ResourceLimit {
                attempted: response.body.len(),
            });
        }
        match raise_for_status(response.status) {
            Ok(()) => return Ok((response, attempt)),
            Err(error) if is_retryable_http_error(&error) && attempt < max_attempts => {
                if let Some(seconds) = response.retry_after_seconds.map(|value| value.min(5)) {
                    std::thread::sleep(std::time::Duration::from_secs(seconds));
                }
            }
            Err(error) if is_retryable_http_error(&error) => {
                return Err(BinanceIngressError::Http(BinanceHttpError::RetryExhausted));
            }
            Err(error) => return Err(BinanceIngressError::Http(error)),
        }
    }
    Err(BinanceIngressError::Http(BinanceHttpError::RetryExhausted))
}

fn is_retryable_http_error(error: &BinanceHttpError) -> bool {
    matches!(
        error,
        BinanceHttpError::RateLimited
            | BinanceHttpError::ServerError
            | BinanceHttpError::Network(_)
    )
}

pub fn interval_seconds(interval: &str) -> Option<i64> {
    BINANCE_INTERVALS
        .iter()
        .find_map(|(name, seconds)| (*name == interval).then_some(*seconds))
}

pub fn plan_binance_kline_windows(
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    interval_seconds: i64,
) -> Result<Vec<BinanceKlineWindow>, BinanceKlineError> {
    if interval_seconds <= 0
        || !BINANCE_INTERVALS
            .iter()
            .any(|(_, value)| *value == interval_seconds)
    {
        return Err(BinanceKlineError::UnsupportedInterval);
    }
    if end <= start {
        return Err(BinanceKlineError::InvalidWindow);
    }
    let page_span = Duration::seconds(
        interval_seconds
            .checked_mul(MAX_KLINES_PER_REQUEST as i64)
            .ok_or(BinanceKlineError::InvalidWindow)?,
    );
    let mut windows = Vec::new();
    let mut cursor = start;
    while cursor < end {
        let page_end = (cursor + page_span).min(end);
        windows.push(BinanceKlineWindow {
            start: cursor,
            end: page_end,
        });
        cursor = page_end;
    }
    Ok(windows)
}

pub fn decode_binance_kline_page(
    body: &str,
    page_start: DateTime<Utc>,
    page_end: DateTime<Utc>,
    interval_seconds: i64,
) -> Result<Vec<BinanceKline>, BinanceKlineError> {
    if interval_seconds <= 0
        || !BINANCE_INTERVALS
            .iter()
            .any(|(_, value)| *value == interval_seconds)
    {
        return Err(BinanceKlineError::UnsupportedInterval);
    }
    if page_end <= page_start {
        return Err(BinanceKlineError::InvalidWindow);
    }
    let raw = serde_json::from_str::<Value>(body).map_err(|_| BinanceKlineError::InvalidPayload)?;
    let rows = raw.as_array().ok_or(BinanceKlineError::InvalidPayload)?;
    let interval_ms = interval_seconds
        .checked_mul(1000)
        .ok_or(BinanceKlineError::InvalidTimestamp)?;
    let mut decoded = Vec::with_capacity(rows.len());
    for row in rows {
        let fields = row.as_array().ok_or(BinanceKlineError::InvalidFieldCount)?;
        if fields.len() != BINANCE_KLINE_FIELDS.len() {
            return Err(BinanceKlineError::InvalidFieldCount);
        }
        let open_ms = parse_timestamp_millis(&fields[0])?;
        let close_ms = parse_timestamp_millis(&fields[6])?;
        let open_time = DateTime::<Utc>::from_timestamp_millis(open_ms)
            .ok_or(BinanceKlineError::InvalidTimestamp)?;
        let canonical_close_ms = open_ms
            .checked_add(interval_ms)
            .ok_or(BinanceKlineError::InvalidTimestamp)?;
        // Binance has a small number of historical klines whose provider
        // close_time is an early heartbeat rather than the interval boundary
        // (for example 32 seconds into a one-minute candle).  The open time
        // is the canonical interval identity.  Preserve the source payload
        // in the source hash, but normalize an in-range close time to the
        // exact completed-bar boundary.  The shared `bar_close` contract
        // represents `(open, close]`, so the boundary is open + duration,
        // not the provider's millisecond-inclusive `open + duration - 1`.
        if close_ms < open_ms || close_ms > canonical_close_ms {
            return Err(BinanceKlineError::InvalidTimestamp);
        }
        let close_time = DateTime::<Utc>::from_timestamp_millis(canonical_close_ms)
            .ok_or(BinanceKlineError::InvalidTimestamp)?;
        let numbers = fields[1..6]
            .iter()
            .map(parse_number)
            .collect::<Result<Vec<_>, _>>()?;
        if numbers.iter().any(|value| !value.is_finite()) {
            return Err(BinanceKlineError::NonFiniteValue);
        }
        let candle = BinanceKline {
            open_time,
            close_time,
            open: numbers[0],
            high: numbers[1],
            low: numbers[2],
            close: numbers[3],
            volume: numbers[4],
        };
        if candle.low <= 0.0
            || candle.high <= 0.0
            || candle.open <= 0.0
            || candle.close <= 0.0
            || candle.volume < 0.0
            || candle.low > candle.high
            || candle.open < candle.low
            || candle.open > candle.high
            || candle.close < candle.low
            || candle.close > candle.high
        {
            return Err(BinanceKlineError::InvalidOhlcv);
        }
        decoded.push(candle);
    }
    let descending = decoded
        .windows(2)
        .all(|pair| pair[0].open_time >= pair[1].open_time);
    let ascending = decoded
        .windows(2)
        .all(|pair| pair[0].open_time <= pair[1].open_time);
    if !ascending && !descending {
        return Err(BinanceKlineError::MixedOrder);
    }
    if descending && !ascending {
        decoded.reverse();
    }
    let mut filtered = Vec::new();
    for candle in decoded {
        if candle.open_time >= page_start && candle.open_time < page_end {
            if filtered
                .last()
                .is_some_and(|previous: &BinanceKline| previous.open_time == candle.open_time)
            {
                return Err(BinanceKlineError::DuplicateTimestamp);
            }
            filtered.push(candle);
        }
    }
    Ok(filtered)
}

fn parse_timestamp_millis(value: &Value) -> Result<i64, BinanceKlineError> {
    if let Some(value) = value.as_i64() {
        return Ok(value);
    }
    if let Some(value) = value.as_u64() {
        return i64::try_from(value).map_err(|_| BinanceKlineError::InvalidTimestamp);
    }
    if let Some(value) = value.as_f64() {
        if value.is_finite() && value.fract() == 0.0 {
            let value = value as i128;
            return i64::try_from(value).map_err(|_| BinanceKlineError::InvalidTimestamp);
        }
        return Err(BinanceKlineError::InvalidTimestamp);
    }
    value
        .as_str()
        .ok_or(BinanceKlineError::InvalidTimestamp)?
        .parse::<i64>()
        .map_err(|_| BinanceKlineError::InvalidTimestamp)
}

fn parse_number(value: &Value) -> Result<f64, BinanceKlineError> {
    if let Some(number) = value.as_f64() {
        return Ok(number);
    }
    value
        .as_str()
        .ok_or(BinanceKlineError::NonFiniteValue)?
        .parse::<f64>()
        .map_err(|_| BinanceKlineError::NonFiniteValue)
}

pub fn raise_for_status(status: u16) -> Result<(), BinanceHttpError> {
    match status {
        200..=299 => Ok(()),
        429 | 418 => Err(BinanceHttpError::RateLimited),
        404 => Err(BinanceHttpError::NotFound),
        400..=499 => Err(BinanceHttpError::BadRequest),
        500..=599 => Err(BinanceHttpError::ServerError),
        _ => Err(BinanceHttpError::Network(format!(
            "unexpected HTTP status {status}"
        ))),
    }
}
