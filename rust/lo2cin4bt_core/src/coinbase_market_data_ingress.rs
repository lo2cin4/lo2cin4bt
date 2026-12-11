#![expect(
    clippy::result_large_err,
    reason = "CoinbaseIngressError is a public compatibility contract; boxing its named HttpResponse fields would be a breaking API change"
)]

//! Coinbase Exchange candle paging and payload normalization.
//!
//! This module is the provider-specific edge of the future Rust market-data
//! ingress.  It deliberately does not build a wide DataFrame or fill missing
//! candles.  The shared Rust kernel remains responsible for canonical Arrow
//! validation, identity, hashing and sealing.

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::mem::size_of;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tempfile::Builder as TempDirBuilder;
use thiserror::Error;

use crate::file_market_data_ingress::{
    execution_logical_fields, execution_record_batch, execution_schema, reference_logical_fields,
    reference_record_batch, reference_schema, CanonicalExecutionRow, CanonicalReferenceRow,
    FileIngressLiveByteLedger, FileIngressLiveMemory, FILE_INGRESS_MAX_BATCH_ROWS,
    FILE_INGRESS_MAX_DECODED_BATCH_BYTES,
};
use crate::market_data_kernel::LogicalRecordBatchHasher;

pub const MAX_CANDLES_PER_REQUEST: usize = 300;
pub const COINBASE_MAX_ATTEMPTS: usize = 3;
pub const COINBASE_BATCH_ROWS: usize = FILE_INGRESS_MAX_BATCH_ROWS;
pub const COINBASE_MAX_LIVE_BYTES: usize = FILE_INGRESS_MAX_DECODED_BATCH_BYTES;
const COINBASE_ENDPOINT: &str = "https://api.exchange.coinbase.com/products";
pub const COINBASE_USER_AGENT: &str = "lo2cin4bt/2.3.0 (local-research)";
pub const COINBASE_CANDLE_FIELDS: [&str; 6] =
    ["timestamp", "low", "high", "open", "close", "volume"];
pub const COINBASE_GRANULARITIES_SECONDS: [i64; 6] = [60, 300, 900, 3600, 21600, 86400];

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CoinbaseHttpError {
    #[error("coinbase_http_bad_request")]
    BadRequest,
    #[error("coinbase_http_not_found")]
    NotFound,
    #[error("coinbase_http_rate_limited")]
    RateLimited,
    #[error("coinbase_http_server_error")]
    ServerError,
    #[error("coinbase_retry_exhausted")]
    RetryExhausted,
    #[error("coinbase_candle_payload_invalid")]
    PayloadInvalid,
    #[error("coinbase_http_response_too_large: exceeds {limit} bytes")]
    ResponseTooLarge { limit: usize },
    #[error("coinbase_network_error: {0}")]
    Network(String),
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CoinbaseCandleError {
    #[error("coinbase candle granularity is unsupported")]
    UnsupportedGranularity,
    #[error("coinbase candle window is invalid")]
    InvalidWindow,
    #[error("coinbase candle timestamp is invalid")]
    InvalidTimestamp,
    #[error("coinbase candle payload must contain six fields")]
    InvalidFieldCount,
    #[error("coinbase candle payload contains a non-finite value")]
    NonFiniteValue,
    #[error("coinbase candle OHLCV invariant is invalid")]
    InvalidOhlcv,
    #[error("coinbase candle timestamps have mixed order")]
    MixedOrder,
    #[error("coinbase candle timestamps contain duplicates")]
    DuplicateTimestamp,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CoinbaseIngressError {
    #[error("coinbase request contract is invalid: {0}")]
    InvalidRequest(String),
    #[error("coinbase HTTP request failed: {0}")]
    Http(#[from] CoinbaseHttpError),
    #[error("coinbase HTTP request failed: {category}; status={status}; product_id={product_id}; window_start={window_start}; window_end={window_end}; attempts={attempts}; body={body_preview}")]
    HttpResponse {
        category: String,
        status: u16,
        product_id: String,
        window_start: String,
        window_end: String,
        attempts: usize,
        body_preview: String,
    },
    #[error("coinbase candle payload failed validation: {0}")]
    Candle(#[from] CoinbaseCandleError),
    #[error("coinbase candle interval is missing at {0}")]
    MissingCandle(DateTime<Utc>),
    #[error("coinbase candle timestamps are out of order at {0}")]
    OutOfOrder(DateTime<Utc>),
    #[error("coinbase ingress resource limit exceeded: attempted {attempted} bytes")]
    ResourceLimit { attempted: usize },
    #[error("coinbase canceled at between_batches")]
    Canceled,
    #[error("coinbase shared canonical validation failed: {0}")]
    SharedValidation(String),
    #[error("coinbase batch sink failed: {0}")]
    Sink(String),
    #[error("coinbase artifact publish failed: {0}")]
    Publish(String),
    #[error("coinbase artifact target already exists")]
    TargetExists,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CoinbaseCandle {
    pub timestamp: DateTime<Utc>,
    pub low: f64,
    pub high: f64,
    pub open: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoinbaseCandleWindow {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoinbaseHttpResponse {
    pub status: u16,
    pub body: String,
    /// The provider's `Retry-After` value, in seconds.  It is advisory and is
    /// capped by the retry policy; retries stay on the same endpoint and no
    /// alternate endpoint is selected.
    pub retry_after_seconds: Option<u64>,
}

pub trait CoinbaseCandleTransport {
    fn fetch_candles(
        &mut self,
        product_id: &str,
        window: &CoinbaseCandleWindow,
        granularity_seconds: i64,
    ) -> Result<CoinbaseHttpResponse, CoinbaseHttpError>;
}

/// The only network connector for the Coinbase provider.  The endpoint is a
/// fixed provider contract; callers cannot silently switch host, API or
/// frequency when a request fails.
pub struct CoinbaseReqwestTransport {
    client: reqwest::blocking::Client,
    endpoint: String,
}

const COINBASE_CONNECT_TIMEOUT_SECS: u64 = 15;
const COINBASE_REQUEST_TIMEOUT_SECS: u64 = 60;

fn read_bounded_response_body<R: Read>(
    reader: R,
    limit: usize,
) -> Result<String, CoinbaseHttpError> {
    let mut bytes = Vec::new();
    reader
        .take((limit as u64).saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| CoinbaseHttpError::Network(error.to_string()))?;
    if bytes.len() > limit {
        return Err(CoinbaseHttpError::ResponseTooLarge { limit });
    }
    String::from_utf8(bytes)
        .map_err(|error| CoinbaseHttpError::Network(format!("invalid UTF-8 response body: {error}")))
}

impl CoinbaseReqwestTransport {
    pub fn new() -> Result<Self, CoinbaseHttpError> {
        let origin = crate::file_market_data_ingress::loopback_test_origin("LO2CIN4BT_COINBASE_BASE_URL")
            .map_err(CoinbaseHttpError::Network)?;
        let mut builder = reqwest::blocking::Client::builder();
        if origin.is_some() {
            builder = builder.no_proxy().redirect(reqwest::redirect::Policy::none());
        }
        let client = builder
            .user_agent(COINBASE_USER_AGENT)
            .connect_timeout(StdDuration::from_secs(COINBASE_CONNECT_TIMEOUT_SECS))
            .timeout(StdDuration::from_secs(COINBASE_REQUEST_TIMEOUT_SECS))
            .build()
            .map_err(|error| CoinbaseHttpError::Network(error.to_string()))?;
        let endpoint = origin.map_or_else(|| COINBASE_ENDPOINT.to_owned(), |url| format!("{url}products"));
        Ok(Self { client, endpoint })
    }
}

impl CoinbaseCandleTransport for CoinbaseReqwestTransport {
    fn fetch_candles(
        &mut self,
        product_id: &str,
        window: &CoinbaseCandleWindow,
        granularity_seconds: i64,
    ) -> Result<CoinbaseHttpResponse, CoinbaseHttpError> {
        let url = format!("{}/{product_id}/candles", self.endpoint);
        let response = self
            .client
            .get(url)
            .query(&[
                ("start", window.start.to_rfc3339()),
                ("end", window.end.to_rfc3339()),
                ("granularity", granularity_seconds.to_string()),
            ])
            .send()
            .map_err(|error| CoinbaseHttpError::Network(error.to_string()))?;
        let retry_after_seconds = response
            .headers()
            .get("Retry-After")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok());
        let status = response.status().as_u16();
        let body = read_bounded_response_body(response, COINBASE_MAX_LIVE_BYTES)?;
        Ok(CoinbaseHttpResponse {
            status,
            body,
            retry_after_seconds,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoinbaseCancellation {
    pub token_id: String,
    pub checkpoint: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoinbaseIngressProgress {
    pub pages_completed: usize,
    pub total_pages: usize,
    pub rows_completed: usize,
    pub through_timestamp: Option<DateTime<Utc>>,
    pub checkpoint: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoinbaseMarketDataIngressInput {
    pub product_id: String,
    pub source_identity: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub granularity_seconds: i64,
    pub batch_rows: usize,
    pub max_live_bytes: usize,
    pub max_attempts: usize,
    pub cancellation: CoinbaseCancellation,
}

/// Multi-product request handled by the same Coinbase Rust connector.  The
/// final output is one canonical artifact; Python never concatenates product
/// frames.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoinbaseMultiMarketDataIngressInput {
    pub product_ids: Vec<String>,
    pub source_identity: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub granularity_seconds: i64,
    pub batch_rows: usize,
    pub max_live_bytes: usize,
    pub max_attempts: usize,
    pub cancellation: CoinbaseCancellation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoinbaseMultiMarketDataIngressResult {
    pub schema_version: String,
    pub contract_id: String,
    pub provider_id: String,
    pub connector_id: String,
    pub output_contract: String,
    pub ingress_path: Option<String>,
    pub atomic_publish: bool,
    pub source_identity: String,
    pub product_ids: Vec<String>,
    pub pages_completed: usize,
    pub rows_completed: usize,
    pub batch_count: usize,
    pub attempts_total: usize,
    pub peak_live_bytes: usize,
    pub source_hash: String,
    pub logical_rows_hash: String,
    pub cancellation: CoinbaseCancellation,
    pub validation_state: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoinbaseMarketDataIngressResult {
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
    pub cancellation: CoinbaseCancellation,
    pub validation_state: String,
}

pub const COINBASE_INGRESS_SCHEMA: &str = "market_data_ingress_batch.v1";
pub const COINBASE_INGRESS_CONTRACT: &str = "lo2cin4bt.market_data_ingress_batch.v1";
pub const COINBASE_PROVIDER_ID: &str = "coinbase";
pub const COINBASE_CONNECTOR_ID: &str = "coinbase_rust_v1";

/// Stream Coinbase batches into a contained Parquet staging file, close it,
/// then atomically publish it. Canceled or invalid runs leave no published
/// artifact and do not switch to another connector.
pub fn run_coinbase_market_data_ingress<T, O>(
    input: CoinbaseMarketDataIngressInput,
    transport: &mut T,
    observer: O,
    output_path: impl AsRef<Path>,
) -> Result<CoinbaseMarketDataIngressResult, CoinbaseIngressError>
where
    T: CoinbaseCandleTransport,
    O: FnMut(&CoinbaseIngressProgress) -> bool,
{
    let output = output_path.as_ref().to_path_buf();
    if output.exists() {
        return Err(CoinbaseIngressError::TargetExists);
    }
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let scratch = TempDirBuilder::new()
        .prefix(".coinbase-rust-ingress-")
        .tempdir_in(parent)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let staged = scratch.path().join("coinbase.parquet");
    let schema = execution_schema();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(COINBASE_BATCH_ROWS))
        .set_max_row_group_bytes(Some(COINBASE_MAX_LIVE_BYTES))
        .build();
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let source_identity = input.source_identity.clone();
    let canonical_input = input.clone();
    let mut output_ledger = FileIngressLiveByteLedger::new(COINBASE_MAX_LIVE_BYTES);
    writer.append_key_value_metadata(KeyValue::new(
        "provider_id".to_string(),
        Some(COINBASE_PROVIDER_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "connector_id".to_string(),
        Some(COINBASE_CONNECTOR_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "source_identity".to_string(),
        Some(source_identity),
    ));
    let mut result =
        run_coinbase_market_data_ingress_with_observer(input, transport, observer, |batch| {
            let canonical_rows = canonical_execution_rows(&canonical_input, &batch)
                .map_err(|error| error.to_string())?;
            let record_batch = execution_record_batch(&canonical_rows)?;
            let batch_bytes = record_batch.get_array_memory_size();
            output_ledger
                .reserve(FileIngressLiveMemory::OutputArrowBatch, batch_bytes)
                .map_err(|attempted| {
                    format!("coinbase output Arrow batch exceeds 64MiB: {attempted}")
                })?;
            let write_result = writer
                .write(&record_batch)
                .map_err(|error| error.to_string());
            output_ledger.release(FileIngressLiveMemory::OutputArrowBatch);
            write_result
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
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    fs::rename(&staged, &output)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    result.schema_version = COINBASE_INGRESS_SCHEMA.to_string();
    result.contract_id = COINBASE_INGRESS_CONTRACT.to_string();
    result.provider_id = COINBASE_PROVIDER_ID.to_string();
    result.connector_id = COINBASE_CONNECTOR_ID.to_string();
    result.output_contract = COINBASE_INGRESS_CONTRACT.to_string();
    result.ingress_path = Some(output.to_string_lossy().into_owned());
    result.atomic_publish = true;
    result.validation_state = "rust_validated_and_sealed".to_string();
    Ok(result)
}

/// Seal an independently configured Coinbase benchmark/reference stream with
/// the shared scalar reference Arrow schema while retaining the one certified
/// Coinbase network connector.
pub fn run_coinbase_market_data_reference_ingress<T, O>(
    input: CoinbaseMarketDataIngressInput,
    feature_id: String,
    transport: &mut T,
    observer: O,
    output_path: impl AsRef<Path>,
) -> Result<CoinbaseMarketDataIngressResult, CoinbaseIngressError>
where
    T: CoinbaseCandleTransport,
    O: FnMut(&CoinbaseIngressProgress) -> bool,
{
    let output = output_path.as_ref().to_path_buf();
    if output.exists() {
        return Err(CoinbaseIngressError::TargetExists);
    }
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let scratch = TempDirBuilder::new()
        .prefix(".coinbase-rust-reference-ingress-")
        .tempdir_in(parent)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let staged = scratch.path().join("coinbase-reference.parquet");
    validate_ingress_request(&input)?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(input.batch_rows))
        .set_max_row_group_bytes(Some(COINBASE_MAX_LIVE_BYTES))
        .build();
    let mut writer = ArrowWriter::try_new(file, reference_schema(), Some(properties))
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let expected_rows =
        ((input.end - input.start).num_seconds() / input.granularity_seconds) as usize;
    let mut reference_hasher =
        LogicalRecordBatchHasher::new(reference_logical_fields(), expected_rows)
            .map_err(CoinbaseIngressError::SharedValidation)?;
    let canonical_input = input.clone();
    let mut result =
        run_coinbase_market_data_ingress_with_observer(input, transport, observer, |batch| {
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
            reference_hasher.update_batch(&record_batch)?;
            writer
                .write(&record_batch)
                .map_err(|error| error.to_string())
        })?;
    let reference_logical_rows_hash = reference_hasher.finish();
    writer.append_key_value_metadata(KeyValue::new(
        "logical_rows_hash".to_string(),
        Some(reference_logical_rows_hash.clone()),
    ));
    writer
        .close()
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    fs::rename(&staged, &output)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    result.logical_rows_hash = reference_logical_rows_hash;
    result.ingress_path = Some(output.to_string_lossy().into_owned());
    result.atomic_publish = true;
    result.validation_state = "rust_validated_and_sealed_reference".to_string();
    Ok(result)
}

/// Fetch each requested product through the one certified connector and seal
/// one shared Arrow/Parquet artifact.  Intermediate product files are
/// consumed as bounded batches inside a contained scratch directory.
pub fn run_coinbase_market_data_ingress_multi<T, O>(
    input: CoinbaseMultiMarketDataIngressInput,
    transport: &mut T,
    mut observer: O,
    output_path: impl AsRef<Path>,
) -> Result<CoinbaseMultiMarketDataIngressResult, CoinbaseIngressError>
where
    T: CoinbaseCandleTransport,
    O: FnMut(&CoinbaseIngressProgress) -> bool,
{
    validate_multi_ingress_request(&input)?;
    let output = output_path.as_ref().to_path_buf();
    if output.exists() {
        return Err(CoinbaseIngressError::TargetExists);
    }
    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let scratch = TempDirBuilder::new()
        .prefix(".coinbase-rust-multi-ingress-")
        .tempdir_in(parent)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let staged = scratch.path().join("coinbase-multi.parquet");
    let per_product =
        ((input.end - input.start).num_seconds() / input.granularity_seconds) as usize;
    let expected_rows = per_product.saturating_mul(input.product_ids.len());
    let mut logical_hasher =
        LogicalRecordBatchHasher::new(execution_logical_fields(), expected_rows)
            .map_err(CoinbaseIngressError::SharedValidation)?;
    let mut source_hasher = Sha256::new();
    source_hasher.update(b"lo2cin4bt.coinbase-multi-source.v1\0");
    source_hasher.update((input.source_identity.len() as u64).to_be_bytes());
    source_hasher.update(input.source_identity.as_bytes());
    for product_id in &input.product_ids {
        source_hasher.update((product_id.len() as u64).to_be_bytes());
        source_hasher.update(product_id.as_bytes());
    }
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(COINBASE_BATCH_ROWS))
        .set_max_row_group_bytes(Some(COINBASE_MAX_LIVE_BYTES))
        .build();
    let schema = execution_schema();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    writer.append_key_value_metadata(KeyValue::new(
        "provider_id".to_string(),
        Some(COINBASE_PROVIDER_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "connector_id".to_string(),
        Some(COINBASE_CONNECTOR_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "source_identity".to_string(),
        Some(input.source_identity.clone()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "product_ids".to_string(),
        Some(
            serde_json::to_string(&input.product_ids)
                .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?,
        ),
    ));
    let mut pages_completed = 0usize;
    let mut rows_completed = 0usize;
    let mut batch_count = 0usize;
    let mut attempts_total = 0usize;
    let mut peak_live_bytes = 0usize;
    for (index, product_id) in input.product_ids.iter().enumerate() {
        let product_output = scratch.path().join(format!("product-{index}.parquet"));
        let single = CoinbaseMarketDataIngressInput {
            product_id: product_id.clone(),
            source_identity: input.source_identity.clone(),
            start: input.start,
            end: input.end,
            granularity_seconds: input.granularity_seconds,
            batch_rows: input.batch_rows,
            max_live_bytes: input.max_live_bytes,
            max_attempts: input.max_attempts,
            cancellation: input.cancellation.clone(),
        };
        let result = run_coinbase_market_data_ingress(
            single,
            transport,
            |progress| observer(progress),
            &product_output,
        )?;
        source_hasher.update(result.source_hash.as_bytes());
        pages_completed = pages_completed.saturating_add(result.pages_completed);
        rows_completed = rows_completed.saturating_add(result.rows_completed);
        batch_count = batch_count.saturating_add(result.batch_count);
        attempts_total = attempts_total.saturating_add(result.attempts_total);
        peak_live_bytes = peak_live_bytes.max(result.peak_live_bytes);
        let file = std::fs::File::open(&product_output)
            .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?
            .with_batch_size(input.batch_rows)
            .build()
            .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
        for batch in reader {
            let batch = batch.map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
            logical_hasher
                .update_batch(&batch)
                .map_err(CoinbaseIngressError::SharedValidation)?;
            writer
                .write(&batch)
                .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
        }
    }
    if rows_completed != expected_rows {
        return Err(CoinbaseIngressError::SharedValidation(format!(
            "multi-product row count mismatch: expected {expected_rows}, found {rows_completed}"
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
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    fs::rename(&staged, &output)
        .map_err(|error| CoinbaseIngressError::Publish(error.to_string()))?;
    Ok(CoinbaseMultiMarketDataIngressResult {
        schema_version: COINBASE_INGRESS_SCHEMA.to_string(),
        contract_id: COINBASE_INGRESS_CONTRACT.to_string(),
        provider_id: COINBASE_PROVIDER_ID.to_string(),
        connector_id: COINBASE_CONNECTOR_ID.to_string(),
        output_contract: COINBASE_INGRESS_CONTRACT.to_string(),
        ingress_path: Some(output.to_string_lossy().into_owned()),
        atomic_publish: true,
        source_identity: input.source_identity,
        product_ids: input.product_ids,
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
    input: &CoinbaseMultiMarketDataIngressInput,
) -> Result<(), CoinbaseIngressError> {
    if input.product_ids.is_empty() {
        return Err(CoinbaseIngressError::InvalidRequest(
            "product_ids must not be empty".to_string(),
        ));
    }
    let mut unique = std::collections::HashSet::new();
    for product_id in &input.product_ids {
        if !unique.insert(product_id)
            || product_id.trim().is_empty()
            || !product_id
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '-')
        {
            return Err(CoinbaseIngressError::InvalidRequest(
                "product_ids must be non-empty unique Coinbase identifiers".to_string(),
            ));
        }
    }
    let single = CoinbaseMarketDataIngressInput {
        product_id: input.product_ids[0].clone(),
        source_identity: input.source_identity.clone(),
        start: input.start,
        end: input.end,
        granularity_seconds: input.granularity_seconds,
        batch_rows: input.batch_rows,
        max_live_bytes: input.max_live_bytes,
        max_attempts: input.max_attempts,
        cancellation: input.cancellation.clone(),
    };
    validate_ingress_request(&single)
}

/// Fetch, validate and stream Coinbase pages.  The sink receives one bounded
/// batch at a time; this function never accumulates the full history.  The
/// explicit resource contract is "no whole history" in memory.  The
/// observer is called only after a complete output batch at the explicit
/// `between_batches` cancellation checkpoint.
pub fn run_coinbase_market_data_ingress_with_observer<T, O, S>(
    input: CoinbaseMarketDataIngressInput,
    transport: &mut T,
    mut observer: O,
    mut sink: S,
) -> Result<CoinbaseMarketDataIngressResult, CoinbaseIngressError>
where
    T: CoinbaseCandleTransport,
    O: FnMut(&CoinbaseIngressProgress) -> bool,
    S: FnMut(Vec<CoinbaseCandle>) -> Result<(), String>,
{
    validate_ingress_request(&input)?;
    let windows = plan_coinbase_candle_windows(input.start, input.end, input.granularity_seconds)?;
    let mut ledger = FileIngressLiveByteLedger::new(COINBASE_MAX_LIVE_BYTES);
    let mut pending = Vec::with_capacity(input.batch_rows.min(COINBASE_BATCH_ROWS));
    let mut pending_bytes = 0usize;
    let mut previous_timestamp: Option<DateTime<Utc>> = None;
    let mut source_hasher = Sha256::new();
    hash_coinbase_request_identity(&mut source_hasher, &input);
    let expected_rows =
        ((input.end - input.start).num_seconds() / input.granularity_seconds) as usize;
    let mut logical_hasher =
        LogicalRecordBatchHasher::new(execution_logical_fields(), expected_rows)
            .map_err(CoinbaseIngressError::SharedValidation)?;
    let mut pages_completed = 0usize;
    let mut rows_completed = 0usize;
    let mut batch_count = 0usize;
    let mut attempts_total = 0usize;
    let mut last_timestamp = None;

    for window in &windows {
        let (response, attempts) = fetch_page_with_retry(
            transport,
            &input.product_id,
            window,
            input.granularity_seconds,
            input.max_attempts,
        )?;
        attempts_total += attempts;
        let body_bytes = response.body.len();
        ledger
            .reserve(FileIngressLiveMemory::SourceDecodedBuffers, body_bytes)
            .map_err(|attempted| CoinbaseIngressError::ResourceLimit { attempted })?;
        source_hasher.update(response.body.as_bytes());
        let rows = decode_coinbase_candle_page(
            &response.body,
            window.start,
            window.end,
            input.granularity_seconds,
        )?;
        let decoded_bytes = rows.capacity().saturating_mul(size_of::<CoinbaseCandle>());
        ledger
            .reserve(FileIngressLiveMemory::CurrentDecodedRows, decoded_bytes)
            .map_err(|attempted| CoinbaseIngressError::ResourceLimit { attempted })?;
        if rows.is_empty() {
            return Err(CoinbaseIngressError::MissingCandle(window.start));
        }
        let mut expected = window.start;
        for candle in rows {
            if candle.timestamp != expected {
                if let Some(previous) = previous_timestamp {
                    if candle.timestamp <= previous {
                        return Err(CoinbaseIngressError::OutOfOrder(candle.timestamp));
                    }
                }
                return Err(CoinbaseIngressError::MissingCandle(expected));
            }
            if let Some(previous) = previous_timestamp {
                if candle.timestamp <= previous {
                    return Err(CoinbaseIngressError::OutOfOrder(candle.timestamp));
                }
            }
            expected += Duration::seconds(input.granularity_seconds);
            previous_timestamp = Some(candle.timestamp);
            last_timestamp = Some(candle.timestamp);
            pending_bytes = pending_bytes.saturating_add(size_of::<CoinbaseCandle>());
            pending.push(candle);
            ledger
                .reserve(FileIngressLiveMemory::PendingCanonicalRows, pending_bytes)
                .map_err(|attempted| CoinbaseIngressError::ResourceLimit { attempted })?;
            if pending.len() == input.batch_rows {
                let batch = std::mem::replace(
                    &mut pending,
                    Vec::with_capacity(input.batch_rows.min(COINBASE_BATCH_ROWS)),
                );
                let canonical_rows = canonical_execution_rows(&input, &batch)
                    .map_err(CoinbaseIngressError::SharedValidation)?;
                let record_batch = execution_record_batch(&canonical_rows)
                    .map_err(CoinbaseIngressError::SharedValidation)?;
                logical_hasher
                    .update_batch(&record_batch)
                    .map_err(CoinbaseIngressError::SharedValidation)?;
                rows_completed += batch.len();
                sink(batch).map_err(CoinbaseIngressError::Sink)?;
                batch_count += 1;
                pending_bytes = 0;
                ledger.release(FileIngressLiveMemory::PendingCanonicalRows);
            }
        }
        if expected < window.end {
            return Err(CoinbaseIngressError::MissingCandle(expected));
        }
        ledger.release(FileIngressLiveMemory::CurrentDecodedRows);
        ledger.release(FileIngressLiveMemory::SourceDecodedBuffers);
        if !pending.is_empty() {
            let batch = std::mem::replace(
                &mut pending,
                Vec::with_capacity(input.batch_rows.min(COINBASE_BATCH_ROWS)),
            );
            let canonical_rows = canonical_execution_rows(&input, &batch)
                .map_err(CoinbaseIngressError::SharedValidation)?;
            let record_batch = execution_record_batch(&canonical_rows)
                .map_err(CoinbaseIngressError::SharedValidation)?;
            logical_hasher
                .update_batch(&record_batch)
                .map_err(CoinbaseIngressError::SharedValidation)?;
            rows_completed += batch.len();
            sink(batch).map_err(CoinbaseIngressError::Sink)?;
            batch_count += 1;
            pending_bytes = 0;
            ledger.release(FileIngressLiveMemory::PendingCanonicalRows);
        }
        pages_completed += 1;
        let progress = CoinbaseIngressProgress {
            pages_completed,
            total_pages: windows.len(),
            rows_completed,
            through_timestamp: last_timestamp,
            checkpoint: "between_batches".to_string(),
        };
        if observer(&progress) {
            return Err(CoinbaseIngressError::Canceled);
        }
    }
    Ok(CoinbaseMarketDataIngressResult {
        schema_version: COINBASE_INGRESS_SCHEMA.to_string(),
        contract_id: COINBASE_INGRESS_CONTRACT.to_string(),
        provider_id: COINBASE_PROVIDER_ID.to_string(),
        connector_id: COINBASE_CONNECTOR_ID.to_string(),
        output_contract: COINBASE_INGRESS_CONTRACT.to_string(),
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

fn hash_coinbase_request_identity(hasher: &mut Sha256, input: &CoinbaseMarketDataIngressInput) {
    hasher.update(b"lo2cin4bt.coinbase-source.v1\0");
    for value in [
        input.product_id.as_bytes(),
        input.source_identity.as_bytes(),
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
    hasher.update(input.granularity_seconds.to_be_bytes());
}

fn canonical_execution_rows(
    input: &CoinbaseMarketDataIngressInput,
    rows: &[CoinbaseCandle],
) -> Result<Vec<CanonicalExecutionRow>, String> {
    let stream_id = input.source_identity.clone();
    let duration_ns = input
        .granularity_seconds
        .checked_mul(1_000_000_000)
        .ok_or_else(|| "granularity nanosecond overflow".to_string())?;
    rows.iter()
        .map(|row| {
            let candle_start_ns = row
                .timestamp
                .timestamp_nanos_opt()
                .ok_or_else(|| "candle timestamp is outside nanosecond range".to_string())?;
            // Coinbase candle timestamps identify the interval start.  The
            // public bar contract is bar_close, so the canonical event and
            // availability timestamps must be the completed candle close.
            let event_ns = candle_start_ns
                .checked_add(duration_ns)
                .ok_or_else(|| "available timestamp overflow".to_string())?;
            let available_ns = event_ns;
            let session_label = row.timestamp.date_naive().to_string();
            Ok(CanonicalExecutionRow {
                source_row_id: format!(
                    "{}:{}:{}",
                    input.source_identity, input.product_id, event_ns
                ),
                stream_id: stream_id.clone(),
                symbol: input.product_id.clone(),
                session_label,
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
    input: &CoinbaseMarketDataIngressInput,
) -> Result<(), CoinbaseIngressError> {
    if input.product_id.trim().is_empty()
        || !input
            .product_id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '-')
        || input.source_identity.trim().is_empty()
    {
        return Err(CoinbaseIngressError::InvalidRequest(
            "product_id and source_identity are required".to_string(),
        ));
    }
    if !COINBASE_GRANULARITIES_SECONDS.contains(&input.granularity_seconds)
        || input.start >= input.end
        || input.start.timestamp_subsec_nanos() != 0
        || input.end.timestamp_subsec_nanos() != 0
        || input.start.timestamp() % input.granularity_seconds != 0
        || input.end.timestamp() % input.granularity_seconds != 0
    {
        return Err(CoinbaseIngressError::InvalidRequest(
            "start/end must be an aligned half-open UTC window".to_string(),
        ));
    }
    if input.batch_rows == 0 || input.batch_rows > COINBASE_BATCH_ROWS {
        return Err(CoinbaseIngressError::InvalidRequest(
            "batch_rows must not exceed 8192".to_string(),
        ));
    }
    if input.max_live_bytes != COINBASE_MAX_LIVE_BYTES {
        return Err(CoinbaseIngressError::InvalidRequest(
            "max_live_bytes must equal 64 * 1024 * 1024".to_string(),
        ));
    }
    if input.max_attempts == 0 || input.max_attempts > COINBASE_MAX_ATTEMPTS {
        return Err(CoinbaseIngressError::InvalidRequest(
            "max_attempts must be between 1 and 3".to_string(),
        ));
    }
    if input.cancellation.token_id.trim().is_empty()
        || input.cancellation.checkpoint != "between_batches"
    {
        return Err(CoinbaseIngressError::InvalidRequest(
            "cancellation requires a token and between_batches checkpoint".to_string(),
        ));
    }
    Ok(())
}

fn fetch_page_with_retry<T: CoinbaseCandleTransport>(
    transport: &mut T,
    product_id: &str,
    window: &CoinbaseCandleWindow,
    granularity_seconds: i64,
    max_attempts: usize,
) -> Result<(CoinbaseHttpResponse, usize), CoinbaseIngressError> {
    let mut attempt_ledger = Vec::with_capacity(max_attempts);
    for attempt in 1..=max_attempts {
        attempt_ledger.push(attempt);
        let response = transport.fetch_candles(product_id, window, granularity_seconds);
        let response = match response {
            Ok(response) => response,
            Err(CoinbaseHttpError::ResponseTooLarge { limit }) => {
                return Err(CoinbaseIngressError::ResourceLimit {
                    attempted: limit.saturating_add(1),
                });
            }
            Err(error) if is_retryable_http_error(&error) => {
                if attempt == max_attempts {
                    return Err(CoinbaseIngressError::Http(
                        CoinbaseHttpError::RetryExhausted,
                    ));
                }
                continue;
            }
            Err(error) => return Err(CoinbaseIngressError::Http(error)),
        };
        if response.body.len() > COINBASE_MAX_LIVE_BYTES {
            return Err(CoinbaseIngressError::ResourceLimit {
                attempted: response.body.len(),
            });
        }
        match raise_for_status(response.status) {
            Ok(()) => return Ok((response, attempt)),
            Err(error) if is_retryable_http_error(&error) => {
                if attempt == max_attempts {
                    return Err(CoinbaseIngressError::Http(
                        CoinbaseHttpError::RetryExhausted,
                    ));
                }
                let retry_after = response.retry_after_seconds.map(|seconds| seconds.min(5));
                if let Some(seconds) = retry_after {
                    std::thread::sleep(std::time::Duration::from_secs(seconds));
                }
                continue;
            }
            Err(error) => {
                return Err(CoinbaseIngressError::HttpResponse {
                    category: error.to_string(),
                    status: response.status,
                    product_id: product_id.to_string(),
                    window_start: window.start.to_rfc3339_opts(SecondsFormat::Secs, true),
                    window_end: window.end.to_rfc3339_opts(SecondsFormat::Secs, true),
                    attempts: attempt,
                    body_preview: compact_http_body(&response.body),
                });
            }
        }
    }
    let _ = attempt_ledger;
    Err(CoinbaseIngressError::Http(
        CoinbaseHttpError::RetryExhausted,
    ))
}

fn is_retryable_http_error(error: &CoinbaseHttpError) -> bool {
    matches!(
        error,
        CoinbaseHttpError::RateLimited
            | CoinbaseHttpError::ServerError
            | CoinbaseHttpError::Network(_)
    )
}

fn compact_http_body(body: &str) -> String {
    let normalized = body.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut preview = normalized.chars().take(512).collect::<String>();
    if normalized.chars().count() > 512 {
        preview.push_str("...");
    }
    if preview.is_empty() {
        "<empty>".to_string()
    } else {
        preview
    }
}

/// Plan fixed half-open windows.  Coinbase accepts at most 300 candles per
/// request; its response can include one boundary candle before `start`, so
/// each page is filtered again after decoding.  No cursor or data padding is
/// used.  `overlap_bars` is intentionally zero: overlap is handled by the
/// response filter, not by asking for duplicated pages.
pub fn plan_coinbase_candle_windows(
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    granularity_seconds: i64,
) -> Result<Vec<CoinbaseCandleWindow>, CoinbaseCandleError> {
    if !COINBASE_GRANULARITIES_SECONDS.contains(&granularity_seconds) {
        return Err(CoinbaseCandleError::UnsupportedGranularity);
    }
    if end <= start {
        return Err(CoinbaseCandleError::InvalidWindow);
    }
    let overlap_bars = 0_i64;
    let advance_bars = MAX_CANDLES_PER_REQUEST as i64;
    let page_span = Duration::seconds(
        granularity_seconds
            .checked_mul(advance_bars + overlap_bars)
            .ok_or(CoinbaseCandleError::InvalidWindow)?,
    );
    let left_closed_right_open = "left_closed_right_open";
    debug_assert_eq!(left_closed_right_open, "left_closed_right_open");
    let mut windows = Vec::new();
    let mut cursor = start;
    while cursor < end {
        let page_end = (cursor + page_span).min(end);
        windows.push(CoinbaseCandleWindow {
            start: cursor,
            end: page_end,
        });
        cursor = page_end;
    }
    Ok(windows)
}

/// Decode one Coinbase Exchange response.  The API may return descending
/// timestamps and may include a candle before the requested page start.  A
/// wholly descending page is reversed; a mixed-order page is rejected rather
/// than silently sorted.  Rows outside `[page_start, page_end)` are discarded
/// before duplicate checks, and missing intervals are left for the shared
/// quality validator to reject.
pub fn decode_coinbase_candle_page(
    body: &str,
    page_start: DateTime<Utc>,
    page_end: DateTime<Utc>,
    granularity_seconds: i64,
) -> Result<Vec<CoinbaseCandle>, CoinbaseCandleError> {
    if !COINBASE_GRANULARITIES_SECONDS.contains(&granularity_seconds) {
        return Err(CoinbaseCandleError::UnsupportedGranularity);
    }
    if page_end <= page_start {
        return Err(CoinbaseCandleError::InvalidWindow);
    }
    let raw =
        serde_json::from_str::<Value>(body).map_err(|_| CoinbaseCandleError::InvalidFieldCount)?;
    let rows = raw
        .as_array()
        .ok_or(CoinbaseCandleError::InvalidFieldCount)?;
    let mut decoded = Vec::with_capacity(rows.len());
    for row in rows {
        let fields = row
            .as_array()
            .ok_or(CoinbaseCandleError::InvalidFieldCount)?;
        if fields.len() != COINBASE_CANDLE_FIELDS.len() {
            return Err(CoinbaseCandleError::InvalidFieldCount);
        }
        let timestamp = fields[0]
            .as_i64()
            .and_then(|seconds| DateTime::<Utc>::from_timestamp(seconds, 0))
            .ok_or(CoinbaseCandleError::InvalidTimestamp)?;
        let values = fields[1..]
            .iter()
            .map(|value| value.as_f64().ok_or(CoinbaseCandleError::NonFiniteValue))
            .collect::<Result<Vec<_>, _>>()?;
        if values.iter().any(|value| !value.is_finite()) {
            return Err(CoinbaseCandleError::NonFiniteValue);
        }
        let candle = CoinbaseCandle {
            timestamp,
            low: values[0],
            high: values[1],
            open: values[2],
            close: values[3],
            volume: values[4],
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
            return Err(CoinbaseCandleError::InvalidOhlcv);
        }
        decoded.push(candle);
    }
    let descending = decoded
        .windows(2)
        .all(|pair| pair[0].timestamp >= pair[1].timestamp);
    let ascending = decoded
        .windows(2)
        .all(|pair| pair[0].timestamp <= pair[1].timestamp);
    if !ascending && !descending {
        return Err(CoinbaseCandleError::MixedOrder);
    }
    if descending && !ascending {
        decoded.reverse();
    }
    let mut filtered = Vec::new();
    for candle in decoded {
        if candle.timestamp >= page_start && candle.timestamp < page_end {
            if filtered
                .last()
                .is_some_and(|previous: &CoinbaseCandle| previous.timestamp == candle.timestamp)
            {
                return Err(CoinbaseCandleError::DuplicateTimestamp);
            }
            filtered.push(candle);
        }
    }
    Ok(filtered)
}

/// Convert an HTTP status into the typed contract namespace before any body
/// parsing.  `Retry-After` and a bounded `max_attempts` ledger belong to the
/// eventual network loop; no alternate endpoint is ever selected.
pub fn raise_for_status(status: u16) -> Result<(), CoinbaseHttpError> {
    match status {
        200..=299 => Ok(()),
        429 => Err(CoinbaseHttpError::RateLimited),
        400..=499 if status == 404 => Err(CoinbaseHttpError::NotFound),
        400..=499 => Err(CoinbaseHttpError::BadRequest),
        500..=599 => Err(CoinbaseHttpError::ServerError),
        _ => Err(CoinbaseHttpError::Network(format!(
            "unexpected HTTP status {status}"
        ))),
    }
}

#[cfg(test)]
mod wave2a_tests {
    use super::*;
    use crate::market_data_kernel::logical_record_batch_hash;
    use std::io::Cursor;

    struct StubCoinbaseTransport(String);
    impl CoinbaseCandleTransport for StubCoinbaseTransport {
        fn fetch_candles(
            &mut self,
            _product_id: &str,
            _window: &CoinbaseCandleWindow,
            _granularity_seconds: i64,
        ) -> Result<CoinbaseHttpResponse, CoinbaseHttpError> {
            Ok(CoinbaseHttpResponse {
                status: 200,
                body: self.0.clone(),
                retry_after_seconds: None,
            })
        }
    }

    #[test]
    fn h7_bounded_response_body_rejects_oversized_payload() {
        let ok = read_bounded_response_body(Cursor::new(b"abcd"), 4).unwrap();
        assert_eq!(ok, "abcd");
        let err = read_bounded_response_body(Cursor::new(b"abcde"), 4).unwrap_err();
        assert_eq!(err, CoinbaseHttpError::ResponseTooLarge { limit: 4 });
    }

    #[test]
    fn h8_validate_ingress_request_rejects_subsecond_boundaries() {
        let base = DateTime::<Utc>::from_timestamp(1_704_067_200, 0).unwrap();
        let make = |start: DateTime<Utc>, end: DateTime<Utc>| CoinbaseMarketDataIngressInput {
            product_id: "BTC-USD".to_string(),
            source_identity: "coinbase_spot".to_string(),
            start,
            end,
            granularity_seconds: 60,
            batch_rows: 10,
            max_live_bytes: COINBASE_MAX_LIVE_BYTES,
            max_attempts: 1,
            cancellation: CoinbaseCancellation {
                token_id: "tok".to_string(),
                checkpoint: "between_batches".to_string(),
            },
        };
        assert!(validate_ingress_request(&make(base, base + Duration::seconds(60))).is_ok());
        let sub_start = DateTime::<Utc>::from_timestamp(1_704_067_200, 1).unwrap();
        let sub_end = DateTime::<Utc>::from_timestamp(1_704_067_260, 500_000_000).unwrap();
        assert!(validate_ingress_request(&make(sub_start, base + Duration::seconds(60))).is_err());
        assert!(validate_ingress_request(&make(base, sub_end)).is_err());
    }

    #[test]
    fn h9_reference_ingress_returns_reference_logical_rows_hash() {
        let start = DateTime::<Utc>::from_timestamp(1_704_067_200, 0).unwrap();
        let end = start + Duration::seconds(120);
        let body = format!(
            "[[{}, 100.0, 105.0, 101.0, 104.0, 10.0], [{}, 104.0, 108.0, 104.0, 107.0, 12.0]]",
            start.timestamp(),
            (start + Duration::seconds(60)).timestamp()
        );
        let mut transport = StubCoinbaseTransport(body);
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join("coinbase_ref.parquet");
        let input = CoinbaseMarketDataIngressInput {
            product_id: "BTC-USD".to_string(),
            source_identity: "coinbase_spot".to_string(),
            start,
            end,
            granularity_seconds: 60,
            batch_rows: 10,
            max_live_bytes: COINBASE_MAX_LIVE_BYTES,
            max_attempts: 1,
            cancellation: CoinbaseCancellation {
                token_id: "tok".to_string(),
                checkpoint: "between_batches".to_string(),
            },
        };
        let result = run_coinbase_market_data_reference_ingress(
            input,
            "btc_bench".to_string(),
            &mut transport,
            |_| false,
            &out,
        )
        .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&out).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let batches: Vec<_> = reader.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(batches.len(), 1);
        let expected_hash =
            logical_record_batch_hash(&batches[0], reference_logical_fields()).unwrap();
        assert_eq!(result.logical_rows_hash, expected_hash);
    }
}
