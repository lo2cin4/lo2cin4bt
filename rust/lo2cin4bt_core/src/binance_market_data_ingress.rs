//! Binance market-selected kline ingress (spot or USDT linear perpetual).
//!
//! Binance is deliberately kept as one provider-specific edge connector.  It
//! only fetches and decodes the provider's twelve-field kline payload; the
//! shared execution schema, quality checks, hashes and atomic artifact rules
//! remain in the Rust ingress kernel.

use chrono::{DateTime, Duration, Utc};
use arrow_array::{Array, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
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

mod archive;
pub(crate) mod contract_spec;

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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinanceMarket {
    #[default]
    Spot,
    UsdtPerpetual,
}

impl BinanceMarket {
    pub fn as_str(self) -> &'static str {
        match self { Self::Spot => "spot", Self::UsdtPerpetual => "usdt_perpetual" }
    }

    pub fn kline_endpoint(self) -> &'static str {
        match self {
            Self::Spot => BINANCE_ENDPOINT,
            Self::UsdtPerpetual => "https://fapi.binance.com/fapi/v1/klines",
        }
    }
}

/// Bind the typed manifest to the provider artifact, including old spot files
/// that predate market metadata. A perpetual artifact cannot be relabelled spot.
pub fn validate_market_artifact(path: &Path, expected: BinanceMarket) -> Result<(), String> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    let observed = match reader.schema().metadata().get("market_type") {
        None => BinanceMarket::Spot,
        Some(value) => serde_json::from_value(Value::String(value.clone()))
            .map_err(|_| "invalid Binance market_type metadata")?,
    };
    if expected != observed { return Err("Binance market_type artifact mismatch".into()); }
    Ok(())
}

fn market_execution_schema(market: BinanceMarket) -> Arc<Schema> {
    let schema = execution_schema();
    if market == BinanceMarket::Spot { return schema; }
    // Arrow schema metadata survives canonical sealing/re-encoding, whereas
    // incidental Parquet footer keys do not. Keep old spot artifacts stable.
    Arc::new(schema.as_ref().clone().with_metadata(std::collections::HashMap::from([
        ("market_type".to_string(), market.as_str().to_string()),
    ])))
}

/// The USD-M API also contains delivery and non-USDT contracts. Do not infer
/// perpetual identity from a ticker suffix or the host alone.
pub fn usdt_perpetual_symbols(exchange_info: &Value) -> Result<std::collections::BTreeSet<String>, BinanceHttpError> {
    let symbols = exchange_info.get("symbols").and_then(Value::as_array)
        .ok_or_else(|| BinanceHttpError::Network("invalid futures exchangeInfo".into()))?;
    Ok(symbols.iter().filter(|item| {
        item.get("contractType").and_then(Value::as_str) == Some("PERPETUAL")
            && item.get("quoteAsset").and_then(Value::as_str) == Some("USDT")
            && item.get("marginAsset").and_then(Value::as_str) == Some("USDT")
    }).filter_map(|item| item.get("symbol").and_then(Value::as_str).map(str::to_string)).collect())
}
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
    #[error("binance_http_response_too_large: exceeds {limit} bytes")]
    ResponseTooLarge { limit: usize },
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
    fn market(&self) -> BinanceMarket { BinanceMarket::Spot }

    fn prepare_symbol(&mut self, _symbol: &str) -> Result<(), BinanceHttpError> { Ok(()) }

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

/// One connector with a closed set of market endpoints; no arbitrary hosts.
pub struct BinanceReqwestTransport {
    client: reqwest::blocking::Client,
    market: BinanceMarket,
    perpetual_symbols: Option<std::collections::BTreeSet<String>>,
    spot_reference: bool,
    test_origin: Option<reqwest::Url>,
    archive: archive::Archive,
}

#[cfg(test)]
thread_local! {
    pub(crate) static BINANCE_TEST_ORIGIN: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

impl BinanceReqwestTransport {
    pub(crate) fn bind_archived_contract_spec(&mut self, digest: &str, symbols: &[String]) -> Result<(), String> {
        self.perpetual_symbols = Some(contract_spec::verify_local(digest, symbols)?);
        Ok(())
    }

    pub fn account_inputs(
        &mut self,
        config: &crate::perpetual_account_data::AccountInputConfig,
        symbols: &[String], start_ms: i64, end_ms: i64,
        root: &std::path::Path, canceled: &dyn Fn() -> bool,
    ) -> Result<crate::perpetual_account_data::AccountInputDescriptor, String> {
        if self.market != BinanceMarket::UsdtPerpetual { return Err("account_inputs requires usdt_perpetual".into()); }
        for symbol in symbols { self.prepare_symbol(symbol).map_err(|e| e.to_string())?; }
        let step = config.interval_ms()?;
        let pack = crate::perpetual_account_data::collect_with_opening_mark(config, symbols, start_ms, end_ms, Utc::now().timestamp_millis(),
            |kind, symbol, start, end| {
                self.archive.page(&self.client, kind, symbol, &config.mark_interval,
                    (kind == "markPriceKlines").then_some(step), start, end, MAX_KLINES_PER_REQUEST)
            }, canceled, true)?;
        if canceled() { return Err("account_inputs download canceled".into()); }
        crate::perpetual_account_data::write_artifact(root, &pack)
    }

    pub fn new() -> Result<Self, BinanceHttpError> {
        Self::for_market(BinanceMarket::Spot)
    }

    pub fn for_market(market: BinanceMarket) -> Result<Self, BinanceHttpError> {
        let test_origin = std::env::var("LO2CIN4BT_BINANCE_BASE_URL").ok();
        #[cfg(test)]
        let test_origin = BINANCE_TEST_ORIGIN.with(|value| value.borrow().clone()).or(test_origin);
        Self::with_origin(market, test_origin.as_deref())
    }

    fn with_origin(market: BinanceMarket, test_origin: Option<&str>) -> Result<Self, BinanceHttpError> {
        let test_origin = test_origin.map(|value| {
            let url = reqwest::Url::parse(value).map_err(|error| BinanceHttpError::Network(error.to_string()))?;
            let loopback = url.host_str().and_then(|host| host.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok()).is_some_and(|ip| ip.is_loopback());
            if url.scheme() != "http" || !loopback || url.port().is_none_or(|port| matches!(port, 2424 | 2425))
                || url.path() != "/" || !url.username().is_empty() || url.password().is_some()
                || url.query().is_some() || url.fragment().is_some()
            {
                return Err(BinanceHttpError::Network("Binance test origin must be an HTTP loopback address with an explicit test port".into()));
            }
            Ok(url)
        }).transpose()?;
        let mut builder = reqwest::blocking::Client::builder();
        if test_origin.is_some() {
            builder = builder.no_proxy().redirect(reqwest::redirect::Policy::none());
        }
        let client = builder
            // Bound each provider page independently.  The outer CLI deadline
            // covers the whole historical request; this prevents one stalled
            // HTTP connection from consuming that entire budget.
            .connect_timeout(StdDuration::from_secs(15))
            .timeout(StdDuration::from_secs(60))
            .build()
            .map_err(|error| BinanceHttpError::Network(error.to_string()))?;
        let mut archive = archive::Archive::default();
        if let Some(origin) = &test_origin {
            archive.origin = Some(origin.join("data/futures/um").expect("static archive path").to_string());
        }
        Ok(Self { client, market, perpetual_symbols: None, spot_reference: false, test_origin, archive })
    }

    pub(crate) fn use_public_spot_reference_endpoint(&mut self) {
        self.spot_reference = true;
    }
}

fn read_bounded_response_body<R: Read>(
    reader: R,
    limit: usize,
) -> Result<String, BinanceHttpError> {
    let mut bytes = Vec::new();
    reader
        .take((limit as u64).saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| BinanceHttpError::Network(error.to_string()))?;
    if bytes.len() > limit {
        return Err(BinanceHttpError::ResponseTooLarge { limit });
    }
    String::from_utf8(bytes)
        .map_err(|error| BinanceHttpError::Network(format!("invalid UTF-8 response body: {error}")))
}

impl BinanceKlineTransport for BinanceReqwestTransport {
    fn market(&self) -> BinanceMarket { self.market }

    fn prepare_symbol(&mut self, symbol: &str) -> Result<(), BinanceHttpError> {
        if self.market == BinanceMarket::Spot { return Ok(()); }
        if !self.perpetual_symbols.as_ref().is_some_and(|symbols| symbols.contains(symbol)) {
            return Err(BinanceHttpError::Network(format!("symbol is not a verified USDT perpetual: {symbol}")));
        }
        Ok(())
    }

    fn fetch_klines(
        &mut self,
        symbol: &str,
        window: &BinanceKlineWindow,
        interval: &str,
    ) -> Result<BinanceHttpResponse, BinanceHttpError> {
        let start_ms = window.start.timestamp_millis();
        let end_ms = window.end.timestamp_millis();
        if self.market == BinanceMarket::UsdtPerpetual {
            let step = interval_seconds(interval).and_then(|seconds| seconds.checked_mul(1000))
                .ok_or_else(|| BinanceHttpError::Network("unknown Binance archive interval".into()))?;
            let rows = self.archive.page(&self.client, "klines", symbol, interval, Some(step),
                start_ms, end_ms - 1, MAX_KLINES_PER_REQUEST).map_err(BinanceHttpError::Network)?;
            return Ok(BinanceHttpResponse { status: 200, body: rows.to_string(), retry_after_seconds: None });
        }
        let endpoint = if let Some(origin) = &self.test_origin {
            origin.join("api/v3/klines").expect("static klines path").to_string()
        } else if self.spot_reference {
                "https://data-api.binance.vision/api/v3/klines".to_owned()
            } else {
                self.market.kline_endpoint().to_owned()
            };
        let response = self.client.get(endpoint)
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
        let body = read_bounded_response_body(response, BINANCE_MAX_LIVE_BYTES)?;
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
        if self.market == BinanceMarket::UsdtPerpetual {
            return Ok(None);
        }
        let handles = windows
            .iter()
            .cloned()
            .map(|window| {
                let client = self.client.clone();
                let market = self.market;
                let spot_reference = self.spot_reference;
                let test_origin = self.test_origin.clone();
                let symbol = symbol.to_string();
                let interval = interval.to_string();
                std::thread::spawn(move || {
                    let mut transport = BinanceReqwestTransport { client, market, perpetual_symbols: None, spot_reference, test_origin,
                        archive: archive::Archive::default() };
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
    pub market: BinanceMarket,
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
    pub market: BinanceMarket,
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

const CASH_EXECUTION_EVIDENCE_V2: &str = "cash_execution_evidence.v2";
const CASH_EXECUTION_EVIDENCE_V2_ROLE: &str = "cash_execution_evidence";

#[derive(Clone, Debug)]
struct BinanceCashEvidenceTerms {
    instrument_id: String,
    settlement_currency: String,
    corporate_action_status: String,
    price_scale: usize,
    price_increment: i128,
    quantity_scale: usize,
    quantity_increment: i128,
    money_scale: usize,
    money_increment: i128,
    price_basis: String,
    price_source_identity: String,
    capacity_source_identity: String,
    currency_source_identity: String,
}

pub(crate) struct ValidatedBinanceCashEvidenceRequest {
    capability: Value,
    output_root: String,
    terms_by_symbol: std::collections::HashMap<String, BinanceCashEvidenceTerms>,
    session_labels: std::collections::HashSet<String>,
}

struct BinanceCashEvidenceRow {
    source_row_id: String,
    stream_id: String,
    symbol: String,
    instrument_id: String,
    event_ns: i64,
    available_ns: i64,
    session_label: String,
    open_price_atoms: String,
    close_price_atoms: String,
    terms: BinanceCashEvidenceTerms,
    capacity_atoms: String,
    capacity_completed_ns: i64,
    capacity_source_row_id: String,
}

pub(crate) fn validate_binance_cash_evidence_request(
    value: &Value,
    source_identity: &str,
    connector_id: &str,
    session_windows: &Value,
    calendar_rules_version: &str,
) -> Result<ValidatedBinanceCashEvidenceRequest, String> {
    if value.get("schema_version").and_then(Value::as_str) != Some(CASH_EXECUTION_EVIDENCE_V2) {
        return Err("cash evidence schema_version must be cash_execution_evidence.v2".into());
    }
    if source_identity.trim().is_empty() || !matches!(connector_id, BINANCE_CONNECTOR_ID | "coinbase_rust_v1") {
        return Err("cash evidence source or connector identity is invalid".into());
    }
    if calendar_rules_version.trim().is_empty() {
        return Err("cash evidence calendar_rules_version is required".into());
    }
    let windows = session_windows
        .as_array()
        .filter(|windows| !windows.is_empty())
        .ok_or_else(|| "cash evidence session_windows must be a non-empty array".to_string())?;
    for (index, window) in windows.iter().enumerate() {
        for field in ["session_label", "open_timestamp", "close_timestamp"] {
            if window.get(field).and_then(Value::as_str).is_none_or(str::is_empty) {
                return Err(format!("cash evidence session_windows[{index}].{field} is required"));
            }
        }
    }
    let session_labels = windows
        .iter()
        .filter_map(|window| window.get("session_label").and_then(Value::as_str))
        .map(str::to_string)
        .collect::<std::collections::HashSet<_>>();
    let capability = value
        .get("capability")
        .filter(|capability| capability.is_object())
        .ok_or_else(|| "cash evidence ownership capability is required".to_string())?;
    let output_root = value
        .get("output_root")
        .and_then(Value::as_str)
        .filter(|path| !path.trim().is_empty())
        .ok_or_else(|| "cash evidence output_root is required".to_string())?
        .to_string();
    let cap_root = capability
        .get("allocator_root")
        .and_then(Value::as_str)
        .ok_or_else(|| "cash evidence capability allocator_root is required".to_string())?;
    if Path::new(cap_root).canonicalize().ok() != Path::new(&output_root).canonicalize().ok()
        || capability.get("schema_version").and_then(Value::as_str)
            != Some("loader_connector_ownership_capability.v1")
        || capability.get("stream_role").and_then(Value::as_str) != Some("execution")
        || capability.get("canonical_source_id").and_then(Value::as_str) != Some(source_identity)
        || capability.get("cleanup_authority").and_then(Value::as_str)
            != Some("exact_allocator_issued_root_only")
        || capability
            .get("ownership_token")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return Err("cash evidence ownership capability does not bind this output".into());
    }
    let cash_capability = value
        .get("cash_quantity_capability")
        .filter(|capability| capability.is_object())
        .ok_or_else(|| "cash quantity capability is required".to_string())?;
    if cash_capability.get("schema_version").and_then(Value::as_str)
         .is_none_or(|version| !matches!(version, "cash_quantity_execution.v3" | "cash_quantity_execution.v4" | "cash_quantity_execution.v5"))
        || cash_capability.get("price_basis").and_then(Value::as_str) != Some("raw_tradable")
    {
        return Err("cash evidence requires cash_quantity_execution.v3 raw_tradable terms".into());
    }
    let raw_source = cash_capability
        .get("raw_price_source")
        .filter(|source| source.is_object())
        .ok_or_else(|| "cash evidence raw_price_source is required".to_string())?;
    if raw_source.get("basis").and_then(Value::as_str) != Some("raw_tradable")
        || raw_source.get("corporate_action_policy").and_then(Value::as_str)
            != Some("reject_if_unresolved")
    {
        return Err("cash evidence raw price source must be raw_tradable and reject unresolved actions".into());
    }
    let price_source_identity = required_json_text(raw_source, "source_identity")?;
    let settlement_source = cash_capability
        .get("settlement_currency_source")
        .filter(|source| source.is_object())
        .ok_or_else(|| "cash evidence settlement_currency_source is required".to_string())?;
    let currency_source_identity = required_json_text(settlement_source, "source_identity")?;
    let capacity_policy = cash_capability
        .get("capacity_policy")
        .filter(|policy| policy.is_object())
        .ok_or_else(|| "cash evidence capacity_policy is required".to_string())?;
    if capacity_policy.get("kind").and_then(Value::as_str) != Some("prior_completed_bar")
        || capacity_policy.get("quantity_field").and_then(Value::as_str) != Some("volume")
    {
        return Err("cash evidence capacity policy must use prior completed volume".into());
    }
    let quantity_source_identity = capacity_policy
        .get("source_identity")
        .and_then(Value::as_str)
        .unwrap_or(&price_source_identity)
        .to_string();
    let scales = ("price_scale", "quantity_scale", "money_scale");
    let increments = ("price_increment", "quantity_increment", "money_increment");
    let price_scale = required_json_scale(cash_capability, scales.0)?;
    let quantity_scale = required_json_scale(cash_capability, scales.1)?;
    let money_scale = required_json_scale(cash_capability, scales.2)?;
    let price_increment = required_json_increment(cash_capability, increments.0)?;
    let quantity_increment = required_json_increment(cash_capability, increments.1)?;
    let money_increment = required_json_increment(cash_capability, increments.2)?;
    let base_currency = required_json_text(cash_capability, "base_currency")?;
    let declared_terms = value
        .get("instrument_terms")
        .and_then(Value::as_array)
        .filter(|terms| !terms.is_empty())
        .ok_or_else(|| "cash evidence instrument_terms must be a non-empty array".to_string())?;
    let mut terms_by_symbol = std::collections::HashMap::with_capacity(declared_terms.len());
    for terms in declared_terms {
        let symbol = required_json_text(terms, "symbol")?;
        let term = BinanceCashEvidenceTerms {
            instrument_id: required_json_text(terms, "instrument_id")?,
            settlement_currency: required_json_text(terms, "settlement_currency")?,
            corporate_action_status: required_json_text(terms, "corporate_action_status")?,
            price_scale,
            price_increment,
            quantity_scale,
            quantity_increment,
            money_scale,
            money_increment,
            price_basis: "raw_tradable".to_string(),
            price_source_identity: price_source_identity.clone(),
            capacity_source_identity: quantity_source_identity.clone(),
            currency_source_identity: currency_source_identity.clone(),
        };
        if (term.corporate_action_status != "none" && !(term.corporate_action_status == "stock_basis_action_evidence" && cash_capability.get("stock_price_basis_policy").and_then(Value::as_object).is_some())) || term.settlement_currency != base_currency {
            return Err(format!("cash evidence instrument terms for {symbol} are incompatible with capability"));
        }
        if terms_by_symbol.insert(symbol.clone(), term).is_some() {
            return Err(format!("cash evidence instrument_terms duplicate symbol {symbol}"));
        }
    }
    Ok(ValidatedBinanceCashEvidenceRequest {
        capability: capability.clone(),
        output_root,
        terms_by_symbol,
        session_labels,
    })
}

fn required_json_text(value: &Value, field: &str) -> Result<String, String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("cash evidence {field} is required"))
}

fn required_json_scale(value: &Value, field: &str) -> Result<usize, String> {
    let scale = value
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("cash evidence {field} must be an integer"))?;
    if scale > 18 {
        return Err(format!("cash evidence {field} must be between 0 and 18"));
    }
    Ok(scale as usize)
}

fn required_json_increment(value: &Value, field: &str) -> Result<i128, String> {
    let increment = value
        .get(field)
        .and_then(Value::as_i64)
        .filter(|increment| *increment > 0)
        .ok_or_else(|| format!("cash evidence {field} must be a positive integer"))?;
    Ok(i128::from(increment))
}

fn cash_execution_evidence_v2_arrow_schema() -> Arc<Schema> {
    let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("source_row_id", DataType::Utf8, false),
        Field::new("stream_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("instrument_id", DataType::Utf8, false),
        Field::new("event_timestamp", timestamp.clone(), false),
        Field::new("available_timestamp", timestamp.clone(), false),
        Field::new("session_label", DataType::Utf8, false),
        Field::new("open_price_atoms", DataType::Utf8, false),
        Field::new("close_price_atoms", DataType::Utf8, false),
        Field::new("price_scale", DataType::Int64, false),
        Field::new("price_increment", DataType::Int64, false),
        Field::new("raw_price_source_identity", DataType::Utf8, false),
        Field::new("price_basis", DataType::Utf8, false),
        Field::new("corporate_action_status", DataType::Utf8, false),
        Field::new("capacity_atoms", DataType::Utf8, false),
        Field::new("quantity_scale", DataType::Int64, false),
        Field::new("quantity_increment", DataType::Int64, false),
        Field::new("capacity_completed_at", timestamp, false),
        Field::new("capacity_source_row_id", DataType::Utf8, false),
        Field::new("capacity_source_identity", DataType::Utf8, false),
        Field::new("settlement_currency", DataType::Utf8, false),
        Field::new("currency_source_identity", DataType::Utf8, false),
        Field::new("money_scale", DataType::Int64, false),
        Field::new("money_increment", DataType::Int64, false),
    ]))
}

fn cash_execution_evidence_v2_record_batch(
    rows: &[BinanceCashEvidenceRow],
) -> Result<RecordBatch, String> {
    let arrays = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.source_row_id.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.stream_id.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.symbol.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.instrument_id.as_str()))) as _,
        Arc::new(TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.event_ns)).with_timezone("UTC")) as _,
        Arc::new(TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.available_ns)).with_timezone("UTC")) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.session_label.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.open_price_atoms.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.close_price_atoms.as_str()))) as _,
        Arc::new(arrow_array::Int64Array::from_iter_values(rows.iter().map(|row| row.terms.price_scale as i64))) as _,
        Arc::new(arrow_array::Int64Array::from_iter_values(rows.iter().map(|row| row.terms.price_increment as i64))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.terms.price_source_identity.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.terms.price_basis.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.terms.corporate_action_status.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.capacity_atoms.as_str()))) as _,
        Arc::new(arrow_array::Int64Array::from_iter_values(rows.iter().map(|row| row.terms.quantity_scale as i64))) as _,
        Arc::new(arrow_array::Int64Array::from_iter_values(rows.iter().map(|row| row.terms.quantity_increment as i64))) as _,
        Arc::new(TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.capacity_completed_ns)).with_timezone("UTC")) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.capacity_source_row_id.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.terms.capacity_source_identity.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.terms.settlement_currency.as_str()))) as _,
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.terms.currency_source_identity.as_str()))) as _,
        Arc::new(arrow_array::Int64Array::from_iter_values(rows.iter().map(|row| row.terms.money_scale as i64))) as _,
        Arc::new(arrow_array::Int64Array::from_iter_values(rows.iter().map(|row| row.terms.money_increment as i64))) as _,
    ];
    RecordBatch::try_new(cash_execution_evidence_v2_arrow_schema(), arrays)
        .map_err(|error| error.to_string())
}

fn cash_evidence_rows_from_execution_batch(
    batch: &RecordBatch,
    terms_by_symbol: &std::collections::HashMap<String, BinanceCashEvidenceTerms>,
    accepted_session_labels: &std::collections::HashSet<String>,
    interval_ns: i64,
    open_offset_ns: i64,
    previous_by_stream_symbol: &mut std::collections::HashMap<
        (String, String),
        (i64, i64, String, String),
    >,
) -> Result<Vec<BinanceCashEvidenceRow>, String> {
    let strings = |name: &str| -> Result<&StringArray, String> {
        let index = batch.schema().index_of(name).map_err(|error| error.to_string())?;
        batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| format!("execution column {name} is not UTF-8"))
    };
    let timestamps = |name: &str| -> Result<&TimestampNanosecondArray, String> {
        let index = batch.schema().index_of(name).map_err(|error| error.to_string())?;
        batch
            .column(index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(|| format!("execution column {name} is not a nanosecond timestamp"))
    };
    let floats = |name: &str| -> Result<&Float64Array, String> {
        let index = batch.schema().index_of(name).map_err(|error| error.to_string())?;
        batch
            .column(index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| format!("execution column {name} is not float64"))
    };
    let source_ids = strings("source_row_id")?;
    let streams = strings("execution_stream_id")?;
    let symbols = strings("symbol")?;
    let session_labels = strings("session_label")?;
    let events = timestamps("event_timestamp")?;
    let available = timestamps("available_timestamp")?;
    let opens = floats("open")?;
    let closes = floats("close")?;
    let volumes = floats("volume")?;
    let mut result = Vec::with_capacity(batch.num_rows());
    for index in 0..batch.num_rows() {
        if [source_ids.is_null(index), streams.is_null(index), symbols.is_null(index), session_labels.is_null(index), events.is_null(index), available.is_null(index), opens.is_null(index), closes.is_null(index), volumes.is_null(index)].into_iter().any(|value| value) {
            return Err("execution artifact contains a null cash evidence source value".into());
        }
        let source_row_id = source_ids.value(index).to_string();
        let stream_id = streams.value(index).to_string();
        let symbol = symbols.value(index).to_string();
        let session_label = session_labels.value(index).to_string();
        if !accepted_session_labels.contains(&session_label) {
            return Err(format!("cash evidence session label {session_label} is absent from declared session windows"));
        }
        let event_ns = events.value(index);
        let available_ns = available.value(index);
        let open = opens.value(index);
        let close = closes.value(index);
        let volume = volumes.value(index);
        let key = (stream_id.clone(), symbol.clone());
        let terms = terms_by_symbol
            .get(&symbol)
            .ok_or_else(|| format!("cash evidence instrument terms omit symbol {symbol}"))?
            .clone();
        let open_price_atoms = float_to_atoms(open, terms.price_scale, terms.price_increment, true)?;
        let close_price_atoms = float_to_atoms(close, terms.price_scale, terms.price_increment, true)?;
        let volume_atoms = derived_cash_capacity_atoms(volume, terms.quantity_scale, terms.quantity_increment)?;
        let bar_open_ns = event_ns
            .checked_sub(interval_ns)
            .and_then(|timestamp| timestamp.checked_add(open_offset_ns))
            .ok_or_else(|| "cash evidence bar open timestamp overflow".to_string())?;
        let (capacity_atoms, capacity_completed_ns, capacity_source_row_id) =
            if let Some((prior_event_ns, prior_available_ns, prior_row_id, prior_volume_atoms)) =
                previous_by_stream_symbol.get(&key)
            {
                if event_ns <= *prior_event_ns || *prior_available_ns > bar_open_ns {
                    return Err(format!("cash evidence prior capacity is not strictly completed before {source_row_id}"));
                }
                (prior_volume_atoms.clone(), *prior_event_ns, prior_row_id.clone())
            } else {
                ("0".to_string(), event_ns, source_row_id.clone())
            };
        previous_by_stream_symbol.insert(
            key,
            (event_ns, available_ns, source_row_id.clone(), volume_atoms),
        );
        result.push(BinanceCashEvidenceRow {
            source_row_id,
            stream_id,
            symbol,
            instrument_id: terms.instrument_id.clone(),
            event_ns,
            available_ns,
            session_label,
            open_price_atoms,
            close_price_atoms,
            terms,
            capacity_atoms,
            capacity_completed_ns,
            capacity_source_row_id,
        });
    }
    Ok(result)
}

/// Raw volume stays unchanged; only executable capacity is floored to the lot grid.
pub(crate) fn derived_cash_capacity_atoms(volume: f64, scale: usize, increment: i128) -> Result<String, String> {
    if increment <= 0 { return Err("cash capacity increment must be positive".into()); }
    let exact = float_to_atoms(volume, scale, 1, false)?.parse::<i128>()
        .map_err(|_| "cash capacity atoms are invalid".to_string())?;
    Ok((exact - exact % increment).to_string())
}

pub(crate) fn float_to_atoms(value: f64, scale: usize, increment: i128, positive: bool) -> Result<String, String> {
    if !value.is_finite() || (positive && value <= 0.0) || (!positive && value < 0.0) {
        return Err("cash evidence float is outside its valid numeric range".into());
    }
    let decimal = value.to_string();
    let atoms = decimal_string_to_scaled_integer(&decimal, scale)?;
    if atoms < 0 || atoms % increment != 0 {
        return Err("cash evidence float violates declared precision or increment".into());
    }
    let restored = (atoms as f64) / 10_f64.powi(scale as i32);
    if restored.to_bits() != value.to_bits() {
        return Err("cash evidence float does not exactly round-trip at declared scale".into());
    }
    Ok(atoms.to_string())
}

fn decimal_string_to_scaled_integer(value: &str, scale: usize) -> Result<i128, String> {
    let (mantissa, exponent) = match value.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (
            mantissa,
            exponent.parse::<i32>().map_err(|_| "cash evidence decimal exponent is invalid")?,
        ),
        None => (value, 0),
    };
    let negative = mantissa.starts_with('-');
    let digits = mantissa.trim_start_matches(['-', '+']);
    let (whole, fractional) = digits.split_once('.').unwrap_or((digits, ""));
    let mut digits = format!("{whole}{fractional}");
    let decimal_places = fractional.len() as i32 - exponent;
    let target_places = scale as i32;
    if decimal_places > target_places {
        let discard = (decimal_places - target_places) as usize;
        if digits.len() < discard || !digits[digits.len() - discard..].bytes().all(|byte| byte == b'0') {
            return Err("cash evidence float is not representable at declared scale".into());
        }
        digits.truncate(digits.len() - discard);
    } else if decimal_places < target_places {
        digits.extend(std::iter::repeat_n('0', (target_places - decimal_places) as usize));
    }
    let magnitude = digits.parse::<i128>().map_err(|_| "cash evidence atom count exceeds integer range")?;
    Ok(if negative { -magnitude } else { magnitude })
}

fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file =
        File::open(path).map_err(|error| format!("cash evidence hash open failed: {error}"))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| format!("cash evidence hash read failed: {error}"))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Tee the canonical OHLCV Parquet emitted by Binance ingress into the
/// allocator-owned v2 per-bar cash evidence artifact. This runs only when the
/// v3 cash opt-in is present; it reads the already validated execution rows,
/// so the sidecar row IDs and row count are bound to that exact artifact.
#[expect(clippy::too_many_arguments, reason = "Keep returned file identity, source bounds and cancellation independently visible at ingress")]
pub fn tee_binance_cash_execution_evidence_v2(
    execution_path: impl AsRef<Path>,
    cash_request: &Value,
    source_identity: &str,
    connector_id: &str,
    session_windows: &Value,
    calendar_rules_version: &str,
    interval: &str,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let execution_path = execution_path.as_ref();
    let request = validate_binance_cash_evidence_request(
        cash_request,
        source_identity,
        connector_id,
        session_windows,
        calendar_rules_version,
    )?;
    let interval_ns = interval_seconds(interval)
        .and_then(|seconds| seconds.checked_mul(1_000_000_000))
        .ok_or_else(|| "cash evidence interval is unsupported".to_string())?;
    let output_root = Path::new(&request.output_root);
    let resolved_root = output_root
        .canonicalize()
        .map_err(|error| format!("cash evidence output_root cannot be resolved: {error}"))?;
    if !resolved_root.is_dir() {
        return Err("cash evidence output_root must be an existing directory".to_string());
    }
    let relative_path = "cash_execution_evidence_v2.parquet";
    let destination = resolved_root.join(relative_path);
    if destination.exists() {
        return Err("cash evidence artifact target already exists".to_string());
    }
    let scratch = TempDirBuilder::new()
        .prefix(".binance-cash-evidence-v2-")
        .tempdir_in(&resolved_root)
        .map_err(|error| format!("cash evidence staging directory failed: {error}"))?;
    let staged = scratch.path().join("cash_execution_evidence_v2.parquet");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| format!("cash evidence staging file failed: {error}"))?;
    let schema = cash_execution_evidence_v2_arrow_schema();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None)
        .map_err(|error| format!("cash evidence Parquet writer failed: {error}"))?;

    let execution_file = File::open(execution_path)
        .map_err(|error| format!("execution Parquet open failed for cash tee: {error}"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(execution_file)
        .map_err(|error| format!("execution Parquet reader failed for cash tee: {error}"))?;
    let expected_rows = usize::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| "execution Parquet row count is invalid".to_string())?;
    if expected_rows == 0 {
        return Err("cash evidence cannot tee an empty execution artifact".to_string());
    }
    let reader = builder
        .with_batch_size(BINANCE_BATCH_ROWS)
        .build()
        .map_err(|error| format!("execution Parquet batch reader failed: {error}"))?;
    let mut previous_by_stream_symbol = std::collections::HashMap::<
        (String, String),
        (i64, i64, String, String),
    >::new();
    let mut rows_written = 0usize;
    let mut sidecar_ledger = FileIngressLiveByteLedger::new(BINANCE_MAX_LIVE_BYTES);
    for batch in reader {
        if canceled() {
            return Err("cash evidence tee canceled between batches".into());
        }
        let batch = batch.map_err(|error| format!("execution Parquet batch read failed: {error}"))?;
        let reserved_row_bytes = batch
            .num_rows()
            .saturating_mul(size_of::<BinanceCashEvidenceRow>());
        sidecar_ledger
            .reserve(FileIngressLiveMemory::PendingCanonicalRows, reserved_row_bytes)
            .map_err(|attempted| format!("cash evidence row batch exceeds 64MiB: {attempted}"))?;
        let rows = cash_evidence_rows_from_execution_batch(
            &batch,
            &request.terms_by_symbol,
            &request.session_labels,
            interval_ns,
            if connector_id == "coinbase_rust_v1" { 0 } else { 1_000_000 },
            &mut previous_by_stream_symbol,
        )?;
        let record_batch = cash_execution_evidence_v2_record_batch(&rows)?;
        let arrow_bytes = record_batch.get_array_memory_size();
        sidecar_ledger
            .reserve(FileIngressLiveMemory::OutputArrowBatch, arrow_bytes)
            .map_err(|attempted| format!("cash evidence Arrow batch exceeds 64MiB: {attempted}"))?;
        writer
            .write(&record_batch)
            .map_err(|error| format!("cash evidence Parquet batch write failed: {error}"))?;
        sidecar_ledger.release(FileIngressLiveMemory::OutputArrowBatch);
        sidecar_ledger.release(FileIngressLiveMemory::PendingCanonicalRows);
        rows_written = rows_written
            .checked_add(rows.len())
            .ok_or_else(|| "cash evidence row count overflow".to_string())?;
    }
    if rows_written != expected_rows {
        return Err(format!(
            "cash evidence row count {rows_written} does not match execution row count {expected_rows}"
        ));
    }
    writer
        .close()
        .map_err(|error| format!("cash evidence Parquet close failed: {error}"))?;
    if canceled() {
        return Err("cash evidence tee canceled before publish".into());
    }
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(&staged)
        .and_then(|file| file.sync_all())
        .map_err(|error| format!("cash evidence Parquet sync failed: {error}"))?;
    let content_hash = sha256_file(&staged)?;
    fs::rename(&staged, &destination)
        .map_err(|error| format!("cash evidence Parquet publish failed: {error}"))?;
    Ok(serde_json::json!({
        "evidence_schema_version": CASH_EXECUTION_EVIDENCE_V2,
        "artifact_root": resolved_root.to_string_lossy(),
        "artifact_relative_path": relative_path,
        "content_hash": content_hash,
        "capability": request.capability,
        "connector_id": connector_id,
        "source_identity": {"kind": CASH_EXECUTION_EVIDENCE_V2_ROLE, "id": source_identity},
        "session_windows": session_windows,
        "calendar_rules_version": calendar_rules_version,
    }))
}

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
    let schema = market_execution_schema(input.market);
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
    validate_ingress_request(&input)?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(input.batch_rows))
        .set_max_row_group_bytes(Some(BINANCE_MAX_LIVE_BYTES))
        .build();
    let mut writer = ArrowWriter::try_new(file, reference_schema(), Some(properties))
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    let interval_secs = interval_seconds(&input.interval)
        .ok_or_else(|| BinanceIngressError::InvalidRequest("unsupported interval".to_string()))?;
    let expected_rows = ((input.end - input.start).num_seconds() / interval_secs) as usize;
    let mut reference_hasher =
        LogicalRecordBatchHasher::new(reference_logical_fields(), expected_rows)
            .map_err(BinanceIngressError::SharedValidation)?;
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
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    fs::rename(&staged, &output)
        .map_err(|error| BinanceIngressError::Publish(error.to_string()))?;
    result.logical_rows_hash = reference_logical_rows_hash;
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
    let schema = market_execution_schema(input.market);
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
            market: input.market,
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
            || !valid_ingress_symbol(input.market, symbol)
        {
            return Err(BinanceIngressError::InvalidRequest(
                "symbols must be non-empty unique Binance identifiers".to_string(),
            ));
        }
    }
    let single = BinanceMarketDataIngressInput {
        market: input.market,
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
            *context.pending_bytes,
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
    if transport.market() != input.market {
        return Err(BinanceIngressError::InvalidRequest("market_type does not match transport".into()));
    }
    transport.prepare_symbol(&input.symbol)?;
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
                    if input.market == BinanceMarket::UsdtPerpetual {
                        return Err(BinanceIngressError::MissingKline(expected));
                    }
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
                if input.market == BinanceMarket::UsdtPerpetual {
                    return Err(BinanceIngressError::MissingKline(expected));
                }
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
    if input.market != BinanceMarket::Spot {
        hasher.update(b"\0market_type\0");
        hasher.update(input.market.as_str().as_bytes());
        hasher.update(b"\0missing_intervals_fail");
    }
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

fn valid_ingress_symbol(market: BinanceMarket, symbol: &str) -> bool {
    match market {
        BinanceMarket::Spot => symbol.chars().all(|c| c.is_ascii_alphanumeric()),
        BinanceMarket::UsdtPerpetual => contract_spec::valid_symbol(symbol),
    }
}

fn validate_ingress_request(
    input: &BinanceMarketDataIngressInput,
) -> Result<(), BinanceIngressError> {
    if input.market == BinanceMarket::UsdtPerpetual && input.interval == "1s" {
        return Err(BinanceIngressError::InvalidRequest("USDT perpetual does not support 1s klines".into()));
    }
    if input.market == BinanceMarket::UsdtPerpetual && input.end > Utc::now() {
        return Err(BinanceIngressError::InvalidRequest("perpetual history requires fully closed intervals".into()));
    }
    let interval_seconds = interval_seconds(&input.interval)
        .ok_or_else(|| BinanceIngressError::InvalidRequest("unsupported interval".to_string()))?;
    if input.symbol.trim().is_empty()
        || !valid_ingress_symbol(input.market, &input.symbol)
        || input.source_identity.trim().is_empty()
    {
        return Err(BinanceIngressError::InvalidRequest(
            "symbol and source_identity are required".to_string(),
        ));
    }
    if input.start >= input.end
        || input.start.timestamp_subsec_nanos() != 0
        || input.end.timestamp_subsec_nanos() != 0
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
            Err(BinanceHttpError::ResponseTooLarge { limit }) => {
                return Err(BinanceIngressError::ResourceLimit {
                    attempted: limit.saturating_add(1),
                });
            }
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

#[cfg(test)]
mod cash_capacity_grid_tests {
    use super::*;
    #[test]
    fn raw_volume_capacity_preserves_source_and_floors_only_capacity() {
        let raw = 19980.89160504_f64;
        let scales = crate::cash_quantity::ScaleSpec { money_scale:8, price_scale:2, quantity_scale:8,
            money_increment:1, price_increment:1, quantity_increment:100 };
        assert!(scales.validate().is_ok());
        assert_eq!(float_to_atoms(raw, 8, 1, false).unwrap(), "1998089160504");
        assert_eq!(derived_cash_capacity_atoms(raw, 8, 100).unwrap(), "1998089160500");
        assert_eq!(raw.to_string(), "19980.89160504");
        assert!(float_to_atoms(4370.011, 2, 1, true).is_err());
    }
}

#[cfg(test)]
mod wave2a_tests {
    use super::*;
    use crate::market_data_kernel::logical_record_batch_hash;
    use std::io::{Cursor, Write};

    struct StubBinanceTransport(String);
    impl BinanceKlineTransport for StubBinanceTransport {
        fn fetch_klines(
            &mut self,
            _symbol: &str,
            _window: &BinanceKlineWindow,
            _interval: &str,
        ) -> Result<BinanceHttpResponse, BinanceHttpError> {
            Ok(BinanceHttpResponse {
                status: 200,
                body: self.0.clone(),
                retry_after_seconds: None,
            })
        }
    }

    #[test]
    fn h7_bounded_response_body_and_streaming_sha256_parity() {
        let ok = read_bounded_response_body(Cursor::new(b"[]"), 2).unwrap();
        assert_eq!(ok, "[]");
        let err = read_bounded_response_body(Cursor::new(b"[1]"), 2).unwrap_err();
        assert_eq!(err, BinanceHttpError::ResponseTooLarge { limit: 2 });

        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("multi_chunk.bin");
        let payload: Vec<u8> = (0..(150 * 1024)).map(|i| (i % 251) as u8).collect();
        let mut f = File::create(&path).unwrap();
        f.write_all(&payload).unwrap();
        drop(f);
        let expected = format!("{:x}", Sha256::digest(&payload));
        assert_eq!(sha256_file(&path).unwrap(), expected);
    }

    #[test]
    fn h8_validate_ingress_request_rejects_subsecond_boundaries() {
        let base = DateTime::<Utc>::from_timestamp(1_704_067_200, 0).unwrap();
        let make = |start: DateTime<Utc>, end: DateTime<Utc>| BinanceMarketDataIngressInput {
            market: BinanceMarket::Spot,
            symbol: "BTCUSDT".to_string(),
            source_identity: "binance_spot".to_string(),
            start,
            end,
            interval: "1m".to_string(),
            batch_rows: 10,
            max_live_bytes: BINANCE_MAX_LIVE_BYTES,
            max_attempts: 1,
            cancellation: BinanceCancellation {
                token_id: "tok".to_string(),
                checkpoint: "between_batches".to_string(),
            },
        };
        assert!(validate_ingress_request(&make(base, base + Duration::seconds(60))).is_ok());
        let sub_start = DateTime::<Utc>::from_timestamp(1_704_067_200, 1).unwrap();
        let sub_end = DateTime::<Utc>::from_timestamp(1_704_067_260, 999).unwrap();
        assert!(validate_ingress_request(&make(sub_start, base + Duration::seconds(60))).is_err());
        assert!(validate_ingress_request(&make(base, sub_end)).is_err());
    }

    #[test]
    fn h9_reference_ingress_returns_reference_logical_rows_hash() {
        let start = DateTime::<Utc>::from_timestamp(1_704_067_200, 0).unwrap();
        let end = start + Duration::seconds(120);
        let t0 = start.timestamp_millis();
        let t1 = (start + Duration::seconds(60)).timestamp_millis();
        let body = format!(
            "[[{t0},\"101\",\"105\",\"100\",\"104\",\"10\",{},\"0\",1,\"0\",\"0\",\"0\"],[{t1},\"104\",\"108\",\"104\",\"107\",\"12\",{},\"0\",1,\"0\",\"0\",\"0\"]]",
            t0 + 59_999,
            t1 + 59_999
        );
        let mut transport = StubBinanceTransport(body);
        let tmp = tempfile::tempdir().unwrap();
        let out = tmp.path().join("binance_ref.parquet");
        let input = BinanceMarketDataIngressInput {
            market: BinanceMarket::Spot,
            symbol: "BTCUSDT".to_string(),
            source_identity: "binance_spot".to_string(),
            start,
            end,
            interval: "1m".to_string(),
            batch_rows: 10,
            max_live_bytes: BINANCE_MAX_LIVE_BYTES,
            max_attempts: 1,
            cancellation: BinanceCancellation {
                token_id: "tok".to_string(),
                checkpoint: "between_batches".to_string(),
            },
        };
        let result = run_binance_market_data_reference_ingress(
            input,
            "btc_bench".to_string(),
            &mut transport,
            |_| false,
            &out,
        )
        .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&out).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let batches: Vec<_> = reader.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(batches.len(), 1);
        let expected_hash =
            logical_record_batch_hash(&batches[0], reference_logical_fields()).unwrap();
        assert_eq!(result.logical_rows_hash, expected_hash);
    }

    #[test]
    fn m10_append_binance_kline_reserves_cumulative_pending_bytes() {
        let start = DateTime::<Utc>::from_timestamp(1_704_067_200, 0).unwrap();
        let input = BinanceMarketDataIngressInput {
            market: BinanceMarket::Spot,
            symbol: "BTCUSDT".to_string(),
            source_identity: "binance_spot".to_string(),
            start,
            end: start + Duration::seconds(180),
            interval: "1m".to_string(),
            batch_rows: 10,
            max_live_bytes: BINANCE_MAX_LIVE_BYTES,
            max_attempts: 1,
            cancellation: BinanceCancellation {
                token_id: "tok".to_string(),
                checkpoint: "between_batches".to_string(),
            },
        };
        let mut pending = Vec::new();
        let mut logical_hasher =
            LogicalRecordBatchHasher::new(execution_logical_fields(), 3).unwrap();
        let mut sink = |_batch: Vec<BinanceKline>| Ok(());
        let mut rows_completed = 0usize;
        let mut batch_count = 0usize;
        let mut pending_bytes = 0usize;
        // Budget allows 2 klines, must reject 3rd cumulative kline!
        let mut ledger = FileIngressLiveByteLedger::new(size_of::<BinanceKline>() * 2);
        let mk = |offset: i64| BinanceKline {
            open_time: start + Duration::seconds(offset),
            close_time: start + Duration::seconds(offset + 60),
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.5,
            volume: 1.0,
        };
        for idx in 0..2 {
            append_binance_kline(
                mk(idx * 60),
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
            )
            .unwrap();
        }
        let err = append_binance_kline(
            mk(120),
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
        )
        .unwrap_err();
        assert!(matches!(err, BinanceIngressError::ResourceLimit { .. }));
    }
}
