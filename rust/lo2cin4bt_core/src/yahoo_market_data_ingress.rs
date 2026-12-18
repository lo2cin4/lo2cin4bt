//! Native Rust Yahoo Finance v8 Chart market-data ingress.
//!
//! Fetches and validates OHLCV bars, adjusted closes, cash dividends, and
//! stock splits directly from Yahoo Finance's v8 chart JSON endpoint without
//! invoking Python `yfinance` or building wide pandas DataFrames. Output is
//! streamed into canonical Arrow/Parquet via the shared Rust ingress schema
//! with atomic staging and SHA-256 logical row hashing.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration as StdDuration;

use chrono::{DateTime, TimeZone, Utc};
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tempfile::Builder as TempDirBuilder;
use thiserror::Error;

use crate::file_market_data_ingress::{
    execution_logical_fields, execution_record_batch, execution_schema, CanonicalExecutionRow,
    FileIngressLiveByteLedger, FileIngressLiveMemory, FILE_INGRESS_MAX_BATCH_ROWS,
    FILE_INGRESS_MAX_DECODED_BATCH_BYTES,
};
use crate::market_data_kernel::LogicalRecordBatchHasher;

pub const YAHOO_INGRESS_SCHEMA: &str = "market_data_ingress_batch.v1";
pub const YAHOO_INGRESS_CONTRACT: &str = "lo2cin4bt.market_data_ingress_batch.v1";
pub const YAHOO_PROVIDER_ID: &str = "yahoo";
pub const YAHOO_CONNECTOR_ID: &str = "yahoo_v8_rust_v1";
pub const YAHOO_DEFAULT_BASE_URL: &str = "https://query1.finance.yahoo.com/v8/finance/chart";
pub const YAHOO_USER_AGENT: &str =
    concat!("Mozilla/5.0 (compatible; lo2cin4bt/", env!("CARGO_PKG_VERSION"), "; +https://github.com/lo2cin4/lo2cin4bt)");
pub const YAHOO_MAX_ATTEMPTS: usize = 3;
pub const YAHOO_BATCH_ROWS: usize = FILE_INGRESS_MAX_BATCH_ROWS;
pub const YAHOO_MAX_LIVE_BYTES: usize = FILE_INGRESS_MAX_DECODED_BATCH_BYTES;
pub const YAHOO_SUPPORTED_INTERVALS: [&str; 7] = ["1m", "5m", "15m", "1h", "1d", "1wk", "1mo"];

const YAHOO_CONNECT_TIMEOUT_SECS: u64 = 15;
const YAHOO_REQUEST_TIMEOUT_SECS: u64 = 60;
const YAHOO_MAX_RETRY_AFTER_SECS: u64 = 15;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum YahooHttpError {
    #[error("yahoo_http_bad_request")]
    BadRequest,
    #[error("yahoo_http_not_found")]
    NotFound,
    #[error("yahoo_http_rate_limited")]
    RateLimited,
    #[error("yahoo_http_server_error")]
    ServerError,
    #[error("yahoo_retry_exhausted")]
    RetryExhausted,
    #[error("yahoo_http_response_too_large: exceeds {limit} bytes")]
    ResponseTooLarge { limit: usize },
    #[error("yahoo_network_error: {0}")]
    Network(String),
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum YahooChartError {
    #[error("yahoo chart unsupported interval '{0}'")]
    UnsupportedInterval(String),
    #[error("yahoo chart invalid symbol '{0}'")]
    InvalidSymbol(String),
    #[error("yahoo chart invalid window: start {start} >= end {end}")]
    InvalidWindow {
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    },
    #[error("yahoo chart provider error ({code}): {description}")]
    ProviderError { code: String, description: String },
    #[error("yahoo chart payload invalid: {0}")]
    PayloadInvalid(String),
    #[error("yahoo chart returned no result for symbol")]
    EmptyResult,
    #[error("yahoo chart returned no valid OHLCV bars")]
    EmptyBars,
    #[error("yahoo chart bar for {symbol} on {date} (index {index}) has invalid OHLCV: {reason}")]
    InvalidBar {
        symbol: String,
        date: String,
        index: usize,
        reason: String,
    },
    #[error(
        "yahoo_required_bar_missing_fields: symbol={symbol} date={date} missing_fields={missing_fields:?} required_range={required_range} (end exclusive)"
    )]
    MissingRequiredFields {
        symbol: String,
        date: chrono::NaiveDate,
        missing_fields: Vec<&'static str>,
        required_range: String,
    },
    #[error(
        "yahoo chart timestamps for {symbol} on {date} (index {index}) are not strictly increasing"
    )]
    NonIncreasingTimestamp {
        symbol: String,
        date: String,
        index: usize,
    },
    #[error("yahoo chart invalid corporate action: {0}")]
    InvalidCorporateAction(String),
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum YahooIngressError {
    #[error("yahoo ingress request invalid: {0}")]
    InvalidRequest(String),
    #[error("yahoo HTTP error: {0}")]
    Http(#[from] YahooHttpError),
    #[error("yahoo HTTP failed ({status}) for {symbol} after {attempts} attempts: {body_preview}")]
    HttpResponse {
        status: u16,
        symbol: String,
        attempts: usize,
        body_preview: String,
    },
    #[error("yahoo chart error: {0}")]
    Chart(#[from] YahooChartError),
    #[error("yahoo ingress resource limit exceeded: attempted {attempted} bytes")]
    ResourceLimit { attempted: usize },
    #[error("yahoo ingress publish failed: {0}")]
    Publish(String),
    #[error("yahoo ingress target already exists")]
    TargetExists,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YahooChartWindow {
    pub start: DateTime<Utc>,
    pub end_exclusive: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum YahooNullBarPolicy {
    /// Fail closed on any null OHLCV bar.
    #[default]
    RejectAnyNull,
    /// Allow skipping rows where all 5 OHLCV fields are simultaneously `null`
    /// (occasionally emitted by Yahoo for holiday/session placeholders), while
    /// still failing closed on any partial-null bar.
    SkipAllNullPlaceholders,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YahooHttpResponse {
    pub status: u16,
    pub body: String,
    pub retry_after_seconds: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct YahooBar {
    pub timestamp: DateTime<Utc>,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub adj_close: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct YahooDividendEvent {
    #[serde(serialize_with = "serialize_utc")]
    pub timestamp: DateTime<Utc>,
    pub amount: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct YahooSplitEvent {
    #[serde(serialize_with = "serialize_utc")]
    pub timestamp: DateTime<Utc>,
    pub numerator: f64,
    pub denominator: f64,
    pub ratio: f64,
    pub split_ratio_label: String,
}

fn serialize_utc<S: serde::Serializer>(value: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&value.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct YahooChartMeta {
    pub symbol: String,
    pub currency: Option<String>,
    pub exchange_name: Option<String>,
    pub exchange_timezone_name: Option<String>,
    pub gmtoffset_seconds: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct YahooChartPayload {
    pub meta: YahooChartMeta,
    pub bars: Vec<YahooBar>,
    pub dividends: Vec<YahooDividendEvent>,
    pub splits: Vec<YahooSplitEvent>,
    pub skipped_all_null_rows: usize,
}

impl YahooChartPayload {
    /// Missing leading sessions are allowed only within the reference-close
    /// probe. Every returned bar has already passed strict OHLCV validation.
    pub(crate) fn first_session(&self, required_by: Option<chrono::NaiveDate>) -> Result<chrono::NaiveDate, String> {
        let first = self.bars.first().ok_or("Yahoo Finance returned no symbol rows")?
            .timestamp.date_naive();
        if let Some(start) = required_by.filter(|start| first > *start) {
            return Err(format!(
                "Yahoo Finance session coverage differs from the compiled calendar for {} (first bar {first} after requested start {start})",
                self.meta.symbol
            ));
        }
        Ok(first)
    }
}

pub trait YahooChartTransport {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError>;
}

pub struct YahooReqwestTransport {
    client: reqwest::blocking::Client,
    base_url: String,
}

impl YahooReqwestTransport {
    pub fn new() -> Result<Self, YahooHttpError> {
        let origin = crate::file_market_data_ingress::loopback_test_origin("LO2CIN4BT_YAHOO_BASE_URL")
            .map_err(YahooHttpError::Network)?;
        if let Some(origin) = origin {
            return Self::build(format!("{origin}v8/finance/chart"), true);
        }
        Self::with_base_url(YAHOO_DEFAULT_BASE_URL)
    }

    pub fn with_base_url(base_url: impl Into<String>) -> Result<Self, YahooHttpError> {
        Self::build(base_url.into(), false)
    }

    fn build(base_url: String, loopback: bool) -> Result<Self, YahooHttpError> {
        let mut builder = reqwest::blocking::Client::builder();
        if loopback {
            builder = builder.no_proxy().redirect(reqwest::redirect::Policy::none());
        }
        let client = builder
            .user_agent(YAHOO_USER_AGENT)
            .connect_timeout(StdDuration::from_secs(YAHOO_CONNECT_TIMEOUT_SECS))
            .timeout(StdDuration::from_secs(YAHOO_REQUEST_TIMEOUT_SECS))
            .build()
            .map_err(|err| YahooHttpError::Network(err.to_string()))?;
        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
        })
    }
}

fn read_bounded_body<R: Read>(reader: R, limit: usize) -> Result<String, YahooHttpError> {
    let mut bytes = Vec::new();
    reader
        .take((limit as u64).saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|err| YahooHttpError::Network(err.to_string()))?;
    if bytes.len() > limit {
        return Err(YahooHttpError::ResponseTooLarge { limit });
    }
    String::from_utf8(bytes)
        .map_err(|err| YahooHttpError::Network(format!("invalid UTF-8 response body: {err}")))
}

impl YahooChartTransport for YahooReqwestTransport {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        let url = format!("{}/{}", self.base_url, symbol);
        let response = self
            .client
            .get(url)
            .query(&[
                ("period1", window.start.timestamp().to_string()),
                ("period2", window.end_exclusive.timestamp().to_string()),
                ("interval", interval.to_string()),
                ("events", "div,splits".to_string()),
                ("includeAdjustedClose", "true".to_string()),
            ])
            .send()
            .map_err(|err| YahooHttpError::Network(err.to_string()))?;
        let retry_after_seconds = response
            .headers()
            .get("Retry-After")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok());
        let status = response.status().as_u16();
        let body = read_bounded_body(response, YAHOO_MAX_LIVE_BYTES)?;
        Ok(YahooHttpResponse {
            status,
            body,
            retry_after_seconds,
        })
    }
}

pub fn validate_yahoo_symbol(symbol: &str) -> Result<String, YahooChartError> {
    let trimmed = symbol.trim();
    if trimmed.is_empty()
        || trimmed.len() > 32
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.chars().any(char::is_whitespace)
    {
        return Err(YahooChartError::InvalidSymbol(symbol.to_string()));
    }
    Ok(trimmed.to_string())
}

pub fn validate_yahoo_interval(interval: &str) -> Result<&'static str, YahooChartError> {
    YAHOO_SUPPORTED_INTERVALS
        .iter()
        .copied()
        .find(|candidate| *candidate == interval)
        .ok_or_else(|| YahooChartError::UnsupportedInterval(interval.to_string()))
}

fn parse_utc_seconds(raw: i64, context: &str) -> Result<DateTime<Utc>, YahooChartError> {
    Utc.timestamp_opt(raw, 0)
        .single()
        .ok_or_else(|| YahooChartError::PayloadInvalid(format!("invalid unix timestamp {raw} in {context}")))
}

fn extract_optional_f64(value: &Value, field: &str) -> Result<Option<f64>, String> {
    if value.is_null() {
        return Ok(None);
    }
    let Some(num) = value.as_f64() else {
        return Err(format!("{field} is not numeric"));
    };
    if !num.is_finite() {
        return Err(format!("{field} is non-finite"));
    }
    Ok(Some(num))
}

type ActionMap<'a> = BTreeMap<DateTime<Utc>, (&'a str, &'a Value)>;

fn action_map<'a>(
    events: Option<&'a Value>,
    name: &str,
    cutoff: Option<DateTime<Utc>>,
) -> Result<ActionMap<'a>, YahooChartError> {
    let mut actions = ActionMap::new();
    let Some(events) = events else {
        return Ok(actions);
    };
    let events = events
        .as_object()
        .ok_or_else(|| YahooChartError::InvalidCorporateAction("events is not an object".into()))?;
    let Some(entries) = events.get(name) else {
        return Ok(actions);
    };
    let entries = entries.as_object().ok_or_else(|| {
        YahooChartError::InvalidCorporateAction(format!("events.{name} is not an object"))
    })?;
    for (key, entry) in entries {
        let ts = entry["date"].as_i64().ok_or_else(|| {
            YahooChartError::InvalidCorporateAction(format!(
                "{name} entry '{key}' missing integer date"
            ))
        })?;
        let timestamp = parse_utc_seconds(ts, name)?;
        if cutoff.is_some_and(|end| timestamp >= end) {
            continue;
        }
        if actions.insert(timestamp, (key, entry)).is_some() {
            return Err(YahooChartError::InvalidCorporateAction(format!(
                "duplicate {name} timestamp {ts}"
            )));
        }
    }
    Ok(actions)
}

fn decode_dividends(
    events: Option<&Value>,
    cutoff: Option<DateTime<Utc>>,
) -> Result<Vec<YahooDividendEvent>, YahooChartError> {
    let mut dividends = Vec::new();
    for (timestamp, (key, obj)) in action_map(events, "dividends", cutoff)? {
        let amount = obj.get("amount").and_then(Value::as_f64).ok_or_else(|| {
            YahooChartError::InvalidCorporateAction(format!(
                "dividend entry '{key}' missing numeric amount"
            ))
        })?;
        if !amount.is_finite() || amount <= 0.0 {
            return Err(YahooChartError::InvalidCorporateAction(format!(
                "dividend entry '{key}' has invalid amount {amount}"
            )));
        }
        dividends.push(YahooDividendEvent { timestamp, amount });
    }
    Ok(dividends)
}

fn decode_splits(
    events: Option<&Value>,
    cutoff: Option<DateTime<Utc>>,
) -> Result<Vec<YahooSplitEvent>, YahooChartError> {
    let mut splits = Vec::new();
    for (timestamp, (key, obj)) in action_map(events, "splits", cutoff)? {
        let numerator = obj
            .get("numerator")
            .and_then(Value::as_f64)
            .ok_or_else(|| {
                YahooChartError::InvalidCorporateAction(format!(
                    "split entry '{key}' missing numeric numerator"
                ))
            })?;
        let denominator = obj
            .get("denominator")
            .and_then(Value::as_f64)
            .ok_or_else(|| {
                YahooChartError::InvalidCorporateAction(format!(
                    "split entry '{key}' missing numeric denominator"
                ))
            })?;
        if !numerator.is_finite()
            || !denominator.is_finite()
            || numerator <= 0.0
            || denominator <= 0.0
        {
            return Err(YahooChartError::InvalidCorporateAction(format!(
                "split entry '{key}' has invalid numerator/denominator ({numerator}/{denominator})"
            )));
        }
        let ratio = numerator / denominator;
        if !ratio.is_finite() || ratio <= 0.0 {
            return Err(YahooChartError::InvalidCorporateAction(format!(
                "split entry '{key}' has non-finite split ratio"
            )));
        }
        let split_ratio_label = obj
            .get("splitRatio")
            .and_then(Value::as_str)
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("{numerator}:{denominator}"));
        splits.push(YahooSplitEvent {
            timestamp,
            numerator,
            denominator,
            ratio,
            split_ratio_label,
        });
    }
    Ok(splits)
}

/// Decodes and validates a Yahoo Finance v8 Chart JSON payload fail-closed.
pub fn decode_yahoo_chart_payload(
    raw_json: &str,
    expected_symbol: &str,
    null_policy: YahooNullBarPolicy,
) -> Result<YahooChartPayload, YahooChartError> {
    decode_chart(raw_json, expected_symbol, null_policy, None, None)
}

/// Execution and share restoration share one required range, even when fetched
/// separately. Only a historical pin permits ignoring later provider rows.
pub(crate) fn decode_yahoo_stock_payload(
    raw_json: &str,
    expected_symbol: &str,
    required: &YahooChartWindow,
    historical: bool,
) -> Result<YahooChartPayload, YahooChartError> {
    if required.start >= required.end_exclusive {
        return Err(YahooChartError::InvalidWindow {
            start: required.start,
            end: required.end_exclusive,
        });
    }
    decode_chart(
        raw_json,
        expected_symbol,
        YahooNullBarPolicy::RejectAnyNull,
        Some(required),
        historical.then_some(required.end_exclusive),
    )
}

fn decode_chart(
    raw_json: &str,
    expected_symbol: &str,
    null_policy: YahooNullBarPolicy,
    required: Option<&YahooChartWindow>,
    cutoff: Option<DateTime<Utc>>,
) -> Result<YahooChartPayload, YahooChartError> {
    let root: Value = serde_json::from_str(raw_json)
        .map_err(|err| YahooChartError::PayloadInvalid(format!("invalid JSON: {err}")))?;
    let chart = root
        .get("chart")
        .and_then(Value::as_object)
        .ok_or_else(|| YahooChartError::PayloadInvalid("missing top-level 'chart' object".into()))?;

    if let Some(err_val) = chart.get("error") {
        if !err_val.is_null() {
            let code = err_val
                .get("code")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string();
            let description = err_val
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("provider returned chart error")
                .to_string();
            return Err(YahooChartError::ProviderError { code, description });
        }
    }

    let results = chart
        .get("result")
        .and_then(Value::as_array)
        .ok_or(YahooChartError::EmptyResult)?;
    let first = results.first().ok_or(YahooChartError::EmptyResult)?;
    if required.is_some() && results.len() != 1 {
        return Err(YahooChartError::PayloadInvalid(
            "expected one stock chart result".into(),
        ));
    }

    let meta_obj = first
        .get("meta")
        .and_then(Value::as_object)
        .ok_or_else(|| YahooChartError::PayloadInvalid("missing chart.result[0].meta".into()))?;
    if required.is_some() && meta_obj.get("symbol").and_then(Value::as_str) != Some(expected_symbol)
    {
        return Err(YahooChartError::PayloadInvalid(format!(
            "chart symbol differs from requested {expected_symbol}"
        )));
    }
    let meta = YahooChartMeta {
        symbol: meta_obj
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or(expected_symbol)
            .to_string(),
        currency: meta_obj
            .get("currency")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        exchange_name: meta_obj
            .get("exchangeName")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        exchange_timezone_name: meta_obj
            .get("exchangeTimezoneName")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        gmtoffset_seconds: meta_obj.get("gmtoffset").and_then(Value::as_i64),
    };

    let timestamps = first
        .get("timestamp")
        .and_then(Value::as_array)
        .ok_or(YahooChartError::EmptyBars)?;
    if timestamps.is_empty() {
        return Err(YahooChartError::EmptyBars);
    }

    let fields = ["open", "high", "low", "close", "volume", "adjclose"];
    let columns = fields.map(|name| {
        let group = if name == "adjclose" {
            "adjclose"
        } else {
            "quote"
        };
        first["indicators"][group][0][name].as_array()
    });
    for (name, column) in fields.into_iter().zip(columns) {
        // Stock rows report absent or short columns at the affected session.
        // Extra values without timestamps can never be assigned to a window.
        let Some(column) = column else {
            if required.is_none() && name != "adjclose" {
                return Err(YahooChartError::PayloadInvalid(format!(
                    "missing quote.{name} array"
                )));
            }
            continue;
        };
        if column.len() > timestamps.len()
            || (required.is_none() && column.len() != timestamps.len())
        {
            return Err(YahooChartError::PayloadInvalid(format!(
                "{name} length {} != timestamp length {}",
                column.len(),
                timestamps.len()
            )));
        }
    }

    let mut bars = Vec::with_capacity(timestamps.len());
    let mut prev_ts: Option<DateTime<Utc>> = None;
    let mut past_cutoff = false;
    let mut skipped_all_null_rows = 0usize;

    for (idx, raw) in timestamps.iter().enumerate() {
        let timestamp = raw
            .as_i64()
            .and_then(|secs| DateTime::from_timestamp(secs, 0));
        let date = || {
            timestamp
                .map(|ts| ts.date_naive().to_string())
                .unwrap_or_else(|| format!("ts={raw}"))
        };
        let invalid_bar = |reason| YahooChartError::InvalidBar {
            symbol: expected_symbol.to_owned(),
            date: date(),
            index: idx,
            reason,
        };
        let ts = timestamp.ok_or_else(|| {
            invalid_bar(if raw.is_i64() {
                "timestamp is outside the UTC date range".into()
            } else {
                "timestamp is not an integer".into()
            })
        })?;
        if cutoff.is_some_and(|end| ts >= end) {
            past_cutoff = true;
            continue;
        }
        if past_cutoff || prev_ts.is_some_and(|prev| ts <= prev) {
            return Err(YahooChartError::NonIncreasingTimestamp {
                symbol: expected_symbol.to_owned(),
                date: date(),
                index: idx,
            });
        }
        prev_ts = Some(ts);

        let values = columns.map(|column| column.and_then(|c| c.get(idx)).unwrap_or(&Value::Null));
        if let Some(range) = required {
            let missing_fields: Vec<_> = fields
                .into_iter()
                .zip(values)
                .filter_map(|(name, value)| value.is_null().then_some(name))
                .collect();
            if !missing_fields.is_empty() {
                return Err(YahooChartError::MissingRequiredFields {
                    symbol: expected_symbol.to_owned(),
                    date: ts.date_naive(),
                    missing_fields,
                    required_range: format!(
                        "{}..{}",
                        range.start.date_naive(),
                        range.end_exclusive.date_naive()
                    ),
                });
            }
        }
        let [open, high, low, close, volume, adjclose] = values;
        let number =
            |value: &Value, field: &str| extract_optional_f64(value, field).map_err(invalid_bar);
        let o = number(open, "open")?;
        let h = number(high, "high")?;
        let l = number(low, "low")?;
        let c = number(close, "close")?;
        let v = number(volume, "volume")?;

        let all_null = o.is_none() && h.is_none() && l.is_none() && c.is_none() && v.is_none();
        if all_null {
            match null_policy {
                YahooNullBarPolicy::SkipAllNullPlaceholders => {
                    skipped_all_null_rows += 1;
                    continue;
                }
                YahooNullBarPolicy::RejectAnyNull => {
                    return Err(invalid_bar("OHLCV row is null".into()));
                }
            }
        }

        let (Some(open), Some(high), Some(low), Some(close), Some(volume)) = (o, h, l, c, v) else {
            return Err(invalid_bar("partial null OHLCV bar".into()));
        };

        if low <= 0.0 || open <= 0.0 || high <= 0.0 || close <= 0.0 {
            return Err(invalid_bar("OHLC prices must be strictly positive".into()));
        }
        if low > open || low > close || high < open || high < close || low > high {
            return Err(invalid_bar(format!(
                "OHLC envelope violated (o={open}, h={high}, l={low}, c={close})"
            )));
        }
        if volume < 0.0 {
            return Err(invalid_bar(format!("negative volume {volume}")));
        }

        let adj_close = number(adjclose, "adjclose")?;
        if let Some(a) = adj_close.filter(|a| *a <= 0.0) {
            return Err(invalid_bar(format!(
                "adjclose must be strictly positive, got {a}"
            )));
        }

        bars.push(YahooBar {
            timestamp: ts,
            open,
            high,
            low,
            close,
            volume,
            adj_close,
        });
    }

    if bars.is_empty() {
        return Err(YahooChartError::EmptyBars);
    }

    let dividends = decode_dividends(first.get("events"), cutoff)?;
    let splits = decode_splits(first.get("events"), cutoff)?;

    Ok(YahooChartPayload {
        meta,
        bars,
        dividends,
        splits,
        skipped_all_null_rows,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YahooMarketDataIngressInput {
    pub symbol: String,
    pub source_identity: String,
    pub window: YahooChartWindow,
    pub interval: String,
    pub max_attempts: usize,
    pub null_policy: YahooNullBarPolicy,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct YahooMarketDataIngressResult {
    pub schema_version: String,
    pub contract_id: String,
    pub provider_id: String,
    pub connector_id: String,
    pub ingress_path: String,
    pub atomic_publish: bool,
    pub symbol: String,
    pub source_identity: String,
    pub interval: String,
    pub meta: YahooChartMeta,
    pub rows_completed: usize,
    pub skipped_all_null_rows: usize,
    pub attempts_total: usize,
    pub peak_live_bytes: usize,
    pub source_hash: String,
    pub logical_rows_hash: String,
    pub dividends: Vec<YahooDividendEvent>,
    pub splits: Vec<YahooSplitEvent>,
    pub validation_state: String,
}

pub(crate) fn fetch_with_retry<T: YahooChartTransport>(
    transport: &mut T,
    symbol: &str,
    window: &YahooChartWindow,
    interval: &str,
    max_attempts: usize,
    sleep_enabled: bool,
) -> Result<(YahooHttpResponse, usize), YahooIngressError> {
    let attempts_cap = max_attempts.max(1);
    let mut attempts = 0usize;
    loop {
        attempts += 1;
        let response = transport.fetch_chart(symbol, window, interval)?;
        if (200..300).contains(&response.status) {
            return Ok((response, attempts));
        }
        let retryable = response.status == 429 || (500..600).contains(&response.status);
        if retryable && attempts < attempts_cap {
            if sleep_enabled {
                let wait_secs = response
                    .retry_after_seconds
                    .unwrap_or(attempts as u64)
                    .min(YAHOO_MAX_RETRY_AFTER_SECS);
                thread::sleep(StdDuration::from_secs(wait_secs));
            }
            continue;
        }
        let preview: String = response.body.chars().take(240).collect();
        return Err(YahooIngressError::HttpResponse {
            status: response.status,
            symbol: symbol.to_string(),
            attempts,
            body_preview: preview,
        });
    }
}

/// Fetches a symbol from Yahoo Finance v8 Chart API, validates all OHLCV &
/// corporate-action invariants fail-closed, streams canonical Arrow batches
/// into a temporary Parquet file, and atomically publishes to `output_path`.
pub fn run_yahoo_market_data_ingress<T: YahooChartTransport>(
    input: YahooMarketDataIngressInput,
    transport: &mut T,
    output_path: impl AsRef<Path>,
) -> Result<YahooMarketDataIngressResult, YahooIngressError> {
    run_yahoo_market_data_ingress_inner(input, transport, output_path, true)
}

fn run_yahoo_market_data_ingress_inner<T: YahooChartTransport>(
    input: YahooMarketDataIngressInput,
    transport: &mut T,
    output_path: impl AsRef<Path>,
    sleep_enabled: bool,
) -> Result<YahooMarketDataIngressResult, YahooIngressError> {
    let symbol = validate_yahoo_symbol(&input.symbol)?;
    let interval = validate_yahoo_interval(&input.interval)?;
    if input.window.start >= input.window.end_exclusive {
        return Err(YahooChartError::InvalidWindow {
            start: input.window.start,
            end: input.window.end_exclusive,
        }
        .into());
    }
    if input.source_identity.trim().is_empty() {
        return Err(YahooIngressError::InvalidRequest(
            "source_identity must not be empty".into(),
        ));
    }

    let output = output_path.as_ref().to_path_buf();
    if output.exists() {
        return Err(YahooIngressError::TargetExists);
    }

    let (response, attempts_total) = fetch_with_retry(
        transport,
        &symbol,
        &input.window,
        interval,
        input.max_attempts,
        sleep_enabled,
    )?;

    let source_hash = format!("{:x}", Sha256::digest(response.body.as_bytes()));
    let payload = decode_yahoo_chart_payload(&response.body, &symbol, input.null_policy)?;

    let parent = output.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|err| YahooIngressError::Publish(err.to_string()))?;
    let scratch = TempDirBuilder::new()
        .prefix(".yahoo-rust-ingress-")
        .tempdir_in(parent)
        .map_err(|err| YahooIngressError::Publish(err.to_string()))?;
    let staged = scratch.path().join("yahoo.parquet");

    let schema = execution_schema();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(YAHOO_BATCH_ROWS))
        .set_max_row_group_bytes(Some(YAHOO_MAX_LIVE_BYTES))
        .build();
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staged)
        .map_err(|err| YahooIngressError::Publish(err.to_string()))?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .map_err(|err| YahooIngressError::Publish(err.to_string()))?;

    writer.append_key_value_metadata(KeyValue::new(
        "provider_id".to_string(),
        Some(YAHOO_PROVIDER_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "connector_id".to_string(),
        Some(YAHOO_CONNECTOR_ID.to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "source_identity".to_string(),
        Some(input.source_identity.clone()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "dividends_count".to_string(),
        Some(payload.dividends.len().to_string()),
    ));
    writer.append_key_value_metadata(KeyValue::new(
        "splits_count".to_string(),
        Some(payload.splits.len().to_string()),
    ));

    let mut hasher = LogicalRecordBatchHasher::new(execution_logical_fields(), payload.bars.len())
        .map_err(YahooIngressError::Publish)?;
    let mut ledger = FileIngressLiveByteLedger::new(YAHOO_MAX_LIVE_BYTES);
    let stream_id = format!("{YAHOO_PROVIDER_ID}:{symbol}:{interval}");

    for chunk in payload.bars.chunks(YAHOO_BATCH_ROWS) {
        let mut rows = Vec::with_capacity(chunk.len());
        for bar in chunk {
            let event_ns = bar.timestamp.timestamp_nanos_opt().ok_or_else(|| {
                YahooIngressError::Publish("timestamp out of i64 nanosecond range".into())
            })?;
            let session_label = bar.timestamp.date_naive().to_string();
            rows.push(CanonicalExecutionRow {
                source_row_id: format!("{}:{}:{}", input.source_identity, symbol, event_ns),
                stream_id: stream_id.clone(),
                symbol: symbol.clone(),
                session_label,
                event_ns,
                available_ns: event_ns,
                open: bar.open,
                high: bar.high,
                low: bar.low,
                close: bar.close,
                volume: bar.volume,
            });
        }
        let batch =
            execution_record_batch(&rows).map_err(YahooIngressError::Publish)?;
        let batch_bytes = batch.get_array_memory_size();
        ledger
            .reserve(FileIngressLiveMemory::OutputArrowBatch, batch_bytes)
            .map_err(|attempted| YahooIngressError::ResourceLimit { attempted })?;
        hasher
            .update_batch(&batch)
            .map_err(YahooIngressError::Publish)?;
        writer
            .write(&batch)
            .map_err(|err| YahooIngressError::Publish(err.to_string()))?;
        ledger.release(FileIngressLiveMemory::OutputArrowBatch);
    }

    let logical_rows_hash = hasher.finish();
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
        .map_err(|err| YahooIngressError::Publish(err.to_string()))?;
    fs::rename(&staged, &output)
        .map_err(|err| YahooIngressError::Publish(err.to_string()))?;

    Ok(YahooMarketDataIngressResult {
        schema_version: YAHOO_INGRESS_SCHEMA.to_string(),
        contract_id: YAHOO_INGRESS_CONTRACT.to_string(),
        provider_id: YAHOO_PROVIDER_ID.to_string(),
        connector_id: YAHOO_CONNECTOR_ID.to_string(),
        ingress_path: output.to_string_lossy().into_owned(),
        atomic_publish: true,
        symbol,
        source_identity: input.source_identity,
        interval: interval.to_string(),
        meta: payload.meta,
        rows_completed: payload.bars.len(),
        skipped_all_null_rows: payload.skipped_all_null_rows,
        attempts_total,
        peak_live_bytes: ledger.peak(),
        source_hash,
        logical_rows_hash,
        dividends: payload.dividends,
        splits: payload.splits,
        validation_state: "rust_validated_and_sealed".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::collections::VecDeque;

    struct MockTransport {
        responses: VecDeque<YahooHttpResponse>,
    }

    impl YahooChartTransport for MockTransport {
        fn fetch_chart(
            &mut self,
            _symbol: &str,
            _window: &YahooChartWindow,
            _interval: &str,
        ) -> Result<YahooHttpResponse, YahooHttpError> {
            self.responses
                .pop_front()
                .ok_or_else(|| YahooHttpError::Network("mock transport exhausted".into()))
        }
    }

    fn sample_payload() -> &'static str {
        r#"{
            "chart": {
                "result": [{
                    "meta": {
                        "currency": "USD",
                        "symbol": "SPY",
                        "exchangeName": "PCX",
                        "exchangeTimezoneName": "America/New_York",
                        "gmtoffset": -18000
                    },
                    "timestamp": [1704205800, 1704292200, 1704378600],
                    "events": {
                        "dividends": {
                            "1704292200": { "amount": 1.906, "date": 1704292200 }
                        },
                        "splits": {
                            "1704378600": { "date": 1704378600, "numerator": 2, "denominator": 1, "splitRatio": "2:1" }
                        }
                    },
                    "indicators": {
                        "quote": [{
                            "open": [472.16, 470.43, 468.30],
                            "high": [473.67, 471.19, 470.96],
                            "low": [470.49, 468.17, 467.05],
                            "close": [472.65, 468.79, 467.28],
                            "volume": [123623700, 103585900, 84232200]
                        }],
                        "adjclose": [{
                            "adjclose": [468.10, 464.28, 462.78]
                        }]
                    }
                }],
                "error": null
            }
        }"#
    }

    #[test]
    fn decodes_valid_ohlcv_adjclose_dividends_and_splits() {
        let parsed =
            decode_yahoo_chart_payload(sample_payload(), "SPY", YahooNullBarPolicy::RejectAnyNull)
                .unwrap();
        assert_eq!(parsed.meta.symbol, "SPY");
        assert_eq!(parsed.meta.currency.as_deref(), Some("USD"));
        assert_eq!(parsed.bars.len(), 3);
        assert_eq!(parsed.bars[0].open, 472.16);
        assert_eq!(parsed.bars[0].adj_close, Some(468.10));
        assert_eq!(parsed.dividends.len(), 1);
        assert_eq!(parsed.dividends[0].amount, 1.906);
        assert_eq!(parsed.splits.len(), 1);
        assert_eq!(parsed.splits[0].ratio, 2.0);
        assert_eq!(parsed.splits[0].split_ratio_label, "2:1");
    }

    #[test]
    fn fails_closed_on_provider_error() {
        let provider_err = r#"{"chart":{"result":null,"error":{"code":"Not Found","description":"No data found"}}}"#;
        assert!(matches!(
            decode_yahoo_chart_payload(provider_err, "BAD", YahooNullBarPolicy::RejectAnyNull),
            Err(YahooChartError::ProviderError { .. })
        ));
    }

    fn stock_window(day: u32) -> YahooChartWindow {
        YahooChartWindow {
            start: Utc.with_ymd_and_hms(2024, 1, 2, 0, 0, 0).unwrap(),
            end_exclusive: Utc.with_ymd_and_hms(2024, 1, day, 0, 0, 0).unwrap(),
        }
    }

    #[test]
    fn only_historical_stock_pins_exclude_later_bars_and_events() {
        let mut raw: Value = serde_json::from_str(sample_payload()).unwrap();
        let chart = &mut raw["chart"]["result"][0];
        chart["indicators"]["quote"][0]["close"][2] = Value::Null;
        chart["indicators"]["adjclose"][0]["adjclose"][2] = Value::Null;
        chart["events"]["splits"]["1704378600"]["numerator"] = Value::Null;
        let raw = raw.to_string();
        let stock = decode_yahoo_stock_payload(&raw, "SPY", &stock_window(4), true).unwrap();
        assert_eq!(stock.bars.len(), 2);
        assert_eq!(stock.dividends[0].amount, 1.906);
        assert!(stock.splits.is_empty());
        assert_eq!(stock.skipped_all_null_rows, 0);
        assert!(matches!(
            decode_yahoo_stock_payload(&raw, "SPY", &stock_window(5), false),
            Err(YahooChartError::MissingRequiredFields { .. })
        ));
    }

    #[test]
    fn stock_missing_fields_identify_null_short_and_absent_columns() {
        let mut raw: Value = serde_json::from_str(sample_payload()).unwrap();
        let indicators = &mut raw["chart"]["result"][0]["indicators"];
        indicators["quote"][0]["open"][1] = Value::Null;
        indicators["quote"][0]["volume"] = serde_json::json!([123623700]);
        indicators["adjclose"][0]["adjclose"][1] = Value::Null;
        let parse = |raw: &Value| {
            decode_yahoo_stock_payload(&raw.to_string(), "SPY", &stock_window(5), true).unwrap_err()
        };
        let error = parse(&raw);
        assert_eq!(
            error.to_string(),
            r#"yahoo_required_bar_missing_fields: symbol=SPY date=2024-01-03 missing_fields=["open", "volume", "adjclose"] required_range=2024-01-02..2024-01-05 (end exclusive)"#
        );
        raw["chart"]["result"][0]["indicators"] = serde_json::json!({});
        assert!(matches!(
            parse(&raw),
            YahooChartError::MissingRequiredFields { missing_fields, .. }
                if missing_fields == ["open", "high", "low", "close", "volume", "adjclose"]
        ));
    }

    #[test]
    fn stock_actions_cannot_be_malformed_or_overwrite_another_action() {
        for (name, key, field) in [
            ("splits", "1704378600", "denominator"),
            ("dividends", "1704292200", "amount"),
        ] {
            let mut raw: Value = serde_json::from_str(sample_payload()).unwrap();
            let valid = raw["chart"]["result"][0]["events"][name].clone();
            let mut duplicate = valid.clone();
            duplicate["second"] = valid[key].clone();
            let mut invalid = valid;
            invalid[key][field] = Value::Null;
            for entries in [duplicate, invalid, Value::Null] {
                raw["chart"]["result"][0]["events"][name] = entries;
                assert!(matches!(
                    decode_yahoo_stock_payload(&raw.to_string(), "SPY", &stock_window(5), true),
                    Err(YahooChartError::InvalidCorporateAction(_))
                ));
            }
        }
    }

    #[test]
    fn invalid_bars_report_requested_symbol_utc_date_index_and_reason() {
        for (field, value, reason) in [
            ("open", Value::from(468.16), "OHLC envelope violated"),
            ("close", Value::from(471.20), "OHLC envelope violated"),
            ("low", Value::from(0), "OHLC prices must be strictly positive"),
            ("close", Value::Null, "partial null OHLCV bar"),
            ("volume", Value::from(-1), "negative volume -1"),
            ("volume", Value::from("bad"), "volume is not numeric"),
        ] {
            let mut payload: Value = serde_json::from_str(sample_payload()).unwrap();
            payload["chart"]["result"][0]["indicators"]["quote"][0][field][1] = value;
            let json = payload.to_string();
            for policy in [
                YahooNullBarPolicy::RejectAnyNull,
                YahooNullBarPolicy::SkipAllNullPlaceholders,
            ] {
                let error = decode_yahoo_chart_payload(&json, "XLK", policy).unwrap_err();
                assert!(matches!(error, YahooChartError::InvalidBar { index: 1, .. }));
                let prefix = "yahoo chart bar for XLK on 2024-01-03 (index 1) has invalid OHLCV";
                assert!(error.to_string().starts_with(&format!("{prefix}: {reason}")), "{error}");
            }
        }
    }

    #[test]
    fn non_increasing_timestamp_reports_the_offending_row() {
        let mut payload: Value = serde_json::from_str(sample_payload()).unwrap();
        for (seconds, date) in [(1704292200, "2024-01-03"), (1704205800, "2024-01-02")] {
            payload["chart"]["result"][0]["timestamp"][2] = seconds.into();
            let error =
                decode_yahoo_chart_payload(&payload.to_string(), "SPY", YahooNullBarPolicy::RejectAnyNull)
                    .unwrap_err();
            assert!(matches!(
                error,
                YahooChartError::NonIncreasingTimestamp { index: 2, .. }
            ));
            assert_eq!(
                error.to_string(),
                format!("yahoo chart timestamps for SPY on {date} (index 2) are not strictly increasing")
            );
        }
    }

    #[test]
    fn invalid_timestamp_reports_raw_value_instead_of_a_date() {
        for raw in [Value::Null, Value::from(i64::MAX)] {
            let mut payload: Value = serde_json::from_str(sample_payload()).unwrap();
            payload["chart"]["result"][0]["timestamp"][1] = raw.clone();
            let error =
                decode_yahoo_chart_payload(&payload.to_string(), "SPY", YahooNullBarPolicy::RejectAnyNull)
                    .unwrap_err();
            let location = format!("SPY on ts={raw} (index 1)");
            assert!(error.to_string().contains(&location), "{error}");
        }
    }

    #[test]
    fn retries_rate_limit_and_atomically_publishes_canonical_parquet() {
        let dir = tempfile::tempdir().unwrap();
        let out_path = dir.path().join("spy.parquet");
        let mut transport = MockTransport {
            responses: VecDeque::from([
                YahooHttpResponse {
                    status: 429,
                    body: "Too Many Requests".into(),
                    retry_after_seconds: Some(1),
                },
                YahooHttpResponse {
                    status: 200,
                    body: sample_payload().into(),
                    retry_after_seconds: None,
                },
            ]),
        };

        let input = YahooMarketDataIngressInput {
            symbol: "SPY".into(),
            source_identity: "yahoo:SPY:1d".into(),
            window: YahooChartWindow {
                start: Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap(),
                end_exclusive: Utc.with_ymd_and_hms(2024, 1, 10, 0, 0, 0).unwrap(),
            },
            interval: "1d".into(),
            max_attempts: 3,
            null_policy: YahooNullBarPolicy::RejectAnyNull,
        };

        let res =
            run_yahoo_market_data_ingress_inner(input, &mut transport, &out_path, false).unwrap();
        assert_eq!(res.attempts_total, 2);
        assert_eq!(res.rows_completed, 3);
        assert_eq!(res.dividends.len(), 1);
        assert_eq!(res.splits.len(), 1);
        assert!(out_path.exists());

        let file = fs::File::open(&out_path).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let kv = builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .expect("parquet metadata present");
        let logical_hash = kv
            .iter()
            .find(|item| item.key == "logical_rows_hash")
            .and_then(|item| item.value.as_deref());
        assert_eq!(logical_hash, Some(res.logical_rows_hash.as_str()));
        let total_rows: usize = builder
            .build()
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum();
        assert_eq!(total_rows, 3);
    }
}
