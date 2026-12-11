use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde::{Deserialize, Serialize};
use std::mem::size_of;
use std::sync::Arc;

/// Resolve an opt-in test origin without allowing configuration to redirect a provider.
pub(crate) fn loopback_test_origin(variable: &str) -> Result<Option<reqwest::Url>, String> {
    let Some(value) = std::env::var_os(variable) else {
        return Ok(None);
    };
    let value = value.into_string().map_err(|_| format!("Invalid {variable}"))?;
    let url = reqwest::Url::parse(&value).map_err(|error| error.to_string())?;
    let loopback = url.host_str().is_some_and(|host| {
        host.trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    });
    if url.scheme() != "http"
        || !loopback
        || url.port().is_none_or(|port| matches!(port, 2424 | 2425))
        || url.path() != "/"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(format!("{variable} requires an HTTP loopback origin with a test port"));
    }
    Ok(Some(url))
}

use crate::market_data_kernel::LogicalField;

pub const FILE_INGRESS_MAX_BATCH_ROWS: usize = 8_192;
pub const FILE_INGRESS_MAX_DECODED_BATCH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug)]
pub(crate) enum FileIngressLiveMemory {
    SourceDecodedBuffers,
    CurrentDecodedRows,
    CurrentAndPreviousKeys,
    PendingCanonicalRows,
    OutputArrowBatch,
}

impl FileIngressLiveMemory {
    const fn index(self) -> usize {
        match self {
            Self::SourceDecodedBuffers => 0,
            Self::CurrentDecodedRows => 1,
            Self::CurrentAndPreviousKeys => 2,
            Self::PendingCanonicalRows => 3,
            Self::OutputArrowBatch => 4,
        }
    }
}

pub(crate) struct FileIngressLiveByteLedger {
    limit: usize,
    live: [usize; 5],
    peak: usize,
}

impl FileIngressLiveByteLedger {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            live: [0; 5],
            peak: 0,
        }
    }

    pub(crate) fn reserve(
        &mut self,
        component: FileIngressLiveMemory,
        bytes: usize,
    ) -> Result<(), usize> {
        let index = component.index();
        let without_previous = self
            .total()
            .checked_sub(self.live[index])
            .ok_or(usize::MAX)?;
        let attempted = without_previous.checked_add(bytes).ok_or(usize::MAX)?;
        if attempted > self.limit {
            return Err(attempted);
        }
        self.live[index] = bytes;
        self.peak = self.peak.max(attempted);
        Ok(())
    }

    pub(crate) fn release(&mut self, component: FileIngressLiveMemory) {
        self.live[component.index()] = 0;
    }

    pub(crate) fn peak(&self) -> usize {
        self.peak
    }

    fn total(&self) -> usize {
        self.live
            .iter()
            .try_fold(0usize, |total, value| total.checked_add(*value))
            .unwrap_or(usize::MAX)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FileIngressEvent {
    PreflightStarted,
    AllSourcesPreflighted,
    DecodeStarted,
    ScratchCreated { path: String },
    PublishStarted,
}

#[derive(Clone)]
pub(crate) struct CanonicalExecutionRow {
    pub source_row_id: String,
    pub stream_id: String,
    pub symbol: String,
    pub session_label: String,
    pub event_ns: i64,
    pub available_ns: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Clone)]
pub(crate) struct CanonicalReferenceRow {
    pub feature_id: String,
    pub symbol: String,
    pub value: f64,
    pub event_ns: i64,
    pub available_ns: i64,
    pub source_session_label: String,
    pub source_row_id: String,
}

pub(crate) fn canonical_execution_rows_live_bytes(rows: &Vec<CanonicalExecutionRow>) -> usize {
    rows.capacity()
        .saturating_mul(size_of::<CanonicalExecutionRow>())
        .saturating_add(rows.iter().fold(0usize, |total, row| {
            total
                .saturating_add(row.source_row_id.capacity())
                .saturating_add(row.stream_id.capacity())
                .saturating_add(row.symbol.capacity())
                .saturating_add(row.session_label.capacity())
        }))
}

pub(crate) fn sort_execution_rows(rows: &mut [CanonicalExecutionRow]) {
    rows.sort_by(|left, right| {
        (left.event_ns, &left.symbol, &left.source_row_id)
            .cmp(&(right.event_ns, &right.symbol, &right.source_row_id))
    });
}

pub(crate) fn canonical_reference_rows_live_bytes(rows: &Vec<CanonicalReferenceRow>) -> usize {
    rows.capacity()
        .saturating_mul(size_of::<CanonicalReferenceRow>())
        .saturating_add(rows.iter().fold(0usize, |total, row| {
            total
                .saturating_add(row.feature_id.capacity())
                .saturating_add(row.symbol.capacity())
                .saturating_add(row.source_session_label.capacity())
                .saturating_add(row.source_row_id.capacity())
        }))
}

pub(crate) fn execution_record_batch(
    rows: &[CanonicalExecutionRow],
) -> Result<RecordBatch, String> {
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.source_row_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.stream_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.symbol.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.session_label.as_str()),
        )),
        Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.event_ns))
                .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.available_ns))
                .with_timezone("UTC"),
        ),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|row| row.open),
        )),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|row| row.high),
        )),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|row| row.low),
        )),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|row| row.close),
        )),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|row| row.volume),
        )),
    ];
    RecordBatch::try_new(execution_schema(), arrays).map_err(|error| error.to_string())
}

pub(crate) fn reference_record_batch(
    rows: &[CanonicalReferenceRow],
) -> Result<RecordBatch, String> {
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.feature_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.symbol.as_str()),
        )),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|row| row.value),
        )),
        Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.event_ns))
                .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.available_ns))
                .with_timezone("UTC"),
        ),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.source_session_label.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.source_row_id.as_str()),
        )),
    ];
    RecordBatch::try_new(reference_schema(), arrays).map_err(|error| error.to_string())
}

pub(crate) fn execution_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("source_row_id", DataType::Utf8, false),
        Field::new("execution_stream_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("session_label", DataType::Utf8, false),
        Field::new("event_timestamp", timestamp_type(), false),
        Field::new("available_timestamp", timestamp_type(), false),
        Field::new("open", DataType::Float64, false),
        Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false),
        Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]))
}

pub(crate) fn reference_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("feature_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("event_timestamp", timestamp_type(), false),
        Field::new("available_timestamp", timestamp_type(), false),
        Field::new("source_session_label", DataType::Utf8, false),
        Field::new("source_row_id", DataType::Utf8, false),
    ]))
}

fn logical_field(name: &str, arrow_type: &str, semantic_role: &str) -> LogicalField {
    LogicalField {
        name: name.to_string(),
        arrow_type: arrow_type.to_string(),
        nullable: false,
        semantic_role: semantic_role.to_string(),
    }
}

pub(crate) fn execution_logical_fields() -> Vec<LogicalField> {
    vec![
        logical_field("source_row_id", "utf8", "row_identity"),
        logical_field("execution_stream_id", "utf8", "stream_identity"),
        logical_field("symbol", "utf8", "instrument_identity"),
        logical_field("session_label", "utf8", "official_session_label"),
        logical_field("event_timestamp", "timestamp_ns_utc", "event_time"),
        logical_field("available_timestamp", "timestamp_ns_utc", "available_time"),
        logical_field("open", "float64", "open_price"),
        logical_field("high", "float64", "high_price"),
        logical_field("low", "float64", "low_price"),
        logical_field("close", "float64", "close_price"),
        logical_field("volume", "float64", "volume"),
    ]
}

pub(crate) fn reference_logical_fields() -> Vec<LogicalField> {
    vec![
        logical_field("feature_id", "utf8", "feature_identity"),
        logical_field("symbol", "utf8", "instrument_identity"),
        logical_field("value", "float64", "feature_value"),
        logical_field("event_timestamp", "timestamp_ns_utc", "event_time"),
        logical_field("available_timestamp", "timestamp_ns_utc", "available_time"),
        logical_field("source_session_label", "utf8", "official_session_label"),
        logical_field("source_row_id", "utf8", "row_identity"),
    ]
}

fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}
