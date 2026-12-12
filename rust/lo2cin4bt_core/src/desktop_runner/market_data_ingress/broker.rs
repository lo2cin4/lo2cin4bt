//! Project read-only broker responses onto the same sealed OHLCV contract as other providers.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeDelta, Utc};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{check_cancel, err, futu, ibkr, plan_path, ArrowWriter, File};
use crate::engine_request::BarPriceBasisV1;
use crate::file_market_data_ingress::{
    canonical_execution_rows_live_bytes, execution_record_batch, execution_schema,
    reference_record_batch, reference_schema, sort_execution_rows, CanonicalExecutionRow,
    CanonicalReferenceRow,
};
use crate::market_data_kernel::{
    ExecutionStream, ExecutionTimeResolver, MarketDataBundleV3, ReferenceSource,
    SessionWindowAuthorityInput,
};

pub(super) const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAX_BARS: usize = 250_000;

#[derive(Default, Deserialize)]
pub(super) struct Endpoint {
    host: Option<String>,
    port: Option<u16>,
}

pub(super) fn env(provider: &str, key: &str) -> Option<String> {
    std::env::var(format!("LO2CIN4BT_{provider}_{key}"))
        .or_else(|_| std::env::var(format!("{provider}_{key}")))
        .ok()
        .filter(|value| !value.trim().is_empty())
}

pub(super) fn connect(
    options: &Endpoint,
    provider: &str,
    default_port: u16,
    name: &str,
    hint: &str,
) -> Result<TcpStream, String> {
    let host = options
        .host
        .clone()
        .or_else(|| env(provider, "HOST"))
        .unwrap_or_else(|| "127.0.0.1".into());
    let port = match (options.port, env(provider, "PORT")) {
        (Some(port), _) => port,
        (None, Some(port)) => port
            .parse()
            .map_err(|_| format!("Invalid {name} environment port"))?,
        (None, None) => default_port,
    };
    let failure = |error: &dyn std::fmt::Display| {
        format!("Cannot connect to {name} at {host}:{port}. {hint}. {error}")
    };
    if host.trim().is_empty() || port == 0 {
        return Err(failure(&"Invalid host or port"));
    }
    let addresses = (host.as_str(), port)
        .to_socket_addrs()
        .map_err(|error| failure(&error))?;
    let mut last_error = None;
    for address in addresses.take(8) {
        match TcpStream::connect_timeout(&address, Duration::from_secs(5)) {
            Ok(socket) => {
                let io_timeout = Some(Duration::from_secs(15));
                socket.set_read_timeout(io_timeout).map_err(err)?;
                socket.set_write_timeout(io_timeout).map_err(err)?;
                return Ok(socket);
            }
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.map_or_else(
        || failure(&"Host resolved to no addresses"),
        |error| failure(&error),
    ))
}

#[derive(Clone, Copy)]
pub(super) enum BarTime {
    Session(NaiveDate),
    Instant(DateTime<Utc>),
    Local(NaiveDateTime),
}

impl BarTime {
    pub(super) fn in_window(self, start: DateTime<Utc>, end: DateTime<Utc>) -> bool {
        let instant = match self {
            Self::Session(date) => date.and_hms_opt(0, 0, 0).unwrap().and_utc(),
            Self::Instant(instant) => instant,
            Self::Local(time) => time.and_utc(),
        };
        instant >= start && instant < end
    }
}

pub(super) struct Bar {
    pub time: BarTime,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

impl Bar {
    fn validate(&self, provider: &str, symbol: &str) -> Result<(), String> {
        if [self.open, self.high, self.low, self.close]
            .into_iter()
            .any(|v| !v.is_finite() || v <= 0.0)
            || !self.volume.is_finite()
            || self.volume < 0.0
            || self.high < self.open.max(self.close)
            || self.low > self.open.min(self.close)
        {
            return Err(format!("{provider} returned invalid OHLCV for {symbol}"));
        }
        Ok(())
    }
}

pub(super) struct History<'a> {
    pub symbol: &'a str,
    pub unit: &'a str,
    pub step: usize,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub basis: BarPriceBasisV1,
}

pub(super) enum Client {
    Futu(futu::Client),
    Ibkr(ibkr::Client),
}

impl Client {
    fn connect(provider: &str, options: &Value) -> Result<Self, String> {
        match provider {
            "futu" => futu::Client::connect(serde_json::from_value(options.clone()).map_err(err)?)
                .map(Self::Futu),
            "ibkr" => ibkr::Client::connect(serde_json::from_value(options.clone()).map_err(err)?)
                .map(Self::Ibkr),
            _ => Err("Unknown broker history provider".into()),
        }
    }

    fn history(
        &mut self,
        request: History<'_>,
        canceled: &dyn Fn() -> bool,
    ) -> Result<Vec<Bar>, String> {
        match self {
            Self::Futu(client) => client.history(request, canceled),
            Self::Ibkr(client) => client.history(request, canceled),
        }
    }
}

pub(super) struct Ingress<'a> {
    pub root: &'a Path,
    pub options: &'a Value,
    pub window: (DateTime<Utc>, DateTime<Utc>),
    pub calendars: &'a BTreeMap<String, BTreeMap<String, (i64, i64)>>,
    pub authorities: &'a BTreeMap<String, &'a SessionWindowAuthorityInput>,
    pub batch_rows: usize,
    pub canceled: &'a dyn Fn() -> bool,
}

impl Ingress<'_> {
    pub(super) fn run(&self, manifest: &mut MarketDataBundleV3) -> Result<Value, String> {
        let stream = &manifest.execution_stream;
        let mut client = Client::connect(&stream.provider_id, self.options)?;
        let resolver = resolver_for(stream, self.authorities[&stream.calendar_id])?;
        let sessions = &self.calendars[&stream.calendar_id];
        let (start, end) = self.window;
        let mut rows = Vec::new();
        for symbol in &stream.symbols {
            let history = History {
                symbol,
                unit: &stream.bar_spec.unit,
                step: stream.bar_spec.step,
                start,
                end,
                basis: stream.price_basis,
            };
            let bars = client.history(history, self.canceled)?;
            let mut keys = BTreeSet::new();
            for bar in bars {
                check_cancel(self.canceled)?;
                if let Some(time) = resolve_bar(&bar, stream, &resolver, sessions, self.window)? {
                    bar.validate(&stream.provider_id, symbol)?;
                    if !keys.insert(time.event_ns) {
                        return Err(format!(
                            "{} returned a duplicate bar for {symbol}",
                            stream.provider_id
                        ));
                    }
                    rows.push(CanonicalExecutionRow {
                        stream_id: stream.stream_id.clone(),
                        source_row_id: format!("{}:{symbol}:{}", stream.stream_id, time.event_ns),
                        symbol: symbol.clone(),
                        session_label: time.session_label,
                        event_ns: time.event_ns,
                        available_ns: time.available_ns,
                        open: bar.open,
                        high: bar.high,
                        low: bar.low,
                        close: bar.close,
                        volume: bar.volume,
                    });
                    if rows.len() > MAX_BARS {
                        return Err("Broker ingress exceeds the execution row limit".into());
                    }
                }
            }
            if keys.is_empty() {
                return Err(format!(
                    "{} returned no historical bars in the requested window for {symbol}",
                    stream.provider_id
                ));
            }
        }
        sort_execution_rows(&mut rows);
        if canonical_execution_rows_live_bytes(&rows) > 64 * 1024 * 1024 {
            return Err("Broker ingress exceeds the execution byte limit".into());
        }
        let output = plan_path(self.root, &manifest.tables.execution_rows.path)?;
        let mut writer = ArrowWriter::try_new(
            File::create_new(output).map_err(err)?,
            execution_schema(),
            None,
        )
        .map_err(err)?;
        for chunk in rows.chunks(self.batch_rows) {
            check_cancel(self.canceled)?;
            writer.write(&execution_record_batch(chunk)?).map_err(err)?;
        }
        writer.close().map_err(err)?;
        for reference in &manifest.reference_streams {
            let ReferenceSource::ProviderBars {
                provider_id,
                symbol,
            } = &reference.source
            else {
                return Err("Broker benchmark requires provider bars".into());
            };
            if provider_id != &stream.provider_id {
                return Err("Broker benchmark must use the execution provider".into());
            }
            let identity = serde_json::to_value(&reference.feature_identity).map_err(err)?;
            let window = &identity["source"]["window"];
            let (start, end) = (instant(window, "start")?, instant(window, "end_exclusive")?);
            let mut reference_stream = stream.clone();
            reference_stream.bar_spec = reference.bar_spec.clone();
            reference_stream.calendar_id = reference.calendar_id.clone();
            reference_stream.timezone = reference.timezone.clone();
            let clock = self.authorities[&reference.calendar_id];
            let reference_resolver = resolver_for(&reference_stream, clock)?;
            let sessions = &self.calendars[&reference.calendar_id];
            let lag = crate::market_data_kernel::parse_pt_seconds_ns(
                reference.availability_identity.lag(),
            )?;
            let mut rows = BTreeMap::new();
            let symbol = symbol.trim().to_uppercase();
            for bar in client.history(
                History {
                    symbol: &symbol,
                    unit: &reference.bar_spec.unit,
                    step: reference.bar_spec.step,
                    start,
                    end,
                    basis: stream.price_basis,
                },
                self.canceled,
            )? {
                check_cancel(self.canceled)?;
                if let Some(time) = resolve_bar(
                    &bar,
                    &reference_stream,
                    &reference_resolver,
                    sessions,
                    (start, end),
                )? {
                    bar.validate(provider_id, &symbol)?;
                    let event_ns = time.bar_close_ns;
                    let row = CanonicalReferenceRow {
                        feature_id: reference.feature_id.clone(),
                        symbol: symbol.clone(),
                        value: bar.close,
                        event_ns,
                        available_ns: event_ns
                            .checked_add(lag)
                            .ok_or("Broker reference availability overflow")?,
                        source_session_label: time.session_label,
                        source_row_id: format!("{}:{symbol}:{event_ns}", reference.feature_id),
                    };
                    if rows.insert(event_ns, row).is_some() {
                        return Err(format!("Duplicate broker benchmark bar for {symbol}"));
                    }
                }
            }
            if rows.is_empty() {
                return Err(format!(
                    "{provider_id} returned no benchmark rows for {symbol}"
                ));
            }
            let table = manifest
                .tables
                .reference_rows
                .get_mut(&reference.feature_id)
                .ok_or("Missing broker reference table")?;
            let output = plan_path(self.root, &table.path)?;
            let mut writer = ArrowWriter::try_new(
                File::create_new(output).map_err(err)?,
                reference_schema(),
                None,
            )
            .map_err(err)?;
            table.row_count = rows.len();
            let rows: Vec<_> = rows.into_values().collect();
            for chunk in rows.chunks(self.batch_rows) {
                check_cancel(self.canceled)?;
                writer.write(&reference_record_batch(chunk)?).map_err(err)?;
            }
            writer.close().map_err(err)?;
        }
        Ok(json!({"row_count":rows.len()}))
    }
}

fn instant(value: &Value, field: &str) -> Result<DateTime<Utc>, String> {
    crate::strategy_compiler::instant(
        value[field]
            .as_str()
            .ok_or("Missing broker reference window")?,
    )
    .map_err(err)
}

fn resolver_for(
    stream: &ExecutionStream,
    authority: &SessionWindowAuthorityInput,
) -> Result<ExecutionTimeResolver, String> {
    let mut definition = serde_json::to_value(stream).map_err(err)?;
    definition["row_key_kind"] = json!(if stream.bar_spec.unit == "day" {
        "session_label"
    } else {
        "event_timestamp"
    });
    ExecutionTimeResolver::new(
        &definition,
        &json!({
            "calendar_id":stream.calendar_id,"timezone":stream.timezone,"session_scope":stream.session_scope
        }),
        authority,
    )
}

fn resolve_bar(
    bar: &Bar,
    stream: &ExecutionStream,
    resolver: &ExecutionTimeResolver,
    sessions: &BTreeMap<String, (i64, i64)>,
    (start, end): (DateTime<Utc>, DateTime<Utc>),
) -> Result<Option<crate::market_data_kernel::ResolvedExecutionTime>, String> {
    let instant = match bar.time {
        BarTime::Session(date) => {
            if !bar.time.in_window(start, end) {
                return Ok(None);
            }
            return resolver.resolve(&date.to_string(), 0).map(Some);
        }
        BarTime::Instant(instant) => instant,
        BarTime::Local(time) => {
            if time.date() < start.date_naive() || time.date() > end.date_naive() {
                return Ok(None);
            }
            // The authority supplies the offset at the regular open, including US DST.
            let (open, _) = sessions
                .get(&time.date().to_string())
                .ok_or("Futu local bar falls outside the compiled session calendar")?;
            let hour = match stream.calendar_id.as_str() {
                "XNYS" | "XHKG" => 9,
                _ => {
                    return Err(
                        "Futu intraday bar requires a UTC timestamp for this calendar".into(),
                    )
                }
            };
            let local_open = time.date().and_hms_opt(hour, 30, 0).unwrap();
            DateTime::from_timestamp_nanos(*open)
                .checked_add_signed(time - local_open)
                .ok_or("Futu local timestamp overflow")?
        }
    };
    let width = match stream.bar_spec.unit.as_str() {
        "hour" => TimeDelta::hours(stream.bar_spec.step as i64),
        _ => TimeDelta::minutes(stream.bar_spec.step as i64),
    };
    // Match the native bar-open convention used by both legacy acquisition adapters.
    let open = instant;
    let close = open
        .checked_add_signed(width)
        .ok_or("Broker bar timestamp overflow")?;
    if open < start || close > end {
        return Ok(None);
    }
    let open_ns = open
        .timestamp_nanos_opt()
        .ok_or("Broker bar timestamp overflow")?;
    let close_ns = close
        .timestamp_nanos_opt()
        .ok_or("Broker bar timestamp overflow")?;
    if sessions.values().any(|(session_open, session_close)| {
        open_ns >= *session_open && open_ns < *session_close && close_ns > *session_close
    }) {
        return Ok(None); // Omit partial final bars.
    }
    let event = if stream.timestamp_semantics.timestamp_convention
        == crate::engine_request::BarTimestampConventionV1::BarOpen
    {
        open_ns
    } else {
        close_ns
    };
    resolver.resolve("", event).map(Some)
}

#[cfg(test)]
pub(super) mod tests;
