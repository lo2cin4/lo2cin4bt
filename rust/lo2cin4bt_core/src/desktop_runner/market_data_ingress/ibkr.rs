//! Read-only IBKR TWS/Gateway historical-data socket protocol.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use serde::Deserialize;

use super::broker::{connect, Bar, BarTime, Endpoint, History, MAX_BARS, MAX_FRAME_BYTES};
use super::{check_cancel, err};
use crate::engine_request::BarPriceBasisV1;

const MIN_SERVER: u32 = 100;
const MAX_SERVER: u32 = 176;
const VERSIONLESS_HISTORY: u32 = 124;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Options {
    #[serde(flatten)]
    endpoint: Endpoint,
    client_id: Option<i32>,
    exchange: Option<String>,
    currency: Option<String>,
    #[serde(alias = "primaryExch")]
    primary_exchange: Option<String>,
    #[serde(alias = "secType")]
    sec_type: Option<String>,
    use_rth: Option<bool>,
    what_to_show: Option<String>,
    adjustment_policy: Option<String>,
}

pub(super) struct Client {
    socket: TcpStream,
    version: u32,
    next_request_id: i32,
    last_request: Option<Instant>,
    options: Options,
}

impl Client {
    pub(super) fn connect(options: Options) -> Result<Self, String> {
        let client_id = options
            .client_id
            .or_else(|| {
                super::broker::env("IBKR", "CLIENT_ID").and_then(|value| value.parse().ok())
            })
            .unwrap_or(17);
        if client_id < 0 {
            return Err("IBKR client_id must be nonnegative".into());
        }
        let mut socket = connect(
            &options.endpoint,
            "IBKR",
            7497,
            "IBKR TWS/Gateway",
            "ensure TWS or IB Gateway API socket is enabled",
        )?;
        socket.write_all(b"API\0").map_err(err)?;
        write_frame(
            &mut socket,
            format!("v{MIN_SERVER}..{MAX_SERVER}").as_bytes(),
        )?;
        let greeting = read_frame(&mut socket)?;
        let fields = message_fields(&greeting)?;
        let [version, time] = fields.as_slice() else {
            return Err("Malformed IBKR server greeting".into());
        };
        let version = version.parse::<u32>().map_err(err)?;
        if !(MIN_SERVER..=MAX_SERVER).contains(&version) || time.is_empty() {
            return Err(format!("IBKR TWS/Gateway returned unsupported server version {version} or missing connection time"));
        }
        send(&mut socket, &["71", "2", &client_id.to_string(), ""])?;
        for _ in 0..128 {
            let ready = read_frame(&mut socket)?;
            let fields = message_fields(&ready)?;
            match fields.as_slice() {
                ["9", _, next_id] => {
                    let next_request_id = next_id.parse::<i32>().map_err(err)?.max(1);
                    return Ok(Self {
                        socket,
                        version,
                        next_request_id,
                        last_request: None,
                        options,
                    });
                }
                ["4", ..] => decode_error(&fields, None)?,
                _ => {}
            }
        }
        Err("IBKR TWS/Gateway did not send nextValidId after START_API".into())
    }

    pub(super) fn history(
        &mut self,
        request: History<'_>,
        canceled: &dyn Fn() -> bool,
    ) -> Result<Vec<Bar>, String> {
        let (size, days) = match (request.step, request.unit) {
            (1, "minute") => ("1 min", 1),
            (5, "minute") => ("5 mins", 7),
            (15, "minute") => ("15 mins", 7),
            (30, "minute") => ("30 mins", 31),
            (1, "hour") => ("1 hour", 31),
            (1, "day") => ("1 day", 365),
            _ => return Err("Unsupported IBKR execution bar size".into()),
        };
        let what = data_kind(request.basis, &self.options)?;
        let daily = request.unit == "day";
        let mut end = request.end;
        let mut bars = Vec::new();
        for _ in 0..10_000 {
            check_cancel(canceled)?;
            let start = (end - TimeDelta::days(days)).max(request.start);
            let (duration, end_time) = if what == "ADJUSTED_LAST" {
                // TWS requires an empty endDateTime for ADJUSTED_LAST.
                let now = Utc::now();
                let elapsed = ceil_days(now, request.start).max(1);
                if now < request.start || (!daily && elapsed > 31) || elapsed > 365 * 68 {
                    return Err("IBKR ADJUSTED_LAST is anchored to the present. Choose a supported recent window or use split_adjusted TRADES for older intraday history.".into());
                }
                let duration = if elapsed > 365 {
                    format!("{} Y", (elapsed + 364) / 365)
                } else {
                    format!("{elapsed} D")
                };
                (duration, String::new())
            } else {
                (
                    format!("{} D", ceil_days(end, start)),
                    end.format("%Y%m%d-%H:%M:%S").to_string(),
                )
            };
            let page = self.request(&request, &end_time, &duration, size, what, canceled)?;
            let page_start = if what == "ADJUSTED_LAST" {
                request.start
            } else {
                start
            };
            for bar in page {
                if bar.time.in_window(page_start, end) {
                    bars.push(bar);
                }
            }
            if bars.len() > MAX_BARS {
                return Err("IBKR historical response exceeds the row limit".into());
            }
            if start == request.start || what == "ADJUSTED_LAST" {
                return Ok(bars);
            }
            end = start;
        }
        Err("IBKR historical request exceeds the pagination limit".into())
    }

    fn request(
        &mut self,
        history: &History<'_>,
        end: &str,
        duration: &str,
        size: &str,
        what: &str,
        canceled: &dyn Fn() -> bool,
    ) -> Result<Vec<Bar>, String> {
        let stamp = self
            .last_request
            .map(|last| last + Duration::from_millis(400));
        while let Some(remaining) =
            stamp.and_then(|stamp| stamp.checked_duration_since(Instant::now()))
        {
            check_cancel(canceled)?;
            std::thread::sleep(remaining.min(Duration::from_millis(40)));
        }
        let id = self.next_request_id;
        self.next_request_id = id.checked_add(1).ok_or("IBKR request ID overflow")?;
        let id_field = id.to_string();
        let symbol = history.symbol.trim().to_ascii_uppercase();
        let sec_type = self.options.sec_type.as_deref().unwrap_or("STK");
        if symbol.is_empty()
            || symbol.len() > 64
            || !matches!(sec_type, "STK" | "IND" | "CASH" | "CFD")
        {
            return Err("Invalid IBKR historical contract symbol or sec_type".into());
        }
        let legacy = self.version < VERSIONLESS_HISTORY;
        let mut fields = vec!["20"];
        if legacy {
            fields.push("6");
        }
        let daily = history.unit == "day";
        fields.extend([
            id_field.as_str(),
            "0",
            symbol.as_str(),
            sec_type,
            "",
            "0",
            "",
            "",
            self.options.exchange.as_deref().unwrap_or("SMART"),
            self.options.primary_exchange.as_deref().unwrap_or(""),
            self.options.currency.as_deref().unwrap_or("USD"),
            "",
            "",
            "0",
            end,
            size,
            duration,
            if self.options.use_rth.unwrap_or(true) {
                "1"
            } else {
                "0"
            },
            what,
            if daily { "1" } else { "2" },
        ]);
        if !legacy {
            fields.push("0"); // keepUpToDate
        }
        fields.push(""); // chartOptions
        send(&mut self.socket, &fields)?;
        self.last_request = Some(Instant::now());
        for _ in 0..256 {
            check_cancel(canceled)?;
            let frame = read_frame(&mut self.socket)?;
            let fields = message_fields(&frame)?;
            match fields.first().copied() {
                Some("17") => return parse_history(&fields, id, daily, legacy, what == "MIDPOINT"),
                Some("4") => decode_error(&fields, Some(id))?,
                _ => {}
            }
        }
        Err(format!(
            "IBKR did not return historical data for {symbol} (request {id})"
        ))
    }
}

fn data_kind(basis: BarPriceBasisV1, options: &Options) -> Result<&'static str, String> {
    let expected = match basis {
        BarPriceBasisV1::Raw => "MIDPOINT",
        BarPriceBasisV1::SplitAdjusted => "TRADES",
        BarPriceBasisV1::SplitDividendAdjusted => "ADJUSTED_LAST",
    };
    let explicit = options.what_to_show.as_deref().map(str::to_ascii_uppercase);
    if (basis == BarPriceBasisV1::Raw && explicit.as_deref() != Some("MIDPOINT"))
        || explicit.as_deref().is_some_and(|what| what != expected)
        || options.adjustment_policy.as_deref().is_some_and(|policy| {
            !matches!(
                (policy, basis),
                ("raw", BarPriceBasisV1::Raw)
                    | ("split_adjusted", BarPriceBasisV1::SplitAdjusted)
                    | (
                        "split_dividend_adjusted",
                        BarPriceBasisV1::SplitDividendAdjusted
                    )
            )
        })
    {
        return Err("IBKR bar_time.price_model must match TRADES (split_adjusted), ADJUSTED_LAST (split_dividend_adjusted), or explicit MIDPOINT (raw)".into());
    }
    Ok(expected)
}

fn ceil_days(end: DateTime<Utc>, start: DateTime<Utc>) -> i64 {
    ((end - start).num_seconds() + 86_399) / 86_400
}

fn send(socket: &mut impl Write, fields: &[&str]) -> Result<(), String> {
    let mut body = Vec::new();
    for field in fields {
        if !field.is_ascii() || field.contains('\0') || field.len() > 1024 {
            return Err("Invalid IBKR request field".into());
        }
        body.extend_from_slice(field.as_bytes());
        body.push(0);
    }
    write_frame(socket, &body)
}

fn write_frame(socket: &mut impl Write, body: &[u8]) -> Result<(), String> {
    socket
        .write_all(&(body.len() as u32).to_be_bytes())
        .and_then(|()| socket.write_all(body))
        .map_err(|error| format!("IBKR TWS/Gateway write: {error}"))
}

fn read_frame(socket: &mut impl Read) -> Result<Vec<u8>, String> {
    let mut length = [0; 4];
    socket
        .read_exact(&mut length)
        .map_err(|error| format!("IBKR TWS/Gateway frame header: {error}"))?;
    let length = u32::from_be_bytes(length) as usize;
    if length == 0 || length > MAX_FRAME_BYTES {
        return Err(format!("Malformed IBKR frame length: {length}"));
    }
    let mut body = vec![0; length];
    socket
        .read_exact(&mut body)
        .map_err(|error| format!("IBKR TWS/Gateway frame body: {error}"))?;
    Ok(body)
}

fn message_fields(frame: &[u8]) -> Result<Vec<&str>, String> {
    let body = std::str::from_utf8(frame).map_err(err)?;
    let body = body
        .strip_suffix('\0')
        .ok_or("Malformed IBKR field terminator")?;
    Ok(body.split('\0').collect())
}

fn decode_error(fields: &[&str], id: Option<i32>) -> Result<(), String> {
    let ["4", _, request_id, code, message, ..] = fields else {
        return Err("Malformed IBKR API error payload".into());
    };
    let request_id = request_id.parse::<i32>().map_err(err)?;
    let code = code.parse::<u32>().map_err(err)?;
    if matches!(code, 2104 | 2106 | 2107 | 2108 | 2158)
        || (request_id >= 0 && id.is_some_and(|id| request_id != id))
    {
        return Ok(());
    }
    let hint = match code {
        100 | 420 => "Reduce the historical request rate and retry.",
        162 if message.to_ascii_lowercase().contains("pacing") => {
            "Reduce the historical request rate and retry."
        }
        200 => "Check the symbol, security type, exchange, primary exchange and currency.",
        326 => "Set client_id to an unused API client ID.",
        _ => "Check the requested data and TWS/Gateway market-data permissions.",
    };
    Err(format!(
        "IBKR API error {code} (request {request_id}): {message}. {hint}"
    ))
}

fn parse_history(
    fields: &[&str],
    id: i32,
    daily: bool,
    legacy: bool,
    midpoint: bool,
) -> Result<Vec<Bar>, String> {
    let fields = fields
        .get(if legacy { 2.. } else { 1.. })
        .ok_or("Malformed IBKR historical response")?;
    let [request_id, _, _, count, bars @ ..] = fields else {
        return Err("Malformed IBKR historical response".into());
    };
    if request_id.parse::<i32>().map_err(err)? != id {
        return Err("IBKR historical response request ID mismatch".into());
    }
    let count = count.parse::<usize>().map_err(err)?;
    let width = if legacy { 9 } else { 8 };
    if count.checked_mul(width) != Some(bars.len()) || count > MAX_BARS {
        return Err("Malformed IBKR historical response bar count".into());
    }
    bars.chunks_exact(width)
        .map(|bar| {
            let time = if daily {
                BarTime::Session(NaiveDate::parse_from_str(bar[0], "%Y%m%d").map_err(err)?)
            } else {
                BarTime::Instant(
                    DateTime::from_timestamp(bar[0].parse().map_err(err)?, 0)
                        .ok_or("IBKR bar timestamp overflow")?,
                )
            };
            let price = |i: usize| bar[i].parse::<f64>().map_err(err);
            let volume = price(5)?;
            Ok(Bar {
                time,
                open: price(1)?,
                high: price(2)?,
                low: price(3)?,
                close: price(4)?,
                volume: if midpoint && volume == -1.0 {
                    0.0
                } else {
                    volume
                },
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::desktop_runner::market_data_ingress::broker::tests::{
        accept, backtest, listen, wfa, BARS,
    };

    fn hello(socket: &mut TcpStream, client_id: &str) {
        let mut magic = [0; 4];
        socket.read_exact(&mut magic).unwrap();
        assert_eq!(&magic, b"API\0");
        assert_eq!(read_frame(socket).unwrap(), b"v100..176");
        send(socket, &["176", "20240102 09:30:00 US/Eastern"]).unwrap();
        let start = read_frame(socket).unwrap();
        assert_eq!(message_fields(&start).unwrap(), ["71", "2", client_id, ""]);
        send(
            socket,
            &[
                "4",
                "2",
                "-1",
                "2106",
                "HMDS data farm connection is OK",
                "",
            ],
        )
        .unwrap();
        send(socket, &["9", "1", "700"]).unwrap();
    }

    #[test]
    fn mock_tcp_history_runs_native_backtest() {
        verify_history(false);
    }

    #[test]
    fn mock_tcp_history_runs_native_wfa_formula_sweep() {
        verify_history(true);
    }

    fn verify_history(walk_forward: bool) {
        let listener = listen();
        let port = listener.local_addr().unwrap().port();
        std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                let mut socket = accept(listener);
                hello(&mut socket, "17");
                let request = read_frame(&mut socket).unwrap();
                assert_eq!(
                    message_fields(&request).unwrap(),
                    [
                        "20",
                        "700",
                        "0",
                        "QQQ",
                        "STK",
                        "",
                        "0",
                        "",
                        "",
                        "SMART",
                        "",
                        "USD",
                        "",
                        "",
                        "0",
                        "20240113-00:00:00",
                        "1 day",
                        "11 D",
                        "1",
                        "TRADES",
                        "1",
                        "0",
                        ""
                    ]
                );
                let mut response = vec![
                    "17".to_owned(),
                    "700".into(),
                    "20240102".into(),
                    "20240113".into(),
                    BARS.len().to_string(),
                ];
                for (date, close) in BARS {
                    response.extend([
                        date.replace('-', ""),
                        close.to_string(),
                        (close + 1.0).to_string(),
                        (close - 1.0).to_string(),
                        close.to_string(),
                        "100".into(),
                        close.to_string(),
                        "1".into(),
                    ]);
                }
                send(
                    &mut socket,
                    &response.iter().map(String::as_str).collect::<Vec<_>>(),
                )
                .unwrap();
            });
            if walk_forward {
                wfa("ibkr", port);
            } else {
                backtest("ibkr", port, false);
            }
            server.join().unwrap();
        });
    }

    fn options(port: u16) -> Options {
        serde_json::from_value(serde_json::json!({"host":"127.0.0.1","port":port,"client_id":22}))
            .unwrap()
    }

    #[test]
    fn mock_tcp_reports_refused_api_errors_and_malformed_frame() {
        let listener = listen();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let error = Client::connect(options(port)).err().unwrap();
        assert!(
            error.contains("Cannot connect to IBKR TWS/Gateway")
                && error.contains("API socket is enabled"),
            "{error}"
        );
        for (code, message, expected) in [
            (
                "162",
                "Historical data request pacing violation",
                "Reduce the historical request rate",
            ),
            ("200", "No security definition found", "Check the symbol"),
            ("", "", "Malformed IBKR frame length"),
        ] {
            let listener = listen();
            let port = listener.local_addr().unwrap().port();
            let server = std::thread::spawn(move || {
                let mut socket = accept(listener);
                hello(&mut socket, "22");
                read_frame(&mut socket).unwrap();
                if code.is_empty() {
                    socket.write_all(&u32::MAX.to_be_bytes()).unwrap();
                } else {
                    send(&mut socket, &["4", "2", "700", code, message, ""]).unwrap();
                }
            });
            let request = History {
                symbol: "QQQ",
                step: 1,
                unit: "day",
                basis: BarPriceBasisV1::SplitAdjusted,
                start: DateTime::from_timestamp(1_704_153_600, 0).unwrap(),
                end: DateTime::from_timestamp(1_705_104_000, 0).unwrap(),
            };
            let error = Client::connect(options(port))
                .unwrap()
                .history(request, &|| false)
                .err()
                .unwrap();
            assert!(error.contains(expected), "{error}");
            server.join().unwrap();
        }
    }
}
