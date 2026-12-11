//! Bounded reader for Binance's public USD-M historical archives.
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::io::{Cursor, Read};

const ORIGIN: &str = "https://data.binance.vision/data/futures/um";
const MAX_ZIP: u64 = 8 * 1024 * 1024;
const MAX_CSV: u64 = 16 * 1024 * 1024;
const DAY_MS: i64 = 86_400_000;
const FUNDING_HEADER: &str = "calc_time,funding_interval_hours,last_funding_rate";
const KLINE_HEADER: &str = "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore";

#[derive(Default)]
pub(super) struct Archive {
    pub(super) origin: Option<String>,
    cached: Option<(String, Vec<(i64, Value)>)>,
}

fn fetch(client: &reqwest::blocking::Client, url: &str, limit: u64) -> Result<Vec<u8>, String> {
    let response = client.get(url).send().and_then(reqwest::blocking::Response::error_for_status)
        .map_err(|err| err.to_string())?;
    let mut bytes = Vec::new();
    response.take(limit + 1).read_to_end(&mut bytes).map_err(|err| err.to_string())?;
    if bytes.len() as u64 > limit {
        return Err("Binance archive exceeds byte limit".into());
    }
    Ok(bytes)
}

fn unpack(name: &str, compressed: Vec<u8>, checksum: &str) -> Result<String, String> {
    let mut words = checksum.split_ascii_whitespace();
    let digest = format!("{:x}", Sha256::digest(&compressed));
    if words.next() != Some(digest.as_str()) || words.next() != Some(name) || words.next().is_some() {
        return Err("Binance archive checksum or name mismatch".into());
    }
    let mut zip = zip::ZipArchive::new(Cursor::new(compressed)).map_err(|err| err.to_string())?;
    if zip.len() != 1 {
        return Err("Binance archive must contain one CSV member".into());
    }
    let member = zip.by_index(0).map_err(|err| err.to_string())?;
    if member.name() != format!("{}.csv", name.trim_end_matches(".zip")) || !member.is_file() || member.size() > MAX_CSV {
        return Err("Binance archive CSV member identity or size mismatch".into());
    }
    let mut csv = String::new();
    member.take(MAX_CSV + 1).read_to_string(&mut csv).map_err(|err| err.to_string())?;
    if csv.len() as u64 > MAX_CSV {
        return Err("Binance archive CSV exceeds byte limit".into());
    }
    Ok(csv)
}

// Binance's CSV encodes some small funding rates with an exponent. Expand
// exactly into the collector's decimal contract while preserving the lexeme.
fn funding_rate_decimal(value: &str) -> Result<String, String> {
    let Some((base, exponent)) = value.split_once(['e', 'E']) else {
        return Ok(value.into());
    };
    let invalid = || "Binance archive funding rate outside exact decimal bounds".to_string();
    let exponent = exponent.parse::<i32>().ok().filter(|e| (-18..=18).contains(e))
        .ok_or_else(invalid)?;
    let (negative, base) = base.strip_prefix('-').map_or((false, base), |s| (true, s));
    let (whole, fraction) = base.split_once('.').map_or((base, ""), |(whole, fraction)| (whole, fraction));
    if whole.is_empty() || base.ends_with('.') || whole.len() + fraction.len() > 18
        || !whole.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let digits = format!("{whole}{fraction}");
    let point = i32::try_from(whole.len()).map_err(|_| invalid())? + exponent;
    let expanded = if point <= 0 {
        format!("0.{}{digits}", "0".repeat(point.unsigned_abs() as usize))
    } else if point as usize >= digits.len() {
        format!("{digits}{}", "0".repeat(point as usize - digits.len()))
    } else {
        let (whole, fraction) = digits.split_at(point as usize);
        format!("{whole}.{fraction}")
    };
    let (whole, fraction) = expanded.split_once('.').unwrap_or((&expanded, ""));
    let whole = whole.trim_start_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    let fraction = fraction.trim_end_matches('0');
    if whole.len() > 18 || fraction.len() > 18 {
        return Err(invalid());
    }
    let sign = if negative { "-" } else { "" };
    if fraction.is_empty() {
        Ok(format!("{sign}{whole}"))
    } else {
        Ok(format!("{sign}{whole}.{fraction}"))
    }
}

fn decode(csv: &str, symbol: &str, bounds: (i64, i64), step: Option<i64>) -> Result<Vec<(i64, Value)>, String> {
    let invalid = || "Binance archive CSV shape, timestamp, or interval mismatch".to_string();
    let mut rows = Vec::new();
    let (start, end) = bounds;
    for (index, line) in csv.trim_start_matches('\u{feff}').lines().enumerate() {
        let line = line.trim_end_matches('\r');
        if index == 0 && line == if step.is_some() { KLINE_HEADER } else { FUNDING_HEADER } {
            continue;
        }
        let fields: Vec<&str> = line.split(',').collect();
        let time: i64 = fields[0].parse().map_err(|_| invalid())?;
        if time < start || time >= end || rows.last().is_some_and(|(last, _)| time <= *last) {
            return Err(invalid());
        }
        let value = if let Some(interval) = step {
            if fields.len() != 12 || time.rem_euclid(interval) != 0
                || fields[6].parse::<i64>().ok() != time.checked_add(interval - 1)
                || rows.last().is_some_and(|(last, _): &(i64, Value)| last.checked_add(interval) != Some(time))
            {
                return Err(invalid());
            }
            let mut value: Vec<Value> = fields.iter().map(|field| json!(field)).collect();
            value[0] = json!(time);
            value[6] = json!(time + interval - 1);
            value[8] = json!(fields[8].parse::<u64>().map_err(|_| invalid())?);
            Value::Array(value)
        } else {
            if fields.len() != 3 || fields[1].parse::<u32>().ok().filter(|hours| (1..=24).contains(hours)).is_none() {
                return Err(invalid());
            }
            // The public CSV has no settlement mark. The ordinary collector
            // must resolve it from the sealed mark stream, never fabricate it.
            json!({"symbol":symbol,"fundingTime":time,"fundingRate":funding_rate_decimal(fields[2])?,
                "rawFundingRate":fields[2],"markPrice":""})
        };
        rows.push((time, value));
    }
    if rows.is_empty() {
        return Err("Binance archive CSV is empty".into());
    }
    Ok(rows)
}

fn midnight(day: NaiveDate) -> i64 {
    day.and_hms_opt(0, 0, 0).expect("valid midnight").and_utc().timestamp_millis()
}

impl Archive {
    #[expect(clippy::too_many_arguments, reason = "Keep provider identity, interval, independent bounds and limit explicit at the archive boundary")]
    pub(super) fn page(&mut self, client: &reqwest::blocking::Client, kind: &str, symbol: &str,
        interval: &str, step: Option<i64>, start: i64, end: i64, limit: usize) -> Result<Value, String> {
        if !super::contract_spec::valid_symbol(symbol)
            || !matches!(kind, "klines" | "markPriceKlines" | "fundingRate")
            || step.is_some_and(|ms| !(60_000..=DAY_MS).contains(&ms) || DAY_MS % ms != 0)
            || step.is_none() != (kind == "fundingRate") {
            return Err("unsupported Binance archive request".into());
        }
        let mut page = Vec::new();
        let mut cursor = start;
        while cursor <= end && page.len() < limit {
            let date = DateTime::<Utc>::from_timestamp_millis(cursor).ok_or("Binance archive date range")?.date_naive();
            let (name, directory, first, until) = if step.is_some() {
                (format!("{symbol}-{interval}-{date}.zip"), format!("daily/{kind}/{symbol}/{interval}"),
                 midnight(date), midnight(date.succ_opt().ok_or("Binance archive day overflow")?))
            } else {
                let first = date.with_day(1).ok_or("Binance archive month")?;
                let next = first.checked_add_months(chrono::Months::new(1)).ok_or("Binance archive next month")?;
                (format!("{symbol}-fundingRate-{}.zip", first.format("%Y-%m")), format!("monthly/{kind}/{symbol}"),
                 midnight(first), midnight(next))
            };
            let origin = self.origin.as_deref().unwrap_or(ORIGIN);
            let url = format!("{origin}/{directory}/{name}");
            if self.cached.as_ref().is_none_or(|(old, _)| *old != url) {
                let zip = fetch(client, &url, MAX_ZIP)?;
                let checksum = String::from_utf8(fetch(client, &format!("{url}.CHECKSUM"), 8192)?).map_err(|err| err.to_string())?;
                let rows = decode(&unpack(&name, zip, &checksum)?, symbol, (first, until), step)?;
                self.cached = Some((url, rows));
            }
            let records = &self.cached.as_ref().expect("archive loaded").1;
            let offset = records.partition_point(|(time, _)| *time < cursor);
            page.extend(records[offset..].iter().take_while(|(time, _)| *time <= end)
                .take(limit - page.len()).map(|(_, row)| row.clone()));
            cursor = until;
        }
        Ok(Value::Array(page))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scientific_funding_rate_expands_without_rounding() {
        assert_eq!(funding_rate_decimal("6.0E-7").unwrap(), "0.0000006");
        assert_eq!(funding_rate_decimal("-2.7E-7").unwrap(), "-0.00000027");
        assert_eq!(funding_rate_decimal("1.0e+3").unwrap(), "1000");
        assert!(funding_rate_decimal("0.1e-18").is_err());
        assert!(funding_rate_decimal("1e999").is_err());
    }

    #[test]
    fn archive_rejects_gaps_wrong_close_and_duplicate_funding() {
        let row = |t, close| format!("{t},1,1,1,1,0,{close},0,0,0,0,0");
        let first = row(0, 59_999);
        assert!(decode(&format!("{first}\n{}", row(60_000, 119_999)), "BTCUSDT", (0, DAY_MS), Some(60_000)).is_ok());
        assert!(decode(&format!("{first}\n{}", row(120_000, 179_999)), "BTCUSDT", (0, DAY_MS), Some(60_000)).is_err());
        assert!(decode(&row(0, 60_000), "BTCUSDT", (0, DAY_MS), Some(60_000)).is_err());
        assert!(decode("1,8,0.001\n1,8,0.001", "BTCUSDT", (0, DAY_MS), None).is_err());
    }
}
