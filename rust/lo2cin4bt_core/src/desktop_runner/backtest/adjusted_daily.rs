//! Import provider-adjusted OHLCV from hash-pinned per-symbol daily files.
//! These quotes are an assumption for research, not proof of original publication.
use super::{static_sessions_in_range, StaticCalendarId, OHLCV};
use crate::desktop_runner::selected_replay::fenced;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, io::Write, path::Path};

#[path = "daily_sources.rs"]
mod daily_sources;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    version: u32,
    reader: String,
    availability: String,
    files: BTreeMap<String, Input>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    file: String,
    sha256: String,
}

fn decimal(raw: &str, mode: &str) -> Result<f64, String> {
    let v = match mode {
        "nearest" => raw.parse::<f64>().map_err(|_| "invalid quote")?,
        "decimal_accumulator_v1" => {
            let (whole, frac) = raw.split_once('.').unwrap_or((raw, ""));
            if whole.is_empty()
                || whole.len() > 17
                || frac.len() > 18
                || !whole
                    .bytes()
                    .chain(frac.bytes())
                    .all(|d| d.is_ascii_digit())
            {
                return Err("invalid decimal price".into());
            }
            let frac = &frac[..frac.len().min(17 - whole.len())];
            let mut value = 0.;
            for d in whole.bytes().chain(frac.bytes()) {
                value = value * 10. + f64::from(d - b'0');
            }
            value / 10u64.pow(frac.len() as u32) as f64
        }
        _ => return Err("unknown data.adjusted_daily.reader".into()),
    };
    if v.is_finite() && v > 0. {
        Ok(v)
    } else {
        Err("nonpositive or nonfinite price".into())
    }
}
fn checked_path<'a>(file: &'a str, extension: &str) -> Result<&'a Path, String> {
    let path = Path::new(file);
    if !path.starts_with("workspace/datasets")
        || file.contains(':')
        || path.extension().and_then(|v| v.to_str()) != Some(extension)
        || !path
            .components()
            .all(|p| matches!(p, std::path::Component::Normal(_)))
    {
        return Err(format!(
            "Expected a {extension} file below workspace/datasets"
        ));
    }
    Ok(path)
}
fn pinned(root: &Path, input: &Input, extension: &str) -> Result<Vec<u8>, String> {
    let path = fenced(root, checked_path(&input.file, extension)?)?;
    let mut buf = Vec::new();
    use std::io::Read;
    let limit = 32 * 1024 * 1024;
    fs::File::open(&path)
        .map_err(|e| format!("{}: {e}", input.file))?
        .take(limit + 1)
        .read_to_end(&mut buf)
        .map_err(|e| e.to_string())?;
    if buf.len() as u64 > limit || format!("{:x}", Sha256::digest(&buf)) != input.sha256 {
        return Err(format!(
            "{}: daily file size or SHA-256 mismatch",
            input.file
        ));
    }
    Ok(buf)
}

fn load(
    root: &Path,
    input: &Input,
    mode: &str,
    start: &str,
    end: &str,
    multiply_ratio: bool,
) -> Result<BTreeMap<String, [f64; 5]>, String> {
    let buf = pinned(root, input, "csv")?;
    let mut csv = csv::Reader::from_reader(&buf[..]);
    let headers = csv.headers().map_err(|e| e.to_string())?;
    let index = |key: &str| -> Result<usize, String> {
        let ids = headers
            .iter()
            .enumerate()
            .filter_map(|(i, s)| (s == key).then_some(i))
            .collect::<Vec<_>>();
        match ids.as_slice() {
            [i] => Ok(*i),
            _ => Err(format!("expected one CSV column {key}")),
        }
    };
    let (date, op, hi, lo, cl, ad, vol) = (
        index("Date")?,
        index("Open")?,
        index("High")?,
        index("Low")?,
        index("Close")?,
        index("Adj Close")?,
        index("Volume")?,
    );
    let mut data = BTreeMap::new();
    for row in csv.records() {
        let r = row.map_err(|e| e.to_string())?;
        let day = &r[date];
        crate::exchange_calendar::parse_strict_iso_date(day).map_err(|e| e.to_string())?;
        if day < start || day >= end {
            continue;
        }
        let raw = decimal(&r[cl], mode)?;
        let adj = decimal(&r[ad], mode)?;
        let price = |i: usize| -> Result<f64, String> {
            let p = decimal(&r[i], mode)?;
            Ok(if multiply_ratio {
                p * (adj / raw)
            } else {
                p * adj / raw
            })
        };
        let volume = r[vol].parse::<u64>().map_err(|_| "invalid daily volume")?;
        let fields = [price(op)?, price(hi)?, price(lo)?, adj, volume as f64];
        if volume > 1 << 53
            || !fields[..4].iter().all(|p| p.is_finite() && *p > 0.)
            || fields[1] < fields[2]
            || data.insert(day.to_owned(), fields).is_some()
        {
            return Err(format!("invalid or duplicate daily bar {day}"));
        }
    }
    Ok(data)
}

pub(super) fn materialize(
    payload: &mut Value,
    source: &Value,
    snapshot: &Path,
) -> Result<(), String> {
    let symbols: Vec<String> =
        serde_json::from_value(source["symbols"].clone()).map_err(|e| e.to_string())?;
    let root = Path::new(
        payload["dataset_root"]
            .as_str()
            .ok_or("missing dataset_root")?,
    );
    let start = source["start"].as_str().ok_or("missing start")?;
    let end = source["end"].as_str().ok_or("missing end")?;
    let cal = StaticCalendarId::parse_strict(source["calendar"].as_str().ok_or("calendar")?)
        .map_err(|e| e.to_string())?;
    let last = crate::exchange_calendar::parse_strict_iso_date(end)
        .map_err(|e| e.to_string())?
        .pred_opt()
        .ok_or("invalid end")?;
    let sessions = static_sessions_in_range(
        cal.clone(),
        crate::exchange_calendar::parse_strict_iso_date(start).map_err(|e| e.to_string())?,
        last,
    )
    .map_err(|e| e.to_string())?;
    let data = if source["daily_inputs"] == true {
        daily_sources::materialize(&source["spec"], root, cal, &symbols, start, end, snapshot)?
    } else {
        let args: Spec = serde_json::from_value(source["spec"].clone())
            .map_err(|e| format!("data.adjusted_daily: {e}"))?;
        if args.version != 1
            || args.availability != "assumed_close"
            || args.files.len() != symbols.len()
            || symbols.is_empty()
            || symbols.len() > 64
            || !symbols.iter().all(|s| args.files.contains_key(s))
        {
            return Err(
                "data.adjusted_daily v1 requires one pinned file per symbol and assumed_close"
                    .into(),
            );
        }
        symbols
            .iter()
            .map(|s| load(root, &args.files[s], &args.reader, start, end, false))
            .collect::<Result<Vec<_>, _>>()?
    };
    for (symbol, rows) in symbols.iter().zip(&data) {
        for session in &sessions {
            if !rows.contains_key(&session.session_label) {
                return Err(format!(
                    "missing {symbol} session {}",
                    session.session_label
                ));
            }
        }
        if rows.len() != sessions.len() {
            return Err(format!("extra non-session bar for {symbol}"));
        }
    }
    let err = |e: std::io::Error| e.to_string();
    for (idx, field) in OHLCV.iter().enumerate() {
        let path = snapshot.join(format!("adjusted_{field}.csv"));
        let mut csv = csv::Writer::from_writer(fs::File::create_new(&path).map_err(err)?);
        csv.write_record(std::iter::once("Time").chain(symbols.iter().map(String::as_str)))
            .map_err(|e| e.to_string())?;
        for session in &sessions {
            let day = &session.session_label;
            csv.write_record(
                std::iter::once(day.clone()).chain(data.iter().map(|m| m[day][idx].to_string())),
            )
            .map_err(|e| e.to_string())?;
        }
        csv.flush().map_err(err)?;
        payload["source"]["request"]["field_paths"][*field] =
            json!({"path":path,"format":"csv","time_column":"Time"});
    }
    fs::File::create_new(snapshot.join("adjusted_daily_source.json"))
        .map_err(err)?
        .write_all(&serde_json::to_vec_pretty(source).map_err(|e| e.to_string())?)
        .map_err(err)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn daily_sources_are_fenced_and_format_specific() {
        assert!(checked_path("workspace/datasets/candles.json", "json").is_ok());
        for path in [
            "workspace/datasets/../candles.json",
            "C:/candles.json",
            "workspace/datasets/x.json:stream.json",
            "workspace/datasets/prices.csv",
        ] {
            assert!(checked_path(path, "json").is_err());
        }
    }
    #[test]
    fn declared_decimal_precision() {
        assert_eq!(
            decimal("90.94000244140625", "decimal_accumulator_v1").unwrap(),
            90.94000244140624
        );
        assert_eq!(
            decimal("0.20518511533737183", "decimal_accumulator_v1").unwrap(),
            0.2051851153373718
        );
        assert_eq!(
            decimal("90.94000244140625", "nearest").unwrap(),
            90.94000244140625
        );
        for s in ["0", "NaN", "1.2.3", "-1"] {
            assert!(decimal(s, "decimal_accumulator_v1").is_err());
        }
    }
}
