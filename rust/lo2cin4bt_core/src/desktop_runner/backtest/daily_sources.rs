//! Versioned raw daily providers for offline research. A candle index is
//! a decision input only. It has no executable volume or account position.
use super::*;
use crate::engine_runtime::yield_proxy::{Point, Rate};
use crate::exchange_calendar::parse_strict_iso_date;
use chrono::DateTime;

type Bars = BTreeMap<String, [f64; 5]>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sources {
    version: u32,
    availability: String,
    series: BTreeMap<String, Daily>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Daily {
    SpotKlines {
        files: Vec<Input>,
    },
    IndexCandles {
        files: Vec<Input>,
    },
    AdjustedStock {
        source: Input,
        reader: String,
        operation: String,
    },
    SimpleYield {
        source: Input,
        field: String,
        history_start: String,
        lag_sessions: usize,
        initial_level: f64,
        day_count: String,
        missing: String,
    },
}

fn candles(
    root: &Path,
    files: &[Input],
    index: bool,
    start: &str,
    end: &str,
) -> Result<Bars, String> {
    if files.is_empty() || files.len() > 64 {
        return Err("expected 1..=64 pinned daily files".into());
    }
    let mut out = Bars::new();
    for file in files {
        let v: Value =
            serde_json::from_slice(&pinned(root, file, "json")?).map_err(|e| e.to_string())?;
        let rows = if index {
            if v["testnet"] != false
                || !v["result"]["continuation"].is_null()
                || !v["error"].is_null()
            {
                return Err("incomplete or testnet index response".into());
            }
            &v["result"]["data"]
        } else {
            &v
        };
        for row in rows.as_array().ok_or("invalid candle response")? {
            let ms = row[0].as_i64().ok_or("invalid open time")?;
            let day = DateTime::from_timestamp_millis(ms)
                .ok_or("invalid day")?
                .date_naive()
                .to_string();
            if ms.rem_euclid(86_400_000) != 0
                || (!index && row[6].as_i64() != ms.checked_add(86_399_999))
            {
                return Err("expected a complete UTC candle".into());
            }
            if day.as_str() < start || day.as_str() >= end {
                continue;
            }
            let number = |i: usize| -> Result<f64, String> {
                if index {
                    row[i].as_f64().ok_or("invalid index price".into())
                } else {
                    row[i]
                        .as_str()
                        .and_then(|s| s.parse().ok())
                        .ok_or("invalid spot quote".into())
                }
            };
            let bar = [
                number(1)?,
                number(2)?,
                number(3)?,
                number(4)?,
                if index { 0. } else { number(5)? },
            ];
            if !bar[..4].iter().all(|v| v.is_finite() && *v > 0.)
                || !bar[4].is_finite()
                || bar[4] < 0.
                || bar[1] < bar[0].max(bar[3])
                || bar[2] > bar[0].min(bar[3])
                || out.insert(day.clone(), bar).is_some()
            {
                return Err(format!("invalid or duplicate UTC candle {day}"));
            }
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn simple_yield(
    root: &Path,
    source: &Input,
    field: &str,
    cal: StaticCalendarId,
    history: &str,
    start: &str,
    end: &str,
    lag: usize,
    initial: f64,
    trace: &mut Vec<Value>,
) -> Result<Bars, String> {
    let data = pinned(root, source, "csv")?;
    let mut csv = csv::Reader::from_reader(&data[..]);
    let headers = csv.headers().map_err(|e| e.to_string())?;
    if headers.iter().ne(["observation_date", field]) {
        return Err("unexpected yield CSV columns".into());
    }
    let mut rates = BTreeMap::new();
    for record in csv.records() {
        let r = record.map_err(|e| e.to_string())?;
        let d = parse_strict_iso_date(&r[0]).map_err(|e| e.to_string())?;
        let rate = match &r[1] {
            "" | "." => None,
            value => Some(
                value
                    .parse::<f64>()
                    .ok()
                    .filter(|n| n.is_finite())
                    .ok_or("invalid yield")?,
            ),
        };
        if rates.insert(d, rate).is_some() {
            return Err("ambiguous unversioned observation".into());
        }
    }
    let grid = static_sessions_in_range(
        cal,
        parse_strict_iso_date(history).map_err(|e| e.to_string())?,
        parse_strict_iso_date(end)
            .map_err(|e| e.to_string())?
            .pred_opt()
            .ok_or("invalid window")?,
    )
    .map_err(|e| e.to_string())?;
    if lag == 0 || lag >= grid.len() || grid[lag].session_label.as_str() > start {
        return Err("insufficient yield history".into());
    }
    let mut point = Point::start(grid[lag - 1].date, initial)?;
    let mut bars = Bars::new();
    for (s, sample) in grid.iter().skip(lag).zip(&grid) {
        let (date, percent) = rates
            .range(..=sample.date)
            .rev()
            .find_map(|(d, v)| v.map(|x| (*d, x)))
            .ok_or("no trailing yield sample")?;
        let cutoff = sample
            .open_utc
            .timestamp_nanos_opt()
            .ok_or("invalid sample clock")?;
        let observed = date
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_nanos_opt()
            .ok_or("invalid observation")?;
        let id = date.to_string();
        point = point.next(
            s.date,
            s.open_utc.timestamp_nanos_opt().ok_or("invalid opening")?,
            Rate {
                row_id: &id,
                observed_ns: observed,
                eligible_ns: cutoff,
                sample_cutoff_ns: cutoff,
                percent,
            },
        )?;
        if s.session_label.as_str() < start {
            continue;
        }
        bars.insert(
            s.session_label.clone(),
            [point.open, point.open, point.close, point.close, 0.],
        );
        trace.push(json!({"session":s.session_label,"observation":date.to_string(),"sample":sample.session_label,
            "assumed_eligible_ns":cutoff,"days":point.days,"percent":percent,"price":point.close,"publication_proven":false}));
    }
    Ok(bars)
}

pub(super) fn materialize(
    spec: &Value,
    root: &Path,
    calendar: StaticCalendarId,
    symbols: &[String],
    start: &str,
    end: &str,
    snapshot: &Path,
) -> Result<Vec<Bars>, String> {
    let input: Sources = serde_json::from_value(spec.clone()).map_err(|e| e.to_string())?;
    if input.version != 1
        || input.availability != "research_assumption"
        || symbols.len() != input.series.len()
        || symbols.is_empty()
        || symbols.len() > 64
    {
        return Err("expected one daily research series per symbol".into());
    }
    let mut result = Vec::new();
    let mut evidence = BTreeMap::new();
    for symbol in symbols {
        let rows = match input.series.get(symbol).ok_or("missing daily series")? {
            Daily::SpotKlines { files } if calendar == StaticCalendarId::Crypto247 => {
                candles(root, files, false, start, end)?
            }
            Daily::IndexCandles { files } if calendar == StaticCalendarId::Crypto247 => {
                candles(root, files, true, start, end)?
            }
            Daily::AdjustedStock {
                source,
                reader,
                operation,
            } if operation == "multiply_ratio" => load(root, source, reader, start, end, true)?,
            Daily::SimpleYield {
                source,
                field,
                history_start,
                lag_sessions,
                initial_level,
                day_count,
                missing,
            } if day_count == "act_360" && missing == "forward_fill" => {
                let mut trace = vec![];
                let rows = simple_yield(
                    root,
                    source,
                    field,
                    calendar.clone(),
                    history_start,
                    start,
                    end,
                    *lag_sessions,
                    *initial_level,
                    &mut trace,
                )?;
                evidence.insert(symbol, trace);
                rows
            }
            _ => return Err("inconsistent calendar, price operation or yield convention".into()),
        };
        result.push(rows);
    }
    if !evidence.is_empty() {
        fs::File::create_new(snapshot.join("yield_observations.json"))
            .map_err(|e| e.to_string())?
            .write_all(&serde_json::to_vec(&evidence).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    }
    Ok(result)
}
