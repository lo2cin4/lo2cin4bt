//! Availability of observations used by daily decision fields.
use crate::arrow_table::ArrowTable;
use super::{ComputedFieldSpec, StoredField};
use crate::calendar_schedule::Period;
use crate::exchange_calendar::{parse_strict_iso_date, ExchangeCalendar};
use std::collections::BTreeMap;

pub(crate) fn decision_clocks(
    timeline: &ArrowTable,
    symbols: &[String],
    labels: &[String],
    specs: &[ComputedFieldSpec],
    fields: &BTreeMap<String, StoredField>,
    calendars: &[ExchangeCalendar],
) -> Result<BTreeMap<String, Vec<Option<i64>>>, String> {
    let cols = symbols.len();
    let sealed = symbols
        .iter()
        .map(|symbol| {
            timeline
                .column(&format!("available_ns:{symbol}"))
                .ok()
                .and_then(|c| c.i64().ok())
        })
        .collect::<Vec<_>>();
    let mut raw = Vec::with_capacity(cols * labels.len());
    let sessions = timeline
        .column("session_label")
        .ok()
        .and_then(|c| c.str().ok());
    for (row, label) in labels.iter().enumerate() {
        let aligned = sessions.and_then(|s| s.get(row)) == Some(label.as_str());
        raw.extend(
            sealed
                .iter()
                .map(|col| col.and_then(|c| c.get(row)).filter(|_| aligned)),
        );
    }
    let mut clocks = BTreeMap::new();
    for key in ["open", "high", "low", "close", "volume"] {
        if fields.contains_key(key) {
            clocks.insert(key.to_owned(), raw.clone());
        }
    }
    derived_clocks(clocks, labels, specs, fields, cols, Some(calendars))
}

pub(crate) fn derived_clocks(
    mut clocks: BTreeMap<String,Vec<Option<i64>>>, labels: &[String], specs: &[ComputedFieldSpec],
    fields: &BTreeMap<String,StoredField>, cols: usize, calendars: Option<&[ExchangeCalendar]>,
) -> Result<BTreeMap<String,Vec<Option<i64>>>,String> {
    if calendars.is_some_and(|c| c.len() != cols) { return Err("clock calendar width differs from field width".into()); }
    let dates = labels
        .iter()
        .map(|s| parse_strict_iso_date(s))
        .collect::<Result<Vec<_>, _>>()?;
    for spec in specs {
        if super::cross_asset::is_cross_asset(&spec.op) {
            let (a, b) = spec.cross_asset.columns(cols)?;
            let source = clocks.get(spec.cross_asset.source()).ok_or("missing cross-asset input clock")?;
            let name = spec.name.trim().to_lowercase();
            let values = fields.get(&name).ok_or("missing cross-asset field")?.as_slice();
            if values.len() != cols * dates.len() || source.len() != values.len() {
                return Err("cross-asset clock shape mismatch".into());
            }
            let mut result = Vec::with_capacity(values.len());
            for (row, times) in source.chunks_exact(cols).enumerate() {
                let ready = times[a].zip(times[b]).map(|(l, r)| l.max(r))
                    .filter(|_| values[row * cols].is_finite());
                result.extend(std::iter::repeat_n(ready, cols));
            }
            clocks.insert(name, result);
            continue;
        }
        if spec.op == "indicator.formula" {
            let inputs = spec.formula_inputs().map_err(|error| error.to_string())?;
            let values = fields.get(&spec.name.to_ascii_lowercase()).ok_or("Missing formula field")?;
            // A formula can depend on any observation in its causal prefix.
            // Carry the latest known input clock and fail closed for untimed finite observations.
            let mut latest = vec![Some(i64::MIN); cols];
            let mut result = Vec::with_capacity(values.as_slice().len());
            for (index, value) in values.as_slice().iter().enumerate() {
                let clock = &mut latest[index % cols];
                for input in &inputs {
                    if fields[*input].as_slice()[index].is_finite() {
                        *clock = clock.zip(clocks.get(*input).and_then(|c| c[index]))
                            .map(|(previous, observed)| previous.max(observed));
                    }
                }
                result.push(clock.filter(|_| value.is_finite()));
            }
            clocks.insert(spec.name.clone(), result);
            continue;
        }
        let mut result = vec![None; cols * dates.len()];
        let mut month_ends = vec![Vec::new(); cols];
        for (row, date) in dates.iter().enumerate() {
            for col in 0..cols {
                let calendar = calendars.map(|items| &items[col]);
                let index = row * cols + col;
                if spec.op == "indicator.calendar_return"
                    && calendar.is_some_and(|cal| cal.is_month_end_trading_day(*date))
                {
                    month_ends[col].push(row);
                }
                let get = |key: Option<&str>, r: usize, c: usize| -> Option<i64> {
                    clocks.get(key?)?.get(r * cols + c).copied().flatten()
                };
                let src = |r| get(spec.source.as_deref(), r, col);
                let n = spec.period.unwrap_or(1);
                result[index] = (|| {
                    let both = |a: Option<i64>, b: Option<i64>| Some(a?.max(b?));
                    let span = |start: usize| {
                        (start..=row).try_fold(i64::MIN, |m, r| Some(m.max(src(r)?)))
                    };
                    match spec.op.as_str() {
                        "return.period_to_date" => {
                            let calendar = calendar?;
                            let period = match spec.sampling.as_deref()? {
                                "month" => Period::Month,
                                "quarter" => Period::Quarter,
                                "year" => Period::Year,
                                _ => return None,
                            };
                            let day = calendar.previous_session(period.start(*date))?;
                            both(src(row), src(dates.binary_search(&day).ok()?))
                        }
                        "indicator.momentum" => both(src(row), src(row.checked_sub(n)?)),
                        "transform.lag" => src(row.checked_sub(n)?),
                        "indicator.volatility" => span(row.checked_sub(n)?),
                        "indicator.rsi" if n > 1 && spec.smoothing.as_deref() == Some("wilder") => {
                            let values = fields.get(&spec.name)?.as_slice();
                            if !values[index].is_finite() { return None; }
                            if row > 0 && values[index - cols].is_finite() {
                                both(result[index - cols], src(row))
                            } else {
                                span(row.checked_sub(n)?)
                            }
                        }
                        "indicator.rsi" => span(row.checked_sub(n)?),
                        "indicator.ema" | "indicator.macd" => {
                            if row == 0 {
                                src(row)
                            } else {
                                both(result[index - cols], src(row))
                            }
                        }
                        "indicator.calendar_return" => {
                            let ends = &month_ends[col];
                            let last = ends.len().checked_sub(1)?;
                            both(
                                src(ends[last.checked_sub(spec.start_lag?)?]),
                                src(ends[last.checked_sub(spec.end_lag?)?]),
                            )
                        }
                        "indicator.atr" => {
                            let tr = |r: usize| {
                                let hl = both(
                                    get(spec.high_source.as_deref(), r, col),
                                    get(spec.low_source.as_deref(), r, col),
                                );
                                if r == 0 {
                                    hl
                                } else {
                                    both(hl, get(spec.close_source.as_deref(), r - 1, col))
                                }
                            };
                            match spec.method.as_deref()? {
                                "simple" | "sma" | "rolling" => ((row + 1).checked_sub(n)?..=row)
                                    .try_fold(i64::MIN, |m, r| Some(m.max(tr(r)?))),
                                "ema" | "wilder" | "rma" => {
                                    if row == 0 {
                                        tr(row)
                                    } else {
                                        both(result[index - cols], tr(row))
                                    }
                                }
                                _ => None,
                            }
                        }
                        "transform.fill_missing" => src(row),
                        "transform.where" => {
                            let val = |key: Option<&str>| {
                                fields.get(key?)?.as_slice().get(index).copied()
                            };
                            let left = val(spec.source.as_deref())?;
                            let right = val(spec.right_source.as_deref()).or(spec.value)?;
                            let predicate = match spec.condition.as_deref()? {
                                "gt" => left > right,
                                "ge" => left >= right,
                                "lt" => left < right,
                                "le" => left <= right,
                                "eq" => left == right,
                                "ne" => left != right,
                                _ => return None,
                            };
                            let mut clock = src(row)?;
                            if let Some(key) = spec.right_source.as_deref() {
                                clock = clock.max(get(Some(key), row, col)?);
                            }
                            let branch = if predicate {
                                &spec.true_source
                            } else {
                                &spec.false_source
                            };
                            if let Some(key) = branch {
                                clock = clock.max(get(Some(key), row, col)?);
                            }
                            Some(clock)
                        }
                        "indicator.sma"
                        | "indicator.percentile"
                        | "indicator.zscore"
                        | "indicator.bollinger"
                        | "rolling.min"
                        | "rolling.max"
                        | "rolling.sum"
                        | "rolling.median" => span((row + 1).checked_sub(n)?),
                        "rolling.correlation" => {
                            ((row + 1).checked_sub(n)?..=row).try_fold(i64::MIN, |m, r| {
                                Some(
                                    m.max(src(r)?)
                                        .max(get(spec.right_source.as_deref(), r, col)?),
                                )
                            })
                        }
                        op if op.starts_with("math.") => match spec.right_source.as_deref() {
                            Some(right) => both(src(row), get(Some(right), row, col)),
                            None => src(row),
                        },
                        op if op.starts_with("cross_section.") => (0..cols)
                            .try_fold(i64::MIN, |m, c| {
                                Some(m.max(get(spec.source.as_deref(), row, c)?))
                            }),
                        _ => None,
                    }
                })();
            }
        }
        clocks.insert(spec.name.clone(), result);
    }
    Ok(clocks)
}
