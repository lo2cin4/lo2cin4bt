use super::{io, Rows, SavedSource};
use crate::composition::{
    closed_trades_from_ledger, AttributionCycle, NavObservation, SamplingPeriod, SourceAttribution,
    SourcePnl, StrategySource,
};
use crate::trade_ledger::LedgerTableView;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub(super) const ROLES: [&str; 7] = [
    "execution_equity_curve",
    "execution_rows",
    "session_windows",
    "asset_trade_ledger",
    "asset_fill_ledger",
    "asset_ledger_summary",
    "asset_pnl_ledger",
];

#[derive(Clone)]
pub(super) struct Bar {
    pub(super) event: i64,
    pub(super) available: i64,
    pub(super) open: i64,
    pub(super) session: String,
}

pub(super) fn utc(text: &str) -> Result<i64, String> {
    chrono::DateTime::parse_from_rfc3339(text)
        .map(|v| v.timestamp_millis())
        .map_err(|_| "source time must have an explicit UTC offset".into())
}

pub(super) fn market_clock(
    d: &SavedSource,
    rows: &Rows,
    sessions: &Rows,
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<Bar>, String> {
    if d.symbols.is_empty()
        || d.symbols.len() > 128
        || d.period_seconds == 0
        || d.period_seconds > 86400
        || (d.daily && d.period_seconds != 86400)
    {
        return Err("invalid saved source sampling declaration".into());
    }
    let symbols: BTreeSet<_> = d.symbols.iter().map(String::as_str).collect();
    if symbols.len() != d.symbols.len() {
        return Err("duplicate source symbols".into());
    }
    let mut windows = BTreeMap::new();
    let mut previous_close = None;
    let mut previous_label: Option<String> = None;
    for row in sessions {
        if cancelled() {
            return Err("composition cancelled".into());
        }
        let label = io::text(row, "session_label")?.to_owned();
        let open = io::millis(row, "open_timestamp")?;
        let close = io::millis(row, "close_timestamp")?;
        if io::text(row, "calendar_id")? != d.calendar_id
            || open >= close
            || previous_label.as_ref().is_some_and(|p| label <= *p)
            || previous_close.is_some_and(|p| open < p)
            || windows.insert(label.clone(), (open, close)).is_some()
        {
            return Err("invalid or unordered official session windows".into());
        }
        previous_close = Some(close);
        previous_label = Some(label);
    }
    let mut grouped: BTreeMap<i64, (Bar, BTreeSet<String>)> = BTreeMap::new();
    let step = i64::from(d.period_seconds) * 1000;
    let mut last_per_asset = BTreeMap::new();
    for row in rows {
        if cancelled() {
            return Err("composition cancelled".into());
        }
        let event = io::millis(row, "event_timestamp")?;
        let available = io::millis(row, "available_timestamp")?;
        let label = io::text(row, "session_label")?;
        let symbol = io::text(row, "symbol")?;
        let &(start, end) = windows
            .get(label)
            .ok_or("market row has no official session")?;
        let open = if d.daily {
            start
        } else {
            event.checked_sub(step).ok_or("time overflow")?
        };
        if io::text(row, "execution_stream_id")? != d.execution_stream_id
            || !symbols.contains(symbol)
            || open < start
            || event > end
            || available < event
            || (d.daily && event != end)
            || (!d.daily && (event - start) % step != 0)
            || last_per_asset
                .insert(symbol.to_owned(), event)
                .is_some_and(|p| event <= p)
        {
            return Err(format!("invalid execution time, symbol or ordering evidence for {symbol} on {label}"));
        }
        let (bar, seen) = grouped.entry(event).or_insert_with(|| {
            (
                Bar {
                    event,
                    available,
                    open,
                    session: label.into(),
                },
                BTreeSet::new(),
            )
        });
        if bar.available != available || bar.session != label || !seen.insert(symbol.to_owned()) {
            return Err("duplicate/inconsistent cross-asset execution time".into());
        }
    }
    if grouped.len() < 2 {
        return Err("too few saved execution observations".into());
    }
    let first = *grouped.first_key_value().unwrap().0;
    let last = *grouped.last_key_value().unwrap().0;
    // Verify every expected close inside the effective source range. A missing
    // scheduled bar cannot be disguised as a calendar closure or stale NAV carry.
    let mut expected = Vec::new();
    for &(open, close) in windows.values() {
        if close < first || open >= last {
            continue;
        }
        let mut time = if d.daily {
            close
        } else {
            open.checked_add(step).ok_or("time overflow")?
        };
        if !d.daily && time < first {
            let distance = first.checked_sub(time).ok_or("time overflow")?;
            time = time
                .checked_add(
                    ((distance - 1) / step + 1)
                        .checked_mul(step)
                        .ok_or("time overflow")?,
                )
                .ok_or("time overflow")?;
        }
        while time <= close.min(last) {
            if cancelled() {
                return Err("composition cancelled".into());
            }
            if expected.len() >= crate::composition::MAX_SOURCE_POINTS {
                return Err("source clock exceeds resource budget".into());
            }
            if (first..=last).contains(&time) {
                expected.push(time);
            }
            if d.daily {
                break;
            }
            time = time.checked_add(step).ok_or("time overflow")?;
        }
    }
    if expected.len() != grouped.len() || expected.iter().ne(grouped.keys()) {
        if let Some(time) = expected.iter().find(|t| !grouped.contains_key(*t)) {
            let session = windows.iter()
                .find(|(_, (open, close))| open < time && time <= close)
                .map(|(label, _)| label.as_str())
                .unwrap_or("unknown session");
            return Err(format!(
                "missing scheduled execution bar for {} on {session} at {time}; cannot extend NAV coverage",
                d.symbols.join(",")
            ));
        }
        return Err("missing scheduled execution bar; cannot extend NAV coverage".into());
    }
    let mut previous_available = None;
    grouped
        .into_values()
        .map(|(bar, seen)| {
            if seen.iter().map(String::as_str).collect::<BTreeSet<_>>() != symbols
                || previous_available.is_some_and(|t| bar.available <= t)
            {
                return Err(format!("incomplete market symbols or unordered availability on {}", bar.session));
            }
            previous_available = Some(bar.available);
            Ok(bar)
        })
        .collect()
}

pub(super) fn load(
    root: &Path,
    d: &SavedSource,
    budget: &mut io::ReadBudget,
    cancelled: &dyn Fn() -> bool,
) -> Result<StrategySource, String> {
    if d.cash.is_some() && d.perpetual.is_some() {return Err("source cannot have multiple native formats".into());}
    if d.cash.is_some() {return super::cash::load(root,d,budget,cancelled);}
    if d.perpetual.is_some() {return super::perpetual::load(root,d,budget,cancelled);}
    if d.tables.keys().map(String::as_str).collect::<BTreeSet<_>>() != BTreeSet::from(ROLES) {
        return Err("composition requires complete NAV, market time and asset ledger roles".into());
    }
    let prefix = format!("run_snapshots/{}/", d.identity.run_id);
    let mut tables = BTreeMap::new();
    for (role, reference) in &d.tables {
        if !reference
            .relative_path
            .replace('\\', "/")
            .starts_with(&prefix)
        {
            return Err("source table belongs to another run".into());
        }
        let candidate = if role == "execution_rows" || role == "session_windows" {
            None
        } else {
            Some(d.identity.candidate_id.as_str())
        };
        tables.insert(
            role.as_str(),
            io::read(root, reference, candidate, budget, cancelled)?,
        );
    }
    let bars = market_clock(
        d,
        &tables["execution_rows"],
        &tables["session_windows"],
        cancelled,
    )?;
    let by_event: BTreeMap<_, _> = bars.iter().enumerate().map(|(i, b)| (b.event, i)).collect();
    let by_session: BTreeMap<_, _> = bars
        .iter()
        .enumerate()
        .map(|(i, b)| (b.session.as_str(), i))
        .collect();
    let key_index = |key: &str| -> Result<usize, String> {
        if let Ok(time) = utc(key) {
            by_event
                .get(&time)
                .copied()
                .ok_or_else(|| "NAV/ledger event is absent from source clock".into())
        } else if d.daily {
            by_session
                .get(key)
                .copied()
                .ok_or_else(|| "unknown source session key".into())
        } else {
            Err("intraday event cannot use a date-only label".into())
        }
    };
    let curve = &tables["execution_equity_curve"];
    if curve.len() > bars.len() {
        return Err("NAV exceeds the complete execution clock".into());
    }
    let mut observations = Vec::with_capacity(bars.len());
    for (i, bar) in bars.iter().enumerate() {
        if cancelled() {
            return Err("composition cancelled".into());
        }
        let row = curve.get(i).ok_or_else(|| format!("missing NAV for {}", bar.session))?;
        let key = io::text(row, "Time")?;
        if key_index(key) != Ok(i) {
            return Err(format!("expected NAV for {}, found {key}", bar.session));
        }
        if io::text(row, "Observation_basis")? != "post_execution_drifted_weights.v1" {
            return Err("NAV requires explicit post-execution actual weight evidence".into());
        }
        let asset_weights: BTreeMap<String, f64> = d
            .symbols
            .iter()
            .map(|symbol| {
                Ok((
                    symbol.clone(),
                    io::number(row, &format!("Actual_weight_{symbol}"))?,
                ))
            })
            .collect::<Result<_, String>>()?;
        let long = asset_weights.values().filter(|w| **w > 0.0).sum();
        let short = -asset_weights.values().filter(|w| **w < 0.0).sum::<f64>();
        observations.push(NavObservation {
            time_ms: bars[i].available,
            valid_until_ms: if i + 1 < bars.len() {
                bars[i + 1].available - 1
            } else {
                bars[i].available
            },
            nav: io::number(row, "Equity_value")?,
            long_exposure: Some(long),
            short_exposure: Some(short),
            cash_weight: Some(io::number(row, "Actual_cash_weight")?),
            receivable_weight: None,
                position_value_weight: None, valuation_basis: crate::composition::PositionValuationBasis::MarketValue,
            asset_weights: Some(asset_weights),
        });
    }
    let ledger = LedgerTableView {
        cycles: &tables["asset_trade_ledger"],
        fills: &tables["asset_fill_ledger"],
        summary: &tables["asset_ledger_summary"],
        pnl: Some(&tables["asset_pnl_ledger"]),
    };
    let resolve = |key: &str, phase: &str| {
        let bar = &bars[key_index(key)?];
        match phase {
            "open" => Ok(bar.open),
            // The checkpoint accounting kernel's "rebalance" is explicitly
            // post-return execution at that checkpoint's valuation close.
            "close" | "rebalance" => Ok(bar.event),
            _ => Err("unknown ledger execution phase".into()),
        }
    };
    let trades = closed_trades_from_ledger(&d.identity.candidate_id, ledger, &resolve)
        .map_err(|e| e.to_string())?;
    crate::trade_ledger::validate_valuation_pnl(ledger, curve).map_err(|e| e.to_string())?;
    let cycles = ledger
        .cycles
        .iter()
        .map(|row| {
            Ok(AttributionCycle {
                trade_id: io::text(row, "Trade_id")?.into(),
                asset: io::text(row, "Asset")?.into(),
                side: io::text(row, "Side")?.into(),
                entry_time_ms: resolve(
                    io::text(row, "Entry_time")?,
                    io::text(row, "Entry_phase")?,
                )?,
                exit_time_ms: if io::text(row, "Status")? == "closed" {
                    Some(resolve(
                        io::text(row, "Exit_time")?,
                        io::text(row, "Exit_phase")?,
                    )?)
                } else {
                    None
                },
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let cycle_ids: BTreeMap<_, _> = cycles
        .iter()
        .enumerate()
        .map(|(i, c)| (c.trade_id.as_str(), i))
        .collect();
    let flows = tables["asset_pnl_ledger"]
        .iter()
        .map(|row| {
            Ok(SourcePnl {
                observation_index: io::number(row, "Observation_index")? as usize,
                cycle_index: cycle_ids[io::text(row, "Trade_id")?],
                gross_pnl: io::number(row, "Gross_pnl")?,
                trade_cost: io::number(row, "Trade_cost")?,
                borrow_cost: io::number(row, "Borrow_cost")?,
                funding_pnl: 0.0,
                entry_notional: io::number(row, "Entry_notional")?,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let summary = &tables["asset_ledger_summary"][0];
    let end = observations.last().unwrap().nav;
    if (io::number(summary, "End_equity")? - end).abs() > 1e-9 * end.abs().max(1.0) {
        return Err("asset ledger and NAV ending capital disagree".into());
    }
    Ok(StrategySource {
        identity: d.identity.clone(),
        weight_bps: d.weight_bps,
        period: SamplingPeriod::Fixed {
            seconds: d.period_seconds,
        },
        valuation_currency: d.valuation_currency.clone(),
        cash_flow_adjusted: true,
        observations,
        closed_asset_trades: Some(trades),
        attribution: Some(SourceAttribution {
            starting_nav: io::number(summary, "Start_equity")?,
            cycles,
            flows,
            account_income: Vec::new(),
        }),
    })
}
