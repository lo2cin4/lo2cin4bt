use super::*;

#[derive(Clone, Copy)]
pub struct LedgerTableView<'a> {
    pub cycles: &'a [BTreeMap<String, Value>],
    pub fills: &'a [BTreeMap<String, Value>],
    pub summary: &'a [BTreeMap<String, Value>],
    pub pnl: Option<&'a [BTreeMap<String, Value>]>,
}

pub(super) fn number(row: &BTreeMap<String, Value>, key: &str) -> Result<f64, LedgerError> {
    row.get(key)
        .and_then(Value::as_f64)
        .filter(|n| n.is_finite())
        .ok_or_else(|| fail(format!("missing/non-finite {key}")))
}
pub(super) fn text<'a>(
    row: &'a BTreeMap<String, Value>,
    key: &str,
) -> Result<&'a str, LedgerError> {
    row.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| fail(format!("missing {key}")))
}
pub(super) fn count(row: &BTreeMap<String, Value>, key: &str) -> Result<usize, LedgerError> {
    let n = number(row, key)?;
    if n < 0.0 || n.fract() != 0.0 || n > usize::MAX as f64 {
        return Err(fail(format!("invalid count {key}")));
    }
    Ok(n as usize)
}

/// Re-run at publication/read boundaries. The presence of a summary is the
/// capability proof, including a validated zero-trade result. All three roles
/// are mandatory together; an absent old ledger is never interpreted as empty.
pub fn validate_ledger_tables(view: LedgerTableView<'_>) -> Result<(), LedgerError> {
    if view.summary.len() != 1 {
        return Err(fail("expected exactly one ledger summary"));
    }
    for row in view.summary.iter().chain(view.cycles).chain(view.fills) {
        if text(row, "Ledger_contract")? != CONTRACT {
            return Err(fail("unsupported ledger contract"));
        }
    }
    let summary = &view.summary[0];
    if text(summary, "Status")? != "validated"
        || text(summary, "Trade_basis")? != "asset_flat_to_flat_weight_position"
        || text(summary, "Value_unit")? != "portfolio_nav_units"
    {
        return Err(fail("unsupported ledger accounting basis"));
    }
    let mut cycles = BTreeMap::new();
    let mut closed = 0;
    let mut wins = 0;
    let mut gross = 0.0;
    let mut fees = 0.0;
    let mut borrow = 0.0;
    let mut closed_pnl = 0.0;
    let mut open_pnl = 0.0;
    for row in view.cycles {
        let id = text(row, "Trade_id")?;
        if cycles.insert(id, row).is_some() {
            return Err(fail("duplicate trade id"));
        }
        text(row, "Asset")?;
        if !matches!(text(row, "Side")?, "long" | "short") {
            return Err(fail("invalid side"));
        }
        let entry = text(row, "Entry_time")?;
        text(row, "Entry_phase")?;
        let amount = number(row, "Entry_notional")?;
        if amount <= 0.0 || count(row, "Fill_count")? == 0 {
            return Err(fail("position has no entry evidence"));
        }
        let g = number(row, "Gross_pnl")?;
        let f = number(row, "Trade_cost")?;
        let b = number(row, "Borrow_cost")?;
        nonnegative(f)?;
        nonnegative(b)?;
        if text(row, "Side")? == "long" && b != 0.0 {
            return Err(fail("borrow charged to long position"));
        }
        let net = number(row, "Net_pnl")?;
        equal(g - f - b, net, "cycle P&L")?;
        equal(net / amount, number(row, "Net_return")?, "cycle return")?;
        match text(row, "Status")? {
            "closed" => {
                let exit = text(row, "Exit_time")?;
                text(row, "Exit_phase")?;
                if exit < entry {
                    return Err(fail("close precedes entry"));
                }
                closed += 1;
                wins += usize::from(net > 0.0);
                closed_pnl += net;
            }
            "open" => {
                if row.get("Exit_time") != Some(&Value::Null)
                    || row.get("Exit_phase") != Some(&Value::Null)
                {
                    return Err(fail("open position has exit evidence"));
                }
                open_pnl += net;
            }
            _ => return Err(fail("invalid position status")),
        }
        gross += g;
        fees += f;
        borrow += b;
    }
    let mut fill_ids = BTreeSet::new();
    let mut fill_cost = 0.0;
    let mut allocated: BTreeMap<&str, (usize, f64, f64)> = BTreeMap::new();
    let mut opened = BTreeSet::new();
    let mut exited = BTreeSet::new();
    let mut active_assets = BTreeMap::new();
    for row in view.fills {
        if !fill_ids.insert(text(row, "Order_id")?) {
            return Err(fail("duplicate fill id"));
        }
        let time = text(row, "Time")?;
        let phase = text(row, "Phase")?;
        let asset = text(row, "Asset")?;
        let b = number(row, "Before_weight")?;
        let a = number(row, "Target_weight")?;
        let delta = number(row, "Filled_delta")?;
        equal(a - b, delta, "fill delta")?;
        let notional = number(row, "Filled_notional")?;
        let fee = number(row, "Allocated_cost")?;
        nonnegative(fee)?;
        if delta.abs() <= EPS || notional <= 0.0 {
            return Err(fail("non-fill in fill ledger"));
        }
        let get_ref = |key: &str| -> Result<Option<&str>, LedgerError> {
            match row.get(key) {
                Some(Value::Null) => Ok(None),
                Some(Value::String(id)) if cycles.contains_key(id.as_str()) => {
                    if text(cycles[id.as_str()], "Asset")? != asset {
                        return Err(fail("cross-asset fill reference"));
                    }
                    Ok(Some(id.as_str()))
                }
                _ => Err(fail("missing/unknown fill trade reference")),
            }
        };
        let close = get_ref("Closed_trade_id")?;
        let open = get_ref("Opened_trade_id")?;
        let prior = get_ref("Position_trade_id")?;
        if prior != active_assets.get(asset).copied() {
            return Err(fail(
                "asset has overlapping or discontinuous position cycles",
            ));
        }
        let reversed = b.abs() > EPS && a.abs() > EPS && b.signum() != a.signum();
        if prior.is_some() != (b.abs() > EPS)
            || close.is_some() != (b.abs() > EPS && (a.abs() <= EPS || reversed))
            || open.is_some() != (a.abs() > EPS && (b.abs() <= EPS || reversed))
            || close.is_some_and(|id| Some(id) != prior)
        {
            return Err(fail("fill position lifecycle mismatch"));
        }
        let fraction = if reversed {
            b.abs() / (b.abs() + a.abs())
        } else {
            1.0
        };
        if let Some(id) = prior {
            let c = cycles[id];
            if (text(c, "Side")? == "long") != (b > 0.0) {
                return Err(fail("fill side mismatch"));
            }
            if !opened.contains(id) || exited.contains(id) {
                return Err(fail("fill outside active lifecycle"));
            }
            let value = allocated.entry(id).or_default();
            value.0 += 1;
            value.1 += if reversed { fee * fraction } else { fee };
            if !reversed && a.abs() > b.abs() {
                value.2 += notional;
            }
        }
        if let Some(id) = close {
            active_assets.remove(asset);
            let c = cycles[id];
            if !exited.insert(id)
                || text(c, "Status")? != "closed"
                || text(c, "Exit_time")? != time
                || text(c, "Exit_phase")? != phase
            {
                return Err(fail("invalid closing fill"));
            }
        }
        if let Some(id) = open {
            active_assets.insert(asset, id);
            let c = cycles[id];
            if !opened.insert(id)
                || text(c, "Entry_time")? != time
                || text(c, "Entry_phase")? != phase
                || (text(c, "Side")? == "long") != (a > 0.0)
            {
                return Err(fail("invalid opening fill"));
            }
            let value = allocated.entry(id).or_default();
            value.0 += 1;
            value.1 += if reversed {
                fee * (1.0 - fraction)
            } else {
                fee
            };
            value.2 += if reversed {
                notional * (1.0 - fraction)
            } else {
                notional
            };
        }
        fill_cost += fee;
    }
    for (id, row) in &cycles {
        let &(fills, fee, entry) = allocated
            .get(id)
            .ok_or_else(|| fail("position without fills"))?;
        if fills != count(row, "Fill_count")?
            || (text(row, "Status")? == "closed") != exited.contains(id)
        {
            return Err(fail("position fill count/exit mismatch"));
        }
        equal(fee, number(row, "Trade_cost")?, "per-position fee")?;
        equal(entry, number(row, "Entry_notional")?, "entry notional")?;
    }
    for (key, actual) in [
        ("Closed_count", closed),
        ("Open_count", cycles.len() - closed),
        ("Fill_count", view.fills.len()),
        ("Win_count", wins),
    ] {
        if count(summary, key)? != actual {
            return Err(fail(format!("summary {key} mismatch")));
        }
    }
    for (key, value) in [
        ("Gross_pnl", gross),
        ("Trade_cost", fees),
        ("Borrow_cost", borrow),
        ("Closed_net_pnl", closed_pnl),
        ("Open_cycle_net_pnl", open_pnl),
    ] {
        equal(number(summary, key)?, value, key)?;
    }
    equal(fill_cost, fees, "fill fee sum")?;
    if let Some(rows) = view.pnl {
        super::attribution::validate(view, rows)?;
    } else if summary.get("Pnl_contract").is_some_and(|v| !v.is_null()) {
        return Err(fail("declared valuation P&L ledger is missing"));
    }
    let start = number(summary, "Start_equity")?;
    let end = number(summary, "End_equity")?;
    if start <= 0.0 || end <= 0.0 {
        return Err(fail("invalid summary equity"));
    }
    equal(
        end - start,
        closed_pnl + open_pnl,
        "published ledger equity",
    )
}
