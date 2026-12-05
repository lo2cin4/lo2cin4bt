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
    if let Some(n) = row.get(key).and_then(Value::as_u64) {
        return usize::try_from(n).map_err(|_| fail(format!("invalid count {key}")));
    }
    // Legacy Parquet summary counts are Float64. Accept exact safe integers only.
    let n = number(row, key)?;
    if n < 0.0 || n.fract() != 0.0 || n >= (1u64 << 53) as f64 || n > usize::MAX as f64 {
        return Err(fail(format!("invalid count {key}")));
    }
    Ok(n as usize)
}

/// Re-run at publication/read boundaries. The presence of a summary is the
/// capability proof, including a validated zero-trade result. All three roles
/// are mandatory together; an absent old ledger is never interpreted as empty.
pub fn validate_ledger_sources(view: LedgerSourceView<'_>) -> Result<(), LedgerError> {
    if view.summary.len() != 1 {
        return Err(fail("expected exactly one ledger summary"));
    }
    for row in view.summary {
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
    let index=crate::result_validator::identity_index::ValidationIdentityIndex::new().map_err(|e|fail(e.0))?;
    let mut closed = 0;
    let mut wins = 0;
    let mut gross = 0.0;
    let mut fees = 0.0;
    let mut borrow = 0.0;
    let mut closed_pnl = 0.0;
    let mut open_pnl = 0.0;
    visit_rows(view.cycles, &mut |row, position| {
        if text(row, "Ledger_contract")? != CONTRACT { return Err(fail("unsupported ledger contract")); }
        index.set_row("cycle_rows", &position.to_string(), row).map_err(|e|fail(e.0))?;
        let id = text(row, "Trade_id")?;
        if !index.insert("cycles",id,position).map_err(|e|fail(e.0))? {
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
        Ok(())
    })?;
    let verify_notional = match summary.get("Fill_notional_basis") {
        None | Some(Value::Null) => false,
        Some(Value::String(basis)) if basis == "pre_fill_equity" => true,
        _ => return Err(fail("unsupported fill notional basis")),
    };
    let mut fill_cost = 0.0;
    visit_rows(view.fills, &mut |row, _| {
        if text(row, "Ledger_contract")? != CONTRACT { return Err(fail("unsupported ledger contract")); }
        if !index.insert("fill_ids",text(row,"Order_id")?,1).map_err(|e|fail(e.0))? {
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
        if verify_notional || row.get("Pre_fill_equity").is_some_and(|value| !value.is_null()) {
            let equity = number(row, "Pre_fill_equity")?;
            nonnegative(equity)?;
            equal(equity * delta.abs(), notional, "fill notional")?;
        }
        let fee = number(row, "Allocated_cost")?;
        nonnegative(fee)?;
        if delta.abs() <= EPS || notional < 0.0 {
            return Err(fail("non-fill in fill ledger"));
        }
        let get_ref = |key: &str| -> Result<Option<&str>, LedgerError> {
            match row.get(key) {
                Some(Value::Null) => Ok(None),
                Some(Value::String(id)) => {
                    let position=index.position("cycles",id).map_err(|e|fail(e.0))?
                        .ok_or_else(||fail("missing/unknown fill trade reference"))?;
                    if text(&cycle_row(&index, position)?, "Asset")? != asset {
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
        if notional == 0.0 && !(close.is_some() && open.is_none() && a.abs() <= EPS && fee == 0.0) {
            return Err(fail("non-fill in fill ledger"));
        }
        let active_id = index.position("active_assets",asset).map_err(|e|fail(e.0))?
            .map(|position|cycle_row(&index,position).and_then(|row|text(&row,"Trade_id").map(str::to_owned))).transpose()?;
        if prior != active_id.as_deref() {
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
            let c = cycle_row(&index,index.position("cycles",id).map_err(|e|fail(e.0))?.ok_or_else(||fail("unknown cycle"))?)?;
            if (text(&c, "Side")? == "long") != (b > 0.0) {
                return Err(fail("fill side mismatch"));
            }
            if !index.contains("opened",id).map_err(|e|fail(e.0))? || index.contains("exited",id).map_err(|e|fail(e.0))? {
                return Err(fail("fill outside active lifecycle"));
            }
            let mut value = index.f64_totals::<2>("allocated",id).map_err(|e|fail(e.0))?.unwrap_or([0.0;2]);
            index.increment("allocation_counts",id).map_err(|e|fail(e.0))?;
            value[0] += if reversed { fee * fraction } else { fee };
            if !reversed && a.abs() > b.abs() {
                value[1] += notional;
            }
            index.set_f64_totals("allocated",id,value).map_err(|e|fail(e.0))?;
        }
        if let Some(id) = close {
            index.remove("active_assets",asset).map_err(|e|fail(e.0))?;
            let c = cycle_row(&index,index.position("cycles",id).map_err(|e|fail(e.0))?.ok_or_else(||fail("unknown cycle"))?)?;
            if !index.insert("exited",id,1).map_err(|e|fail(e.0))?
                || text(&c, "Status")? != "closed"
                || text(&c, "Exit_time")? != time
                || text(&c, "Exit_phase")? != phase
            {
                return Err(fail("invalid closing fill"));
            }
        }
        if let Some(id) = open {
            index.insert("active_assets",asset,index.position("cycles",id).map_err(|e|fail(e.0))?.ok_or_else(||fail("unknown cycle"))?).map_err(|e|fail(e.0))?;
            let c = cycle_row(&index,index.position("cycles",id).map_err(|e|fail(e.0))?.ok_or_else(||fail("unknown cycle"))?)?;
            if !index.insert("opened",id,1).map_err(|e|fail(e.0))?
                || text(&c, "Entry_time")? != time
                || text(&c, "Entry_phase")? != phase
                || (text(&c, "Side")? == "long") != (a > 0.0)
            {
                return Err(fail("invalid opening fill"));
            }
            let mut value = index.f64_totals::<2>("allocated",id).map_err(|e|fail(e.0))?.unwrap_or([0.0;2]);
            index.increment("allocation_counts",id).map_err(|e|fail(e.0))?;
            value[0] += if reversed {
                fee * (1.0 - fraction)
            } else {
                fee
            };
            value[1] += if reversed {
                notional * (1.0 - fraction)
            } else {
                notional
            };
            index.set_f64_totals("allocated",id,value).map_err(|e|fail(e.0))?;
        }
        fill_cost += fee;
        Ok(())
    })?;
    visit_rows(view.cycles, &mut |row, _| {
        let id=text(row,"Trade_id")?;
        let [fee,entry]=index.f64_totals::<2>("allocated",id).map_err(|e|fail(e.0))?
            .ok_or_else(||fail("position without fills"))?;
        let fills=index.position("allocation_counts",id).map_err(|e|fail(e.0))?.ok_or_else(||fail("missing allocation count"))?;
        if fills != count(row,"Fill_count")?
            || (text(row,"Status")?=="closed") != index.contains("exited",id).map_err(|e|fail(e.0))? {
            return Err(fail("position fill count/exit mismatch"));
        }
        equal(fee,number(row,"Trade_cost")?,"per-position fee")?;
        equal(entry,number(row,"Entry_notional")?,"entry notional")?;
        Ok(())
    })?;
    for (key, actual) in [
        ("Closed_count", closed),
        ("Open_count", view.cycles.row_count() - closed),
        ("Fill_count", view.fills.row_count()),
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
        super::attribution::validate_sources(view, rows, &index)?;
    } else if summary.get("Pnl_contract").is_some_and(|v| !v.is_null()) {
        return Err(fail("declared valuation P&L ledger is missing"));
    }
    let start = number(summary, "Start_equity")?;
    let end = number(summary, "End_equity")?;
    if start <= 0.0 || end < 0.0 {
        return Err(fail("invalid summary equity"));
    }
    equal(
        end - start,
        closed_pnl + open_pnl,
        "published ledger equity",
    )
}

/// Complete repeatable ledger sources. Summary stays a single bounded row.
#[derive(Clone, Copy)]
pub struct LedgerSourceView<'a> {
    pub cycles: &'a dyn crate::result_validator::ResultRowSource,
    pub fills: &'a dyn crate::result_validator::ResultRowSource,
    pub summary: &'a [BTreeMap<String, Value>],
    pub pnl: Option<&'a dyn crate::result_validator::ResultRowSource>,
}


/// Borrowed inline results use the very same validator as staged disk results.
pub fn validate_ledger_tables(view: LedgerTableView<'_>) -> Result<(), LedgerError> {
    validate_ledger_sources(view.sources().view())
}

pub(crate) struct InlineLedgerSources<'a> {
    cycles: crate::result_validator::SliceResultRows<'a>,
    fills: crate::result_validator::SliceResultRows<'a>,
    summary: &'a [BTreeMap<String, Value>],
    pnl: Option<crate::result_validator::SliceResultRows<'a>>,
}
impl<'a> LedgerTableView<'a> {
    pub(crate) fn sources(self) -> InlineLedgerSources<'a> {
        InlineLedgerSources {cycles: crate::result_validator::SliceResultRows(self.cycles),
            fills: crate::result_validator::SliceResultRows(self.fills), summary: self.summary,
            pnl: self.pnl.map(crate::result_validator::SliceResultRows)}
    }
}
impl InlineLedgerSources<'_> {
    pub(crate) fn view(&self) -> LedgerSourceView<'_> {
        LedgerSourceView {cycles:&self.cycles, fills:&self.fills, summary:self.summary,
            pnl:self.pnl.as_ref().map(|rows|rows as &dyn crate::result_validator::ResultRowSource)}
    }
}

type LedgerRowVisitor<'a> = dyn FnMut(&BTreeMap<String, Value>, usize) -> Result<(), LedgerError> + 'a;

pub(super) fn visit_rows(source: &dyn crate::result_validator::ResultRowSource,
    visitor: &mut LedgerRowVisitor<'_>)
    ->Result<(),LedgerError> {
    let mut seen = 0usize;
    source.visit(&mut |row| {
        if seen >= source.row_count() { return Err(crate::result_validator::ResultValidationError("extra ledger source rows".into())); }
        visitor(row,seen).map_err(|e|crate::result_validator::ResultValidationError(e.0))?;
        seen += 1; Ok(())
    }).map_err(|e|fail(e.0))?;
    if seen != source.row_count() { return Err(fail("missing ledger source rows")); }
    Ok(())
}
pub(super) fn cycle_row(index: &crate::result_validator::identity_index::ValidationIdentityIndex,
    position: usize)->Result<BTreeMap<String,Value>,LedgerError> {
    index.row("cycle_rows",&position.to_string()).map_err(|e|fail(e.0))?
        .ok_or_else(||fail("unknown indexed cycle"))
}
