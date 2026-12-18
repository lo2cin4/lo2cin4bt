//! Sparse per-cycle changes at the SAME valuation boundary as source NAV.
//! Captures accounting evidence; does not replay prices or modify accounting.
use super::*;

pub(super) const CONTRACT: &str = "asset_valuation_pnl.v1";

#[derive(Debug, Default)]
pub(super) struct Marks {
    pub dirty: BTreeSet<usize>,
    last_time: Option<String>,
    pub count: usize,
    pub rows: Rows,
}

impl AssetTradeLedger {
    /// Same-key open/close events share a valuation index. Their deltas remain
    /// distinct and are summed before matching the final NAV for that key.
    pub fn checkpoint(&mut self, time: &str, equity: f64) -> Result<(), LedgerError> {
        self.reconcile(equity)?;
        if time.len()>65536 {self.resource_failed=true;return Err(fail("ledger valuation identity budget exceeded"));}
        if time.is_empty() || self.marks.last_time.as_deref().is_some_and(|t| t > time) {
            return Err(fail("invalid attribution valuation order"));
        }
        if self.marks.last_time.as_deref() != Some(time) {
            self.marks.count += 1;
            self.marks.last_time = Some(time.to_owned());
        }
        for i in std::mem::take(&mut self.marks.dirty) {
            let mut c = self.cycles.get(i)?;
            let now = [c.gross_pnl, c.trade_cost, c.borrow_cost, c.entry_notional];
            let delta: [f64; 4] = std::array::from_fn(|k| now[k] - c.prior[k]);
            c.prior = now;
            self.cycles.put(i,c.clone())?;
            if delta.iter().all(|v| *v == 0.0) {
                continue;
            }
            if self.staged.is_none() && self.marks.rows.len() >= 65536 {
                self.spill_or_fail("ledger attribution count resource budget exceeded")?;
            }
            let pnl_row=BTreeMap::from([
                ("Ledger_contract".into(), json!(super::CONTRACT)),
                ("Pnl_contract".into(), json!(CONTRACT)),
                ("Sequence".into(), json!(self.pnl_count())),
                ("Observation_index".into(), json!(self.marks.count - 1)),
                ("Time".into(), json!(time)),
                ("Trade_id".into(), json!(c.id)),
                ("Asset".into(), json!(c.asset)),
                ("Gross_pnl".into(), json!(delta[0])),
                ("Trade_cost".into(), json!(delta[1])),
                ("Borrow_cost".into(), json!(delta[2])),
                ("Entry_notional".into(), json!(delta[3])),
                ("Net_pnl".into(), json!(delta[0] - delta[1] - delta[2])),
            ]);
            self.append_pnl(pnl_row)?;
        }
        Ok(())
    }
}

pub(super) fn validate_sources(
    view: LedgerSourceView<'_>,
    rows: &dyn crate::result_validator::ResultRowSource,
    identities: &crate::result_validator::identity_index::ValidationIdentityIndex,
) -> Result<(), LedgerError> {
    use super::validation::{count, number, text};
    let summary = &view.summary[0];
    if summary.get("Pnl_contract").is_none_or(Value::is_null) && rows.row_count() == 0 {
        return Ok(());
    }
    if text(summary, "Pnl_contract")? != CONTRACT || count(summary, "Pnl_row_count")? != rows.row_count()
    {
        return Err(fail("attribution capability/count mismatch"));
    }
    let valuations = count(summary, "Valuation_count")?;
    if valuations == 0 {
        return Err(fail("empty attribution valuation history"));
    }
    let mut prior: Option<(usize, String)> = None;
    super::validation::visit_rows(rows, &mut |row, sequence| {
        let index = count(row, "Observation_index")?;
        let time = text(row, "Time")?;
        if text(row, "Ledger_contract")? != super::CONTRACT
            || text(row, "Pnl_contract")? != CONTRACT
            || count(row, "Sequence")? != sequence
            || index >= valuations
            || prior.as_ref().is_some_and(|(i, t)| index < *i || time < t.as_str() || ((index == *i) != (time == t.as_str())))
        {
            return Err(fail("attribution sequence/time mismatch"));
        }
        prior = Some((index, time.to_owned()));
        let id = text(row, "Trade_id")?;
        let c=super::validation::cycle_row(identities,identities.position("cycles",id).map_err(|e|fail(e.0))?
            .ok_or_else(||fail("unknown attribution owner"))?)?;
        if text(row, "Asset")? != text(&c, "Asset")? {
            return Err(fail("cross-asset attribution"));
        }
        let amounts = [
            number(row, "Gross_pnl")?,
            number(row, "Trade_cost")?,
            number(row, "Borrow_cost")?,
            number(row, "Entry_notional")?,
        ];
        for value in &amounts[1..] {
            nonnegative(*value)?;
        }
        equal(
            amounts[0] - amounts[1] - amounts[2],
            number(row, "Net_pnl")?,
            "attribution net P&L",
        )?;
        let mut total=identities.f64_totals::<4>("totals",id).map_err(|e|fail(e.0))?.unwrap_or([0.0;4]);
        for k in 0..4 {
            total[k] += amounts[k];
        }
        identities.set_f64_totals("totals",id,total).map_err(|e|fail(e.0))?;
        Ok(())
    })?;
    super::validation::visit_rows(view.cycles, &mut |cycle, _| {
        let id=text(cycle,"Trade_id")?;
        let total=identities.f64_totals::<4>("totals",id).map_err(|e|fail(e.0))?
            .ok_or_else(|| fail("cycle missing attribution evidence"))?;
        for (k, key) in ["Gross_pnl", "Trade_cost", "Borrow_cost", "Entry_notional"]
            .iter()
            .enumerate()
        {
            equal(total[k], number(cycle, key)?, "per-cycle attribution")?;
        }
        Ok(())
    })?;
    Ok(())
}

/// Also match every complete source NAV, including the initial rebased-away row.
pub fn validate_valuation_pnl(
    view: LedgerTableView<'_>,
    curve: &[BTreeMap<String, Value>],
) -> Result<(), LedgerError> {
    validate_valuation_pnl_with_visitor(view, curve.len(), |visitor| {
        curve.iter().try_for_each(visitor)
    })
}

pub(crate) fn validate_valuation_pnl_with_visitor(
    view: LedgerTableView<'_>, curve_count: usize,
    visit: impl FnOnce(&mut dyn FnMut(&BTreeMap<String, Value>) -> Result<(), LedgerError>) -> Result<(), LedgerError>,
) -> Result<(), LedgerError> {
    let sources = view.sources();
    let ledger = sources.view();
    validate_ledger_sources(ledger)?;
    reconcile_validated_ledger_nav(ledger, curve_count, visit)
}

/// Caller has already validated the complete ledger.
pub(crate) fn reconcile_validated_ledger_nav(
    view: LedgerSourceView<'_>, curve_count: usize,
    visit: impl FnOnce(&mut dyn FnMut(&BTreeMap<String, Value>) -> Result<(), LedgerError>) -> Result<(), LedgerError>,
) -> Result<(), LedgerError> {
    use super::validation::{count, number, text};
    let Some(rows) = view.pnl else { return Err(fail("missing valuation P&L ledger")); };
    let summary = &view.summary[0];
    if count(summary, "Valuation_count")? != curve_count {
        return Err(fail("attribution/NAV valuation count mismatch"));
    }
    let points=crate::result_validator::identity_index::ValidationIdentityIndex::new().map_err(|e|fail(e.0))?;
    let mut seen=0usize;
    visit(&mut |point| {
        if seen>=curve_count { return Err(fail("attribution/NAV valuation count mismatch")); }
        // Only the fields used by the original reconciliation are indexed.
        let row=BTreeMap::from([("Time".into(),json!(text(point,"Time")?)),
            ("Equity_value".into(),json!(number(point,"Equity_value")?))]);
        points.set_row("valuations",&seen.to_string(),&row).map_err(|e|fail(e.0))?;
        seen+=1;Ok(())
    })?;
    if seen!=curve_count { return Err(fail("attribution/NAV valuation count mismatch")); }
    let point_at=|position:usize| points.row("valuations",&position.to_string()).map_err(|e|fail(e.0))?
        .ok_or_else(||fail("missing indexed valuation"));
    let mut equity=number(summary,"Start_equity")?;
    let mut cursor=0usize;
    super::validation::visit_rows(rows,&mut |row,_| {
        let index=count(row,"Observation_index")?;
        if index>=curve_count || index<cursor { return Err(fail("attribution beyond NAV history")); }
        while cursor<index {
            equal(equity,number(&point_at(cursor)?,"Equity_value")?,"valuation P&L/NAV")?;
            cursor+=1;
        }
        if text(row,"Time")?!=text(&point_at(cursor)?,"Time")? {
            return Err(fail("attribution/NAV time mismatch"));
        }
        // Preserve the original addition order, including all deltas at the
        // same observation before checking that observation's final NAV.
        equity+=number(row,"Net_pnl")?;
        Ok(())
    })?;
    while cursor<curve_count {
        equal(equity,number(&point_at(cursor)?,"Equity_value")?,"valuation P&L/NAV")?;
        cursor+=1;
    }
    Ok(())
}
