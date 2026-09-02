//! Sparse per-cycle changes at the SAME valuation boundary as source NAV.
//! Captures accounting evidence; does not replay prices or modify accounting.
use super::*;

pub(super) const CONTRACT: &str = "asset_valuation_pnl.v1";

#[derive(Debug, Default)]
pub(super) struct Marks {
    pub dirty: BTreeSet<usize>,
    prior: Vec<[f64; 4]>,
    last_time: Option<String>,
    pub count: usize,
    pub rows: Rows,
}

impl AssetTradeLedger {
    /// Same-key open/close events share a valuation index. Their deltas remain
    /// distinct and are summed before matching the final NAV for that key.
    pub fn checkpoint(&mut self, time: &str, equity: f64) -> Result<(), LedgerError> {
        self.reconcile(equity)?;
        if time.is_empty() || self.marks.last_time.as_deref().is_some_and(|t| t > time) {
            return Err(fail("invalid attribution valuation order"));
        }
        if self.marks.last_time.as_deref() != Some(time) {
            self.marks.count += 1;
            self.marks.last_time = Some(time.to_owned());
        }
        self.marks.prior.resize(self.cycles.len(), [0.0; 4]);
        for i in std::mem::take(&mut self.marks.dirty) {
            let c = &self.cycles[i];
            let now = [c.gross_pnl, c.trade_cost, c.borrow_cost, c.entry_notional];
            let delta: [f64; 4] = std::array::from_fn(|k| now[k] - self.marks.prior[i][k]);
            self.marks.prior[i] = now;
            if delta.iter().all(|v| *v == 0.0) {
                continue;
            }
            self.marks.rows.push(BTreeMap::from([
                ("Ledger_contract".into(), json!(super::CONTRACT)),
                ("Pnl_contract".into(), json!(CONTRACT)),
                ("Sequence".into(), json!(self.marks.rows.len())),
                ("Observation_index".into(), json!(self.marks.count - 1)),
                ("Time".into(), json!(time)),
                ("Trade_id".into(), json!(c.id)),
                ("Asset".into(), json!(c.asset)),
                ("Gross_pnl".into(), json!(delta[0])),
                ("Trade_cost".into(), json!(delta[1])),
                ("Borrow_cost".into(), json!(delta[2])),
                ("Entry_notional".into(), json!(delta[3])),
                ("Net_pnl".into(), json!(delta[0] - delta[1] - delta[2])),
            ]));
        }
        Ok(())
    }
}

pub(super) fn validate(
    view: LedgerTableView<'_>,
    rows: &[BTreeMap<String, Value>],
) -> Result<(), LedgerError> {
    use super::validation::{count, number, text};
    let summary = &view.summary[0];
    if summary.get("Pnl_contract").is_none_or(Value::is_null) && rows.is_empty() {
        return Ok(());
    }
    if text(summary, "Pnl_contract")? != CONTRACT || count(summary, "Pnl_row_count")? != rows.len()
    {
        return Err(fail("attribution capability/count mismatch"));
    }
    let valuations = count(summary, "Valuation_count")?;
    if valuations == 0 {
        return Err(fail("empty attribution valuation history"));
    }
    let cycles: BTreeMap<_, _> = view
        .cycles
        .iter()
        .map(|r| (r["Trade_id"].as_str().unwrap(), r))
        .collect();
    let mut totals: BTreeMap<&str, [f64; 4]> = BTreeMap::new();
    let mut prior: Option<(usize, &str)> = None;
    for (sequence, row) in rows.iter().enumerate() {
        let index = count(row, "Observation_index")?;
        let time = text(row, "Time")?;
        if text(row, "Ledger_contract")? != super::CONTRACT
            || text(row, "Pnl_contract")? != CONTRACT
            || count(row, "Sequence")? != sequence
            || index >= valuations
            || prior.is_some_and(|(i, t)| index < i || time < t || ((index == i) != (time == t)))
        {
            return Err(fail("attribution sequence/time mismatch"));
        }
        prior = Some((index, time));
        let id = text(row, "Trade_id")?;
        let c = cycles
            .get(id)
            .ok_or_else(|| fail("unknown attribution owner"))?;
        if text(row, "Asset")? != text(c, "Asset")? {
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
        let total = totals.entry(id).or_default();
        for k in 0..4 {
            total[k] += amounts[k];
        }
    }
    for (id, cycle) in cycles {
        let total = totals
            .get(id)
            .ok_or_else(|| fail("cycle missing attribution evidence"))?;
        for (k, key) in ["Gross_pnl", "Trade_cost", "Borrow_cost", "Entry_notional"]
            .iter()
            .enumerate()
        {
            equal(total[k], number(cycle, key)?, "per-cycle attribution")?;
        }
    }
    Ok(())
}

/// Also match every complete source NAV, including the initial rebased-away row.
pub fn validate_valuation_pnl(
    view: LedgerTableView<'_>,
    curve: &[BTreeMap<String, Value>],
) -> Result<(), LedgerError> {
    use super::validation::{count, number, text};
    let Some(rows) = view.pnl else {
        return Err(fail("missing valuation P&L ledger"));
    };
    validate_ledger_tables(view)?;
    let summary = &view.summary[0];
    if count(summary, "Valuation_count")? != curve.len() {
        return Err(fail("attribution/NAV valuation count mismatch"));
    }
    let mut equity = number(summary, "Start_equity")?;
    let mut cursor = 0;
    for (i, point) in curve.iter().enumerate() {
        while cursor < rows.len() && count(&rows[cursor], "Observation_index")? == i {
            if text(&rows[cursor], "Time")? != text(point, "Time")? {
                return Err(fail("attribution/NAV time mismatch"));
            }
            equity += number(&rows[cursor], "Net_pnl")?;
            cursor += 1;
        }
        equal(equity, number(point, "Equity_value")?, "valuation P&L/NAV")?;
    }
    if cursor != rows.len() {
        return Err(fail("attribution beyond NAV history"));
    }
    Ok(())
}
