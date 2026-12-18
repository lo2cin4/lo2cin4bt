//! Independent lots live above the signed-netting reducer. Its actual fills
//! (including both sides of a zero crossing) are the only accounting inputs.
use super::{Direction, Event, Execution};
use crate::bar_aggregation::SourceBar;
use crate::cash_quantity::{price_quantity_to_money, ScaleSpec};
use crate::panel_pit::utc;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize)]
pub(crate) struct Action {
    pub event: Event,
    pub entry_session: String,
    pub session: String,
    pub entry: bool,
    pub delta: i64,
}
impl Action {
    pub(crate) fn selection(&self) -> Value {
        json!({"tranche":self})
    }
}

#[derive(Default)]
struct Lot {
    symbol: String,
    quantity: i64,
    cash: i128,
    fees: i128,
}

#[derive(Default)]
pub(crate) struct Book {
    schedule: BTreeMap<(String, bool), Vec<Action>>,
    pending: BTreeMap<(String, bool, String), i64>,
    lots: BTreeMap<String, Lot>,
    closed: i128,
    flow: i128,
}

pub(crate) struct Fill {
    pub delta: i64,
    pub gross: i64,
    pub fee: i64,
}

impl Book {
    pub(crate) fn new(
        exec: Option<&Execution>,
        sessions: &[String],
        bars: &BTreeMap<String, Vec<SourceBar>>,
        scale: &ScaleSpec,
    ) -> Result<Self, String> {
        let mut book = Self::default();
        let Some(policy) = exec.map(|v| &v.overlapping_tranches) else {
            return Ok(book);
        };
        let mut opens = BTreeMap::new();
        for (symbol, history) in bars {
            let windows = history
                .iter()
                .map(|b| Ok((b.session_label.as_str(), utc(&b.bar_open_timestamp)?)))
                .collect::<Result<BTreeMap<_, _>, String>>()?;
            if sessions
                .iter()
                .any(|label| !windows.contains_key(label.as_str()))
            {
                return Err("tranche session clock missing".into());
            }
            let series: Vec<_> = windows.into_iter().collect();
            if series.windows(2).any(|w| w[0].1 >= w[1].1) {
                return Err("tranche session order invalid".into());
            }
            opens.insert(symbol, series);
        }
        for event in &policy.events {
            let at = utc(&event.available_at)?;
            let clocks = opens
                .get(&event.symbol)
                .ok_or("tranche symbol unavailable")?;
            // Find the first tradable open on the full history *before* the
            // scoring slice. Never replay prehistory events at a window boundary.
            let next = clocks.partition_point(|&(_, open)| open <= at);
            let Some(&(entry, _)) = clocks.get(next) else {
                continue;
            };
            let Ok(i) = sessions.binary_search_by(|s| s.as_str().cmp(entry)) else {
                continue;
            };
            let qty = event
                .shares
                .checked_mul(10_i64.pow(scale.quantity_scale))
                .filter(|q| *q > 0 && q % scale.quantity_increment == 0)
                .ok_or("off-grid tranche size")?;
            let signed = if event.direction == Direction::Long {
                qty
            } else {
                -qty
            };
            let exit = i
                .checked_add(policy.tranche_hold_sessions - 1)
                .ok_or("tranche maturity overflow")?;
            for (index, entry, delta) in [(i, true, signed), (exit, false, -signed)] {
                // Positions extending beyond the score window remain open and marked.
                let Some(session) = sessions.get(index) else {
                    continue;
                };
                let action = Action {
                    event: event.clone(),
                    entry_session: sessions[i].clone(),
                    session: session.clone(),
                    entry,
                    delta,
                };
                book.pending
                    .insert((session.clone(), entry, event.tranche_id.clone()), delta);
                book.schedule
                    .entry((session.clone(), entry))
                    .or_default()
                    .push(action);
            }
        }
        for actions in book.schedule.values_mut() {
            actions.sort_by(|a, b| a.event.tranche_id.cmp(&b.event.tranche_id));
        }
        Ok(book)
    }
    pub(crate) fn actions(&self, label: &str, entry: bool) -> &[Action] {
        self.schedule
            .get(&(label.to_owned(), entry))
            .map_or(&[], Vec::as_slice)
    }
    pub(crate) fn fill(
        &mut self,
        session: &str,
        entry: bool,
        symbol: &str,
        selection: &Value,
        Fill { delta, gross, fee }: Fill,
    ) -> Result<Option<Value>, String> {
        let id = selection["tranche"]["event"]["tranche_id"]
            .as_str()
            .ok_or("missing tranche ID")?;
        let action = self
            .actions(session, entry)
            .iter()
            .find(|a| a.event.tranche_id == id)
            .filter(|a| a.event.symbol == symbol && a.selection() == *selection)
            .ok_or("tranche source, session or identity differs")?
            .clone();
        let key = (session.to_owned(), entry, id.to_owned());
        let pending = self
            .pending
            .get_mut(&key)
            .ok_or("duplicate tranche execution")?;
        if delta.signum() != pending.signum() || delta.unsigned_abs() > pending.unsigned_abs() {
            return Err("tranche direction or size differs".into());
        }
        *pending -= delta;
        let lot = self.lots.entry(id.to_owned()).or_default();
        lot.symbol = action.event.symbol.clone();
        lot.quantity = lot
            .quantity
            .checked_add(delta)
            .ok_or("tranche position overflow")?;
        let flow = -(delta.signum() as i128) * (gross as i128) - fee as i128;
        self.flow += flow;
        lot.cash += flow;
        lot.fees += fee as i128;
        if *pending != 0 {
            return Ok(None);
        }
        self.pending.remove(&key);
        let result = json!({"reason":if entry{"tranche_entry"}else{"tranche_exit"},"tranche_id":id,
            "instrument":symbol,"session":session,"entry_session":action.entry_session,
            "direction":action.event.direction,"shares":action.event.shares,
            "available_at":action.event.available_at,"fee_atoms":lot.fees.to_string(),
            "net_pnl_atoms":(!entry).then(||lot.cash.to_string())});
        if !entry {
            if lot.quantity != 0 {
                return Err("incomplete tranche exit".into());
            }
            self.closed += lot.cash;
            self.lots.remove(id);
        }
        Ok(Some(result))
    }

    pub(crate) fn holds(&self, symbol: &str) -> bool {
        self.lots.values().any(|lot| lot.symbol == symbol)
    }

    pub(crate) fn check_open(
        &self,
        prices: &BTreeMap<String, i64>,
        scale: &ScaleSpec,
        cash: i64,
        risk: &Value,
    ) -> Result<(), String> {
        let mut nav = cash as i128;
        let mut gross = 0i128;
        let mut names = std::collections::BTreeSet::new();
        for lot in self.lots.values() {
            let price = prices
                .get(&lot.symbol)
                .ok_or("missing tranche opening mark")?;
            let value = price_quantity_to_money(*price, lot.quantity.abs(), scale)
                .map_err(|e| e.to_string())? as i128;
            nav += value * lot.quantity.signum() as i128;
            gross += value;
            names.insert(&lot.symbol);
        }
        if nav <= 0
            || gross as f64 > nav as f64 * risk["max_gross_exposure"].as_f64().unwrap_or(0.)
            || risk["max_positions"]
                .as_u64()
                .is_some_and(|n| names.len() as u64 > n)
        {
            return Err("tranche opening exposure exceeds risk limit".into());
        }
        Ok(())
    }
    pub(crate) fn reconcile(
        &self,
        session: &str,
        positions: &Value,
        scale: &ScaleSpec,
        initial: i64,
        cash: i64,
        nav: i64,
    ) -> Result<Value, String> {
        if self
            .pending
            .keys()
            .next()
            .is_some_and(|k| k.0.as_str() <= session)
            || initial as i128 + self.flow != cash as i128
        {
            return Err("unfilled due tranche or unreconciled tranche cash".into());
        }
        let mut gross = 0i128;
        let mut net = 0i128;
        let mut open_pnl = 0i128;
        let mut qty = BTreeMap::<&str, i128>::new();
        for lot in self.lots.values() {
            let symbol = lot.symbol.as_str();
            let price = positions[symbol]["mark_price_atoms"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or("missing tranche mark")?;
            let value = price_quantity_to_money(price, lot.quantity.abs(), scale)
                .map_err(|e| e.to_string())? as i128;
            gross += value;
            let signed = value * lot.quantity.signum() as i128;
            net += signed;
            open_pnl += signed + lot.cash;
            *qty.entry(symbol).or_default() += lot.quantity as i128;
        }
        for (symbol, p) in positions.as_object().ok_or("missing positions")? {
            if p["quantity_atoms"]
                .as_str()
                .and_then(|s| s.parse::<i128>().ok())
                != Some(*qty.get(symbol.as_str()).unwrap_or(&0))
            {
                return Err("net tranche quantity differs from ledger".into());
            }
        }
        if initial as i128 + self.closed + open_pnl != nav as i128
            || cash as i128 + net != nav as i128
        {
            return Err("tranche NAV reconciliation failed".into());
        }
        Ok(
            json!({"reason":"tranche_mark","session":session,"open_count":self.lots.len(),
            "gross_exposure_atoms":gross.to_string(),"net_exposure_atoms":net.to_string(),
            "open_pnl_atoms":open_pnl.to_string(),"closed_pnl_atoms":self.closed.to_string(),
            "nav_atoms":nav.to_string(),"cash_atoms":cash.to_string()}),
        )
    }
}
