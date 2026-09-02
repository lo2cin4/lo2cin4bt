//! Evidence ledger for the shared target-weight simulator, not broker fills.
//! A trade is one asset's flat-to-flat directional position cycle. Reductions
//! remain in that cycle; a reversal closes it and starts the opposite cycle.
//! P&L comes from the accounting kernel, never reconstructed market prices.

use crate::simulation::SimulatedOrderEvent;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

pub const CONTRACT: &str = "asset_position_ledger.v1";
const EPS: f64 = 1e-12;
type Rows = Vec<BTreeMap<String, Value>>;
type Weights = BTreeMap<String, f64>;
pub type Owners = BTreeMap<String, usize>;

mod attribution;
mod validation;
pub use attribution::validate_valuation_pnl;
pub use validation::{validate_ledger_tables, LedgerTableView};

#[derive(Debug, Error, PartialEq)]
#[error("asset trade ledger: {0}")]
pub struct LedgerError(pub String);

#[derive(Debug, Default)]
pub struct LedgerTables {
    pub cycles: Rows,
    pub fills: Rows,
    pub summary: Rows,
    pub pnl: Rows,
}

#[derive(Debug)]
struct Cycle {
    id: String,
    asset: String,
    side: f64,
    entry_time: String,
    entry_phase: String,
    exit_time: Option<String>,
    exit_phase: Option<String>,
    entry_notional: f64,
    gross_pnl: f64,
    trade_cost: f64,
    borrow_cost: f64,
    fill_count: usize,
}

impl Cycle {
    fn net_pnl(&self) -> f64 {
        self.gross_pnl - self.trade_cost - self.borrow_cost
    }
}

#[derive(Debug)]
pub struct AssetTradeLedger {
    start: f64,
    pnl: f64,
    fees: f64,
    borrow: f64,
    cycles: Vec<Cycle>,
    active: Owners,
    fills: Rows,
    fill_ids: BTreeSet<String>,
    marks: attribution::Marks,
}

fn fail(message: impl Into<String>) -> LedgerError {
    LedgerError(message.into())
}

fn finite(value: f64) -> Result<(), LedgerError> {
    if value.is_finite() {
        Ok(())
    } else {
        Err(fail("non-finite amount"))
    }
}

fn equal(left: f64, right: f64, field: &str) -> Result<(), LedgerError> {
    finite(left)?;
    finite(right)?;
    if (left - right).abs() > 1e-9 * left.abs().max(right.abs()).max(1.0) {
        return Err(fail(format!(
            "{field} does not reconcile: {left} != {right}"
        )));
    }
    Ok(())
}

fn nonnegative(value: f64) -> Result<(), LedgerError> {
    finite(value)?;
    if value < 0.0 {
        Err(fail("negative cost/notional"))
    } else {
        Ok(())
    }
}

/// Allocate a kernel-owned charge, without recalculating its timing or rate.
pub fn short_costs(weights: &Weights, cost: f64) -> Result<Weights, LedgerError> {
    nonnegative(cost)?;
    let gross: f64 = weights
        .values()
        .filter(|v| **v < 0.0)
        .map(|v| v.abs())
        .sum();
    if cost > 0.0 && gross <= 0.0 {
        return Err(fail("borrow cost without a short position"));
    }
    Ok(weights
        .iter()
        .filter(|(_, w)| **w < -EPS)
        .map(|(a, w)| {
            (
                a.clone(),
                if cost == 0.0 {
                    0.0
                } else {
                    cost * w.abs() / gross
                },
            )
        })
        .collect())
}

impl AssetTradeLedger {
    pub fn new(start: f64) -> Result<Self, LedgerError> {
        finite(start)?;
        if start <= 0.0 {
            return Err(fail("non-positive starting equity"));
        }
        Ok(Self {
            start,
            pnl: 0.0,
            fees: 0.0,
            borrow: 0.0,
            cycles: Vec::new(),
            active: Owners::new(),
            fills: Vec::new(),
            fill_ids: BTreeSet::new(),
            marks: attribution::Marks::default(),
        })
    }

    pub fn owners(&self) -> Owners {
        self.active.clone()
    }

    /// Borrow can be debited after a close by an existing kernel. Bind it to
    /// the owners observed at its declared charge basis, not the next position.
    pub fn accrue(
        &mut self,
        pnl: &Weights,
        borrow: &Weights,
        borrow_owners: Option<&Owners>,
        equity: f64,
    ) -> Result<(), LedgerError> {
        for (asset, value) in pnl {
            finite(*value)?;
            if *value == 0.0 {
                continue;
            }
            let owner = *self
                .active
                .get(asset)
                .ok_or_else(|| fail(format!("P&L without position: {asset}")))?;
            self.cycles[owner].gross_pnl += value;
            self.marks.dirty.insert(owner);
            self.pnl += value;
        }
        for (asset, cost) in borrow {
            nonnegative(*cost)?;
            if *cost == 0.0 {
                continue;
            }
            let owner = *borrow_owners
                .unwrap_or(&self.active)
                .get(asset)
                .ok_or_else(|| fail(format!("borrow cost without owner: {asset}")))?;
            let cycle = self
                .cycles
                .get_mut(owner)
                .ok_or_else(|| fail("invalid borrow owner"))?;
            if cycle.asset != *asset || cycle.side >= 0.0 {
                return Err(fail("invalid short borrow owner"));
            }
            cycle.borrow_cost += cost;
            self.marks.dirty.insert(owner);
            self.borrow += cost;
        }
        self.reconcile(equity)
    }

    pub fn reconcile(&self, equity: f64) -> Result<(), LedgerError> {
        equal(
            self.start + self.pnl - self.fees - self.borrow,
            equity,
            "equity",
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn execute(
        &mut self,
        time: &str,
        phase: &str,
        before_equity: f64,
        after_equity: f64,
        before: &Weights,
        after: &Weights,
        orders: &[SimulatedOrderEvent],
    ) -> Result<(), LedgerError> {
        self.reconcile(before_equity)?;
        if time.is_empty() || phase.is_empty() {
            return Err(fail("missing execution time/phase"));
        }
        finite(after_equity)?;
        if before_equity <= 0.0 || after_equity <= 0.0 {
            return Err(fail("non-positive execution equity"));
        }
        let cost = before_equity - after_equity;
        nonnegative(cost)?;
        let mut filled = BTreeMap::new();
        for order in orders {
            finite(order.filled_delta)?;
            if order.filled_delta.abs() <= EPS {
                continue;
            }
            if order.asset.is_empty()
                || order.order_id.is_empty()
                || !self.fill_ids.insert(order.order_id.clone())
                || filled.insert(order.asset.clone(), order).is_some()
            {
                return Err(fail("duplicate/invalid filled order"));
            }
        }
        let turnover: f64 = filled.values().map(|o| o.filled_delta.abs()).sum();
        if turnover == 0.0 && cost != 0.0 {
            return Err(fail("transaction cost without fills"));
        }
        let assets: BTreeSet<_> = before
            .keys()
            .chain(after.keys())
            .chain(filled.keys())
            .chain(self.active.keys())
            .cloned()
            .collect();
        for asset in assets {
            let b = *before.get(&asset).unwrap_or(&0.0);
            let a = *after.get(&asset).unwrap_or(&0.0);
            finite(b)?;
            finite(a)?;
            let owner = self.active.get(&asset).copied();
            if (b.abs() > EPS) != owner.is_some()
                || owner.is_some_and(|i| self.cycles[i].side != b.signum())
            {
                return Err(fail(format!("position continuity mismatch: {asset}")));
            }
            let order = filled.get(&asset).copied();
            equal(
                a - b,
                order.map_or(0.0, |o| o.filled_delta),
                "filled weight delta",
            )?;
            let Some(order) = order else {
                continue;
            };
            let fee = cost * order.filled_delta.abs() / turnover;
            let reversed = b.abs() > EPS && a.abs() > EPS && b.signum() != a.signum();
            let closes = b.abs() > EPS && (a.abs() <= EPS || reversed);
            let close_fraction = if reversed {
                b.abs() / (b.abs() + a.abs())
            } else {
                1.0
            };
            let closed_id = if closes {
                let i = owner.expect("continuity validated");
                self.marks.dirty.insert(i);
                let cycle = &mut self.cycles[i];
                cycle.trade_cost += fee * close_fraction;
                cycle.fill_count += 1;
                cycle.exit_time = Some(time.to_owned());
                cycle.exit_phase = Some(phase.to_owned());
                self.active.remove(&asset);
                Some(cycle.id.clone())
            } else {
                None
            };
            let mut opened_id = None;
            if a.abs() > EPS && (b.abs() <= EPS || reversed) {
                let id = format!("position_{}", self.cycles.len() + 1);
                let entry_weight = if reversed {
                    a.abs()
                } else {
                    order.filled_delta.abs()
                };
                let entry_fee = if reversed {
                    fee * (1.0 - close_fraction)
                } else {
                    fee
                };
                self.active.insert(asset.clone(), self.cycles.len());
                self.marks.dirty.insert(self.cycles.len());
                self.cycles.push(Cycle {
                    id: id.clone(),
                    asset: asset.clone(),
                    side: a.signum(),
                    entry_time: time.to_owned(),
                    entry_phase: phase.to_owned(),
                    exit_time: None,
                    exit_phase: None,
                    entry_notional: before_equity * entry_weight,
                    gross_pnl: 0.0,
                    trade_cost: entry_fee,
                    borrow_cost: 0.0,
                    fill_count: 1,
                });
                opened_id = Some(id);
            } else if !closes {
                let i = owner.ok_or_else(|| fail("fill does not own a position"))?;
                self.marks.dirty.insert(i);
                let cycle = &mut self.cycles[i];
                cycle.fill_count += 1;
                cycle.trade_cost += fee;
                if a.abs() > b.abs() {
                    cycle.entry_notional += before_equity * order.filled_delta.abs();
                }
            }
            self.fills.push(BTreeMap::from([
                ("Ledger_contract".into(), json!(CONTRACT)),
                ("Time".into(), json!(time)),
                ("Phase".into(), json!(phase)),
                ("Order_id".into(), json!(order.order_id)),
                ("Asset".into(), json!(asset)),
                ("Before_weight".into(), json!(b)),
                ("Target_weight".into(), json!(a)),
                ("Filled_delta".into(), json!(order.filled_delta)),
                (
                    "Filled_notional".into(),
                    json!(before_equity * order.filled_delta.abs()),
                ),
                ("Allocated_cost".into(), json!(fee)),
                ("Closed_trade_id".into(), json!(closed_id)),
                ("Opened_trade_id".into(), json!(opened_id)),
                (
                    "Position_trade_id".into(),
                    json!(owner.map(|i| self.cycles[i].id.clone())),
                ),
            ]));
        }
        self.fees += cost;
        self.reconcile(after_equity)
    }

    pub fn finish(self, equity: f64) -> Result<LedgerTables, LedgerError> {
        self.reconcile(equity)?;
        equal(
            self.cycles.iter().map(Cycle::net_pnl).sum(),
            equity - self.start,
            "position P&L",
        )?;
        equal(
            self.cycles.iter().map(|c| c.trade_cost).sum(),
            self.fees,
            "allocated transaction costs",
        )?;
        equal(
            self.cycles.iter().map(|c| c.borrow_cost).sum(),
            self.borrow,
            "allocated borrow costs",
        )?;
        let closed: Vec<_> = self
            .cycles
            .iter()
            .filter(|c| c.exit_time.is_some())
            .collect();
        let closed_count = closed.len();
        let wins = closed.iter().filter(|c| c.net_pnl() > 0.0).count();
        let closed_pnl: f64 = closed.iter().map(|c| c.net_pnl()).sum();
        let mut summary = BTreeMap::from([
            ("Ledger_contract".into(), json!(CONTRACT)),
            ("Status".into(), json!("validated")),
            (
                "Trade_basis".into(),
                json!("asset_flat_to_flat_weight_position"),
            ),
            ("Value_unit".into(), json!("portfolio_nav_units")),
            ("Start_equity".into(), json!(self.start)),
            ("End_equity".into(), json!(equity)),
            ("Closed_count".into(), json!(closed_count)),
            ("Open_count".into(), json!(self.active.len())),
            ("Fill_count".into(), json!(self.fills.len())),
            ("Win_count".into(), json!(wins)),
            ("Gross_pnl".into(), json!(self.pnl)),
            ("Trade_cost".into(), json!(self.fees)),
            ("Borrow_cost".into(), json!(self.borrow)),
            ("Closed_net_pnl".into(), json!(closed_pnl)),
            (
                "Open_cycle_net_pnl".into(),
                json!(equity - self.start - closed_pnl),
            ),
        ]);
        if self.marks.count > 0 {
            if !self.marks.dirty.is_empty() {
                return Err(fail("uncheckpointed attribution changes"));
            }
            summary.insert("Pnl_contract".into(), json!(attribution::CONTRACT));
            summary.insert("Pnl_row_count".into(), json!(self.marks.rows.len()));
            summary.insert("Valuation_count".into(), json!(self.marks.count));
        }
        let mut cycles = Vec::with_capacity(self.cycles.len());
        for c in self.cycles {
            if c.entry_notional <= 0.0 {
                return Err(fail("non-positive position entry notional"));
            }
            let net = c.net_pnl();
            finite(net / c.entry_notional)?;
            cycles.push(BTreeMap::from([
                ("Ledger_contract".into(), json!(CONTRACT)),
                ("Trade_id".into(), json!(c.id)),
                ("Asset".into(), json!(c.asset)),
                (
                    "Side".into(),
                    json!(if c.side > 0.0 { "long" } else { "short" }),
                ),
                (
                    "Status".into(),
                    json!(if c.exit_time.is_some() {
                        "closed"
                    } else {
                        "open"
                    }),
                ),
                ("Entry_time".into(), json!(c.entry_time)),
                ("Entry_phase".into(), json!(c.entry_phase)),
                ("Exit_time".into(), json!(c.exit_time)),
                ("Exit_phase".into(), json!(c.exit_phase)),
                ("Entry_notional".into(), json!(c.entry_notional)),
                ("Gross_pnl".into(), json!(c.gross_pnl)),
                ("Trade_cost".into(), json!(c.trade_cost)),
                ("Borrow_cost".into(), json!(c.borrow_cost)),
                ("Net_pnl".into(), json!(net)),
                ("Net_return".into(), json!(net / c.entry_notional)),
                ("Fill_count".into(), json!(c.fill_count)),
            ]));
        }
        Ok(LedgerTables {
            cycles,
            fills: self.fills,
            summary: vec![summary],
            pnl: self.marks.rows,
        })
    }
}

#[cfg(test)]
mod tests;
