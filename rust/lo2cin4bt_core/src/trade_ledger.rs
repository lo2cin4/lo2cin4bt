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
mod storage;
pub(crate) use storage::LedgerOutput;
use storage::{CycleStore,StagedOutputs};
mod validation;
pub use attribution::validate_valuation_pnl;
pub(crate) use attribution::reconcile_validated_ledger_nav;
pub use validation::{validate_ledger_tables, validate_ledger_sources, LedgerTableView, LedgerSourceView};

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

#[derive(Debug,Clone,serde::Serialize,serde::Deserialize)]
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
    prior: [f64;4],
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
    cycles: CycleStore,
    active: Owners,
    fills: Rows,
    fill_ids: BTreeSet<String>,
    marks: attribution::Marks,
    retained_bytes: usize,
    retained_limit: usize,
    resource_failed: bool,
    staged: Option<StagedOutputs>,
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
            cycles: CycleStore::inline(),
            active: Owners::new(),
            fills: Vec::new(),
            fill_ids: BTreeSet::new(),
            marks: attribution::Marks::default(),
            retained_bytes: 0,
            retained_limit: 64*1024*1024,
            resource_failed: false,
            staged: None,
        })
    }

    fn reserve_history(&mut self,bytes:usize)->Result<(),LedgerError> {
        if self.staged.is_some() {return Ok(());}
        let next=self.retained_bytes.checked_add(bytes).ok_or_else(||fail("ledger resource budget overflow"))?;
        if next>self.retained_limit {self.resource_failed=true;return Err(fail("retained ledger resource budget exceeded; full history was not published"));}
        self.retained_bytes=next;Ok(())
    }
    fn reserve_row(&mut self,row:&BTreeMap<String,Value>)->Result<(),LedgerError> {
        struct Counter(usize);
        impl std::io::Write for Counter {
            fn write(&mut self,bytes:&[u8])->std::io::Result<usize> {
                self.0=self.0.checked_add(bytes.len()).ok_or_else(||std::io::Error::other("row size overflow"))?;
                if self.0>16*1024*1024 {return Err(std::io::Error::other("ledger row resource budget exceeded"));}Ok(bytes.len())
            }
            fn flush(&mut self)->std::io::Result<()> {Ok(())}
        }
        let mut count=Counter(0);serde_json::to_writer(&mut count,row).map_err(|e|fail(e.to_string()))?;
        self.reserve_history(count.0.checked_mul(4).and_then(|n|n.checked_add(row.len()*384)).ok_or_else(||fail("row resource budget overflow"))?)
    }

    pub fn owners(&self) -> Owners {
        self.active.clone()
    }

    /// Restore ownership at the prior close. Carried quantities are not
    /// executions and incur no new commissions, turnover, or cash flows.
    pub(crate) fn restore_long_owners(&mut self, time: &str, weights: &Weights) -> Result<(), LedgerError> {
        if self.cycles.len() != 0 || time.is_empty() || weights.len() > 65536 {
            return Err(fail("invalid opening position checkpoint"));
        }
        for (asset, &weight) in weights {
            finite(weight)?;
            if weight < 0.0 || asset.is_empty() {
                return Err(fail("invalid long position checkpoint"));
            }
            if weight <= EPS { continue; }
            let index = self.cycles.len();
            self.reserve_history(4096 + 4 * (asset.len() + time.len()))?;
            self.active.insert(asset.clone(), index);
            self.marks.dirty.insert(index);
            self.cycles.push(Cycle {
                id: format!("position_{}", index + 1),
                asset: asset.clone(), side: 1.0,
                entry_time: time.to_owned(), entry_phase: "close".into(),
                exit_time: None, exit_phase: None,
                entry_notional: self.start * weight, gross_pnl: 0.0,
                trade_cost: 0.0, borrow_cost: 0.0, fill_count: 0, prior: [0.0;4],
            })?;
        }
        Ok(())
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
            let mut cycle=self.cycles.get(owner)?;
            cycle.gross_pnl += value;
            self.cycles.put(owner,cycle)?;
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
            let mut cycle = self.cycles.get(owner).map_err(|_|fail("invalid borrow owner"))?;
            if cycle.asset != *asset || cycle.side >= 0.0 {
                return Err(fail("invalid short borrow owner"));
            }
            cycle.borrow_cost += cost;
            self.cycles.put(owner,cycle)?;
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
        if time.len()>65536 || phase.len()>65536 || before.keys().chain(after.keys()).any(|key|key.len()>65536)
            || orders.iter().any(|order|order.asset.len()>65536 || order.order_id.len()>65536)
            || (self.staged.is_none() && (self.cycles.len()>=65536 || self.fills.len().saturating_add(orders.len())>65536)) {
            self.resource_failed=true;return Err(fail("ledger identity/count resource budget exceeded"));
        }
        let identity_bytes=before.keys().chain(after.keys()).map(String::len)
            .chain(orders.iter().map(|order|order.asset.len()+order.order_id.len())).try_fold(0usize,usize::checked_add);
        if identity_bytes.is_none_or(|n|n>16*1024*1024) || before.len()>65536 || after.len()>65536 || self.resource_failed {
            self.resource_failed=true;return Err(fail("ledger identity resource budget exceeded"));
        }
        self.reconcile(before_equity)?;
        if time.is_empty() || phase.is_empty() {
            return Err(fail("missing execution time/phase"));
        }
        finite(after_equity)?;
        if before_equity < 0.0 || after_equity < 0.0 {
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
                || !self.register_fill(&order.order_id)?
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
            let owner_side=owner.map(|i|self.cycles.get(i).map(|cycle|cycle.side)).transpose()?;
            if (b.abs() > EPS) != owner.is_some()
                || owner_side.is_some_and(|side| side != b.signum())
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
                self.reserve_history(1024+time.len()*4+phase.len()*4)?;
                self.marks.dirty.insert(i);
                let mut cycle = self.cycles.get(i)?;
                cycle.trade_cost += fee * close_fraction;
                cycle.fill_count += 1;
                cycle.exit_time = Some(time.to_owned());
                cycle.exit_phase = Some(phase.to_owned());
                let id=cycle.id.clone();
                self.cycles.put(i,cycle)?;
                self.active.remove(&asset);
                Some(id)
            } else {
                None
            };
            let mut opened_id = None;
            if a.abs() > EPS && (b.abs() <= EPS || reversed) {
                if before_equity <= 0.0 || after_equity <= 0.0 {
                    return Err(fail("non-positive execution equity"));
                }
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
                self.reserve_history(4096+4*(asset.len()+time.len()+phase.len()))?;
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
                    prior: [0.0;4],
                })?;
                opened_id = Some(id);
            } else if !closes {
                let i = owner.ok_or_else(|| fail("fill does not own a position"))?;
                self.marks.dirty.insert(i);
                let mut cycle = self.cycles.get(i)?;
                cycle.fill_count += 1;
                cycle.trade_cost += fee;
                if a.abs() > b.abs() {
                    if before_equity <= 0.0 || after_equity <= 0.0 {
                        return Err(fail("non-positive execution equity"));
                    }
                    cycle.entry_notional += before_equity * order.filled_delta.abs();
                }
                self.cycles.put(i,cycle)?;
            }
            let prior_id=owner.map(|i|self.cycles.get(i).map(|cycle|cycle.id)).transpose()?;
            let fill_row=BTreeMap::from([
                ("Ledger_contract".into(), json!(CONTRACT)),
                ("Time".into(), json!(time)),
                ("Phase".into(), json!(phase)),
                ("Order_id".into(), json!(order.order_id)),
                ("Asset".into(), json!(asset)),
                ("Before_weight".into(), json!(b)),
                ("Target_weight".into(), json!(a)),
                ("Filled_delta".into(), json!(order.filled_delta)),
                ("Pre_fill_equity".into(), json!(before_equity)),
                (
                    "Filled_notional".into(),
                    json!(before_equity * order.filled_delta.abs()),
                ),
                ("Allocated_cost".into(), json!(fee)),
                ("Closed_trade_id".into(), json!(closed_id)),
                ("Opened_trade_id".into(), json!(opened_id)),
                (
                    "Position_trade_id".into(),
                    json!(prior_id),
                ),
            ]);
            self.append_fill(fill_row)?;
        }
        self.fees += cost;
        self.reconcile(after_equity)
    }

    fn finish_summary(&self,equity:f64)->Result<BTreeMap<String,Value>,LedgerError> {
        self.finish_summary_with_control(equity,&||false)
    }
    fn finish_summary_with_control(&self, equity: f64,canceled:&dyn Fn()->bool) -> Result<BTreeMap<String,Value>, LedgerError> {
        let cycles=||self.cycles.iter().map(|cycle|if canceled() {Err(fail("canceled"))} else {cycle});
        if self.resource_failed {return Err(fail("ledger resource budget failure prevents publication"));}
        self.reconcile(equity)?;
        equal(
            cycles().map(|c|c.map(|c|c.net_pnl())).sum::<Result<f64,LedgerError>>()?,
            equity - self.start,
            "position P&L",
        )?;
        equal(
            cycles().map(|c|c.map(|c|c.trade_cost)).sum::<Result<f64,LedgerError>>()?,
            self.fees,
            "allocated transaction costs",
        )?;
        equal(
            cycles().map(|c|c.map(|c|c.borrow_cost)).sum::<Result<f64,LedgerError>>()?,
            self.borrow,
            "allocated borrow costs",
        )?;
        let closed_count=cycles().try_fold(0usize,|n,c|Ok::<_,LedgerError>(n+usize::from(c?.exit_time.is_some())))?;
        let wins=cycles().try_fold(0usize,|n,c|{let c=c?;Ok::<_,LedgerError>(n+usize::from(c.exit_time.is_some()&&c.net_pnl()>0.0))})?;
        let closed_pnl=cycles().filter_map(|c|match c {
            Ok(c) if c.exit_time.is_some()=>Some(Ok(c.net_pnl())),Ok(_)=>None,Err(e)=>Some(Err(e)),
        }).sum::<Result<f64,LedgerError>>()?;
        let open_pnl=cycles().filter_map(|c|match c {
            Ok(c) if c.exit_time.is_none()=>Some(Ok(c.net_pnl())),Ok(_)=>None,Err(e)=>Some(Err(e)),
        }).sum::<Result<f64,LedgerError>>()?;
        let mut summary = BTreeMap::from([
            ("Fill_notional_basis".into(), json!("pre_fill_equity")),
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
            ("Fill_count".into(), json!(self.fill_count())),
            ("Win_count".into(), json!(wins)),
            ("Gross_pnl".into(), json!(self.pnl)),
            ("Trade_cost".into(), json!(self.fees)),
            ("Borrow_cost".into(), json!(self.borrow)),
            ("Closed_net_pnl".into(), json!(closed_pnl)),
            (
                "Open_cycle_net_pnl".into(),
                json!(open_pnl),
            ),
        ]);
        if self.marks.count > 0 {
            if !self.marks.dirty.is_empty() {
                return Err(fail("uncheckpointed attribution changes"));
            }
            summary.insert("Pnl_contract".into(), json!(attribution::CONTRACT));
            summary.insert("Pnl_row_count".into(), json!(self.pnl_count()));
            summary.insert("Valuation_count".into(), json!(self.marks.count));
        }
        Ok(summary)
    }
    pub fn finish(self,equity:f64)->Result<LedgerTables,LedgerError> {
        if self.staged.is_some() {return Err(fail("staged ledger requires bounded result sources"));}
        let summary=self.finish_summary(equity)?;
        let cycles=self.cycles.iter().map(|c|cycle_row(c?)).collect::<Result<Rows,LedgerError>>()?;
        Ok(LedgerTables {cycles,fills:self.fills,summary:vec![summary],pnl:self.marks.rows})
    }

}

fn cycle_row(c:Cycle)->Result<BTreeMap<String,Value>,LedgerError> {
    if c.entry_notional<=0.0 {return Err(fail("non-positive position entry notional"));}
    let net=c.net_pnl();finite(net/c.entry_notional)?;
    Ok(BTreeMap::from([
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
    ]))
}
#[cfg(test)]
mod tests;
