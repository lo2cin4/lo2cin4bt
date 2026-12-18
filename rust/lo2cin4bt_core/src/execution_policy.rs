//! Optional policies on the existing daily portfolio driver.
use crate::bar_aggregation::SourceBar;
use crate::cash_quantity::ScaleSpec;
use crate::engine_request::{ContractBarUnitV1, EngineRequestV2, OperationId};
use crate::panel_pit::utc;
use crate::runtime_route::{CashSchema, CompiledRoutePlan, RuntimeRoute};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) mod tranches;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    pub overlapping_tranches: TranchePolicy,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TranchePolicy {
    pub tranche_hold_sessions: usize,
    pub events: Vec<Event>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub tranche_id: String,
    pub symbol: String,
    pub available_at: String,
    pub shares: i64,
    pub direction: Direction,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Long,
    Short,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CostModel {
    pub liquidity_impact: LiquidityImpact,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiquidityImpact {
    pub lookback_sessions: usize,
    pub base_bps: f64,
    pub impact_coeff: f64,
    pub cap_bps: f64,
}

#[derive(Debug, Serialize)]
pub(crate) struct Impact {
    pub order_notional: f64,
    pub adv: f64,
    pub sigma: f64,
    pub impact_bps: f64,
    pub through_session: String,
}

impl Impact {
    pub(crate) fn nano_bps(&self) -> i64 {
        (self.impact_bps * 1e9).round() as i64
    }
}

pub(crate) type Splits = BTreeMap<String, BTreeMap<String, f64>>;
pub(crate) fn split_history(
    stock: &BTreeMap<String, crate::market_data_kernel::StockBasisRow>,
) -> Splits {
    let mut history = Splits::new();
    for row in stock.values().filter(|r| r.scope == "execution_parent") {
        if let Some(factor) = row.stock_splits.filter(|v| *v != 0.) {
            history
                .entry(row.symbol.clone())
                .or_default()
                .insert(row.session_label.clone(), factor);
        }
    }
    history
}

impl LiquidityImpact {
    fn validate(&self) -> Result<(), String> {
        if self.lookback_sessions < 2
            || !(0.0..10000.).contains(&self.cap_bps)
            || !(0.0..=self.cap_bps).contains(&self.base_bps)
            || !self.impact_coeff.is_finite()
            || self.impact_coeff <= 0.0
            || self.cap_bps <= self.base_bps
        {
            return Err("liquidity_impact requires at least two returns, positive coefficient and 0 <= base_bps < cap_bps < 10000".into());
        }
        Ok(())
    }

    /// Requested quantity times the unimpacted execution price. Every ADV
    /// observation and each return ends strictly before the matching session.
    pub(crate) fn quote(
        &self,
        bars: &[SourceBar],
        splits: Option<&BTreeMap<String, f64>>,
        label: &str,
        quantity: i64,
        price: i64,
        scales: &ScaleSpec,
    ) -> Result<Impact, String> {
        self.validate()?;
        let end = bars.partition_point(|b| b.session_label.as_str() < label);
        let current = bars
            .get(end)
            .filter(|b| b.session_label == label)
            .ok_or("missing execution session")?;
        let cutoff = utc(&current.bar_open_timestamp)?;
        let start = end
            .checked_sub(self.lookback_sessions)
            .and_then(|n| n.checked_sub(1))
            .ok_or("insufficient completed ADV history")?;
        let history = &bars[start..end];
        let mut total = 0.;
        let mut mean = 0.;
        let mut m2 = 0.;
        for (i, bar) in history.iter().enumerate() {
            if !bar.close.is_finite() || bar.close <= 0. || utc(&bar.available_timestamp)? >= cutoff
            {
                return Err("invalid or unavailable liquidity history".into());
            }
            if i == 0 {
                continue;
            }
            if !bar.volume.is_finite()
                || bar.volume <= 0.
                || history[i - 1].session_label >= bar.session_label
            {
                return Err("missing or zero ADV observation".into());
            }
            total += bar.close * bar.volume;
            // Financial bars are in each day's actual share units. Convert
            // the prior close to today's units only on a known split date.
            let factor = splits
                .and_then(|s| s.get(&bar.session_label))
                .copied()
                .unwrap_or(1.);
            if !factor.is_finite() || factor <= 0. {
                return Err("invalid split in liquidity history".into());
            }
            let ret = crate::computed_fields::returns::simple_return(
                bar.close,
                history[i - 1].close / factor,
            );
            let delta = ret - mean;
            mean += delta / i as f64;
            m2 += delta * (ret - mean);
        }
        let adv = total / self.lookback_sessions as f64;
        let sigma = (m2 / self.lookback_sessions as f64).sqrt();
        let order_notional = price as f64 * quantity as f64
            / 10f64.powi((scales.price_scale + scales.quantity_scale) as i32);
        if !(adv > 0.
            && adv.is_finite()
            && sigma.is_finite()
            && order_notional > 0.
            && order_notional.is_finite())
        {
            return Err("invalid ADV, volatility or order notional".into());
        }
        let impact_bps = (self.base_bps
            + self.impact_coeff * sigma * (order_notional / adv).sqrt())
        .min(self.cap_bps);
        Ok(Impact {
            order_notional,
            adv,
            sigma,
            impact_bps,
            through_session: history.last().unwrap().session_label.clone(),
        })
    }
}

pub(crate) fn operations(
    data: &Value,
    owner: &Value,
    rebalance: &Value,
) -> Vec<(&'static str, &'static str)> {
    [
        (
            data.get("panel_pit").is_some(),
            "multi_asset.data",
            "data.panel_pit",
        ),
        (
            owner.get("execution").is_some(),
            "multi_asset.execution",
            "execution.overlapping_tranches",
        ),
        (
            owner.get("cost_model").is_some(),
            "multi_asset.execution",
            "cost_model.liquidity_impact",
        ),
        (
            rebalance.get("partial_adjustment_rate").is_some(),
            "multi_asset.allocation",
            "rebalance.partial_adjustment_rate",
        ),
    ]
    .into_iter()
    .filter_map(|(yes, site, name)| yes.then_some((site, name)))
    .collect()
}

pub(crate) fn validate(r: &EngineRequestV2, compiled: Option<CompiledRoutePlan>) -> Result<(), String> {
    let data = &r.data_requirements;
    let sim = &r.simulation;
    let plan = &r.strategy.decision_plan;
    let partial = plan.rebalance.get("partial_adjustment_rate").is_some();
    for (present, op) in [
        (data.panel_pit.is_some(), OperationId::PanelPit),
        (sim.cost_model.is_some(), OperationId::LiquidityImpact),
        (sim.execution.is_some(), OperationId::OverlappingTranches),
        (partial, OperationId::PartialAdjustmentRate),
    ] {
        if plan.required_operations.contains(&op) != present {
            return Err(format!("operation and policy differ: {op:?}"));
        }
    }
    if let Some(panel) = &data.panel_pit {
        panel.validate(r)?;
    }
    if sim.execution.is_none() && sim.cost_model.is_none() {
        return Ok(());
    }
    let cap = sim
        .cash_quantity_capability
        .as_ref()
        .ok_or("daily execution policies require a quantity portfolio")?;
    let binding = &r.strategy.stream_binding;
    if !matches!(
        compiled.and_then(|p| p.cash),
        Some(CashSchema::Scheduled | CashSchema::StockMargin)
    ) || binding.execution_stream_id != binding.decision_stream_id
        || !data.bar_time.streams.iter().any(|s| {
            s.stream_id == binding.execution_stream_id
                && s.bar_spec.unit == ContractBarUnitV1::Day
                && s.bar_spec.step == 1
        })
        || sim
            .account
            .dividend_reinvestment_policy
            .as_ref()
            .is_some_and(|p| p["mode"] != "none")
    {
        return Err("daily execution policies require a shared daily v4/v5 portfolio without dividend reinvestment".into());
    }
    let calendars = crate::exchange_calendar::resolve_asset_calendars(data)?;
    if !calendars.iter().all(|c| Some(c) == calendars.first()) {
        return Err("common calendar required".into());
    }
    if let Some(cost) = &sim.cost_model {
        cost.liquidity_impact.validate()?;
        if cap["slippage_model"]["bps"].as_i64() != Some(0)
            || sim.fill_model["cost"]["slippage"].as_f64() != Some(0.)
            || !(matches!(
                compiled.map(|p| p.route),
                Some(RuntimeRoute::DailyRank | RuntimeRoute::FixedAllocation)
            ) || sim.execution.is_some())
        {
            return Err(
                "liquidity_impact replaces fixed slippage on daily rank, fixed and tranche orders"
                    .into(),
            );
        }
    }
    if let Some(exec) = &sim.execution {
        let p = &exec.overlapping_tranches;
        if plan.allocation != serde_json::json!({"method":"event_tranches"})
            || !plan.computed_fields.is_empty()
            || plan.selection != serde_json::json!({})
            || plan.signals != serde_json::json!({})
            || plan.rebalance != serde_json::json!({})
            || sim
                .fill_model
                .get("actions")
                .is_some_and(|a| a != &serde_json::json!([]))
            || sim.fill_model["price"] != "next_open"
            || compiled.and_then(|p| p.cash) != Some(CashSchema::StockMargin)
            || cap["stock_margin_policy"]["short_borrow_rate_annual"].as_f64() != Some(0.)
            || sim.account.idle_cash_interest_policy.is_some()
            || p.tranche_hold_sessions == 0
            || p.events.is_empty()
            || sim.risk["max_gross_exposure"]
                .as_f64()
                .is_none_or(|v| v <= 0.)
            || compiled.map(|p| p.route) != Some(RuntimeRoute::CalendarOverlay)
        {
            return Err("event_tranches requires independent next-open events, positive holding sessions and stock margin with zero borrow and interest".into());
        }
        let mut ids = BTreeSet::new();
        for event in &p.events {
            utc(&event.available_at)?;
            if event.tranche_id.trim().is_empty()
                || !ids.insert(&event.tranche_id)
                || !data.symbols.contains(&event.symbol)
                || event.shares <= 0
                || (event.direction == Direction::Short && sim.risk["allow_short"] != true)
            {
                return Err("invalid or duplicate tranche identity, direction or size".into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn impact_requires_usable_prior_bars_and_adjusts_split_return() {
        let model = LiquidityImpact {
            lookback_sessions: 2,
            base_bps: 1.,
            impact_coeff: 1000.,
            cap_bps: 5.,
        };
        let scales = ScaleSpec {
            price_scale: 0,
            quantity_scale: 0,
            money_scale: 0,
            price_increment: 1,
            quantity_increment: 1,
            money_increment: 1,
        };
        let mut bars: Vec<_> = [100., 50., 50., 100.]
            .into_iter()
            .enumerate()
            .map(|(i, close)| {
                let label = format!("2025-06-0{}", i + 2);
                SourceBar {
                    stream_id: "daily".into(),
                    external_execution_sequence: i as u64,
                    bar_open_timestamp: format!("{label}T13:30:00Z"),
                    event_timestamp: format!("{label}T20:00:00Z"),
                    available_timestamp: format!("{label}T20:00:00Z"),
                    session_label: label,
                    open: close,
                    high: close,
                    low: close,
                    close,
                    volume: 100.,
                }
            })
            .collect();
        let split = BTreeMap::from([("2025-06-03".to_owned(), 2.)]);
        let quote =
            |bars: &[SourceBar]| model.quote(bars, Some(&split), "2025-06-05", 100, 100, &scales);
        assert_eq!(quote(&bars).unwrap().impact_bps, 1.);
        assert!(quote(&bars[1..]).is_err());
        bars[3].volume = 0.;
        bars[3].close = 1.;
        assert_eq!(quote(&bars).unwrap().adv, 5000.);
        bars[2].close = 100.;
        assert_eq!(quote(&bars).unwrap().impact_bps, 5.);
        bars[2].volume = 0.;
        assert!(quote(&bars).is_err());
        bars[2].volume = f64::NAN;
        assert!(quote(&bars).is_err());
        bars[2].volume = 100.;
        bars[2].available_timestamp = bars[3].bar_open_timestamp.clone();
        assert!(quote(&bars).is_err());
    }
}
