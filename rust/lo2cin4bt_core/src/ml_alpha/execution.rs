//! Daily open execution on the existing weight timeline. The static calendar
//! owns session windows. The caller must supply both observed prices.
use super::{hash_json, read_signal, AlphaResult, SignalRow, SignalTable};
use crate::{
    computed_fields::returns::simple_return,
    fill_terms::ExecutionCosts,
    run_timeline_accounting,
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId, StaticSessionWindow},
    TimelineAccountingConfig, TimelineAccountingInput, TimelineAccountingSummary,
    TimelineActionInput, TimelineCheckpointInput,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyBar {
    pub session: String,
    pub open: f64,
    pub close: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Market {
    pub calendar: StaticCalendarId,
    pub bars: BTreeMap<String, Vec<DailyBar>>,
}

pub(super) struct Clock {
    pub sessions: Vec<StaticSessionWindow>,
    pub opens: Vec<i64>,
    pub closes: Vec<i64>,
}

impl Market {
    pub(super) fn clock(&self) -> AlphaResult<Clock> {
        let first = self.bars.values().next().ok_or("missing price panel")?;
        let start = first.first().ok_or("empty price panel")?.session.parse()?;
        let end = first.last().ok_or("empty price panel")?.session.parse()?;
        let sessions = static_sessions_in_range(self.calendar, start, end)?;
        for (symbol, bars) in &self.bars {
            if symbol.trim() != symbol
                || symbol.is_empty()
                || bars.len() != sessions.len()
                || bars.iter().zip(&sessions).any(|(bar, s)| {
                    bar.session != s.session_label
                        || [bar.open, bar.close]
                            .iter()
                            .any(|p| !p.is_finite() || *p <= 0.)
                })
            {
                return Err(format!(
                    "invalid open/close or missing, duplicate or unordered session for {symbol}"
                )
                .into());
            }
        }
        let nanos = |d: chrono::DateTime<chrono::Utc>| {
            d.timestamp_nanos_opt()
                .ok_or("clock outside UTC nanosecond range")
        };
        let opens = sessions
            .iter()
            .map(|s| nanos(s.open_utc))
            .collect::<Result<_, _>>()?;
        let closes = sessions
            .iter()
            .map(|s| nanos(s.close_utc))
            .collect::<Result<_, _>>()?;
        Ok(Clock {
            sessions,
            opens,
            closes,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Allocation {
    /// Equal weights among up to N strictly positive scores.
    TopPositive(usize),
    /// Positive bets retain magnitude. Scale down gross above 100%.
    LongBets,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    pub starting_equity: f64,
    pub transaction_cost: f64,
    pub slippage: f64,
    pub allocation: Allocation,
}

impl Execution {
    pub(super) fn config(
        &self,
        calendar: StaticCalendarId,
    ) -> AlphaResult<TimelineAccountingConfig> {
        let days = if calendar == StaticCalendarId::Crypto247 {
            365
        } else {
            252
        };
        let costs = ExecutionCosts::parse(&serde_json::json!({
            "transaction_cost":self.transaction_cost,"slippage":self.slippage,
            "short_borrow_rate_annual":0.0,"borrow_day_count":days,
        }))
        .map_err(|e| e.to_string())?;
        if !self.starting_equity.is_finite()
            || self.starting_equity <= 0.
            || matches!(self.allocation, Allocation::TopPositive(0))
        {
            return Err("expected positive starting equity and position count".into());
        }
        Ok(TimelineAccountingConfig {
            starting_equity: self.starting_equity,
            metric_time_unit: days,
            cost_rate: costs.cost_rate,
            ..Default::default()
        })
    }

    fn weights(&self, active: &BTreeMap<&str, &SignalRow>) -> AlphaResult<BTreeMap<String, f64>> {
        let mut targets = BTreeMap::new();
        match self.allocation {
            Allocation::TopPositive(n) => {
                let mut ranked: Vec<_> = active.values().filter(|r| r.score > 0.).collect();
                ranked.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.symbol.cmp(&b.symbol)));
                ranked.truncate(n);
                for row in &ranked {
                    targets.insert(row.symbol.clone(), 1. / ranked.len() as f64);
                }
            }
            Allocation::LongBets => {
                for row in active.values() {
                    let w = row.bet_size.ok_or("long_bets needs a sized signal")?;
                    if w > 0. {
                        targets.insert(row.symbol.clone(), w);
                    }
                }
                let gross = targets.values().sum::<f64>().max(1.);
                for v in targets.values_mut() {
                    *v /= gross;
                }
            }
        }
        Ok(targets)
    }
}

/// Reload the committed signal, verify the exact supplied price panel and
/// submit open targets and overnight/intraday marks to shared cash accounting.
pub fn backtest_signal(
    root: &Path,
    market: &Market,
    execution: &Execution,
) -> AlphaResult<TimelineAccountingSummary> {
    execute(&read_signal(root)?, market, execution)
}

pub(super) fn execute(
    table: &SignalTable,
    market: &Market,
    execution: &Execution,
) -> AlphaResult<TimelineAccountingSummary> {
    let source = &table.manifest.source;
    if !source.holdout_sealed
        || hash_json(market)? != source.dataset_sha256
        || !source.factor_hashes.keys().eq(market.bars.keys())
    {
        return Err("unsealed holdout or mismatched execution dataset".into());
    }
    let clock = market.clock()?;
    let config = execution.config(market.calendar)?;
    let policy = &source.fold_policy;
    let boundary = clock
        .closes
        .binary_search(&policy.holdout_start_ts)
        .map_err(|_| "unknown holdout boundary")?;
    if boundary <= policy.warmup_bars
        || boundary >= clock.closes.len().saturating_sub(policy.horizon_bars)
        || policy.warmup_bars
            <= policy
                .horizon_bars
                .saturating_add(policy.embargo_bars)
                .saturating_add(1)
    {
        return Err("inconsistent signal training or holdout boundary".into());
    }
    let mut schedule = vec![Vec::new(); clock.sessions.len()];
    let mut flatten = vec![Vec::new(); clock.sessions.len()];
    for (symbol, origins) in &source.missing_feature_origins {
        for &origin in origins {
            if origin >= clock.sessions.len().saturating_sub(policy.horizon_bars) {
                return Err("missing feature outside prediction grid".into());
            }
            flatten[origin + 1].push(symbol.as_str());
        }
    }
    for row in &table.rows {
        let origin = clock
            .closes
            .binary_search(&row.decision_ts)
            .map_err(|_| "unknown alpha decision close")?;
        let expected_fold = if origin >= boundary {
            (boundary - policy.warmup_bars).div_ceil(policy.fold_bars)
        } else {
            origin
                .checked_sub(policy.warmup_bars)
                .ok_or("signal inside training warmup")?
                / policy.fold_bars
        };
        if source
            .missing_feature_origins
            .get(&row.symbol)
            .is_some_and(|origins| origins.binary_search(&origin).is_ok())
        {
            return Err("signal contradicts missing feature".into());
        }
        if row.fold_id as usize != expected_fold {
            return Err("signal assigned to incorrect prediction fold".into());
        }
        if origin
            .checked_add(source.fold_policy.horizon_bars)
            .and_then(|i| clock.closes.get(i))
            != Some(&row.horizon_end_ts)
        {
            return Err("alpha horizon does not match market".into());
        }
        let first = clock
            .opens
            .partition_point(|&ts| ts < row.available_ts)
            .max(origin + 1);
        if first < schedule.len() && clock.opens[first] < row.horizon_end_ts {
            schedule[first].push(row);
        }
    }
    let mut active: BTreeMap<&str, &SignalRow> = BTreeMap::new();
    let mut canceled_through = BTreeMap::new();
    let mut checkpoints = Vec::with_capacity(2 * clock.sessions.len());
    for (i, incoming) in schedule.into_iter().enumerate() {
        let open = clock.opens[i];
        active.retain(|_, r| r.horizon_end_ts > open);
        for &symbol in &flatten[i] {
            active.remove(symbol);
            canceled_through.insert(symbol, clock.closes[i - 1]);
        }
        for row in incoming {
            if canceled_through
                .get(row.symbol.as_str())
                .is_some_and(|&ts| row.decision_ts <= ts)
            {
                continue;
            }
            // A delayed older publication must not displace a newer signal.
            if active
                .get(row.symbol.as_str())
                .is_none_or(|last| last.decision_ts < row.decision_ts)
            {
                active.insert(&row.symbol, row);
            }
        }
        let target_weights = execution.weights(&active)?;
        // Schedule expiry from information already known at this open. Never
        // carry an expired trade across an overnight gap or re-rank at close.
        let mut remaining = target_weights.clone();
        remaining.retain(|s, _| active[s.as_str()].horizon_end_ts > clock.closes[i]);
        let exits = if remaining.len() < target_weights.len() {
            vec![TimelineActionInput {
                action: "set_target_weights".into(),
                target_weights: remaining,
                reason: Some("alpha horizon expiry".into()),
            }]
        } else {
            vec![]
        };
        let date = &clock.sessions[i].session_label;
        let mut overnight = BTreeMap::new();
        let mut intraday = BTreeMap::new();
        for (symbol, bars) in &market.bars {
            if i > 0 {
                overnight.insert(
                    symbol.clone(),
                    simple_return(bars[i].open, bars[i - 1].close),
                );
            }
            intraday.insert(symbol.clone(), simple_return(bars[i].close, bars[i].open));
        }
        checkpoints.push(TimelineCheckpointInput {
            date: date.clone(),
            phase: "open".into(),
            returns: overnight,
            actions: vec![TimelineActionInput {
                action: "set_target_weights".into(),
                target_weights,
                reason: Some(source.signal_id.clone()),
            }],
        });
        checkpoints.push(TimelineCheckpointInput {
            date: date.clone(),
            phase: "close".into(),
            returns: intraday,
            actions: exits,
        });
    }
    Ok(run_timeline_accounting(TimelineAccountingInput {
        config,
        checkpoints,
    })?)
}
