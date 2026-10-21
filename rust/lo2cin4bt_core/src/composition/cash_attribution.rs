//! Apply the exact NAV units held during each interval to source ledger deltas.
//! Source fills/costs are evidence only: they never debit composed NAV again.
use super::{alignment::Alignment, contracts::*};
use std::collections::BTreeSet;

fn check(actual: f64, expected: f64, message: &str) -> Result<(), CompositionError> {
    if !actual.is_finite()
        || !expected.is_finite()
        || (actual - expected).abs() > 1e-8 * actual.abs().max(expected.abs()).max(1.0)
    {
        return Err(CompositionError::Reconciliation(message.into()));
    }
    Ok(())
}

fn validate(
    source: &StrategySource,
    ledger: &SourceAttribution,
    cancelled: &dyn Fn() -> bool,
) -> Result<(), CompositionError> {
    let fail = || CompositionError::Source {
        source_id: source.identity.candidate_id.clone(),
        message: "invalid valuation P&L evidence".into(),
    };
    if !ledger.starting_nav.is_finite() || ledger.starting_nav <= 0.0 {
        return Err(fail());
    }
    let mut ids = BTreeSet::new();
    for c in &ledger.cycles {
        if c.trade_id.is_empty()
            || !ids.insert(&c.trade_id)
            || c.asset.is_empty()
            || c.asset == "PORTFOLIO"
            || !matches!(c.side.as_str(), "long" | "short")
            || c.exit_time_ms.is_some_and(|exit| exit < c.entry_time_ms)
        {
            return Err(fail());
        }
    }
    let mut equity = ledger.starting_nav;
    let mut cursor = 0;
    for (index, observation) in source.observations.iter().enumerate() {
        if cancelled() {
            return Err(CompositionError::Cancelled);
        }
        while cursor < ledger.flows.len() && ledger.flows[cursor].observation_index == index {
            let f = &ledger.flows[cursor];
            if f.cycle_index >= ledger.cycles.len()
                || !f.gross_pnl.is_finite()
                || [f.trade_cost, f.borrow_cost, f.entry_notional]
                    .iter()
                    .any(|n| !n.is_finite() || *n < 0.0)
            {
                return Err(fail());
            }
            equity += f.gross_pnl - f.trade_cost - f.borrow_cost;
            cursor += 1;
        }
        check(equity, observation.nav, "source valuation ledger/NAV")?;
    }
    if cursor != ledger.flows.len() {
        return Err(fail());
    }
    Ok(())
}

pub(super) fn attribute(
    input: &CompositionInput,
    aligned: &Alignment,
    rows: &[CompositionRow],
    cancelled: &dyn Fn() -> bool,
) -> Result<(Vec<AttributedTrade>, CashAttribution), CompositionError> {
    attribute_with_boundary(input, aligned, rows, false, cancelled)
}

pub(super) fn attribute_analysis(
    input: &CompositionInput,
    aligned: &Alignment,
    rows: &[CompositionRow],
    cancelled: &dyn Fn() -> bool,
) -> Result<(Vec<AttributedTrade>, CashAttribution), CompositionError> {
    attribute_with_boundary(input, aligned, rows, true, cancelled)
}

fn attribute_with_boundary(
    input: &CompositionInput,
    aligned: &Alignment,
    rows: &[CompositionRow],
    exclude_entry_at_start: bool,
    cancelled: &dyn Fn() -> bool,
) -> Result<(Vec<AttributedTrade>, CashAttribution), CompositionError> {
    let evidence_size: usize = input
        .sources
        .iter()
        .filter_map(|s| s.attribution.as_ref())
        .map(|a| a.cycles.len().saturating_add(a.flows.len()))
        .sum();
    if evidence_size > MAX_SOURCE_POINTS {
        return Err(CompositionError::Preflight(
            "trade attribution exceeds evidence budget; no truncation".into(),
        ));
    }
    let start = aligned.times[0];
    let end = *aligned.times.last().unwrap();
    let mut missing = Vec::new();
    let mut trades = Vec::new();
    for (s, source) in input.sources.iter().enumerate() {
        let Some(ledger) = &source.attribution else {
            missing.push(s);
            continue;
        };
        validate(source, ledger, cancelled)?;
        let first = aligned.indices[s][0];
        let mut cursor = ledger
            .flows
            .partition_point(|f| f.observation_index <= first);
        let mut amounts = vec![[0.0; 4]; ledger.cycles.len()];
        let mut seen = BTreeSet::new();
        for i in 1..rows.len() {
            if cancelled() {
                return Err(CompositionError::Cancelled);
            }
            // These are AFTER previous outer fees/transfers, BEFORE current
            // interval returns. They stay constant across all finer source bars.
            let units =
                rows[i - 1].sleeve_values[s] / source.observations[aligned.indices[s][i - 1]].nav;
            let mut interval = 0.0;
            while cursor < ledger.flows.len()
                && ledger.flows[cursor].observation_index <= aligned.indices[s][i]
            {
                let f = &ledger.flows[cursor];
                let cash = [
                    f.gross_pnl * units,
                    f.trade_cost * units,
                    f.borrow_cost * units,
                    f.entry_notional * units,
                ];
                if cash.iter().any(|v| !v.is_finite()) {
                    return Err(CompositionError::Reconciliation(
                        "trade attribution overflow".into(),
                    ));
                }
                seen.insert(f.cycle_index);
                for k in 0..4 {
                    amounts[f.cycle_index][k] += cash[k];
                }
                interval += cash[0] - cash[1] - cash[2];
                cursor += 1;
                if cursor % 1024 == 0 && cancelled() {
                    return Err(CompositionError::Cancelled);
                }
            }
            check(
                interval,
                rows[i].sleeve_pnl[s],
                "per-interval trade/sleeve P&L",
            )?;
        }
        // Sparse ledgers omit unchanged valuations. Preserve every overlapping
        // position, including zero-P&L open/boundary cycles, not just cash movers.
        for (c, cycle) in ledger.cycles.iter().enumerate() {
            if cycle.entry_time_ms <= end && cycle.exit_time_ms.is_none_or(|t| t > start) {
                seen.insert(c);
            }
        }
        for c in seen {
            let cycle = &ledger.cycles[c];
            let a = amounts[c];
            let scope = if cycle.exit_time_ms.is_none_or(|exit| exit > end) {
                "open_at_end"
            } else if cycle.entry_time_ms < start
                || (exclude_entry_at_start && cycle.entry_time_ms == start)
            {
                "boundary_closed"
            } else {
                "closed"
            };
            trades.push(AttributedTrade {
                source_index: s,
                trade_id: cycle.trade_id.clone(),
                asset: cycle.asset.clone(),
                side: cycle.side.clone(),
                entry_time_ms: cycle.entry_time_ms,
                exit_time_ms: cycle.exit_time_ms.filter(|t| *t <= end),
                scope,
                gross_pnl: a[0],
                source_trade_cost: a[1],
                source_borrow_cost: a[2],
                net_pnl: a[0] - a[1] - a[2],
                scaled_new_entry_notional: a[3],
            });
        }
    }
    let closed: Vec<_> = trades.iter().filter(|t| t.scope == "closed").collect();
    let wins: Vec<_> = closed.iter().filter(|t| t.net_pnl > 0.0).collect();
    let losses: Vec<_> = closed.iter().filter(|t| t.net_pnl < 0.0).collect();
    let profit: f64 = wins.iter().map(|t| t.net_pnl).sum();
    let loss: f64 = -losses.iter().map(|t| t.net_pnl).sum::<f64>();
    let fees: f64 = rows.iter().map(|r| r.rebalance_fee).sum();
    let total: f64 = trades.iter().map(|t| t.net_pnl).sum::<f64>() - fees;
    if missing.is_empty() {
        check(
            total,
            rows.last().unwrap().equity - STARTING_INDEX,
            "all trade scopes minus outer fees = NAV change",
        )?;
    }
    let metric = |value, reason| {
        if missing.is_empty() {
            MetricValue::finite(value, reason)
        } else {
            MetricValue::unavailable("source_valuation_pnl_ledger_missing")
        }
    };
    let summary = CashAttribution {
        winning_closed_count: metric(wins.len() as f64, "invalid_trade_count"),
        losing_closed_count: metric(losses.len() as f64, "invalid_trade_count"),
        flat_closed_count: metric(
            (closed.len() - wins.len() - losses.len()) as f64,
            "invalid_trade_count",
        ),
        average_net_pnl: metric(
            closed.iter().map(|t| t.net_pnl).sum::<f64>() / closed.len() as f64,
            "no_closed_asset_trades",
        ),
        payoff_ratio: metric(
            (profit / wins.len() as f64) / (loss / losses.len() as f64),
            "no_winning_or_losing_trades",
        ),
        source_trade_cost_total: metric(
            trades.iter().map(|t| t.source_trade_cost).sum(),
            "nonfinite_trade_cash",
        ),
        source_borrow_cost_total: metric(
            trades.iter().map(|t| t.source_borrow_cost).sum(),
            "nonfinite_trade_cash",
        ),
        basis: if exclude_entry_at_start {
            "analysis_scaled_source_cash_pnl_entry_at_or_before_first_is_boundary.v1"
        } else {
            "scaled_source_valuation_pnl_in_unconverted_research_index_units"
        },
        closed_count: closed.len(),
        closed_net_pnl: metric(
            closed.iter().map(|t| t.net_pnl).sum(),
            "nonfinite_trade_cash",
        ),
        boundary_closed_net_pnl: metric(
            trades
                .iter()
                .filter(|t| t.scope == "boundary_closed")
                .map(|t| t.net_pnl)
                .sum(),
            "nonfinite_trade_cash",
        ),
        open_cycle_net_pnl: metric(
            trades
                .iter()
                .filter(|t| t.scope == "open_at_end")
                .map(|t| t.net_pnl)
                .sum(),
            "nonfinite_trade_cash",
        ),
        gross_profit: metric(profit, "nonfinite_trade_cash"),
        gross_loss: metric(loss, "nonfinite_trade_cash"),
        win_rate: metric(
            wins.len() as f64 / closed.len() as f64,
            "no_closed_asset_trades",
        ),
        average_profit: metric(profit / wins.len() as f64, "no_winning_trades"),
        average_loss: metric(-loss / losses.len() as f64, "no_losing_trades"),
        profit_factor: metric(profit / loss, "no_losing_trades"),
        outer_rebalance_fees: fees,
        reconciled_net_pnl: metric(total, "nonfinite_trade_cash"),
        missing_sources: missing,
    };
    Ok((trades, summary))
}

pub(super) fn period_rows(
    input: &CompositionInput,
    aligned: &Alignment,
    rows: &[CompositionRow],
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<PeriodCashAttributionRow>, CompositionError> {
    let start = aligned.times[0];
    let end = *aligned.times.last().expect("nonempty alignment");
    let mut output = Vec::new();
    for (source_index, source) in input.sources.iter().enumerate() {
        let ledger = source
            .attribution
            .as_ref()
            .ok_or_else(|| CompositionError::Source {
                source_id: source.identity.candidate_id.clone(),
                message: "source valuation P&L ledger missing".into(),
            })?;
        validate(source, ledger, cancelled)?;
        let first = aligned.indices[source_index][0];
        let mut cursor = ledger
            .flows
            .partition_point(|flow| flow.observation_index <= first);
        for interval in 1..rows.len() {
            let units = rows[interval - 1].sleeve_values[source_index]
                / source.observations[aligned.indices[source_index][interval - 1]].nav;
            let mut reconciled = 0.0;
            while cursor < ledger.flows.len()
                && ledger.flows[cursor].observation_index <= aligned.indices[source_index][interval]
            {
                if cancelled() {
                    return Err(CompositionError::Cancelled);
                }
                let flow = &ledger.flows[cursor];
                let cycle = &ledger.cycles[flow.cycle_index];
                let gross = flow.gross_pnl * units;
                let trade_cost = flow.trade_cost * units;
                let borrow_cost = flow.borrow_cost * units;
                let net = gross - trade_cost - borrow_cost;
                if [gross, trade_cost, borrow_cost, net]
                    .iter()
                    .any(|value| !value.is_finite())
                {
                    return Err(CompositionError::Reconciliation(
                        "period cash attribution overflow".into(),
                    ));
                }
                reconciled += net;
                output.push(PeriodCashAttributionRow {
                    time_ms: rows[interval].time_ms,
                    source_index,
                    trade_id: cycle.trade_id.clone(),
                    scope: if cycle.entry_time_ms <= start {
                        "boundary"
                    } else if cycle.exit_time_ms.is_none_or(|time| time > end) {
                        "open_at_end"
                    } else {
                        "closed"
                    },
                    gross_pnl: gross,
                    source_trade_cost: trade_cost,
                    source_borrow_cost: borrow_cost,
                    net_pnl: net,
                });
                cursor += 1;
            }
            check(
                reconciled,
                rows[interval].sleeve_pnl[source_index],
                "period cash attribution/sleeve P&L",
            )?;
        }
    }
    Ok(output)
}
