use std::collections::HashSet;

use chrono::{Datelike, TimeZone, Utc};

use super::contracts::*;
use crate::candidate_identity::parse_candidate_id;

pub(super) struct Alignment {
    pub period: SamplingPeriod,
    pub times: Vec<i64>,
    /// [source][aligned observation] -> complete source row index.
    pub indices: Vec<Vec<usize>>,
}

fn invalid(message: impl Into<String>) -> CompositionError {
    CompositionError::Preflight(message.into())
}

pub(super) fn validate(input: &CompositionInput) -> Result<(), CompositionError> {
    validate_controls(
        &input.config,
        &input
            .sources
            .iter()
            .map(|s| s.weight_bps)
            .collect::<Vec<_>>(),
    )?;
    validate_sources(&input.sources)
}

/// Shared metadata-only preflight, also used before any saved table is opened.
pub fn validate_controls(
    config: &CompositionConfig,
    weights: &[u32],
) -> Result<(), CompositionError> {
    if config.schema_version != CONTRACT {
        return Err(invalid("unsupported schema_version"));
    }
    validate_weights(weights)?;
    if config.rebalance_fee_bps >= 10_000
        || !config.risk_free_rate_annual.is_finite()
        || config.risk_free_rate_annual <= -1.0
        || !(3..=10_000).contains(&config.rolling_window)
    {
        return Err(invalid(
            "invalid fee, annual risk-free rate or rolling window",
        ));
    }
    if (config.mode == AllocationMode::Periodic) != config.rebalance_schedule.is_some()
        || (config.mode == AllocationMode::InitialOnly && config.rebalance_fee_bps != 0)
    {
        return Err(invalid(
            "allocation mode, rebalance schedule and fee disagree",
        ));
    }
    if config.rolling_pairs.len() > 4 {
        return Err(invalid("at most four rolling pairs per request"));
    }
    let mut pairs = HashSet::new();
    for &[a, b] in &config.rolling_pairs {
        if a >= b || b >= weights.len() || !pairs.insert((a, b)) {
            return Err(invalid(
                "rolling pairs must be unique, ordered source indices",
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_weights(weights: &[u32]) -> Result<(), CompositionError> {
    if weights.is_empty() || weights.len() > MAX_SOURCES {
        return Err(invalid("source count must be 1..32"));
    }
    if weights.iter().map(|w| u64::from(*w)).sum::<u64>() != 10_000 || weights.contains(&0) {
        return Err(invalid(
            "positive active weights must sum to exactly 10000 bps",
        ));
    }
    Ok(())
}

pub(super) fn validate_sources(sources: &[StrategySource]) -> Result<(), CompositionError> {
    let count: usize = sources.iter().map(|s| s.observations.len()).sum();
    if count > MAX_SOURCE_POINTS {
        return Err(invalid(
            "complete source observations exceed resource budget",
        ));
    }
    let mut identities = HashSet::new();
    for source in sources {
        let identity = &source.identity;
        let fail = |message: &str| CompositionError::Source {
            source_id: format!("{} / {}", identity.run_id, identity.candidate_id),
            message: message.to_owned(),
        };
        parse_candidate_id(&identity.candidate_id)
            .map_err(|_| fail("noncanonical candidate identity"))?;
        if identity.run_id.is_empty()
            || identity.data_version.is_empty()
            || !valid_hash(&identity.result_hash)
            || !valid_hash(&identity.parameter_hash)
            || !identities.insert((&identity.run_id, &identity.candidate_id))
        {
            return Err(fail("missing provenance or duplicate source identity"));
        }
        if !source.cash_flow_adjusted || source.valuation_currency.trim().is_empty() {
            return Err(fail(
                "requires cash-flow-adjusted NAV and declared valuation currency",
            ));
        }
        period_rank(source.period)?;
        if source.observations.len() < 2 {
            return Err(fail("at least two complete NAV observations required"));
        }
        for (index, row) in source.observations.iter().enumerate() {
            if !row.nav.is_finite()
                || row.nav <= 0.0
                || row.valid_until_ms < row.time_ms
                || Utc.timestamp_millis_opt(row.time_ms).single().is_none()
                || Utc
                    .timestamp_millis_opt(row.valid_until_ms)
                    .single()
                    .is_none()
                || (index > 0 && source.observations[index - 1].time_ms >= row.time_ms)
            {
                return Err(fail(
                    "nonpositive/nonfinite NAV, unordered time or invalid coverage",
                ));
            }
            match (row.long_exposure, row.short_exposure, row.cash_weight) {
                (Some(long), Some(short), Some(cash)) => {
                    let receivable = row.receivable_weight.unwrap_or(0.0);
                    if !long.is_finite()
                        || !short.is_finite()
                        || !cash.is_finite()
                        || !receivable.is_finite()
                        || long < 0.0
                        || short < 0.0
                        || match row.valuation_basis {
                            PositionValuationBasis::MarketValue => row.position_value_weight.is_some_and(|v| !v.is_finite() || (v - (long-short)).abs() > 1e-8)
                                || (long - short + cash + receivable - 1.0).abs() > 1e-8,
                            PositionValuationBasis::SeparatePositionValue => row.position_value_weight.is_none_or(|v| !v.is_finite() || (v + cash + receivable - 1.0).abs() > 1e-8)
                                || row.asset_weights.is_none(),
                        }
                    {
                        return Err(fail("look-through positions, cash and receivable must reconcile to 1"));
                    }
                    if let Some(assets) = &row.asset_weights {
                        if assets.keys().any(|a| a.trim().is_empty())
                            || assets.values().any(|w| !w.is_finite())
                            || (assets.values().filter(|w| **w > 0.0).sum::<f64>() - long).abs()
                                > 1e-8
                            || (-assets.values().filter(|w| **w < 0.0).sum::<f64>() - short).abs()
                                > 1e-8
                        {
                            return Err(fail("asset weights disagree with proved exposures"));
                        }
                    }
                }
                (None, None, None) if row.asset_weights.is_none() && row.receivable_weight.is_none() && row.position_value_weight.is_none() && row.valuation_basis == PositionValuationBasis::MarketValue => {}
                _ => return Err(fail("partial look-through evidence is not admissible")),
            }
        }
        if let Some(trades) = &source.closed_asset_trades {
            let mut ids = HashSet::new();
            for trade in trades {
                if trade.trade_id.trim().is_empty()
                    || !ids.insert(&trade.trade_id)
                    || trade.asset.trim().is_empty()
                    || trade.asset == "PORTFOLIO"
                    || trade.entry_time_ms > trade.exit_time_ms
                    || !trade.net_return.is_finite()
                {
                    return Err(fail(
                        "invalid or duplicate closed asset trade; NAV episodes are not trades",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|c| c.is_ascii_hexdigit())
}

fn period_rank(period: SamplingPeriod) -> Result<u64, CompositionError> {
    match period {
        SamplingPeriod::Fixed { seconds } if (1..=604_800).contains(&seconds) => {
            Ok(u64::from(seconds))
        }
        SamplingPeriod::CalendarMonths { months } if [1, 3, 6, 12].contains(&months) => {
            // Rank only; actual grid generation below uses calendar arithmetic.
            Ok(u64::from(months) * 2_419_200)
        }
        _ => Err(invalid("unsupported sampling period")),
    }
}

pub(super) fn align(
    sources: &[StrategySource],
    cancelled: &dyn Fn() -> bool,
) -> Result<Alignment, CompositionError> {
    let period = sources
        .iter()
        .map(|s| s.period)
        .max_by_key(|p| period_rank(*p).unwrap_or(0))
        .ok_or_else(|| invalid("no sources"))?;
    let start = sources
        .iter()
        .map(|s| s.observations[0].time_ms)
        .max()
        .unwrap();
    let end = sources
        .iter()
        .map(|s| s.observations.last().unwrap().time_ms)
        .min()
        .unwrap();
    if start >= end {
        return Err(invalid("sources have no common effective date range"));
    }
    let mut time = boundary_at_or_after(start, period)?;
    let mut times = Vec::new();
    while time <= end {
        if cancelled() {
            return Err(CompositionError::Cancelled);
        }
        if times.len() == MAX_ALIGNED_POINTS {
            return Err(invalid(
                "aligned observations exceed resource budget; no automatic truncation",
            ));
        }
        times.push(time);
        time = next_boundary(time, period)?;
    }
    if times.len() < 2 {
        return Err(invalid(
            "common range has fewer than two coarsest-period boundaries",
        ));
    }
    let mut indices = Vec::with_capacity(sources.len());
    for source in sources {
        let mut cursor = 0;
        let mut selected = Vec::with_capacity(times.len());
        for &time in &times {
            if cancelled() {
                return Err(CompositionError::Cancelled);
            }
            while cursor + 1 < source.observations.len()
                && source.observations[cursor + 1].time_ms <= time
            {
                cursor += 1;
            }
            let row = &source.observations[cursor];
            if row.time_ms > time || row.valid_until_ms < time {
                return Err(CompositionError::Source {
                    source_id: source.identity.candidate_id.clone(),
                    message: format!("no valid as-of NAV at {time}; missing data cannot be filled with zero return"),
                });
            }
            selected.push(cursor);
        }
        indices.push(selected);
    }
    Ok(Alignment {
        period,
        times,
        indices,
    })
}

fn boundary_at_or_after(time: i64, period: SamplingPeriod) -> Result<i64, CompositionError> {
    match period {
        SamplingPeriod::Fixed { seconds } => {
            let step = i64::from(seconds) * 1000;
            let floor = time
                .div_euclid(step)
                .checked_mul(step)
                .ok_or_else(|| invalid("time overflow"))?;
            if floor == time {
                Ok(time)
            } else {
                floor
                    .checked_add(step)
                    .ok_or_else(|| invalid("time overflow"))
            }
        }
        SamplingPeriod::CalendarMonths { months } => {
            let date = Utc
                .timestamp_millis_opt(time)
                .single()
                .ok_or_else(|| invalid("invalid calendar time"))?;
            let month = (date.month0() / months) * months + 1;
            let floor = Utc
                .with_ymd_and_hms(date.year(), month, 1, 0, 0, 0)
                .single()
                .ok_or_else(|| invalid("invalid calendar boundary"))?
                .timestamp_millis();
            if floor == time {
                Ok(time)
            } else {
                next_boundary(floor, period)
            }
        }
    }
}

fn next_boundary(time: i64, period: SamplingPeriod) -> Result<i64, CompositionError> {
    match period {
        SamplingPeriod::Fixed { seconds } => time
            .checked_add(i64::from(seconds) * 1000)
            .ok_or_else(|| invalid("time overflow")),
        SamplingPeriod::CalendarMonths { months } => {
            let date = Utc
                .timestamp_millis_opt(time)
                .single()
                .ok_or_else(|| invalid("invalid calendar time"))?;
            let month = date.month0() + months;
            Utc.with_ymd_and_hms(
                date.year() + (month / 12) as i32,
                month % 12 + 1,
                1,
                0,
                0,
                0,
            )
            .single()
            .map(|d| d.timestamp_millis())
            .ok_or_else(|| invalid("calendar overflow"))
        }
    }
}
