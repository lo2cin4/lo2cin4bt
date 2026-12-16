//! Paired research on exact daily session closes. Both portfolios use the
//! same approved source rows, starting capital, targets and rebalance mask.
mod calendar;

use super::{accounting::SleeveBook, alignment, CompositionError, SourceIdentity, StrategySource};
use crate::metrics::nav_performance;
use crate::static_exchange_calendars::{static_calendar_metadata, StaticCalendarId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceKey {
    pub run_id: String,
    pub candidate_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SessionSchedule {
    /// First session of each new quarter, after marking to that close.
    Quarterly,
    /// First session of each new year, after marking to that close.
    Yearly,
    /// Strictly increasing session labels after the seed, including the final close if requested.
    Explicit { dates: Vec<String> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeriodicConfig {
    pub calendar_id: StaticCalendarId,
    /// Inclusive calendar dates. Every scheduled close in this range is mandatory.
    pub start_date: String,
    pub end_date: String,
    pub schedule: SessionSchedule,
    pub initial_capital: f64,
    pub rebalance_fee_bps: f64,
    pub risk_free_rate_annual: f64,
    pub cash_replacements: Vec<SourceKey>,
}

#[derive(Debug, Serialize)]
pub struct InputProof {
    pub identity: SourceIdentity,
    pub weight_bps: u32,
    /// Digest of the actual ordered NAV observations, in addition to the
    /// source's sealed market data version, parameter and result hashes.
    pub dataset_sha256: String,
}

#[derive(Debug, Serialize)]
pub struct SleeveRow {
    pub source_index: usize,
    pub fee_exempt: bool,
    pub nav: f64,
    pub before_value: f64,
    pub after_value: f64,
    pub before_weight: f64,
    pub after_weight: f64,
    pub buy: f64,
    pub sell: f64,
    pub fee: f64,
}

#[derive(Debug, Serialize)]
pub struct PortfolioRow {
    pub nav: f64,
    pub period_return: f64,
    pub fee: f64,
    pub cumulative_fee: f64,
    /// All absolute transfers including the exempt cash movements.
    pub turnover: f64,
    pub sleeves: Vec<SleeveRow>,
}

#[derive(Debug, Serialize)]
pub struct SessionRow {
    pub date: String,
    pub time_ms: i64,
    pub rebalance: bool,
    pub strategy: PortfolioRow,
    pub cash_control: PortfolioRow,
    pub nav_diff: f64,
    pub return_diff: f64,
    pub cumulative_fee_diff: f64,
}

#[derive(Debug, Serialize)]
pub struct Performance {
    pub total_return: f64,
    pub cagr: Option<f64>,
    pub sharpe: Option<f64>,
    pub max_drawdown: f64,
    pub fees: f64,
}

#[derive(Debug, Serialize)]
pub struct PerformanceComparison {
    pub start_date: String,
    pub end_date: String,
    pub strategy: Performance,
    pub cash_control: Performance,
    /// Strategy minus control. Undefined ratios stay undefined.
    pub difference: Performance,
}

#[derive(Debug, Serialize)]
pub struct ComparisonReport {
    pub schema_version: &'static str,
    pub run_id: String,
    pub engine_version: &'static str,
    pub config: PeriodicConfig,
    pub config_sha256: String,
    pub inputs: Vec<InputProof>,
    pub calendar_version: &'static str,
    pub calendar_sha256: String,
    pub valuation_currency: String,
    pub sessions_per_year: f64,
    pub sessions: Vec<SessionRow>,
    pub periods: Vec<PerformanceComparison>,
    pub summary: PerformanceComparison,
}

#[derive(Debug, Serialize)]
pub struct ComparisonReceipt {
    pub report: ComparisonReport,
    /// SHA-256 of the compact serde_json encoding of report, in field order.
    pub receipt_sha256: String,
}

fn digest(value: &impl Serialize) -> Result<String, CompositionError> {
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, value)
        .map_err(|e| CompositionError::Preflight(e.to_string()))?;
    Ok(format!("{:x}", hash.finalize()))
}

fn validate(
    run_id: &str,
    config: &PeriodicConfig,
    sources: &[StrategySource],
) -> Result<Vec<bool>, CompositionError> {
    use CompositionError::Preflight;
    if run_id.trim().is_empty() || sources.iter().any(|s| s.identity.run_id == run_id) {
        return Err(Preflight(
            "missing or self-referencing comparison run_id".into(),
        ));
    }
    if !config.initial_capital.is_finite()
        || config.initial_capital <= 0.0
        || !(0.0..10_000.0).contains(&config.rebalance_fee_bps)
        || !config.risk_free_rate_annual.is_finite()
        || config.risk_free_rate_annual <= -1.0
    {
        return Err(Preflight(
            "invalid initial capital, rebalance fee or risk-free rate".into(),
        ));
    }
    if sources.len() > super::MAX_SOURCES {
        return Err(Preflight("source count exceeds 32".into()));
    }
    let mut cash = vec![false; sources.len()];
    for key in &config.cash_replacements {
        let Some(i) = sources.iter().position(|s| {
            s.identity.run_id == key.run_id && s.identity.candidate_id == key.candidate_id
        }) else {
            return Err(Preflight(format!(
                "missing strategy leg {} / {}",
                key.run_id, key.candidate_id
            )));
        };
        if cash[i] {
            return Err(Preflight(format!(
                "duplicate cash replacement {}",
                key.candidate_id
            )));
        }
        cash[i] = true;
    }
    if !cash.contains(&true) || !cash.contains(&false) {
        return Err(Preflight(
            "requires a strategy leg to replace and a retained security leg".into(),
        ));
    }
    alignment::validate_weights(&sources.iter().map(|s| s.weight_bps).collect::<Vec<_>>())?;
    Ok(cash)
}

/// Compare verified native results. The ordered sources supply the target
/// weights in positive integer bps. No carry, truncation or implicit FX.
pub fn compare(
    run_id: &str,
    config: &PeriodicConfig,
    sources: &[StrategySource],
    cancelled: &dyn Fn() -> bool,
) -> Result<ComparisonReceipt, CompositionError> {
    if cancelled() {
        return Err(CompositionError::Cancelled);
    }
    let replacements = validate(run_id, config, sources)?;
    // Check the required grid first so even an empty or one-row leg names
    // the missing session instead of failing the generic minimum row count.
    let grid = calendar::resolve(config, sources, cancelled)?;
    alignment::validate_sources(sources)?;
    let mut inputs = Vec::with_capacity(sources.len());
    for source in sources {
        if cancelled() {
            return Err(CompositionError::Cancelled);
        }
        inputs.push(InputProof {
            identity: source.identity.clone(),
            weight_bps: source.weight_bps,
            dataset_sha256: digest(&source.observations)?,
        });
    }
    let book = |flags| {
        SleeveBook::new(
            sources,
            config.initial_capital,
            config.rebalance_fee_bps,
            flags,
        )
    };
    let mut strategy = book(vec![false; sources.len()]);
    let mut control = book(replacements);
    let mut sessions = Vec::with_capacity(grid.windows.len());
    let mut navs = vec![1.0; sources.len()];
    let mut growth = vec![1.0; sources.len()];
    for (index, window) in grid.windows.iter().enumerate() {
        if cancelled() {
            return Err(CompositionError::Cancelled);
        }
        let rebalance = grid.rebalance[index];
        for (i, source) in sources.iter().enumerate() {
            let nav = source.observations[grid.offsets[i] + index].nav;
            if index > 0 {
                growth[i] = nav / navs[i];
            }
            navs[i] = nav;
        }
        let strategy_row = mark(&mut strategy, &navs, &growth, rebalance, index == 0)?;
        for (factor, &cash) in growth.iter_mut().zip(&control.fee_exempt) {
            if cash {
                *factor = 1.0;
            }
        }
        let cash_control = mark(&mut control, &navs, &growth, rebalance, index == 0)?;
        sessions.push(SessionRow {
            date: window.session_label.clone(),
            time_ms: window.close_utc.timestamp_millis(),
            rebalance,
            nav_diff: strategy_row.nav - cash_control.nav,
            return_diff: strategy_row.period_return - cash_control.period_return,
            cumulative_fee_diff: strategy_row.cumulative_fee - cash_control.cumulative_fee,
            strategy: strategy_row,
            cash_control,
        });
    }

    let sessions_per_year = if config.calendar_id == StaticCalendarId::Crypto247 {
        365.0
    } else {
        252.0
    };
    let performance =
        |rows: &[SessionRow]| summarize(rows, sessions_per_year, config.risk_free_rate_annual);
    let mut periods = Vec::new();
    let mut start = 0;
    for (i, row) in sessions.iter().enumerate().skip(1) {
        if row.rebalance || i + 1 == sessions.len() {
            if cancelled() {
                return Err(CompositionError::Cancelled);
            }
            periods.push(performance(&sessions[start..=i])?);
            start = i;
        }
    }
    let targets: Vec<_> = inputs
        .iter()
        .map(|p| (&p.identity.run_id, &p.identity.candidate_id, p.weight_bps))
        .collect();
    let report = ComparisonReport {
        schema_version: "periodic_cash_comparison.v1",
        run_id: run_id.into(),
        engine_version: env!("CARGO_PKG_VERSION"),
        config: config.clone(),
        config_sha256: digest(&(config, targets))?,
        inputs,
        calendar_version: &static_calendar_metadata(config.calendar_id).source_rules_version,
        calendar_sha256: digest(&grid.windows)?,
        valuation_currency: sources[0].valuation_currency.clone(),
        sessions_per_year,
        summary: performance(&sessions)?,
        periods,
        sessions,
    };
    let receipt_sha256 = digest(&report)?;
    if cancelled() {
        return Err(CompositionError::Cancelled);
    }
    Ok(ComparisonReceipt {
        report,
        receipt_sha256,
    })
}

fn mark(
    book: &mut SleeveBook,
    navs: &[f64],
    growth: &[f64],
    scheduled: bool,
    seed: bool,
) -> Result<PortfolioRow, CompositionError> {
    let step = book.step(growth, scheduled)?;
    let gross: f64 = step.before.iter().sum();
    let sleeves = step
        .before
        .iter()
        .enumerate()
        .map(|(i, &before)| {
            let after = book.values[i];
            let trade = after - before;
            let fee_exempt = book.fee_exempt[i];
            SleeveRow {
                source_index: i,
                fee_exempt,
                nav: if fee_exempt { 1.0 } else { navs[i] },
                before_value: before,
                after_value: after,
                before_weight: before / gross,
                after_weight: after / book.equity,
                buy: trade.max(0.0),
                sell: (-trade).max(0.0),
                fee: if fee_exempt {
                    0.0
                } else {
                    trade.abs() * book.rate
                },
            }
        })
        .collect();
    Ok(PortfolioRow {
        nav: book.equity,
        period_return: if seed { 0.0 } else { step.period_return },
        fee: step.fee,
        cumulative_fee: book.total_fees,
        turnover: step.turnover,
        sleeves,
    })
}

fn summarize(
    rows: &[SessionRow],
    sessions_per_year: f64,
    risk_free_rate: f64,
) -> Result<PerformanceComparison, CompositionError> {
    let first = &rows[0];
    let last = &rows[rows.len() - 1];
    let measure =
        |select: fn(&SessionRow) -> &PortfolioRow| -> Result<Performance, CompositionError> {
            let equity: Vec<_> = rows.iter().map(|row| select(row).nav).collect();
            let years = (equity.len() - 1) as f64 / sessions_per_year;
            let metrics = nav_performance(&equity, years, sessions_per_year, risk_free_rate)
                .map_err(|e| CompositionError::Reconciliation(e.to_string()))?;
            if !metrics.total_return.is_finite() || !metrics.max_drawdown.is_finite() {
                return Err(CompositionError::Reconciliation(
                    "invalid NAV performance".into(),
                ));
            }
            Ok(Performance {
                total_return: metrics.total_return,
                cagr: metrics
                    .annualized_return
                    .is_finite()
                    .then_some(metrics.annualized_return),
                sharpe: metrics.sharpe.is_finite().then_some(metrics.sharpe),
                max_drawdown: metrics.max_drawdown,
                fees: select(last).cumulative_fee - select(first).cumulative_fee,
            })
        };
    let strategy = measure(|r| &r.strategy)?;
    let cash_control = measure(|r| &r.cash_control)?;
    let difference = Performance {
        total_return: strategy.total_return - cash_control.total_return,
        cagr: strategy.cagr.zip(cash_control.cagr).map(|(a, b)| a - b),
        sharpe: strategy.sharpe.zip(cash_control.sharpe).map(|(a, b)| a - b),
        max_drawdown: strategy.max_drawdown - cash_control.max_drawdown,
        fees: strategy.fees - cash_control.fees,
    };
    Ok(PerformanceComparison {
        start_date: first.date.clone(),
        end_date: last.date.clone(),
        strategy,
        cash_control,
        difference,
    })
}
