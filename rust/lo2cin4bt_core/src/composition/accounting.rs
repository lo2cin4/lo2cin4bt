use std::collections::BTreeMap;

use chrono::{Datelike, NaiveDate, TimeZone, Utc};

use super::{alignment, contracts::*, diagnostics};

pub(super) struct Allocation {
    pub aligned: alignment::Alignment,
    pub rows: Vec<CompositionRow>,
    pub transfers: Vec<TransferRow>,
    cumulative_pnl: Vec<f64>,
    total_fees: f64,
}

/// Shared NAV-unit accounting. Calendar selection and synthetic cash returns
/// belong to the caller. Only the outer transfer fee depends on fee_exempt.
pub(super) struct SleeveBook {
    weights: Vec<f64>,
    pub fee_exempt: Vec<bool>,
    pub rate: f64,
    initial: f64,
    pub equity: f64,
    pub values: Vec<f64>,
    cumulative_pnl: Vec<f64>,
    pub total_fees: f64,
}

pub(super) struct Step {
    pub before: Vec<f64>,
    pub pnl: Vec<f64>,
    pub period_return: f64,
    pub fee: f64,
    pub turnover: f64,
}

impl SleeveBook {
    pub fn new(
        sources: &[StrategySource],
        initial: f64,
        fee_bps: f64,
        fee_exempt: Vec<bool>,
    ) -> Self {
        let weights: Vec<_> = sources
            .iter()
            .map(|s| f64::from(s.weight_bps) / 10_000.0)
            .collect();
        Self {
            values: weights.iter().map(|w| initial * w).collect(),
            weights,
            fee_exempt,
            rate: fee_bps / 10_000.0,
            initial,
            equity: initial,
            cumulative_pnl: vec![0.0; sources.len()],
            total_fees: 0.0,
        }
    }

    pub fn step(&mut self, growth: &[f64], scheduled: bool) -> Result<Step, CompositionError> {
        let previous = self.equity;
        let mut pnl = Vec::with_capacity(self.values.len());
        for (i, value) in self.values.iter_mut().enumerate() {
            let next = *value * growth[i];
            pnl.push(next - *value);
            self.cumulative_pnl[i] += next - *value;
            *value = next;
        }
        let gross: f64 = self.values.iter().sum();
        if !gross.is_finite()
            || gross <= 0.0
            || self.values.iter().any(|v| !v.is_finite() || *v <= 0.0)
        {
            return Err(CompositionError::Reconciliation(
                "sleeve NAV overflow/underflow or insolvency".into(),
            ));
        }
        reconcile(
            gross,
            previous + pnl.iter().sum::<f64>(),
            "pre-transfer P&L",
        )?;
        let (before, fee, turnover) = if scheduled {
            let (after, fee, turnover) =
                rebalance(&self.values, &self.weights, self.rate, &self.fee_exempt)?;
            (std::mem::replace(&mut self.values, after), fee, turnover)
        } else {
            (self.values.clone(), 0.0, 0.0)
        };
        self.total_fees += fee;
        self.equity = self.values.iter().sum();
        reconcile(self.equity + fee, gross, "self-financing rebalance")?;
        reconcile(
            self.equity,
            self.initial + self.cumulative_pnl.iter().sum::<f64>() - self.total_fees,
            "cumulative attribution",
        )?;
        let period_return = self.equity / previous - 1.0;
        if !period_return.is_finite() || !turnover.is_finite() || self.equity <= 0.0 {
            return Err(CompositionError::Reconciliation(
                "invalid net return or turnover".into(),
            ));
        }
        Ok(Step {
            before,
            pnl,
            period_return,
            fee,
            turnover,
        })
    }
}

// Both fresh and reconfigured windows allocate once before their own diagnostics.
pub(super) fn allocate(
    input: &CompositionInput,
    cancelled: &dyn Fn() -> bool,
    progress: &dyn Fn(&str, usize, usize),
) -> Result<Allocation, CompositionError> {
    progress("source_validation", 0, input.sources.len());
    alignment::validate(input)?;
    if cancelled() {
        return Err(CompositionError::Cancelled);
    }
    let aligned = alignment::align(&input.sources, cancelled)?;
    progress(
        "alignment_complete",
        aligned.times.len(),
        aligned.times.len(),
    );
    let mut book = SleeveBook::new(
        &input.sources,
        STARTING_INDEX,
        f64::from(input.config.rebalance_fee_bps),
        vec![false; input.sources.len()],
    );
    let first_nav: Vec<f64> = input
        .sources
        .iter()
        .enumerate()
        .map(|(i, s)| s.observations[aligned.indices[i][0]].nav)
        .collect();
    let mut rows: Vec<CompositionRow> = Vec::with_capacity(aligned.times.len());
    let mut transfers = Vec::new();
    let mut growth = vec![1.0; input.sources.len()];
    let mut last_rebalance = aligned.times[0];

    for (index, &time_ms) in aligned.times.iter().enumerate() {
        if cancelled() {
            return Err(CompositionError::Cancelled);
        }
        let mut normalized_nav = Vec::with_capacity(input.sources.len());
        for (i, source) in input.sources.iter().enumerate() {
            let current = &source.observations[aligned.indices[i][index]];
            normalized_nav.push(STARTING_INDEX * (current.nav / first_nav[i]));
            if index > 0 {
                let previous = source.observations[aligned.indices[i][index - 1]].nav;
                growth[i] = current.nav / previous;
            }
        }
        if normalized_nav.iter().any(|v| !v.is_finite() || *v <= 0.0) {
            return Err(CompositionError::Reconciliation(
                "sleeve NAV overflow/underflow or insolvency".into(),
            ));
        }
        // No opening fee: index 100 is the common starting capital. No terminal
        // rebalance: there is no next interval to which it could apply.
        let rebalance_scheduled = index > 0
            && index + 1 < aligned.times.len()
            && input
                .config
                .rebalance_schedule
                .is_some_and(|schedule| due(schedule, last_rebalance, time_ms));
        let step = book.step(&growth, rebalance_scheduled)?;
        if rebalance_scheduled {
            for (i, &after_value) in book.values.iter().enumerate() {
                if after_value != step.before[i] {
                    transfers.push(TransferRow {
                        time_ms,
                        source_index: i,
                        before_value: step.before[i],
                        after_value,
                        cash_transfer: after_value - step.before[i],
                    });
                }
            }
            last_rebalance = time_ms;
        }
        let equity = book.equity;
        let actual: Vec<f64> = book.values.iter().map(|v| v / equity).collect();
        reconcile(actual.iter().sum(), 1.0, "actual sleeve weights")?;
        let observations: Vec<&NavObservation> = input
            .sources
            .iter()
            .enumerate()
            .map(|(i, source)| &source.observations[aligned.indices[i][index]])
            .collect();
        let complete = observations.iter().all(|o| o.long_exposure.is_some());
        let exposure = |select: fn(&NavObservation) -> Option<f64>| -> Option<f64> {
            complete.then(|| {
                observations
                    .iter()
                    .zip(&actual)
                    .map(|(o, w)| select(o).expect("complete exposure") * w)
                    .sum()
            })
        };
        let mut asset_gross_weights = None;
        let asset_weights = if observations.iter().all(|o| o.asset_weights.is_some()) {
            let mut assets = BTreeMap::new();
            let mut gross_assets = BTreeMap::new();
            for (observation, weight) in observations.iter().zip(&actual) {
                for (asset, value) in observation.asset_weights.as_ref().unwrap() {
                    *assets.entry(asset.clone()).or_insert(0.0) += value * weight;
                    *gross_assets.entry(asset.clone()).or_insert(0.0) += value.abs() * weight;
                }
            }
            asset_gross_weights = Some(gross_assets);
            Some(assets)
        } else {
            None
        };
        let long_exposure = exposure(|o| o.long_exposure);
        let short_exposure = exposure(|o| o.short_exposure);
        let cash_weight = exposure(|o| o.cash_weight);
        let receivable_weight = complete.then(|| {
            observations
                .iter()
                .zip(&actual)
                .map(|(o, w)| o.receivable_weight.unwrap_or(0.0) * w)
                .sum()
        });
        let position_value_weight = complete.then(|| {
            observations
                .iter()
                .zip(&actual)
                .map(|(o, w)| {
                    o.position_value_weight
                        .unwrap_or(o.long_exposure.unwrap() - o.short_exposure.unwrap())
                        * w
                })
                .sum()
        });
        rows.push(CompositionRow {
            rebalance_scheduled,
            asset_gross_weights,
            time_ms,
            equity,
            period_return: if index == 0 { 0.0 } else { step.period_return },
            normalized_source_nav: normalized_nav,
            sleeve_values: book.values.clone(),
            weights_after_rebalance: actual,
            sleeve_pnl: step.pnl,
            rebalance_fee: step.fee,
            gross_transfer_notional: step.turnover,
            long_exposure,
            short_exposure,
            cash_weight,
            receivable_weight,
            position_value_weight,
            valuation_basis: if observations
                .iter()
                .any(|o| o.valuation_basis == PositionValuationBasis::SeparatePositionValue)
            {
                PositionValuationBasis::SeparatePositionValue
            } else {
                PositionValuationBasis::MarketValue
            },
            asset_weights,
        });
        if index % 512 == 0 || index + 1 == aligned.times.len() {
            progress("composition_accounting", index + 1, aligned.times.len());
        }
    }
    Ok(Allocation {
        aligned,
        rows,
        transfers,
        cumulative_pnl: book.cumulative_pnl,
        total_fees: book.total_fees,
    })
}

/// No I/O, hidden clock, downloads, changes to component trading or sampling.
pub fn compose(
    input: CompositionInput,
    cancelled: &dyn Fn() -> bool,
    progress: &dyn Fn(&str, usize, usize),
) -> Result<CompositionOutput, CompositionError> {
    let Allocation {
        aligned,
        rows,
        transfers,
        cumulative_pnl,
        total_fees,
    } = allocate(&input, cancelled, progress)?;
    progress("composition_statistics", 0, 1);
    let (metrics, correlations, correlation_matrix, rolling_correlations, variance_contributions) =
        diagnostics::analyze(&input, &aligned, &rows, cancelled)?;
    let (trades, mut trade_statistics) = diagnostics::pool_trades(
        &input.sources,
        aligned.times[0],
        *aligned.times.last().unwrap(),
    );
    let (attributed_trades, cash_attribution) =
        super::cash_attribution::attribute(&input, &aligned, &rows, cancelled)?;
    trade_statistics.capital_weighted_profit_factor = cash_attribution.profit_factor.clone();
    progress("composition_statistics", 1, 1);
    let monthly_returns = diagnostics::calendar_returns(&rows, false);
    let yearly_returns = diagnostics::calendar_returns(&rows, true);
    let metric_definitions = super::metrics_v2::definitions(
        &metrics,
        &cash_attribution,
        &trade_statistics,
        &rows,
        monthly_returns.len(),
        &trades,
        &attributed_trades,
    )?;
    Ok(CompositionOutput {
        metric_contract_version: "composition_metrics.v2",
        metric_definitions,
        schema_version: CONTRACT,
        config: input.config,
        identities: input.sources.iter().map(|s| s.identity.clone()).collect(),
        source_currencies: input
            .sources
            .iter()
            .map(|s| s.valuation_currency.clone())
            .collect(),
        aligned_period: aligned.period,
        start_time_ms: aligned.times[0],
        end_time_ms: *aligned.times.last().unwrap(),
        rows,
        transfers,
        metrics,
        monthly_returns,
        yearly_returns,
        correlations,
        correlation_matrix,
        rolling_correlations,
        cumulative_sleeve_pnl: cumulative_pnl,
        total_rebalance_fees: total_fees,
        variance_contributions,
        trades,
        trade_statistics,
        attributed_trades,
        cash_attribution,
    })
}

fn reconcile(actual: f64, expected: f64, name: &str) -> Result<(), CompositionError> {
    if !actual.is_finite()
        || !expected.is_finite()
        || (actual - expected).abs() > expected.abs().max(1.0) * 1e-10
    {
        return Err(CompositionError::Reconciliation(name.to_owned()));
    }
    Ok(())
}

fn due(schedule: RebalanceSchedule, previous: i64, current: i64) -> bool {
    let before = Utc
        .timestamp_millis_opt(previous)
        .single()
        .expect("validated time");
    let now = Utc
        .timestamp_millis_opt(current)
        .single()
        .expect("validated time");
    new_period(schedule, before.date_naive(), now.date_naive())
}

pub(super) fn new_period(schedule: RebalanceSchedule, before: NaiveDate, now: NaiveDate) -> bool {
    match schedule {
        RebalanceSchedule::EveryObservation => true,
        RebalanceSchedule::Daily => before != now,
        RebalanceSchedule::Monthly => (before.year(), before.month()) != (now.year(), now.month()),
        RebalanceSchedule::Quarterly => {
            (before.year(), before.month0() / 3) != (now.year(), now.month0() / 3)
        }
        RebalanceSchedule::Yearly => before.year() != now.year(),
    }
}

fn rebalance(
    before: &[f64],
    weights: &[f64],
    rate: f64,
    fee_exempt: &[bool],
) -> Result<(Vec<f64>, f64, f64), CompositionError> {
    let gross: f64 = before.iter().sum();
    let notional = |net: f64, taxable_only: bool| {
        before
            .iter()
            .zip(weights)
            .zip(fee_exempt)
            .filter(|(_, exempt)| !taxable_only || !**exempt)
            .map(|((s, w), _)| (w * net - s).abs())
            .sum::<f64>()
    };
    if notional(gross, false) <= gross * 1e-14 {
        return Ok((before.to_vec(), 0.0, 0.0));
    }
    // Solve net + sum(rate_i * abs(target_weight_i * net - before_i)) = gross.
    // Keep the v1 multiplication order for the common non-exempt rate.
    // With positive weights summing to one and 0<=rate<1 this is continuous,
    // strictly increasing and bracketed on [0,gross]. Charging fees after
    // allocating gross NAV would create negative cash / wrong target weights.
    let (mut low, mut high) = (0.0, gross);
    if rate == 0.0 {
        low = gross;
    }
    for _ in 0..80 {
        let mid = low + (high - low) * 0.5;
        if mid + rate * notional(mid, true) > gross {
            high = mid;
        } else {
            low = mid;
        }
    }
    let net = low + (high - low) * 0.5;
    let turnover = notional(net, false);
    let fee = rate * notional(net, true);
    reconcile(net + fee, gross, "fee solver")?;
    Ok((weights.iter().map(|w| w * net).collect(), fee, turnover))
}
