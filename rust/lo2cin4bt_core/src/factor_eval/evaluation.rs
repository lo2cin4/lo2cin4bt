use super::{
    diagnostics::{persistence, portfolios_and_information, stationarity},
    finite, mean, Asset, EvalConfig, EvalError, Mode, QuantileReturns, Stationarity,
    INFERENCE_LABEL,
};
use crate::statistics::{average_ranks, correlation};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize)]
pub struct FactorEvaluation {
    pub mode: Mode,
    pub inference_label: &'static str,
    pub decay: Vec<Horizon>,
    pub lag_one_rank_autocorrelation: Option<f64>,
    pub top_quantile_turnover: Option<f64>,
    /// Always tested along time within an asset, even in panel mode.
    pub stationarity: BTreeMap<String, Stationarity>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Horizon {
    pub horizon: usize,
    pub pearson: IcSummary,
    pub spearman: IcSummary,
    pub quantiles: Option<QuantileReturns>,
    pub mutual_information_nats: Option<f64>,
    pub regimes: Option<RegimeCheck>,
}

#[derive(Debug, Clone, Serialize)]
pub struct IcSummary {
    /// Number of defined block/date ICs, each equally weighted.
    pub count: usize,
    pub mean: Option<f64>,
    pub std: Option<f64>,
    pub icir: Option<f64>,
    /// Conventional mean t-statistic. Overlapping labels can be dependent.
    pub t_statistic: Option<f64>,
    /// Fraction strictly positive, on [0, 1].
    pub hit_rate: Option<f64>,
}

impl IcSummary {
    fn from_values(values: &[f64]) -> Self {
        let count = values.len();
        let mean = mean(values);
        let std = mean.filter(|_| count >= 2).and_then(|m| {
            let ss = values.iter().map(|x| (x - m).powi(2)).sum::<f64>();
            finite((ss / (count - 1) as f64).sqrt())
        });
        // Round-off in a sequence of perfect correlations is not evidence
        // of dispersion and must not create enormous finite ICIRs.
        let icir = std
            .filter(|&s| s > 8. * f64::EPSILON)
            .and_then(|s| finite(mean? / s));
        Self {
            count,
            mean,
            std,
            icir,
            t_statistic: icir.and_then(|v| finite(v * (count as f64).sqrt())),
            hit_rate: mean
                .map(|_| values.iter().filter(|&&x| x > 0.).count() as f64 / count as f64),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RegimeMetrics {
    pub ic: Option<f64>,
    pub rank_ic: Option<f64>,
    pub spread: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RegimeCheck {
    pub by_regime: BTreeMap<String, RegimeMetrics>,
    /// Minimum signed mean Pearson IC, including negative values.
    pub worst_regime_ic: Option<f64>,
    pub ic_sign_stable: Option<bool>,
    pub rank_ic_sign_stable: Option<bool>,
    pub spread_sign_stable: Option<bool>,
    /// All three measures must retain a nonzero sign across regimes.
    pub invariant: Option<bool>,
}

fn stable(values: &[f64]) -> bool {
    values.iter().all(|&x| x > 0.) || values.iter().all(|&x| x < 0.)
}

impl RegimeCheck {
    fn from_groups(groups: BTreeMap<&str, Scores>) -> Self {
        let by_regime: BTreeMap<_, _> = groups
            .into_iter()
            .map(|(name, scores)| {
                (
                    name.to_owned(),
                    RegimeMetrics {
                        ic: mean(&scores.ic),
                        rank_ic: mean(&scores.rank_ic),
                        spread: QuantileReturns::aggregate(&scores.portfolios).map(|q| q.spread),
                    },
                )
            })
            .collect();
        // Never drop a regime just because it has no testable observations.
        let all = |metric: fn(&RegimeMetrics) -> Option<f64>| -> Option<Vec<f64>> {
            if by_regime.len() < 2 {
                return None;
            }
            by_regime.values().map(metric).collect()
        };
        let ic = all(|m| m.ic);
        let worst_regime_ic = ic.as_ref().and_then(|v| v.iter().copied().reduce(f64::min));
        let ic_sign_stable = ic.map(|v| stable(&v));
        let rank_ic_sign_stable = all(|m| m.rank_ic).map(|v| stable(&v));
        let spread_sign_stable = all(|m| m.spread).map(|v| stable(&v));
        let signals = [ic_sign_stable, rank_ic_sign_stable, spread_sign_stable];
        let invariant = if signals.contains(&Some(false)) {
            Some(false)
        } else if signals.contains(&None) {
            None
        } else {
            Some(true)
        };
        Self {
            by_regime,
            worst_regime_ic,
            ic_sign_stable,
            rank_ic_sign_stable,
            spread_sign_stable,
            invariant,
        }
    }
}

#[derive(Default)]
struct Scores {
    ic: Vec<f64>,
    rank_ic: Vec<f64>,
    portfolios: Vec<Vec<f64>>,
    information: Vec<f64>,
}

impl Scores {
    fn add(&mut self, observations: &[(f64, Option<f64>)], cfg: &EvalConfig) {
        let (x, y): (Vec<_>, Vec<_>) = observations
            .iter()
            .filter_map(|&(signal, outcome)| Some((signal, outcome?)))
            .unzip();
        if x.len() < cfg.min_samples {
            return;
        }
        let (rx, ry) = (average_ranks(&x), average_ranks(&y));
        self.ic.extend(correlation(&x, &y));
        self.rank_ic.extend(correlation(&rx, &ry));
        let (portfolios, mi) = portfolios_and_information(&rx, &ry, &y, cfg.quantiles);
        // Complete-pair associations remain estimable. A missing outcome
        // must never promote a different member into a portfolio.
        if x.len() == observations.len() {
            self.portfolios.extend(portfolios);
        }
        self.information.extend(mi);
    }
}

fn validate(
    assets: &[Asset<'_>],
    cfg: &EvalConfig,
    regimes: Option<&[&str]>,
) -> Result<(), EvalError> {
    if cfg.quantiles < 2
        || cfg.min_samples < 2
        || cfg.horizons.is_empty()
        || cfg.horizons.contains(&0)
        || cfg.horizons.iter().collect::<BTreeSet<_>>().len() != cfg.horizons.len()
    {
        return Err(EvalError("invalid sample, quantile or horizon settings"));
    }
    match cfg.mode {
        Mode::TimeSeries { block_size } if assets.len() == 1 && block_size >= cfg.min_samples => {}
        Mode::CrossSectional if assets.len() >= 2 => {}
        _ => return Err(EvalError("mode does not match asset count or block size")),
    }
    let grid = assets[0].factor;
    if grid
        .windows(2)
        .any(|w| w[0].decision_ts >= w[1].decision_ts)
    {
        return Err(EvalError("decision grid must strictly increase"));
    }
    if regimes.is_some_and(|r| r.len() != grid.len() || r.iter().any(|s| s.trim().is_empty())) {
        return Err(EvalError("expected one nonempty regime per decision"));
    }
    let mut symbols = BTreeSet::new();
    for a in assets {
        if a.symbol.trim().is_empty() || !symbols.insert(a.symbol) {
            return Err(EvalError("blank or duplicate asset"));
        }
        if a.factor.len() != grid.len() || a.closes.len() != grid.len() {
            return Err(EvalError("grid length mismatch"));
        }
        for ((row, price), date) in a.factor.iter().zip(a.closes).zip(grid) {
            if row.decision_ts != date.decision_ts || price.0 != date.decision_ts {
                return Err(EvalError("unaligned factor or close"));
            }
            if row.visible_ts.is_some_and(|t| t > row.decision_ts)
                || (row.value.is_some() && row.visible_ts.is_none())
            {
                return Err(EvalError("factor unavailable at decision"));
            }
        }
    }
    Ok(())
}

fn score_horizon(
    assets: &[Asset<'_>],
    cfg: &EvalConfig,
    regimes: Option<&[&str]>,
    horizon: usize,
) -> Horizon {
    let mut scores = Scores::default();
    let mut groups = BTreeMap::new();
    if let Some(names) = regimes {
        for &name in names {
            groups.entry(name).or_insert_with(Scores::default);
        }
    }
    let origins = assets[0].factor.len().saturating_sub(horizon);
    match cfg.mode {
        Mode::TimeSeries { block_size } => {
            let asset = assets[0];
            for start in (0..origins).step_by(block_size) {
                let mut pairs = Vec::new();
                let mut subsets = BTreeMap::<_, Vec<_>>::new();
                for t in start..origins.min(start.saturating_add(block_size)) {
                    if let Some(pair) = asset.observation(t, horizon) {
                        pairs.push(pair);
                        if let Some(names) = regimes {
                            subsets.entry(names[t]).or_default().push(pair);
                        }
                    }
                }
                scores.add(&pairs, cfg);
                for (name, subset) in subsets {
                    groups.entry(name).or_default().add(&subset, cfg);
                }
            }
        }
        Mode::CrossSectional => {
            for t in 0..origins {
                let pairs: Vec<_> = assets
                    .iter()
                    .filter_map(|a| a.observation(t, horizon))
                    .collect();
                scores.add(&pairs, cfg);
                if let Some(names) = regimes {
                    groups.entry(names[t]).or_default().add(&pairs, cfg);
                }
            }
        }
    }
    Horizon {
        horizon,
        pearson: IcSummary::from_values(&scores.ic),
        spearman: IcSummary::from_values(&scores.rank_ic),
        quantiles: QuantileReturns::aggregate(&scores.portfolios),
        mutual_information_nats: mean(&scores.information),
        regimes: regimes.map(|_| RegimeCheck::from_groups(groups)),
    }
}

/// Regimes, if provided, are disjoint labels known at the decision origin.
/// Assign labels before filtering and never recompute horizons on a subset.
/// Invalid grids are errors. Insufficient or degenerate estimates are absent.
pub fn evaluate(
    assets: &[Asset<'_>],
    cfg: &EvalConfig,
    regimes: Option<&[&str]>,
) -> Result<FactorEvaluation, EvalError> {
    validate(assets, cfg, regimes)?;
    let (lag_one_rank_autocorrelation, top_quantile_turnover) = persistence(assets, cfg);
    Ok(FactorEvaluation {
        mode: cfg.mode,
        inference_label: INFERENCE_LABEL,
        decay: cfg
            .horizons
            .iter()
            .map(|&h| score_horizon(assets, cfg, regimes, h))
            .collect(),
        lag_one_rank_autocorrelation,
        top_quantile_turnover,
        stationarity: assets
            .iter()
            .map(|a| (a.symbol.to_owned(), stationarity(a, cfg)))
            .collect(),
    })
}
