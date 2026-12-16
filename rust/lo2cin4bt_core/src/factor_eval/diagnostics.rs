use super::{finite, mean, spearman, Asset, EvalConfig, Mode};
use crate::{pit_pipeline::adf_t_statistic, statistics::average_ranks};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize)]
pub struct Stationarity {
    pub adf_t: Option<f64>,
    pub kpss_level: Option<f64>,
}

/// Level-stationarity null, intercept only, Bartlett long-run variance at
/// the specified bandwidth. Use a dense, regularly sampled series.
pub fn kpss_level_statistic(values: &[f64], lags: usize, min_samples: usize) -> Option<f64> {
    let n = values.len();
    if n < min_samples.max(2) || lags >= n {
        return None;
    }
    let mut errors: Vec<_> = values.iter().map(|x| x - values[0]).collect();
    let center = mean(&errors)?;
    let mut sum = 0.;
    let mut squares = 0.;
    for e in &mut errors {
        *e -= center;
        sum += *e;
        squares += sum * sum;
    }
    let mut long_run = errors.iter().map(|e| e * e).sum::<f64>();
    for k in 1..=lags {
        let weight = 1. - k as f64 / (lags + 1) as f64;
        let cross = errors
            .iter()
            .zip(&errors[k..])
            .map(|(a, b)| a * b)
            .sum::<f64>();
        long_run += 2. * weight * cross;
    }
    // The autocovariance sums still include the factor n.
    if long_run <= 0. || !long_run.is_finite() {
        return None;
    }
    finite(squares / long_run / n as f64)
}

pub(super) fn stationarity(asset: &Asset<'_>, cfg: &EvalConfig) -> Stationarity {
    // Trim warmup and unavailable tails. Never join two runs across a gap.
    let mut series = (0..asset.factor.len()).map(|i| asset.signal(i));
    let mut dense = Vec::new();
    if let Some(first) = series.find_map(|x| x) {
        dense.push(first);
        while let Some(Some(x)) = series.next() {
            dense.push(x);
        }
    }
    if dense.len() < cfg.min_samples || series.any(|x| x.is_some()) {
        return Stationarity {
            adf_t: None,
            kpss_level: None,
        };
    }
    Stationarity {
        adf_t: adf_t_statistic(&dense, cfg.adf_lags).ok().and_then(finite),
        kpss_level: kpss_level_statistic(&dense, cfg.kpss_lags, cfg.min_samples),
    }
}

// Empirical CDF midpoints keep equal values together, independent of input order.
fn bins(ranks: &[f64], q: usize) -> Vec<usize> {
    ranks
        .iter()
        .map(|r| ((r - 0.5) * q as f64 / ranks.len() as f64) as usize)
        .collect()
}

#[derive(Debug, Clone, Serialize)]
pub struct QuantileReturns {
    /// Equal weight per eligible block/date, ordered from bottom to top.
    pub means: Vec<f64>,
    pub spread: f64,
    pub monotonicity: Option<f64>,
}

impl QuantileReturns {
    pub(super) fn aggregate(groups: &[Vec<f64>]) -> Option<Self> {
        let q = groups.first()?.len();
        let mut means = vec![0.; q];
        for group in groups {
            for (sum, value) in means.iter_mut().zip(group) {
                *sum += value;
            }
        }
        for m in &mut means {
            *m = finite(*m / groups.len() as f64)?;
        }
        let order: Vec<_> = (0..q).map(|i| i as f64).collect();
        Some(Self {
            spread: finite(means[q - 1] - means[0])?,
            monotonicity: spearman(&order, &means),
            means,
        })
    }
}

/// Return complete portfolios and the empirical discrete mutual information
/// in nats. Sparse joint counts avoid a quadratic bin allocation.
pub(super) fn portfolios_and_information(
    x_ranks: &[f64],
    y_ranks: &[f64],
    returns: &[f64],
    q: usize,
) -> (Option<Vec<f64>>, Option<f64>) {
    let n = returns.len();
    if n < q {
        return (None, None);
    }
    let mut row = vec![0usize; q];
    let mut col = vec![0usize; q];
    let mut joint = BTreeMap::new();
    let mut sums = vec![0.; q];
    for ((a, b), r) in bins(x_ranks, q)
        .into_iter()
        .zip(bins(y_ranks, q))
        .zip(returns)
    {
        row[a] += 1;
        col[b] += 1;
        *joint.entry((a, b)).or_insert(0usize) += 1;
        sums[a] += r;
    }
    // Empty factor bins cannot support a complete portfolio. MI only
    // needs occupied cells, with variation on both axes.
    let means = sums
        .iter()
        .zip(&row)
        .map(|(s, &count)| {
            if count == 0 {
                None
            } else {
                finite(s / count as f64)
            }
        })
        .collect();
    let mi = if row.contains(&n) || col.contains(&n) {
        None
    } else {
        let n = n as f64;
        let information = joint
            .into_iter()
            .map(|((a, b), count)| {
                let count = count as f64;
                count / n * (count * n / (row[a] as f64 * col[b] as f64)).ln()
            })
            .sum();
        finite(information).map(|v| v.max(0.))
    };
    (means, mi)
}

fn top_membership(values: &[f64], q: usize) -> Option<Vec<bool>> {
    if values.len() < q {
        return None;
    }
    let top: Vec<_> = bins(&average_ranks(values), q)
        .into_iter()
        .map(|b| b == q - 1)
        .collect();
    (top.contains(&true) && top.contains(&false)).then_some(top)
}

/// One asset has no cross-sectional portfolio. Measure the conditional exit
/// rate from its own historical top bin. This is a retrospective diagnostic.
fn time_persistence(asset: &Asset<'_>, cfg: &EvalConfig) -> (Option<f64>, Option<f64>) {
    let values: Vec<_> = (0..asset.factor.len()).map(|i| asset.signal(i)).collect();
    let (x, y): (Vec<_>, Vec<_>) = values
        .windows(2)
        .filter_map(|w| Some((w[0]?, w[1]?)))
        .unzip();
    if x.len() < cfg.min_samples {
        return (None, None);
    }
    let dense: Vec<_> = values.iter().flatten().copied().collect();
    let turnover = top_membership(&dense, cfg.quantiles).and_then(|members| {
        let mut iter = members.into_iter();
        let flags: Vec<_> = values.iter().map(|v| v.and_then(|_| iter.next())).collect();
        let mut prior = 0;
        let mut exits = 0;
        for pair in flags.windows(2) {
            if let [Some(true), Some(current)] = pair {
                prior += 1;
                exits += usize::from(!current);
            }
        }
        (prior > 0).then(|| exits as f64 / prior as f64)
    });
    (spearman(&x, &y), turnover)
}

pub(super) fn persistence(assets: &[Asset<'_>], cfg: &EvalConfig) -> (Option<f64>, Option<f64>) {
    if matches!(cfg.mode, Mode::TimeSeries { .. }) {
        return time_persistence(&assets[0], cfg);
    }
    let mut correlations = Vec::new();
    let mut turnover = Vec::new();
    for t in 1..assets[0].factor.len() {
        // Re-rank both dates on common support, so a missing quote cannot
        // manufacture a membership change.
        let (x, y): (Vec<_>, Vec<_>) = assets
            .iter()
            .filter_map(|a| Some((a.signal(t - 1)?, a.signal(t)?)))
            .unzip();
        if x.len() < cfg.min_samples {
            continue;
        }
        correlations.extend(spearman(&x, &y));
        if let (Some(prev), Some(next)) = (
            top_membership(&x, cfg.quantiles),
            top_membership(&y, cfg.quantiles),
        ) {
            let count = prev.iter().filter(|&&v| v).count();
            let exits = prev.iter().zip(next).filter(|(a, b)| **a && !b).count();
            turnover.push(exits as f64 / count as f64);
        }
    }
    (mean(&correlations), mean(&turnover))
}
