//! Retrospective research diagnostics on Wave 2 factor rows. A horizon is a
//! count of decisions on the supplied clock. Forward closes are labels only.
//! Cross-factor routines take aligned columns from one training slice (times
//! for one asset, or assets at one decision). Never stack unrelated panels.
mod diagnostics;
mod evaluation;
mod hrp;
mod regression;

pub use diagnostics::{kpss_level_statistic, QuantileReturns, Stationarity};
pub use evaluation::{evaluate, FactorEvaluation, Horizon, IcSummary, RegimeCheck, RegimeMetrics};
pub use hrp::{hrp, Hrp, Merge};
pub use regression::{
    granger_f_test, orthogonalize, partial_correlation, variance_inflation_factors, GrangerTest,
    Orthogonalization, PartialCorrelation, Vif,
};

use crate::{
    factor_store::FactorRow,
    statistics::{average_ranks, correlation},
};
use serde::Serialize;

pub const INFERENCE_LABEL: &str = "predictive_association_not_causal";

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// Non-overlapping blocks of decision origins, including a testable tail.
    TimeSeries { block_size: usize },
    /// One independent cross-section per decision.
    CrossSectional,
}

#[derive(Debug, Clone)]
pub struct EvalConfig {
    pub mode: Mode,
    pub horizons: Vec<usize>,
    /// Also the number of equiprobable bins for mutual information.
    pub quantiles: usize,
    /// Minimum finite pairs per block or date. Applies before aggregation.
    pub min_samples: usize,
    pub adf_lags: usize,
    pub kpss_lags: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct Asset<'a> {
    pub symbol: &'a str,
    /// Use the rows returned by factor_store::read_factor or seal_factor.
    pub factor: &'a [FactorRow],
    /// UTC nanoseconds and close price, including explicit missing slots.
    pub closes: &'a [(i64, Option<f64>)],
}

impl Asset<'_> {
    fn signal(&self, t: usize) -> Option<f64> {
        self.factor[t].value.filter(|x| x.is_finite())
    }

    // Membership depends on decision-time information alone. An unknown
    // future price leaves a missing outcome on an otherwise eligible row.
    fn observation(&self, t: usize, horizon: usize) -> Option<(f64, Option<f64>)> {
        let price = |i: usize| self.closes[i].1.filter(|x| x.is_finite() && *x > 0.);
        let start = price(t)?;
        let outcome = price(t + horizon).and_then(|end| finite(end / start - 1.));
        Some((self.signal(t)?, outcome))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid factor evaluation: {0}")]
pub struct EvalError(&'static str);

fn finite(x: f64) -> Option<f64> {
    x.is_finite().then_some(x)
}

fn mean(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    finite(values.iter().sum::<f64>() / values.len() as f64)
}

fn spearman(x: &[f64], y: &[f64]) -> Option<f64> {
    correlation(&average_ranks(x), &average_ranks(y))
}

#[derive(Debug, Clone, Serialize)]
pub struct CorrelationMatrix {
    pub counts: Vec<Vec<usize>>,
    pub pearson: Vec<Vec<Option<f64>>>,
    pub spearman: Vec<Vec<Option<f64>>>,
}

/// Pairwise complete observations. Each pair is ranked on its own overlap.
/// Use a common dense slice for HRP or regression.
pub fn correlation_matrix(columns: &[&[f64]], min_samples: usize) -> Option<CorrelationMatrix> {
    let n = columns.len();
    let rows = columns.first()?.len();
    if min_samples < 2 || columns.iter().any(|c| c.len() != rows) {
        return None;
    }
    let mut result = CorrelationMatrix {
        counts: vec![vec![0; n]; n],
        pearson: vec![vec![None; n]; n],
        spearman: vec![vec![None; n]; n],
    };
    for (i, &a) in columns.iter().enumerate() {
        for (j, &b) in columns[..=i].iter().enumerate() {
            let (x, y): (Vec<_>, Vec<_>) = a
                .iter()
                .copied()
                .zip(b.iter().copied())
                .filter(|(x, y)| x.is_finite() && y.is_finite())
                .unzip();
            result.counts[i][j] = x.len();
            result.counts[j][i] = x.len();
            if x.len() >= min_samples {
                result.pearson[i][j] = correlation(&x, &y);
                result.pearson[j][i] = result.pearson[i][j];
                result.spearman[i][j] = spearman(&x, &y);
                result.spearman[j][i] = result.spearman[i][j];
            }
        }
    }
    Some(result)
}
