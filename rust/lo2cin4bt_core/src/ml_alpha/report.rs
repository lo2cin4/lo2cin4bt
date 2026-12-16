//! Research-only projections. No returned statistic is used to select or fit a model.
use super::{cscv_pbo, dsr, fdr_bh, psr, selection::moments, DailyBar};
use crate::{
    computed_fields::returns::simple_return,
    factor_eval::{self, GrangerTest, Hrp, Vif},
    factor_store::FactorTable,
    statistics::correlation,
};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct Diagnostics {
    pub hrp: Option<Hrp>,
    pub vif: Option<Vec<Vif>>,
    pub granger: Vec<Option<GrangerTest>>,
}

pub(super) fn diagnose(tables: &[FactorTable], prices: &[DailyBar]) -> Diagnostics {
    // Keep the initial training slice contiguous. Drop leading warm-up only.
    let start = tables
        .iter()
        .filter_map(|t| {
            t.rows[..prices.len()]
                .iter()
                .position(|r| r.value.is_some())
        })
        .max()
        .unwrap_or(0)
        .max(1);
    let columns = tables
        .iter()
        .map(|table| {
            table.rows[start..prices.len()]
                .iter()
                .map(|r| r.value.unwrap_or(f64::NAN))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let refs = columns.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let returns = prices[start - 1..]
        .windows(2)
        .map(|w| simple_return(w[1].close, w[0].close))
        .collect::<Vec<_>>();
    Diagnostics {
        hrp: factor_eval::hrp(&refs, 4),
        vif: factor_eval::variance_inflation_factors(&refs, 4),
        granger: refs
            .iter()
            .map(|c| factor_eval::granger_f_test(c, &returns, 1, 4))
            .collect(),
    }
}

#[derive(Debug, Serialize)]
pub struct PredictionMetrics {
    pub count: usize,
    pub ic: Option<f64>,
    pub mse: Option<f64>,
    pub hit_rate: Option<f64>,
}

#[derive(Default)]
pub(super) struct Forecasts {
    scores: Vec<f64>,
    outcomes: Vec<f64>,
}

impl Forecasts {
    pub fn push(&mut self, score: f64, outcome: f64) {
        self.scores.push(score);
        self.outcomes.push(outcome);
    }
    pub fn metrics(&self) -> PredictionMetrics {
        let count = self.scores.len();
        let pairs = self.scores.iter().zip(&self.outcomes);
        PredictionMetrics {
            count,
            ic: correlation(&self.scores, &self.outcomes),
            mse: (count > 0)
                .then(|| pairs.clone().map(|(x, y)| (x - y).powi(2)).sum::<f64>() / count as f64),
            hit_rate: (count > 0).then(|| {
                pairs
                    .filter(|&(&x, &y)| if x >= 0. { y > 0. } else { y < 0. })
                    .count() as f64
                    / count as f64
            }),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Oos {
    pub development: PredictionMetrics,
    pub holdout: PredictionMetrics,
}

#[derive(Debug, Serialize)]
pub struct AntiOverfitting {
    pub psr: Option<f64>,
    pub dsr: Option<f64>,
    pub pbo: Option<f64>,
    pub fdr: Option<f64>,
    pub comparison_count: usize,
    pub sessions: usize,
    pub trial_count: usize,
    pub trial_sharpe_variance: Option<f64>,
    pub pbo_blocks: Option<usize>,
    pub pbo_sessions: usize,
}

// Columns are primary, then each single-factor refit. Aggregate same-session
// outcomes before measuring dispersion. These gross directional comparisons
// are diagnostics, independent of the continuous cash account.
pub(super) fn selection_report(
    rows: &[Vec<f64>],
    width: usize,
    declared: usize,
) -> AntiOverfitting {
    let trials = (0..width)
        .map(|j| rows.iter().map(|r| r[j]).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    let sharpes = trials
        .iter()
        .map(|r| moments(r).map(|(m, s)| m / s))
        .collect::<Option<Vec<_>>>();
    let variance = sharpes.and_then(|v| moments(&v)).map(|(_, s)| s * s);
    let probabilities = trials
        .iter()
        .map(|r| psr(r, 0.).map(|p| 1. - p))
        .collect::<Option<Vec<_>>>();
    let trial_count = width.max(declared);
    // CSCV needs equal blocks. Keep the most recent complete four blocks.
    let usable = rows.len() / 4 * 4;
    let blocks = (usable >= 8).then_some(4);
    AntiOverfitting {
        psr: psr(&trials[0], 0.),
        dsr: variance.and_then(|v| dsr(&trials[0], trial_count, v)),
        pbo: blocks.and_then(|n| cscv_pbo(&rows[rows.len() - usable..], n)),
        fdr: probabilities.and_then(|p| fdr_bh(&p)).map(|q| q[0]),
        comparison_count: width,
        trial_count,
        trial_sharpe_variance: variance,
        sessions: rows.len(),
        pbo_blocks: blocks,
        pbo_sessions: if blocks.is_some() { usable } else { 0 },
    }
}
