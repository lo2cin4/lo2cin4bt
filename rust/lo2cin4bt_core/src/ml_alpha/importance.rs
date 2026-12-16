//! Retrospective validation only. Use an inner CV on the training slice
//! if these diagnostics will drive feature selection in an outer fold.
use super::{shuffle, Model, ModelSpec, Split};
use crate::statistics::correlation;
use serde::Serialize;

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportanceMetric {
    Accuracy,
    LogLoss,
    MeanSquaredError,
    /// Pearson information coefficient, undefined for a constant series.
    Ic,
}

impl ImportanceMetric {
    // Orient all four scores so that a higher value is better.
    fn score(self, y: &[f64], predictions: &[f64]) -> Result<f64, String> {
        if matches!(self, Self::Ic) {
            return correlation(y, predictions).ok_or_else(|| "undefined held-out IC".into());
        }
        let score = y
            .iter()
            .zip(predictions)
            .map(|(&actual, &p)| match self {
                Self::Accuracy => {
                    if (p >= 0.5) == (actual == 1.) {
                        1.
                    } else {
                        0.
                    }
                }
                Self::LogLoss => {
                    let likelihood = if actual == 1. { p } else { 1. - p };
                    likelihood.max(1e-15).ln()
                }
                Self::MeanSquaredError => -(actual - p).powi(2),
                Self::Ic => unreachable!(),
            })
            .sum::<f64>()
            / y.len() as f64;
        score
            .is_finite()
            .then_some(score)
            .ok_or_else(|| "nonfinite held-out score".into())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Importance {
    pub metric: ImportanceMetric,
    /// Mean normalized training-fold split gains. Empty for linear models.
    pub mdi: Vec<f64>,
    /// Mean held-out score decrease after permuting one column.
    pub mda: Vec<f64>,
    /// Mean held-out score after refitting on just that feature.
    pub sfi: Vec<f64>,
}

/// Uses negative log loss for binary predictions and negative MSE for regression.
pub fn feature_importance(
    spec: &ModelSpec,
    x: &[Vec<f64>],
    y: &[f64],
    weights: Option<&[f64]>,
    splits: &[Split],
    seed: u64,
) -> Result<Importance, String> {
    let metric = if spec.is_classifier() {
        ImportanceMetric::LogLoss
    } else {
        ImportanceMetric::MeanSquaredError
    };
    feature_importance_with_metric(spec, x, y, weights, splits, seed, metric)
}

/// Takes disjoint train/test indices per split, e.g. from purged K-fold
/// or CPCV. Weights apply to training only. The result averages test scores
/// equally over folds, including repeated CPCV appearances.
pub fn feature_importance_with_metric(
    spec: &ModelSpec,
    x: &[Vec<f64>],
    y: &[f64],
    weights: Option<&[f64]>,
    splits: &[Split],
    seed: u64,
    metric: ImportanceMetric,
) -> Result<Importance, String> {
    let width = spec.validate_data(x, y, weights)?;
    if splits.is_empty() {
        return Err("expected at least one validation fold".into());
    }
    if !spec.is_classifier()
        && matches!(
            metric,
            ImportanceMetric::Accuracy | ImportanceMetric::LogLoss
        )
    {
        return Err("accuracy and log loss require a classifier".into());
    }
    let mut result = Importance {
        metric,
        mdi: if matches!(spec, ModelSpec::Gbdt(_)) {
            vec![0.; width]
        } else {
            vec![]
        },
        mda: vec![0.; width],
        sfi: vec![0.; width],
    };
    let n = splits.len() as f64;
    for (fold, split) in splits.iter().enumerate() {
        let mut seen = vec![false; x.len()];
        if split.train.is_empty()
            || split.test.len() < 2
            || split
                .train
                .iter()
                .chain(&split.test)
                .any(|&i| i >= x.len() || std::mem::replace(&mut seen[i], true))
        {
            return Err("expected disjoint valid fold indices and at least two test rows".into());
        }
        let train_x: Vec<_> = split.train.iter().map(|&i| x[i].clone()).collect();
        let train_y: Vec<_> = split.train.iter().map(|&i| y[i]).collect();
        let w = weights.map(|v| split.train.iter().map(|&i| v[i]).collect::<Vec<_>>());
        let model = Model::fit(spec, &train_x, &train_y, w.as_deref())?;
        for (value, gain) in result.mdi.iter_mut().zip(model.mdi()) {
            *value += gain / n;
        }
        let test_y: Vec<_> = split.test.iter().map(|&i| y[i]).collect();
        let predictions = split
            .test
            .iter()
            .map(|&i| model.predict(&x[i]))
            .collect::<Result<Vec<_>, _>>()?;
        let baseline = metric.score(&test_y, &predictions)?;
        // Use a common permutation across features to keep comparisons paired.
        let mut shuffled = split.test.clone();
        shuffle(&mut shuffled, seed.wrapping_add(fold as u64));
        for j in 0..width {
            let permuted = split
                .test
                .iter()
                .zip(&shuffled)
                .map(|(&i, &other)| {
                    let mut row = x[i].clone();
                    row[j] = x[other][j];
                    model.predict(&row)
                })
                .collect::<Result<Vec<_>, _>>()?;
            result.mda[j] += (baseline - metric.score(&test_y, &permuted)?) / n;

            let column: Vec<_> = train_x.iter().map(|row| vec![row[j]]).collect();
            let single = Model::fit(spec, &column, &train_y, w.as_deref())?;
            let predictions = split
                .test
                .iter()
                .map(|&i| single.predict(&[x[i][j]]))
                .collect::<Result<Vec<_>, _>>()?;
            result.sfi[j] += metric.score(&test_y, &predictions)? / n;
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use approx::assert_abs_diff_eq;

    #[test]
    fn variation_seen_only_in_test_cannot_enter_a_fit() {
        let y: Vec<_> = (0..12).map(f64::from).collect();
        let x: Vec<_> = y
            .iter()
            .map(|&v| vec![v, if v < 4. { 0. } else { v }])
            .collect();
        let spec = ModelSpec::Ridge { l2: 0. };
        let split = Split {
            train: (0..4).collect(),
            test: (4..12).collect(),
        };
        let splits = std::slice::from_ref(&split);
        let report = feature_importance(&spec, &x, &y, None, splits, 321).unwrap();
        assert!(report.mdi.is_empty());
        assert!(report.mda[0] > 0.);
        assert_eq!(report.mda[1], 0.);
        assert_abs_diff_eq!(report.sfi[0], 0., epsilon = 1e-12);
        let prior_mse = y[4..].iter().map(|v| (v - 1.5).powi(2)).sum::<f64>() / 8.;
        assert_abs_diff_eq!(report.sfi[1], -prior_mse, epsilon = 1e-12);
        // The second feature alone predicts the training mean. No IC exists.
        assert!(feature_importance_with_metric(
            &spec,
            &x,
            &y,
            None,
            splits,
            321,
            ImportanceMetric::Ic
        )
        .is_err());
        let contaminated = Split {
            train: (0..5).collect(),
            ..split
        };
        assert!(feature_importance(&spec, &x, &y, None, &[contaminated], 321).is_err());
    }
}
