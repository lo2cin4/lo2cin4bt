//! Dense, finite training rows. Pass only the current training fold to fit.
//! A weight multiplies its observation's loss. Zero-weight observations do
//! not affect scaling, tree thresholds, subsampling or minimum leaf counts.
mod gbdt;
mod linear;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ModelSpec {
    Ridge { l2: f64 },
    Lasso { l1: f64 },
    Logistic { l2: f64 },
    Gbdt(GbdtConfig),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Objective {
    Regression,
    Binary,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct GbdtConfig {
    pub objective: Objective,
    pub n_estimators: usize,
    pub max_depth: usize,
    pub learning_rate: f64,
    pub min_samples_leaf: usize,
    pub l2_reg: f64,
    pub subsample: f64,
    pub seed: u64,
}

impl Default for GbdtConfig {
    fn default() -> Self {
        Self {
            objective: Objective::Regression,
            n_estimators: 64,
            max_depth: 3,
            learning_rate: 0.1,
            min_samples_leaf: 2,
            l2_reg: 1.,
            subsample: 1.,
            seed: 0,
        }
    }
}

impl ModelSpec {
    pub fn is_classifier(&self) -> bool {
        matches!(self, Self::Logistic { .. })
            || matches!(self, Self::Gbdt(c) if c.objective == Objective::Binary)
    }

    pub(super) fn validate_data(
        &self,
        x: &[Vec<f64>],
        y: &[f64],
        weights: Option<&[f64]>,
    ) -> Result<usize, String> {
        let width = x.first().map_or(0, Vec::len);
        if width == 0
            || x.len() != y.len()
            || x.iter()
                .any(|r| r.len() != width || r.iter().any(|a| !a.is_finite()))
            || y.iter().any(|v| !v.is_finite())
        {
            return Err("expected a nonempty finite feature matrix and aligned targets".into());
        }
        if self.is_classifier() && y.iter().any(|&v| v != 0. && v != 1.) {
            return Err("binary targets must be 0 or 1".into());
        }
        if weights
            .is_some_and(|w| w.len() != x.len() || w.iter().any(|v| !v.is_finite() || *v < 0.))
        {
            return Err("expected aligned, finite, nonnegative sample weights".into());
        }
        Ok(width)
    }
}

struct Training<'a> {
    x: Vec<&'a [f64]>,
    y: Vec<f64>,
    w: Vec<f64>,
    mass: f64,
}

impl Training<'_> {
    fn mean(&self, v: &[f64]) -> f64 {
        self.w.iter().zip(v).map(|(w, a)| w * a).sum::<f64>() / self.mass
    }
}

fn sigmoid(x: f64) -> f64 {
    let e = (-x.abs()).exp();
    if x >= 0. {
        1. / (1. + e)
    } else {
        e / (1. + e)
    }
}

#[derive(Debug, Serialize)]
enum Fit {
    Linear(linear::Linear),
    Trees(gbdt::Ensemble),
}

#[derive(Debug, Serialize)]
pub struct Model {
    width: usize,
    binary: bool,
    fit: Fit,
}

impl Model {
    /// Linear models penalize standardized slopes, never the intercept.
    /// Penalties are relative to summed weighted losses (half squared error
    /// or log loss). L2 contributes l2 * ||slope||^2 / 2.
    pub fn fit(
        spec: &ModelSpec,
        x: &[Vec<f64>],
        y: &[f64],
        weights: Option<&[f64]>,
    ) -> Result<Self, String> {
        let width = spec.validate_data(x, y, weights)?;
        let mut train = Training {
            x: vec![],
            y: vec![],
            w: vec![],
            mass: 0.,
        };
        for (i, row) in x.iter().enumerate() {
            let w = weights.map_or(1., |values| values[i]);
            if w > 0. {
                train.x.push(row);
                train.y.push(y[i]);
                train.w.push(w);
                train.mass += w;
            }
        }
        if train.mass <= 0. || !train.mass.is_finite() {
            return Err("expected finite positive total weight".into());
        }
        let binary = spec.is_classifier();
        let mean = train.mean(&train.y);
        if !mean.is_finite() {
            return Err("target mean overflow".into());
        }
        // A one-class slice has no finite unpenalized maximum-likelihood
        // intercept. Use the clipped training prior for that slice.
        let initial = if binary {
            let p = mean.clamp(1e-12, 1. - 1e-12);
            (p / (1. - p)).ln()
        } else {
            mean
        };
        let fit = match spec {
            ModelSpec::Gbdt(config) => Fit::Trees(gbdt::fit(config, &train, initial)?),
            ModelSpec::Ridge { l2 } | ModelSpec::Logistic { l2 } => {
                Fit::Linear(linear::fit(&train, initial, binary, 0., *l2)?)
            }
            ModelSpec::Lasso { l1 } => Fit::Linear(linear::fit(&train, initial, false, *l1, 0.)?),
        };
        Ok(Self { width, binary, fit })
    }

    /// Regression score or probability of class 1.
    pub fn predict(&self, row: &[f64]) -> Result<f64, String> {
        if row.len() != self.width || row.iter().any(|a| !a.is_finite()) {
            return Err("expected finite prediction row matching fitted width".into());
        }
        let raw = match &self.fit {
            Fit::Linear(fit) => fit.predict(row),
            Fit::Trees(fit) => fit.predict(row),
        };
        if !raw.is_finite() {
            return Err("nonfinite model prediction".into());
        }
        Ok(if self.binary { sigmoid(raw) } else { raw })
    }

    /// Normalized, weighted split gains in input feature order. Empty for
    /// linear estimators. A tree ensemble without splits has all zero gains.
    pub fn mdi(&self) -> Vec<f64> {
        match &self.fit {
            Fit::Linear(_) => vec![],
            Fit::Trees(fit) => fit.mdi.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use approx::assert_abs_diff_eq;

    #[test]
    fn linear_penalties_and_fold_scaling_have_analytic_solutions() {
        let x = vec![vec![10., 3.], vec![20., 3.], vec![999., 100.]];
        let y = [-1., 3., 1e8];
        let w = [1., 1., 0.];
        // After standardization z = [-1, 1], y = 1 + 2 z. Ridge divides
        // the slope by 2 here and lasso thresholds it by 1.
        for spec in [ModelSpec::Ridge { l2: 2. }, ModelSpec::Lasso { l1: 2. }] {
            let model = Model::fit(&spec, &x, &y, Some(&w)).unwrap();
            assert_abs_diff_eq!(model.predict(&[15., 1e12]).unwrap(), 1., epsilon = 1e-10);
            assert_abs_diff_eq!(model.predict(&[25., 3.]).unwrap(), 3., epsilon = 1e-10);
        }
        let lasso = Model::fit(&ModelSpec::Lasso { l1: 4. }, &x[..2], &y[..2], None).unwrap();
        assert_eq!(lasso.predict(&[25., 0.]).unwrap(), 1.);
        // With slope ln(3), the two training residuals cancel the L2 gradient.
        let spec = ModelSpec::Logistic {
            l2: 0.5 / 3f64.ln(),
        };
        let logit = Model::fit(&spec, &x[..2], &[0., 1.], None).unwrap();
        assert_abs_diff_eq!(logit.predict(&[20., -5.]).unwrap(), 0.75, epsilon = 1e-10);
    }

    #[test]
    fn weighted_stump_matches_exact_regression_and_binary_newton_steps() {
        let x = vec![vec![0.], vec![0.], vec![2.], vec![2.], vec![0.2]];
        let y = [0., 1., 1., 1., 0.];
        let weights = [3., 1., 1., 1., 0.];
        let stump = |objective| {
            Model::fit(
                &ModelSpec::Gbdt(GbdtConfig {
                    objective,
                    n_estimators: 1,
                    max_depth: 1,
                    learning_rate: 1.,
                    l2_reg: 0.,
                    ..GbdtConfig::default()
                }),
                &x,
                &y,
                Some(&weights),
            )
            .unwrap()
        };
        let regression = stump(Objective::Regression);
        assert_eq!(regression.mdi(), vec![1.]);
        assert_eq!(regression.predict(&[1.]).unwrap(), 0.25);
        assert_eq!(regression.predict(&[1.1]).unwrap(), 1.);
        let logit = stump(Objective::Binary);
        assert_abs_diff_eq!(
            logit.predict(&[1.]).unwrap(),
            1. / (1. + 1f64.exp()),
            epsilon = 1e-12
        );
        assert_abs_diff_eq!(
            logit.predict(&[1.1]).unwrap(),
            1. / (1. + (-2f64).exp()),
            epsilon = 1e-12
        );
    }

    #[test]
    fn serialized_subsampled_trees_repeat_exactly_and_reject_bad_inputs() {
        let fit = |seed| {
            let spec: ModelSpec = serde_json::from_value(serde_json::json!({
                "kind":"gbdt","subsample":0.7,"n_estimators":5,"seed":seed
            }))
            .unwrap();
            let x: Vec<_> = (0..30).map(|n| vec![n as f64]).collect();
            let y: Vec<_> = (0..30).map(|n| (n * n) as f64).collect();
            serde_json::to_vec(&Model::fit(&spec, &x, &y, None).unwrap()).unwrap()
        };
        assert_eq!(fit(7), fit(7));
        assert_ne!(fit(7), fit(8));
        assert!(serde_json::from_str::<ModelSpec>(r#"{"kind":"gbdt","typo":1}"#).is_err());
        let spec = ModelSpec::Logistic { l2: 1. };
        let x = vec![vec![0.], vec![1.]];
        assert!(Model::fit(&spec, &x, &[1., -1.], None).is_err());
        assert!(Model::fit(&spec, &x, &[1., 0.], Some(&[0., 0.])).is_err());
        assert!(Model::fit(&spec, &x, &[1., 0.], Some(&[-1., 1.])).is_err());
        assert!(Model::fit(&spec, &x, &[1., 0.], Some(&[1.])).is_err());
        let model = Model::fit(&spec, &x, &[1., 1.], None).unwrap();
        assert!(model.predict(&[f64::NAN]).is_err());
        assert!(model.predict(&[0., 1.]).is_err());
    }
}
