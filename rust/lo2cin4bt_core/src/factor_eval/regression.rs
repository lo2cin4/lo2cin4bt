//! Intercept OLS via twice-reorthogonalized modified Gram-Schmidt. The
//! training prefix alone defines every projection, including centering.
//! Later rows are transformed one at a time with the same coefficients.
use super::{correlation, finite, mean, INFERENCE_LABEL};
use crate::statistics::linear_algebra::{project, shifted, Projection};
use serde::Serialize;

struct Basis {
    train: usize,
    directions: Vec<Vec<f64>>,
}

impl Basis {
    fn new(train: usize) -> Self {
        Self {
            train,
            directions: Vec::new(),
        }
    }

    fn fit(&self, x: &[f64]) -> Option<Projection> {
        let mut v = shifted(x);
        let offset = mean(&v[..self.train])?;
        for a in &mut v {
            *a -= offset;
        }
        let fit = project(v, &self.directions, self.train);
        finite(fit.total_ss)?;
        finite(fit.residual_ss)?;
        Some(fit)
    }

    // A redundant control spans no new direction. VIF can still use the
    // remaining span, but a forecast fit needs identifiable coefficients.
    fn add(&mut self, x: &[f64]) -> Option<bool> {
        let fit = self.fit(x)?;
        if !independent(&fit) {
            return Some(false);
        }
        self.directions.push(fit.into_unit());
        Some(true)
    }

    fn independent_fit(&self, x: &[f64]) -> Option<Projection> {
        self.fit(x).filter(independent)
    }
}

fn independent(fit: &Projection) -> bool {
    fit.residual_ss > f64::EPSILON * fit.total_ss
}

#[derive(Debug, Clone, Serialize)]
pub struct Orthogonalization {
    /// In-sample diagnostics only. These use the entire training slice.
    pub training_residuals: Vec<f64>,
    /// Frozen fit applied to the suffix, retaining missing observations.
    pub out_of_sample: Vec<Option<f64>>,
}

/// Regress a candidate on a constant and style columns fitted only on
/// [0, train_len). Supply synchronized, chronological, PIT-visible inputs.
/// Exact fits leave no usable independent factor.
pub fn orthogonalize(
    candidate: &[f64],
    controls: &[&[f64]],
    train_len: usize,
    min_samples: usize,
) -> Option<Orthogonalization> {
    if controls.is_empty()
        || train_len > candidate.len()
        || train_len < min_samples
        || train_len <= controls.len() + 1
        || controls.iter().any(|c| c.len() != candidate.len())
    {
        return None;
    }
    let mut basis = Basis::new(train_len);
    for control in controls {
        if !basis.add(control)? {
            return None;
        }
    }
    let mut residuals = basis.independent_fit(candidate)?.residual;
    let out_of_sample = residuals.drain(train_len..).map(finite).collect();
    Some(Orthogonalization {
        training_residuals: residuals,
        out_of_sample,
    })
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Vif {
    Finite(f64),
    /// The candidate is in the span of the other factors.
    Collinear,
}

/// In input column order. A constant target has no defined VIF. Redundant
/// nuisance columns are counted only once when forming a projection.
pub fn variance_inflation_factors(columns: &[&[f64]], min_samples: usize) -> Option<Vec<Vif>> {
    let n = columns.first()?.len();
    if n < min_samples || n <= columns.len() || columns.iter().any(|x| x.len() != n) {
        return None;
    }
    columns
        .iter()
        .enumerate()
        .map(|(i, x)| {
            let mut basis = Basis::new(n);
            for (j, control) in columns.iter().enumerate() {
                if i != j {
                    basis.add(control)?;
                }
            }
            let fit = basis.fit(x)?;
            if fit.total_ss <= 0. {
                return None;
            }
            if !independent(&fit) {
                Some(Vif::Collinear)
            } else {
                Some(Vif::Finite(finite(fit.total_ss / fit.residual_ss)?.max(1.)))
            }
        })
        .collect()
}

#[derive(Debug, Clone, Serialize)]
pub struct PartialCorrelation {
    pub correlation: f64,
    pub inference_label: &'static str,
}

/// Pearson association of the residuals after controlling for z.
pub fn partial_correlation(
    x: &[f64],
    y: &[f64],
    z: &[f64],
    min_samples: usize,
) -> Option<PartialCorrelation> {
    let n = x.len();
    if n < min_samples.max(3) || y.len() != n || z.len() != n {
        return None;
    }
    let mut basis = Basis::new(n);
    if !basis.add(z)? {
        return None;
    }
    Some(PartialCorrelation {
        correlation: correlation(
            &basis.independent_fit(x)?.residual,
            &basis.independent_fit(y)?.residual,
        )?,
        inference_label: INFERENCE_LABEL,
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct GrangerTest {
    pub f_statistic: f64,
    pub numerator_df: usize,
    pub denominator_df: usize,
    pub inference_label: &'static str,
}

/// Test whether lags 1..=p of x improve prediction of y beyond the same
/// lags of y and an intercept. Both fits use exactly the same response rows.
/// Supply one dense time series per variable. No contemporaneous x enters.
pub fn granger_f_test(x: &[f64], y: &[f64], p: usize, min_samples: usize) -> Option<GrangerTest> {
    let n = y.len().checked_sub(p)?;
    let df = n.checked_sub(p.checked_mul(2)?.checked_add(1)?)?;
    if p == 0 || df == 0 || x.len() != y.len() || n < min_samples {
        return None;
    }
    let mut basis = Basis::new(n);
    let add_lags = |series: &[f64], basis: &mut Basis| -> Option<()> {
        for lag in 1..=p {
            if !basis.add(&series[p - lag..series.len() - lag])? {
                return None;
            }
        }
        Some(())
    };
    add_lags(y, &mut basis)?;
    let restricted = basis.independent_fit(&y[p..])?.residual_ss;
    add_lags(x, &mut basis)?;
    let unrestricted = basis.independent_fit(&y[p..])?.residual_ss;
    let gain = (restricted - unrestricted).max(0.);
    Some(GrangerTest {
        f_statistic: finite((gain / p as f64) / (unrestricted / df as f64))?,
        numerator_df: p,
        denominator_df: df,
        inference_label: INFERENCE_LABEL,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frozen_two_control_fit_preserves_residual_bits() {
        let candidate = [2., 4., 1., 3., 5., 4., 2., 6., 3., 4., 7., 1.];
        let a = [1., 3., 4., 1., 3., 6., 8., 9., 7., 7., 2., 2.];
        let b = [2., 3., 4., 5., 1., 6., 2., 1., 9., 6., 13., 3.];
        let fit = orthogonalize(&candidate, &[&a, &b], 8, 4).unwrap();
        assert_eq!(fit.training_residuals[0].to_bits(), 0xbff1_7e3c_a66f_6d4f);
        assert_eq!(fit.training_residuals[7].to_bits(), 0x3ff7_2ff4_b75c_62bc);
        assert_eq!(
            fit.out_of_sample[0].unwrap().to_bits(),
            0x3fe4_2615_2832_c6de
        );
        assert_eq!(
            fit.out_of_sample[3].unwrap().to_bits(),
            0xc000_1854_a0cb_1b81
        );
    }
}
