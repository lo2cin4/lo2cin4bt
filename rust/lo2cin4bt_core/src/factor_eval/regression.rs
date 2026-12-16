//! Intercept OLS via twice-reorthogonalized modified Gram-Schmidt. The
//! training prefix alone defines every projection, including centering.
//! Later rows are transformed one at a time with the same coefficients.
use super::{correlation, finite, mean, INFERENCE_LABEL};
use serde::Serialize;

struct Basis {
    train: usize,
    directions: Vec<Vec<f64>>,
}

fn dot(x: &[f64], y: &[f64]) -> f64 {
    x.iter().zip(y).map(|(a, b)| a * b).sum()
}

impl Basis {
    fn new(train: usize) -> Self {
        Self {
            train,
            directions: Vec::new(),
        }
    }

    fn ss(&self, x: &[f64]) -> f64 {
        dot(&x[..self.train], &x[..self.train])
    }

    fn centered(&self, x: &[f64]) -> Option<Vec<f64>> {
        let mut v: Vec<_> = x.iter().map(|a| a - x[0]).collect();
        let offset = mean(&v[..self.train])?;
        for a in &mut v {
            *a -= offset;
        }
        Some(v)
    }

    fn remove(&self, v: &mut [f64]) {
        for _ in 0..2 {
            for q in &self.directions {
                let coefficient = dot(&v[..self.train], &q[..self.train]);
                for (a, b) in v.iter_mut().zip(q) {
                    *a -= coefficient * b;
                }
            }
        }
    }

    // A redundant control spans no new direction. VIF can still use the
    // remaining span, but a forecast fit needs identifiable coefficients.
    fn add(&mut self, x: &[f64]) -> Option<bool> {
        let mut v = self.centered(x)?;
        let total = finite(self.ss(&v))?;
        self.remove(&mut v);
        let ss = finite(self.ss(&v))?;
        if ss <= f64::EPSILON * total {
            return Some(false);
        }
        let norm = ss.sqrt();
        for a in &mut v {
            *a /= norm;
        }
        self.directions.push(v);
        Some(true)
    }

    fn residual(&self, x: &[f64]) -> Option<Vec<f64>> {
        let mut v = self.centered(x)?;
        let total = finite(self.ss(&v))?;
        self.remove(&mut v);
        (finite(self.ss(&v))? > f64::EPSILON * total).then_some(v)
    }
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
    let mut residuals = basis.residual(candidate)?;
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
            let mut target = basis.centered(x)?;
            let total = finite(basis.ss(&target))?;
            if total <= 0. {
                return None;
            }
            basis.remove(&mut target);
            let residual = finite(basis.ss(&target))?;
            if residual <= f64::EPSILON * total {
                Some(Vif::Collinear)
            } else {
                Some(Vif::Finite(finite(total / residual)?.max(1.)))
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
        correlation: correlation(&basis.residual(x)?, &basis.residual(y)?)?,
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
    let restricted = basis.ss(&basis.residual(&y[p..])?);
    add_lags(x, &mut basis)?;
    let unrestricted = basis.ss(&basis.residual(&y[p..])?);
    let gain = (restricted - unrestricted).max(0.);
    Some(GrangerTest {
        f_statistic: finite((gain / p as f64) / (unrestricted / df as f64))?,
        numerator_df: p,
        denominator_df: df,
        inference_label: INFERENCE_LABEL,
    })
}
