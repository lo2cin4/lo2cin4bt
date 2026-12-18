//! Least-squares projections on an orthonormal basis. The fit uses only
//! the training prefix, but each projection is applied to the entire column.

pub(crate) fn dot(x: &[f64], y: &[f64]) -> f64 {
    x.iter().zip(y).map(|(a, b)| a * b).sum()
}

/// An intercept absorbs the origin. Shift first so that small fluctuations
/// on a large level survive the caller's centering or scaling step.
pub(crate) fn shifted(series: &[f64]) -> Vec<f64> {
    series.iter().map(|x| x - series[0]).collect()
}

pub(crate) struct Projection {
    pub residual: Vec<f64>,
    pub total_ss: f64,
    pub residual_ss: f64,
}

impl Projection {
    /// Callers check the residual against their own singularity threshold.
    pub fn into_unit(mut self) -> Vec<f64> {
        let norm = self.residual_ss.sqrt();
        for x in &mut self.residual {
            *x /= norm;
        }
        self.residual
    }
}

/// Modified Gram-Schmidt with a second pass for correlated directions.
pub(crate) fn project(mut column: Vec<f64>, basis: &[Vec<f64>], train: usize) -> Projection {
    let ss = |x: &[f64]| dot(&x[..train], &x[..train]);
    let total_ss = ss(&column);
    for _ in 0..2 {
        for q in basis {
            let coefficient = dot(&column[..train], &q[..train]);
            for (x, b) in column.iter_mut().zip(q) {
                *x -= coefficient * b;
            }
        }
    }
    Projection {
        total_ss,
        residual_ss: ss(&column),
        residual: column,
    }
}
