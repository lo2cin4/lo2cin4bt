use super::{sigmoid, Training};
use serde::Serialize;

#[derive(Debug, Serialize)]
struct Feature {
    index: usize,
    mean: f64,
    scale: f64,
    slope: f64,
}

impl Feature {
    fn value(&self, row: &[f64]) -> f64 {
        (row[self.index] - self.mean) / self.scale
    }
}

#[derive(Debug, Serialize)]
pub(super) struct Linear {
    intercept: f64,
    features: Vec<Feature>,
}

impl Linear {
    pub(super) fn predict(&self, row: &[f64]) -> f64 {
        self.features.iter().fold(self.intercept, |sum, feature| {
            sum + feature.slope * feature.value(row)
        })
    }
}

pub(super) fn fit(
    train: &Training<'_>,
    initial: f64,
    binary: bool,
    l1: f64,
    l2: f64,
) -> Result<Linear, String> {
    if [l1, l2].iter().any(|v| !v.is_finite() || *v < 0.) {
        return Err("expected finite nonnegative linear penalty".into());
    }
    let mut model = Linear {
        intercept: initial,
        features: vec![],
    };
    if train.y.iter().all(|&v| v == train.y[0]) {
        return Ok(model);
    }

    // Store the original column index and training moments. A feature
    // constant inside this fold must stay dormant even when it changes OOS.
    let mut columns = vec![vec![1.; train.x.len()]];
    for (index, &first) in train.x[0].iter().enumerate() {
        if train.x.iter().all(|r| r[index] == first) {
            continue;
        }
        let deviations = train.x.iter().map(|r| r[index] - first).collect::<Vec<_>>();
        let mean = first + train.mean(&deviations);
        let squares = train
            .x
            .iter()
            .map(|r| (r[index] - mean).powi(2))
            .collect::<Vec<_>>();
        let scale = train.mean(&squares).sqrt();
        if !scale.is_finite() || scale <= 0. {
            return Err("invalid training feature scale".into());
        }
        let feature = Feature {
            index,
            mean,
            scale,
            slope: 0.,
        };
        columns.push(train.x.iter().map(|x| feature.value(x)).collect());
        model.features.push(feature);
    }

    let mut beta = vec![0.; columns.len()];
    beta[0] = initial;
    if l1 > 0. {
        coordinate_descent(train, &columns, &mut beta, l1)?;
    } else {
        newton(train, &columns, &mut beta, binary, l2)?;
    }
    model.intercept = beta[0];
    for (feature, &slope) in model.features.iter_mut().zip(&beta[1..]) {
        feature.slope = slope;
    }
    Ok(model)
}

fn coordinate_descent(
    train: &Training<'_>,
    columns: &[Vec<f64>],
    beta: &mut [f64],
    l1: f64,
) -> Result<(), String> {
    let mut residual: Vec<_> = train.y.iter().map(|y| y - beta[0]).collect();
    let norms: Vec<f64> = columns
        .iter()
        .map(|col| col.iter().zip(&train.w).map(|(x, w)| w * x * x).sum())
        .collect();
    for _ in 0..10_000 {
        let mut converged = true;
        for (j, col) in columns.iter().enumerate() {
            let dot = col
                .iter()
                .zip(&residual)
                .zip(&train.w)
                .map(|((x, r), w)| w * x * r)
                .sum::<f64>();
            let raw = dot + norms[j] * beta[j];
            let threshold = if j == 0 { 0. } else { l1 };
            let next = raw.signum() * (raw.abs() - threshold).max(0.) / norms[j];
            if !next.is_finite() {
                return Err("lasso coefficient overflow".into());
            }
            let change = next - beta[j];
            converged &= change.abs() <= 1e-10 * (1. + next.abs());
            beta[j] = next;
            for (r, x) in residual.iter_mut().zip(col) {
                *r -= change * x;
            }
        }
        if converged {
            return Ok(());
        }
    }
    Err("lasso failed to converge".into())
}

// Solve H d = g by in-place Cholesky decomposition of the lower triangle.
fn solve(h: &mut [Vec<f64>], g: &mut [f64]) -> Result<(), String> {
    for i in 0..g.len() {
        for j in 0..=i {
            let dot = h[i][..j].iter().zip(&h[j]).map(|(x, y)| x * y).sum::<f64>();
            let v = h[i][j] - dot;
            if !v.is_finite() || (i == j && v <= 0.) {
                return Err("singular linear fit, check features and L2 penalty".into());
            }
            h[i][j] = if i == j { v.sqrt() } else { v / h[j][j] };
        }
        let dot = h[i][..i]
            .iter()
            .zip(g.iter())
            .map(|(x, y)| x * y)
            .sum::<f64>();
        g[i] = (g[i] - dot) / h[i][i];
    }
    for i in (0..g.len()).rev() {
        let dot = (i + 1..g.len()).map(|j| h[j][i] * g[j]).sum::<f64>();
        g[i] = (g[i] - dot) / h[i][i];
    }
    Ok(())
}

// Ridge has a constant Hessian and needs just one step. Logistic updates
// recompute both derivatives from the training margins at every iteration.
fn newton(
    train: &Training<'_>,
    columns: &[Vec<f64>],
    beta: &mut [f64],
    binary: bool,
    l2: f64,
) -> Result<(), String> {
    let mut margins = vec![beta[0]; train.x.len()];
    for _ in 0..100 {
        let mut step = vec![0.; beta.len()];
        let mut h: Vec<_> = (1..=beta.len()).map(|n| vec![0.; n]).collect();
        for (i, &margin) in margins.iter().enumerate() {
            let p = if binary { sigmoid(margin) } else { margin };
            let curvature = train.w[i] * if binary { p * (1. - p) } else { 1. };
            let residual = train.w[i] * (train.y[i] - p);
            for (j, col) in columns.iter().enumerate() {
                step[j] += col[i] * residual;
                for (v, other) in h[j].iter_mut().zip(columns) {
                    *v += col[i] * curvature * other[i];
                }
            }
        }
        for j in 1..beta.len() {
            h[j][j] += l2;
            step[j] -= l2 * beta[j];
        }
        solve(&mut h, &mut step)?;
        let changes: Vec<_> = (0..margins.len())
            .map(|i| {
                columns
                    .iter()
                    .zip(&step)
                    .map(|(c, d)| c[i] * d)
                    .sum::<f64>()
            })
            .collect();
        let max_change = changes.iter().map(|v| v.abs()).fold(0., f64::max);
        // A rare class can make the first Newton step much too large.
        // Backtrack on the penalized log loss without clipping valid
        // large margins on already well-separated observations.
        let mut damping = 1.;
        if binary && max_change > 1. {
            let loss = |rate: f64| {
                let cross_entropy = margins
                    .iter()
                    .zip(&changes)
                    .enumerate()
                    .map(|(i, (m, d))| {
                        let z = m + rate * d;
                        train.w[i] * (z.max(0.) - train.y[i] * z + (-z.abs()).exp().ln_1p())
                    })
                    .sum::<f64>();
                let penalty = beta[1..]
                    .iter()
                    .zip(&step[1..])
                    .map(|(b, d)| (b + rate * d).powi(2))
                    .sum::<f64>();
                cross_entropy + 0.5 * l2 * penalty
            };
            let current = loss(0.);
            while loss(damping) > current {
                damping *= 0.5;
                if damping < f64::EPSILON {
                    return Err("logistic line search failed".into());
                }
            }
        }
        for (b, d) in beta.iter_mut().zip(step) {
            *b += damping * d;
        }
        for (margin, change) in margins.iter_mut().zip(changes) {
            *margin += damping * change;
        }
        if beta.iter().chain(margins.iter()).any(|b| !b.is_finite()) {
            return Err("linear fit overflow".into());
        }
        if !binary || max_change <= 1e-9 {
            return Ok(());
        }
    }
    Err("logistic fit failed to converge".into())
}
