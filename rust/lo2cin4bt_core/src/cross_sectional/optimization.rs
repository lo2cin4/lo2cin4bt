//! Decision-time sizing on an already aligned, asset-major daily return panel.
//! The caller supplies only completed observations, in canonical asset order.

use crate::computed_fields::returns::excess_return;
use crate::metrics::sample_std;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Optimizer {
    pub daily_risk_free: Option<f64>,
    pub min_assets: usize,
    pub min_observations: usize,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Sizing {
    pub weights: Vec<f64>,
    pub shrinkage: Option<f64>,
    pub fallback: Option<&'static str>,
    pub cap_relaxed: bool,
}

/// Zero-volatility assets are ineligible even if their rounded sample mean
/// would give a tiny positive volatility. Preserve their slots for the caller.
pub(crate) fn size(
    returns: &[Vec<f64>],
    target: f64,
    cap: f64,
    optimizer: Option<Optimizer>,
) -> Sizing {
    let mut result = Sizing {
        weights: vec![0.0; returns.len()],
        shrinkage: None,
        fallback: None,
        cap_relaxed: false,
    };
    let observations = returns.first().map_or(0, Vec::len);
    if returns.is_empty() {
        result.fallback = Some("insufficient_assets");
        return result;
    }
    if observations < 2 {
        result.fallback = Some("insufficient_observations");
        return result;
    }
    if returns
        .iter()
        .any(|row| row.len() != observations || row.iter().any(|r| !r.is_finite()))
    {
        result.fallback = Some("invalid_return_panel");
        return result;
    }
    let mut indices = Vec::new();
    let mut scores = Vec::new();
    for (i, row) in returns.iter().enumerate() {
        let score = sample_std(row).recip();
        if score.is_finite() && score > 0.0 && row.iter().any(|r| *r != row[0]) {
            indices.push(i);
            scores.push(score);
        }
    }
    if indices.is_empty() {
        result.fallback = Some("no_usable_volatility");
        return result;
    }
    let count = indices.len();
    result.cap_relaxed = target > cap * count as f64;
    let mut weights = if result.cap_relaxed {
        // The smallest feasible cap leaves exactly one feasible allocation.
        vec![target / count as f64; count]
    } else {
        water_fill(&scores, target, cap)
    };
    if let Some(policy) = optimizer {
        let panel: Vec<_> = indices.iter().map(|&i| returns[i].as_slice()).collect();
        let optimized = if count < policy.min_assets {
            Err("insufficient_assets")
        } else if observations < policy.min_observations {
            Err("insufficient_observations")
        } else if result.cap_relaxed {
            Err("infeasible_cap")
        } else if let Some(rate) = policy.daily_risk_free.filter(|rate| rate.is_finite()) {
            if let Some((covariance, delta)) = ledoit_wolf(&panel) {
                result.shrinkage = Some(delta);
                let excess: Vec<_> = panel
                    .iter()
                    .map(|row| excess_return(mean(row), rate))
                    .collect();
                // Vanishing dispersion of the centered outer products implies
                // rank at most one. A spherical sample uses delta = 1 below.
                if count > 1 && delta <= f64::EPSILON {
                    Err("degenerate_covariance")
                } else {
                    max_sharpe(&covariance, &excess, target, cap)
                }
            } else {
                Err("degenerate_covariance")
            }
        } else {
            Err("missing_risk_free")
        };
        match optimized {
            Ok(solution) => weights = solution,
            Err(reason) => result.fallback = Some(reason),
        }
    }
    for (i, w) in indices.into_iter().zip(weights) {
        result.weights[i] = w;
    }
    result
}

/// At each pass, fix all currently saturated weights. Redistribute only
/// among remaining names, in the original inverse-volatility proportions.
fn water_fill(scores: &[f64], mut remaining: f64, cap: f64) -> Vec<f64> {
    let mut weights = vec![0.0; scores.len()];
    let mut free: Vec<_> = (0..scores.len()).collect();
    while !free.is_empty() {
        let total: f64 = free.iter().map(|&i| scores[i]).sum();
        let budget = remaining;
        let before = free.len();
        free.retain(|&i| {
            let weight = budget * (scores[i] / total);
            weights[i] = weight.min(cap);
            if weight >= cap {
                remaining -= cap;
                false
            } else {
                true
            }
        });
        if free.len() == before {
            break;
        }
    }
    weights
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// Ledoit–Wolf (2004), scaled identity target. S = XX'/T uses centered
/// observations and the population divisor. The common dimension factor
/// cancels from the ratio of squared Frobenius norms. Accumulate squared
/// residuals directly to avoid cancellation for nearly constant products.
pub(crate) fn ledoit_wolf(returns: &[impl AsRef<[f64]>]) -> Option<(Vec<Vec<f64>>, f64)> {
    let p = returns.len();
    let t = returns.first()?.as_ref().len();
    if t < 2 || returns.iter().any(|r| r.as_ref().len() != t) {
        return None;
    }
    let centered: Vec<Vec<f64>> = returns
        .iter()
        .map(|row| {
            let row = row.as_ref();
            let m = mean(row);
            row.iter().map(|x| x - m).collect()
        })
        .collect();
    let mut covariance = vec![vec![0.0; p]; p];
    let mut beta = 0.0;
    let mut trace = 0.0;
    for (i, x) in centered.iter().enumerate() {
        for (j, y) in centered[..=i].iter().enumerate() {
            let s = dot(x, y) / t as f64;
            covariance[i][j] = s;
            covariance[j][i] = s;
            let error: f64 = x.iter().zip(y).map(|(a, b)| (a * b - s).powi(2)).sum();
            beta += if i == j { error } else { 2.0 * error };
        }
        trace += covariance[i][i];
    }
    beta /= (t as f64).powi(2);
    let mu = trace / p as f64;
    let mut distance = 0.0;
    for (i, row) in covariance.iter().enumerate() {
        for (j, s) in row.iter().enumerate() {
            distance += (s - if i == j { mu } else { 0.0 }).powi(2);
        }
    }
    if !beta.is_finite() || !distance.is_finite() || mu <= 0.0 {
        return None;
    }
    let delta = if distance == 0.0 {
        1.0
    } else {
        (beta / distance).min(1.0)
    };
    for (i, row) in covariance.iter_mut().enumerate() {
        for s in row.iter_mut() {
            *s *= 1.0 - delta;
        }
        row[i] += delta * mu;
    }
    Some((covariance, delta))
}

/// Start at the highest attainable excess return. On the positive half-space
/// the Sharpe ratio is pseudoconcave. A feasible portfolio with no improving
/// pairwise transfer is globally optimal since transfers generate the tangent
/// cone of the capped simplex. Each step maximizes Sharpe along one transfer.
fn max_sharpe(
    covariance: &[Vec<f64>],
    excess: &[f64],
    target: f64,
    cap: f64,
) -> Result<Vec<f64>, &'static str> {
    let n = excess.len();
    let mut order: Vec<_> = (0..n).collect();
    order.sort_by(|&a, &b| excess[b].total_cmp(&excess[a]));
    let mut weights = vec![0.0; n];
    let mut remaining = target;
    for i in order {
        weights[i] = remaining.min(cap);
        remaining -= weights[i];
    }
    if dot(excess, &weights) <= 0.0 {
        return Err("nonpositive_excess_return");
    }
    let mut marginal = vec![0.0; n];
    let mut refresh = true;
    for iteration in 0..(100 * n).max(1024) {
        // A transfer updates Cw in O(n). Recompute periodically to limit
        // drift and always certify the final point with a fresh product.
        let fresh = refresh || iteration % 64 == 0;
        if fresh {
            for (value, row) in marginal.iter_mut().zip(covariance) {
                *value = dot(row, &weights);
            }
            refresh = false;
        }
        let variance = dot(&weights, &marginal);
        let profit = dot(&weights, excess);
        if !variance.is_finite() || variance <= 0.0 {
            return Err("degenerate_covariance");
        }
        let mut buy = (0, f64::NEG_INFINITY);
        let mut sell = (0, f64::INFINITY);
        for i in 0..n {
            let gradient = excess[i] - (profit / variance) * marginal[i];
            if weights[i] < cap && gradient > buy.1 {
                buy = (i, gradient);
            }
            if weights[i] > 0.0 && gradient < sell.1 {
                sell = (i, gradient);
            }
        }
        let gap = buy.1 - sell.1;
        if gap <= 1e-10 * profit / target {
            if !fresh {
                refresh = true;
                continue;
            }
            return Ok(weights);
        }
        let (i, j) = (buy.0, sell.0);
        let available = cap - weights[i];
        let bound = available.min(weights[j]);
        // Along d = e_i - e_j the derivative has the sign of
        // variance * gap - step * slope. Stop at its zero or a bound.
        let curvature = covariance[i][i] + covariance[j][j] - 2.0 * covariance[i][j];
        let slope = profit * curvature - (excess[i] - excess[j]) * (marginal[i] - marginal[j]);
        let step = if slope > 0.0 {
            (variance * gap / slope).min(bound)
        } else {
            bound
        };
        weights[i] = if step == available {
            cap
        } else {
            weights[i] + step
        };
        weights[j] -= step;
        for (k, value) in marginal.iter_mut().enumerate() {
            *value += step * (covariance[i][k] - covariance[j][k]);
        }
    }
    Err("optimizer_not_converged")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn near(actual: &[f64], expected: &[f64]) {
        assert_eq!(actual.len(), expected.len());
        for (a, e) in actual.iter().zip(expected) {
            assert!((a - e).abs() < 1e-9, "{actual:?} vs {expected:?}");
        }
    }

    #[test]
    fn shrinkage_matches_hand_computed_centered_outer_products() {
        // Centered columns (+1,-1,+1,-1), (+2,-2,-2,+2) have S=diag(1,4).
        // Each outer product has squared residual 8. beta=2, distance=4.5.
        let panel = [vec![4., 2., 4., 2.], vec![3., -1., -1., 3.]];
        let (c, delta) = ledoit_wolf(&panel).unwrap();
        near(&[delta], &[4.0 / 9.0]);
        near(&c[0], &[5.0 / 3.0, 0.0]);
        near(&c[1], &[0.0, 10.0 / 3.0]);
    }

    #[test]
    fn tangency_has_certified_upper_lower_and_free_weights() {
        let mut identity = vec![vec![0.0; 5]; 5];
        for (i, row) in identity.iter_mut().enumerate() {
            row[i] = 1.0;
        }
        // At w*, excess'w = w'w = .30. The scaled gradient is
        // (.6, -.4, -.4, -.4, -.6), with equality on every free coordinate.
        let excess = [1.0, -0.1, -0.2, -0.3, -0.6];
        let w = max_sharpe(&identity, &excess, 1.0, 0.4).unwrap();
        near(&w, &[0.4, 0.3, 0.2, 0.1, 0.0]);
        let half = max_sharpe(&identity, &excess, 0.5, 0.2).unwrap();
        near(&half, &[0.2, 0.15, 0.1, 0.05, 0.0]);
    }

    #[test]
    fn water_fill_freezes_newly_saturated_names_and_excludes_constants() {
        // Sample volatilities .01, .1, .5, 1 give scores 100,10,2,1.
        let mut panel: Vec<_> = [0.01, 0.1, 0.5, 1.0].map(|s| vec![-s, 0., s]).into();
        panel.push(vec![0.1; 3]);
        let sized = size(&panel, 1.0, 0.4, None);
        near(&sized.weights, &[0.4, 0.4, 2. / 15., 1. / 15., 0.]);
        assert!(!sized.cap_relaxed);
        let relaxed = size(&panel, 1.0, 0.2, None);
        assert!(relaxed.cap_relaxed);
        near(&relaxed.weights, &[0.25, 0.25, 0.25, 0.25, 0.]);
    }

    #[test]
    fn optimizer_failures_preserve_ivol_and_reason() {
        let panel = [vec![4., 2., 4., 2.], vec![3., -1., -1., 3.]];
        let policy = Optimizer {
            daily_risk_free: Some(0.),
            min_assets: 2,
            min_observations: 4,
        };
        let ivol = size(&panel, 1., 0.8, None);
        let solution = size(&panel, 1., 0.8, Some(policy));
        near(&solution.weights, &[0.8, 0.2]);
        assert_eq!(solution.fallback, None);
        for (settings, reason) in [
            (
                Optimizer {
                    min_assets: 3,
                    ..policy
                },
                "insufficient_assets",
            ),
            (
                Optimizer {
                    min_observations: 5,
                    ..policy
                },
                "insufficient_observations",
            ),
            (
                Optimizer {
                    daily_risk_free: None,
                    ..policy
                },
                "missing_risk_free",
            ),
            (
                Optimizer {
                    daily_risk_free: Some(3.),
                    ..policy
                },
                "nonpositive_excess_return",
            ),
        ] {
            let failed = size(&panel, 1., 0.8, Some(settings));
            assert_eq!(failed.fallback, Some(reason));
            assert_eq!(failed.weights, ivol.weights);
        }
        let singular = [vec![4., 2., 4., 2.], vec![3., -1., 3., -1.]];
        let failed = size(&singular, 1., 0.8, Some(policy));
        assert_eq!(failed.fallback, Some("degenerate_covariance"));
        assert_eq!(failed.weights, ivol.weights);
        let failed = size(&panel, 1., 0.4, Some(policy));
        assert_eq!(failed.fallback, Some("infeasible_cap"));
        assert!(failed.cap_relaxed);
        assert_eq!(failed.weights, vec![0.5, 0.5]);
    }
}
