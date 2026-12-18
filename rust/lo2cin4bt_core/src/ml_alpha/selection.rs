//! Statistical conventions for the research API. External references:
//! Bailey & López de Prado, The Deflated Sharpe Ratio, equations 1 and 6.
//! Bailey et al., The Probability of Backtest Overfitting, section 2.2.
use super::cv::combinations;
use crate::statistics::{average_ranks, sample_moments, standardized_moment};
use std::f64::consts::{E, TAU};

// Normal survival function for x >= 0. Use the integral's positive-term
// expansion near the center, then the continued fraction for Mills' ratio
// to avoid subtracting two nearly equal numbers in the upper tail.
fn survival(x: f64) -> f64 {
    let density = (-0.5 * x * x).exp() / TAU.sqrt();
    if x >= 2. {
        let mut r = 0.;
        for i in (1..=128).rev() {
            r = i as f64 / (x + r);
        }
        density / (x + r)
    } else {
        let mut term = x;
        let mut sum = x;
        for i in 1..=40 {
            term *= x * x / (2 * i + 1) as f64;
            sum += term;
            if term <= sum * f64::EPSILON {
                break;
            }
        }
        0.5 - density * sum
    }
}

fn upper_quantile(p: f64) -> f64 {
    let (mut lo, mut hi) = (0., 12.);
    for _ in 0..60 {
        let x = (lo + hi) * 0.5;
        if survival(x) > p {
            lo = x;
        } else {
            hi = x;
        }
    }
    (lo + hi) * 0.5
}

pub(super) struct SharpeMoments {
    mean: f64,
    pub sd: f64,
    pub sharpe: f64,
}

pub(super) fn moments(returns: &[f64]) -> Option<SharpeMoments> {
    if returns.len() < 2
        || returns.iter().any(|r| !r.is_finite())
        || returns.iter().all(|r| *r == returns[0])
    {
        return None;
    }
    let (mean, sd) = sample_moments(returns.iter().copied());
    if !sd.is_finite() || sd <= 0. {
        return None;
    }
    let sharpe = mean / sd;
    sharpe
        .is_finite()
        .then_some(SharpeMoments { mean, sd, sharpe })
}

/// Excess returns and hurdle are per observation (unannualized). Use the
/// sample standard deviation for Sharpe and population central moments for
/// skew and full kurtosis. Require at least four observations.
pub fn psr(returns: &[f64], benchmark: f64) -> Option<f64> {
    if returns.len() < 4 || !benchmark.is_finite() {
        return None;
    }
    let SharpeMoments {
        mean,
        sd,
        sharpe: sr,
    } = moments(returns)?;
    let n = returns.len() as f64;
    let sigma = sd * ((n - 1.) / n).sqrt();
    let skew = standardized_moment(returns, mean, sigma, 3);
    let kurt = standardized_moment(returns, mean, sigma, 4);
    let var = 1. - skew * sr + (kurt - 1.) * sr * sr / 4.;
    if var <= 0. || !var.is_finite() {
        return None;
    }
    let z = (sr - benchmark) * ((n - 1.) / var).sqrt();
    let tail = survival(z.abs());
    z.is_finite()
        .then_some(if z < 0. { tail } else { 1. - tail })
}

/// Variance across independent trial Sharpes, on the same scale as PSR.
/// Never substitute the winning return series' own variance.
pub fn dsr(returns: &[f64], trial_count: usize, trial_variance: f64) -> Option<f64> {
    if trial_count < 2 || trial_variance <= 0. || !trial_variance.is_finite() {
        return None;
    }
    const GAMMA: f64 = 0.5772156649015329;
    let p = 1. / trial_count as f64;
    let hurdle =
        trial_variance.sqrt() * ((1. - GAMMA) * upper_quantile(p) + GAMMA * upper_quantile(p / E));
    psr(returns, hurdle)
}

/// CSCV on [time][trial] excess returns, equal contiguous blocks. Each
/// orientation counts. Split tied training winners equally and use midranks
/// for test ties. A non-positive rank logit counts as overfitting.
pub fn cscv_pbo(returns: &[Vec<f64>], blocks: usize) -> Option<f64> {
    let n = returns.first()?.len();
    if n < 2
        || blocks < 2
        || !blocks.is_multiple_of(2)
        || !returns.len().is_multiple_of(blocks)
        || returns.len() < 4
        || returns
            .iter()
            .any(|row| row.len() != n || row.iter().any(|v| !v.is_finite()))
    {
        return None;
    }
    let size = returns.len() / blocks;
    let mut total = 0.;
    let mut bad = 0.;
    for groups in combinations(blocks, blocks / 2) {
        let mut train = vec![Vec::new(); n];
        let mut test = vec![Vec::new(); n];
        for (g, block) in returns.chunks_exact(size).enumerate() {
            let cols = if groups.binary_search(&g).is_ok() {
                &mut train
            } else {
                &mut test
            };
            for row in block {
                for (col, x) in cols.iter_mut().zip(row) {
                    col.push(*x);
                }
            }
        }
        let scores = |cols: Vec<Vec<f64>>| {
            cols.into_iter()
                .map(|col| moments(&col).map(|m| m.sharpe))
                .collect::<Option<Vec<_>>>()
        };
        let is = scores(train)?;
        let ranks = average_ranks(&scores(test)?);
        let best = is.iter().copied().reduce(f64::max)?;
        let mut winners = 0;
        let mut failures = 0;
        for (&score, rank) in is.iter().zip(ranks) {
            if score == best {
                winners += 1;
                failures += usize::from(rank * 2. <= (n + 1) as f64);
            }
        }
        total += 1.;
        bad += failures as f64 / winners as f64;
    }
    Some(bad / total)
}

/// Benjamini-Hochberg adjusted p-values in original trial order.
pub fn fdr_bh(p: &[f64]) -> Option<Vec<f64>> {
    if p.is_empty() || p.iter().any(|v| !(0.0..=1.).contains(v)) {
        return None;
    }
    let mut order: Vec<_> = (0..p.len()).collect();
    order.sort_by(|&i, &j| p[i].total_cmp(&p[j]));
    let mut q = vec![0.; p.len()];
    let mut bound = 1.0_f64;
    for (i, &index) in order.iter().enumerate().rev() {
        // At the largest rank the multiplier is exactly one. Multiplying
        // and dividing by n can round the adjusted value below the raw p.
        let adjusted = if i + 1 == p.len() {
            p[index]
        } else {
            p[index] * p.len() as f64 / (i + 1) as f64
        };
        bound = bound.min(adjusted);
        q[index] = bound;
    }
    Some(q)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_observation_sharpe_keeps_sample_dispersion_and_exact_returns() {
        let returns = [0.001, 0.025, -0.003, -0.007, 0.012];
        let result = moments(&returns).unwrap();
        assert_eq!(result.sd.to_bits(), 0x3f8a_8780_c393_902b);
        assert_eq!(
            result.sd.to_bits(),
            crate::metrics::sample_std(&returns).to_bits()
        );
        assert_eq!(result.sharpe.to_bits(), 0x3fdb_aaea_109f_14fb);
        assert!(moments(&[0.1; 3]).is_none());
    }
}
