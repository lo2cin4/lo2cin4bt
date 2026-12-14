//! Daily diversification diagnostics over the verified common valuation grid.
use super::{alignment::Alignment, contracts::*};
use crate::metrics::{sample_std, NavPerformance};
use crate::statistics::correlation;

/// A daily grid already has its own return and drawdown series. For intraday
/// grids, select only actual UTC boundaries. Never interpolate a partial day.
pub(super) fn daily_closes(aligned: &Alignment) -> Vec<usize> {
    match aligned.period {
        SamplingPeriod::Fixed { seconds }
            if seconds < 86_400 && seconds > 0 && 86_400 % seconds == 0 =>
        {
            aligned
                .times
                .iter()
                .enumerate()
                .filter_map(|(index, t)| (t % 86_400_000 == 0).then_some(index))
                .collect()
        }
        _ => Vec::new(),
    }
}

pub(super) fn empty(sources: &[StrategySource]) -> Option<CorrelationMatrix> {
    let k = sources.len();
    if k < 2 {
        return None;
    }
    let concentration = sources
        .iter()
        .map(|s| (f64::from(s.weight_bps) / 10_000.0).powi(2))
        .sum::<f64>();
    let blank = vec![vec![None; k]; k];
    Some(CorrelationMatrix {
        schema_version: "composition_correlation_matrix.v1",
        overlap_return_count: 0,
        pearson: blank.clone(),
        spearman: blank.clone(),
        drawdown: blank,
        valid_pair_count: 0,
        average_pairwise_correlation: None,
        min_pairwise_correlation: None,
        max_pairwise_correlation: None,
        diversification_ratio: None,
        effective_strategy_count: concentration.recip(),
        effective_strategy_count_method: "1 / sum(w_i^2)",
    })
}

fn diversification_ratio(sources: &[StrategySource], members: &[NavPerformance]) -> Option<f64> {
    let mut portfolio = vec![0.0; members[0].returns.len()];
    let mut numerator = 0.0;
    for (source, member) in sources.iter().zip(members) {
        let weight = f64::from(source.weight_bps) / 10_000.0;
        // An exactly constant nonzero series can have a rounded sample mean.
        if member.returns.iter().any(|v| *v != member.returns[0]) {
            numerator += weight * member.std;
        }
        for (total, r) in portfolio.iter_mut().zip(&member.returns) {
            *total += weight * r;
        }
    }
    if portfolio.iter().all(|v| *v == portfolio[0]) {
        return None;
    }
    let sigma = sample_std(&portfolio);
    (sigma > 0.0 && sigma.is_finite())
        .then(|| numerator / sigma)
        .filter(|v| v.is_finite())
}

pub(super) fn matrix(
    sources: &[StrategySource],
    members: &[NavPerformance],
    pairs: &[CorrelationRow],
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<CorrelationMatrix>, CompositionError> {
    let Some(mut result) = empty(sources) else {
        return Ok(None);
    };
    result.overlap_return_count = members.first().map_or(0, |m| m.returns.len());
    if result.overlap_return_count < 2 {
        return Ok(Some(result));
    }
    result.diversification_ratio = diversification_ratio(sources, members);
    let mut sum = 0.0;
    for pair in pairs {
        if cancelled() {
            return Err(CompositionError::Cancelled);
        }
        let (a, b) = (pair.left, pair.right);
        // Drawdown[0] is the initial peak, not a return endpoint.
        let drawdown = correlation(&members[a].drawdown[1..], &members[b].drawdown[1..]);
        for (grid, value) in [
            (&mut result.pearson, pair.pearson.value),
            (&mut result.spearman, pair.spearman.value),
            (&mut result.drawdown, drawdown),
        ] {
            let cell = if a == b { value.map(|_| 1.0) } else { value };
            grid[a][b] = cell;
            grid[b][a] = cell;
        }
        if let Some(value) = pair.pearson.value.filter(|_| a < b) {
            let entry = CorrelationPair {
                left: a,
                right: b,
                value,
            };
            sum += value;
            result.valid_pair_count += 1;
            if result
                .min_pairwise_correlation
                .is_none_or(|p| value < p.value)
            {
                result.min_pairwise_correlation = Some(entry);
            }
            if result
                .max_pairwise_correlation
                .is_none_or(|p| value > p.value)
            {
                result.max_pairwise_correlation = Some(entry);
            }
        }
    }
    if result.valid_pair_count > 0 {
        result.average_pairwise_correlation = Some(sum / result.valid_pair_count as f64);
    }
    Ok(Some(result))
}
