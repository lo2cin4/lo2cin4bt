//! Small, benchmark-independent statistical primitives shared by projections
//! and strategy composition. Inputs are observations, never NAV levels unless
//! the caller explicitly requests a NAV diagnostic.

pub fn correlation(left: &[f64], right: &[f64]) -> Option<f64> {
    if left.len() != right.len()
        || left.len() < 2
        || left.iter().chain(right).any(|v| !v.is_finite())
        // A rounded mean can otherwise give an exactly constant series variance.
        || left.iter().all(|v| *v == left[0])
        || right.iter().all(|v| *v == right[0])
    {
        return None;
    }
    let left_mean = left.iter().sum::<f64>() / left.len() as f64;
    let right_mean = right.iter().sum::<f64>() / right.len() as f64;
    let covariance = left
        .iter()
        .zip(right)
        .map(|(a, b)| (a - left_mean) * (b - right_mean))
        .sum::<f64>();
    let left_variance = left.iter().map(|v| (v - left_mean).powi(2)).sum::<f64>();
    let right_variance = right.iter().map(|v| (v - right_mean).powi(2)).sum::<f64>();
    let denominator = left_variance.sqrt() * right_variance.sqrt();
    (denominator > 0.0 && denominator.is_finite())
        .then(|| (covariance / denominator).clamp(-1.0, 1.0))
        .filter(|value| value.is_finite())
}

pub fn average_ranks(values: &[f64]) -> Vec<f64> {
    let mut order: Vec<usize> = (0..values.len()).collect();
    order.sort_by(|a, b| values[*a].total_cmp(&values[*b]));
    let mut ranks = vec![0.0; values.len()];
    let mut start = 0;
    while start < order.len() {
        let mut end = start + 1;
        while end < order.len() && values[order[end]] == values[order[start]] {
            end += 1;
        }
        let rank = (start + end - 1) as f64 / 2.0 + 1.0;
        for &index in &order[start..end] {
            ranks[index] = rank;
        }
        start = end;
    }
    ranks
}

pub fn standardized_moment(values: &[f64], average: f64, std: f64, order: i32) -> f64 {
    values
        .iter()
        .map(|value| ((value - average) / std).powi(order))
        .sum::<f64>()
        / values.len() as f64
}

/// Linear-interpolated empirical quantile; input must be sorted.
pub fn quantile(values: &[f64], probability: f64) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    let position = probability.clamp(0.0, 1.0) * (values.len() - 1) as f64;
    let lower = position.floor() as usize;
    let upper = position.ceil() as usize;
    values[lower] + (values[upper] - values[lower]) * (position - lower as f64)
}

/// Existing backtest convention: mean of ceil(n*p) worst observations.
pub fn lower_tail_mean(values: &[f64], probability: f64) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    let count = ((values.len() as f64 * probability.clamp(0.0, 1.0)).ceil() as usize).max(1);
    values[..count].iter().sum::<f64>() / count as f64
}

/// Sliding, centered second moments; periodic rebuild limits accumulated drift.
/// O(n + n/window*window), rather than re-reading every window for every bar.
pub fn rolling_correlation(left: &[f64], right: &[f64], window: usize) -> Vec<Option<f64>> {
    if left.len() != right.len() || window < 2 || left.len() < window {
        return Vec::new();
    }
    let mut result = Vec::with_capacity(left.len() - window + 1);
    let (mut mx, mut my, mut xx, mut yy, mut xy) = (0.0, 0.0, 0.0, 0.0, 0.0);
    let mut x_changes = left[..window].windows(2).filter(|p| p[0] != p[1]).count();
    let mut y_changes = right[..window].windows(2).filter(|p| p[0] != p[1]).count();
    for end in window..=left.len() {
        if end > window {
            let old = end - window - 1;
            x_changes -= usize::from(left[old] != left[old + 1]);
            y_changes -= usize::from(right[old] != right[old + 1]);
            x_changes += usize::from(left[end - 2] != left[end - 1]);
            y_changes += usize::from(right[end - 2] != right[end - 1]);
        }
        if end == window || (end - window).is_multiple_of(window) {
            let x = &left[end - window..end];
            let y = &right[end - window..end];
            mx = x.iter().sum::<f64>() / window as f64;
            my = y.iter().sum::<f64>() / window as f64;
            xx = x.iter().map(|v| (v - mx).powi(2)).sum();
            yy = y.iter().map(|v| (v - my).powi(2)).sum();
            xy = x.iter().zip(y).map(|(a, b)| (a - mx) * (b - my)).sum();
        } else {
            let old = end - window - 1;
            let (ox, oy) = (left[old], right[old]);
            let (nx, ny) = (left[end - 1], right[end - 1]);
            let (next_mx, next_my) = (
                mx + (nx - ox) / window as f64,
                my + (ny - oy) / window as f64,
            );
            xx += (nx - ox) * (nx - next_mx + ox - mx);
            yy += (ny - oy) * (ny - next_my + oy - my);
            xy += (nx - mx) * (ny - next_my) - (ox - mx) * (oy - next_my);
            mx = next_mx;
            my = next_my;
        }
        let denominator = xx.max(0.0).sqrt() * yy.max(0.0).sqrt();
        result.push(
            (x_changes > 0 && y_changes > 0 && denominator > 0.0 && denominator.is_finite())
                .then(|| (xy / denominator).clamp(-1.0, 1.0)),
        );
    }
    result
}

/// Saved-account tail convention: sorted nearest rank ceil(p*N), no interpolation.
pub fn nearest_rank(values: &[f64], probability: f64) -> f64 {
    if values.is_empty() { return f64::NAN; }
    let rank = ((values.len() as f64 * probability.clamp(0.0, 1.0)).ceil() as usize).max(1);
    values[rank - 1]
}

#[cfg(test)]
mod restored_statistics_tests {
    use super::*;
    #[test]
    fn restored_statistics_nearest_rank_and_tail() {
        let values: Vec<f64> = (1..=200).map(|n| n as f64).collect();
        assert_eq!(nearest_rank(&values, 0.01), 2.0);
        assert_eq!(lower_tail_mean(&values, 0.01), 1.5);
        assert_eq!(nearest_rank(&values, 0.05), 10.0);
        assert_eq!(lower_tail_mean(&values, 0.05), 5.5);
        assert!(nearest_rank(&[], 0.01).is_nan());
    }
}
