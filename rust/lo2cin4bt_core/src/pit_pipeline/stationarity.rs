//! Fixed-width fractional differences and training-only order selection.

use super::PitError;

/// Return the weights from lag zero to the oldest lag, retaining equality at
/// the threshold. Guard unbounded allocations for tiny thresholds when there
/// is no input series to limit the window.
pub fn ffd_weights(d: f64, threshold: f64) -> Result<Vec<f64>, PitError> {
    weights_within(d, threshold, 1_000_000)?
        .ok_or(PitError::Invalid("FFD window exceeds one million weights"))
}

// A window that cannot fit has no valid outputs. Never shorten it to fit the
// input, as doing so would change earlier differences when new data arrives.
fn weights_within(d: f64, threshold: f64, length: usize) -> Result<Option<Vec<f64>>, PitError> {
    if !((0.0..=1.0).contains(&d) && threshold > 0.0 && threshold <= 1.0) {
        return Err(PitError::Invalid(
            "FFD requires d in [0, 1] and threshold in (0, 1]",
        ));
    }
    let mut weights = Vec::new();
    let mut weight: f64 = 1.0;
    while weight.abs() >= threshold {
        if weights.len() == length {
            return Ok(None);
        }
        weights.push(weight);
        let k = weights.len() as f64;
        weight = -weight * (d - k + 1.0) / k;
    }
    Ok(Some(weights))
}

/// Apply one frozen order causally. A missing observation invalidates every
/// window containing it, and the first width - 1 outputs are always missing.
pub fn fracdiff_ffd(
    values: &[Option<f64>],
    d: f64,
    threshold: f64,
) -> Result<Vec<Option<f64>>, PitError> {
    if values.iter().flatten().any(|v| !v.is_finite()) {
        return Err(PitError::Invalid("non-finite FFD input"));
    }
    let Some(weights) = weights_within(d, threshold, values.len())? else {
        return Ok(vec![None; values.len()]);
    };
    if weights.len() == 1 {
        return Ok(values.to_vec());
    }
    let mut output = Vec::with_capacity(values.len());
    output.resize(weights.len() - 1, None);
    for window in values.windows(weights.len()) {
        let value = weights
            .iter()
            .zip(window.iter().rev())
            .try_fold(0.0, |sum, (weight, &x)| Some(sum + weight * x?));
        if value.is_some_and(|v| !v.is_finite()) {
            return Err(PitError::Invalid("non-finite FFD output"));
        }
        output.push(value);
    }
    Ok(output)
}

fn dot(left: &[f64], right: &[f64]) -> f64 {
    left.iter().zip(right).map(|(x, y)| x * y).sum()
}

// The intercept absorbs the origin. Subtracting it before scaling preserves
// small fluctuations on large levels. Reorthogonalize the modified Gram-Schmidt
// projection to keep correlated lag columns from degrading the residuals.
fn unit_residual(series: &[f64], basis: &[Vec<f64>]) -> Result<Vec<f64>, PitError> {
    let mut column: Vec<_> = series.iter().map(|v| v - series[0]).collect();
    let scale = column.iter().map(|x| x.abs()).fold(0.0, f64::max);
    if scale == 0.0 || !scale.is_finite() {
        return Err(PitError::Invalid("constant or non-finite ADF column"));
    }
    for v in &mut column {
        *v /= scale;
    }
    let original_norm = dot(&column, &column).sqrt();
    for _ in 0..2 {
        for q in basis {
            let projection = dot(q, &column);
            for (v, qi) in column.iter_mut().zip(q) {
                *v -= projection * qi;
            }
        }
    }
    let norm = dot(&column, &column).sqrt();
    if !norm.is_finite() || norm <= f64::EPSILON.sqrt() * original_norm {
        return Err(PitError::Invalid("singular ADF regression"));
    }
    for v in &mut column {
        *v /= norm;
    }
    Ok(column)
}

fn can_fit(length: usize, lags: usize) -> bool {
    // At least one residual degree of freedom after lagging and regression.
    length >= 4 && lags <= (length - 4) / 2
}

/// ADF t-statistic for the lagged level in a regression of first differences
/// on a constant, that level, and `lags` preceding differences. Supply a dense,
/// regularly sampled training slice. Singular or exact fits have no statistic.
pub fn adf_t_statistic(values: &[f64], lags: usize) -> Result<f64, PitError> {
    if !can_fit(values.len(), lags) || values.iter().any(|x| !x.is_finite()) {
        return Err(PitError::Invalid("insufficient or non-finite ADF sample"));
    }
    let changes: Vec<_> = values.windows(2).map(|w| w[1] - w[0]).collect();
    let rows = changes.len() - lags;
    let mut nuisance = vec![vec![1.0 / (rows as f64).sqrt(); rows]];
    for start in (0..lags).rev() {
        nuisance.push(unit_residual(&changes[start..start + rows], &nuisance)?);
    }
    // Partial out the nuisance columns from both sides. With both residuals
    // scaled to unit length the slope is their dot product. Compute its error
    // directly to avoid cancellation in 1 - slope^2.
    let x = unit_residual(&values[lags..lags + rows], &nuisance)?;
    let y = unit_residual(&changes[lags..], &nuisance)?;
    let slope = dot(&x, &y);
    let rss: f64 = x
        .iter()
        .zip(&y)
        .map(|(xi, yi)| (yi - slope * xi).powi(2))
        .sum();
    if rss <= f64::EPSILON || !rss.is_finite() {
        return Err(PitError::Invalid("undefined ADF standard error"));
    }
    let df = rows - lags - 2;
    Ok(slope * (df as f64 / rss).sqrt())
}

/// Fit on a contiguous, already-visible training slice only. Freeze the returned
/// order before transforming later observations. The caller supplies the ADF
/// left-tail critical value for the intercept model and the number of equal
/// intervals in [0, 1]. Skip windows with insufficient post-warmup data.
/// Returns `None` if no testable grid point rejects the unit root.
pub fn min_stationary_d(
    training: &[f64],
    grid_intervals: usize,
    threshold: f64,
    lags: usize,
    critical_value: f64,
) -> Result<Option<f64>, PitError> {
    if grid_intervals == 0
        || !critical_value.is_finite()
        || critical_value >= 0.0
        || !can_fit(training.len(), lags)
    {
        return Err(PitError::Invalid(
            "invalid ADF search parameters or training length",
        ));
    }
    let dense: Vec<_> = training.iter().copied().map(Some).collect();
    for step in 0..=grid_intervals {
        let d = step as f64 / grid_intervals as f64;
        // Dense input means the only missing entries here are warmup rows.
        let series: Vec<_> = fracdiff_ffd(&dense, d, threshold)?
            .into_iter()
            .flatten()
            .collect();
        if can_fit(series.len(), lags) && adf_t_statistic(&series, lags)? < critical_value {
            return Ok(Some(d));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEVELS: [f64; 12] = [2., 4., 1., 3., 5., 4., 2., 6., 3., 4., 7., 1.];

    #[test]
    fn adf_matches_exact_integer_normal_equations() {
        // For one lag, det(X'X)=5684, beta=-9838/5684, RSS=165644/5684,
        // inverse level diagonal=585/5684 and df=7.
        let expected = -9838.0 * (7.0_f64 / (165644.0 * 585.0)).sqrt();
        for (lags, t) in [
            (0, -4.439947875505391),
            (1, expected),
            (2, -1.455388057283075),
        ] {
            for levels in [LEVELS, LEVELS.map(|x| 1e12 + x * 0.25)] {
                assert!((adf_t_statistic(&levels, lags).unwrap() - t).abs() < 1e-12);
            }
        }
    }

    #[test]
    fn ffd_keeps_threshold_equality_and_rewarms_after_gaps() {
        let values = [
            Some(1.),
            Some(3.),
            Some(5.),
            None,
            Some(4.),
            Some(6.),
            Some(7.),
        ];
        assert_eq!(ffd_weights(0.5, 0.125).unwrap(), [1., -0.5, -0.125]);
        assert_eq!(fracdiff_ffd(&values, 0., 0.125).unwrap(), values);
        assert_eq!(
            fracdiff_ffd(&values, 0.5, 0.125).unwrap(),
            [None, None, Some(3.375), None, None, None, Some(3.5)]
        );
        assert_eq!(
            fracdiff_ffd(&values[..2], 0.5, 0.125).unwrap(),
            [None, None]
        );
        assert_eq!(ffd_weights(1., 1.).unwrap(), [1., -1.]);
        assert!(ffd_weights(f64::NAN, 0.1).is_err());
        assert!(ffd_weights(0.5, 0.).is_err());
        assert!(fracdiff_ffd(&[Some(f64::INFINITY)], 0., 0.1).is_err());
    }

    #[test]
    fn adf_rejects_undefined_statistics_and_search_can_abstain() {
        assert!(adf_t_statistic(&[1.; 8], 0).is_err());
        assert!(adf_t_statistic(&[1., 2., 4., 8., 16.], 0).is_err());
        assert!(adf_t_statistic(&LEVELS, usize::MAX).is_err());
        assert!(min_stationary_d(&LEVELS, 0, 0.1, 0, -3.).is_err());
        // The level t is -4.440 and the first-difference t is -4.991.
        assert_eq!(
            min_stationary_d(&LEVELS, 1, 0.1, 0, -4.7).unwrap(),
            Some(1.)
        );
        assert_eq!(min_stationary_d(&LEVELS, 1, 0.1, 0, -100.).unwrap(), None);
    }
}
