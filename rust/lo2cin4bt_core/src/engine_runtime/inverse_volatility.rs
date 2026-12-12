//! Cross-sectional inverse sample volatility from aligned adjusted closes.
//! The caller supplies the official close grid and the complete universe.
//! No allocation is produced if any required input is missing or unusable.
use crate::metrics::nav_performance;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy)]
pub struct Close {
    pub observed_ns: i64,
    pub available_ns: i64,
    pub price: f64,
}

pub struct Column<'a> {
    pub symbol: &'a str,
    pub adjusted_closes: &'a [Close],
}

#[derive(Debug, PartialEq)]
pub struct Allocation {
    pub std: f64,
    pub weight: f64,
}

/// Use the last lookback + 1 consecutive official closes up to and including
/// the supplied decision. The caller truncates all series at that session.
pub fn allocate(
    columns: &[Column<'_>],
    official_closes_ns: &[i64],
    lookback: usize,
    decision_ns: i64,
) -> Result<BTreeMap<String, Allocation>, String> {
    if columns.is_empty() || lookback < 2 {
        return Err("inverse volatility requires assets and at least two returns".into());
    }
    let n = official_closes_ns.len();
    if n <= lookback {
        return Err("insufficient adjusted close history".into());
    }
    let start = n - lookback - 1;
    let grid = &official_closes_ns[start..];
    if grid.windows(2).any(|p| p[0] >= p[1]) || grid[lookback] > decision_ns {
        return Err("invalid or future session grid".into());
    }
    let mut result = BTreeMap::new();
    let mut prices = Vec::with_capacity(grid.len());
    for column in columns {
        let symbol = column.symbol;
        if symbol.is_empty() || symbol.trim() != symbol || result.contains_key(symbol) {
            return Err(format!("invalid or duplicate symbol {symbol}"));
        }
        if column.adjusted_closes.len() != n {
            return Err(format!("{symbol}: incomplete close series"));
        }
        prices.clear();
        for (&expected, bar) in grid.iter().zip(&column.adjusted_closes[start..]) {
            if bar.observed_ns != expected
                || bar.available_ns < expected
                || bar.available_ns > decision_ns
                || !bar.price.is_finite()
                || bar.price <= 0.0
            {
                return Err(format!(
                    "{symbol}: invalid or unavailable adjusted close at {expected}"
                ));
            }
            prices.push(bar.price);
        }
        // Std excludes the initial placeholder and divides by n-1. Neutral
        // annualization inputs do not affect the native period statistic.
        let metrics =
            nav_performance(&prices, 1.0, 1.0, 0.0).map_err(|e| format!("{symbol}: {e}"))?;
        let std = metrics.std;
        // Identical nonzero returns may have a rounded mean and spurious tiny Std.
        if !std.is_finite()
            || std <= 0.0
            || metrics.returns.iter().all(|r| *r == metrics.returns[0])
        {
            return Err(format!("{symbol}: invalid or zero sample volatility"));
        }
        result.insert(
            symbol.to_owned(),
            Allocation {
                std,
                weight: std.recip(),
            },
        );
    }
    // Sum in canonical symbol order so column permutations are bit-stable.
    let total = compensated_weight_sum(result.values().map(|score| score.weight));
    if !total.is_finite() || total <= 0.0 {
        return Err("invalid reciprocal volatility sum".into());
    }
    for score in result.values_mut() {
        score.weight /= total;
        if !score.weight.is_finite() || score.weight <= 0.0 {
            return Err("invalid normalized volatility weight".into());
        }
    }
    Ok(result)
}

// Keep low-order terms of a finite reduction, including carry-in weights.
pub fn compensated_weight_sum(values: impl Iterator<Item = f64>) -> f64 {
    let mut sum: f64 = 0.;
    let mut error = 0.;
    for x in values {
        let next = sum + x;
        error += if sum.abs() >= x.abs() {
            (sum - next) + x
        } else {
            (x - next) + sum
        };
        sum = next;
    }
    sum + error
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bars<const N: usize>(prices: [f64; N]) -> [Close; N] {
        std::array::from_fn(|i| Close {
            observed_ns: i as i64,
            available_ns: i as i64,
            price: prices[i],
        })
    }

    fn col<'a>(symbol: &'a str, adjusted_closes: &'a [Close]) -> Column<'a> {
        Column {
            symbol,
            adjusted_closes,
        }
    }

    #[test]
    fn positive_reduction_keeps_two_half_ulps() {
        assert_eq!(
            compensated_weight_sum([1., f64::EPSILON / 2., f64::EPSILON / 2.].into_iter()),
            1. + f64::EPSILON
        );
    }
    #[test]
    fn sample_std_and_inverse_scores_are_order_independent() {
        // Adjacent simple returns [-r, 0, r] give sample std r (ddof=1).
        let x = bars([100., 90., 90., 99.]);
        let y = bars([100., 80., 80., 96.]);
        let mut cols = [col("X", &x), col("Y", &y), col("Z", &y)];
        let expected = allocate(&cols, &[0, 1, 2, 3], 3, 3).unwrap();
        for (id, std, weight) in [("X", 0.1, 0.5), ("Y", 0.2, 0.25), ("Z", 0.2, 0.25)] {
            assert!((expected[id].std - std).abs() < 1e-15);
            assert!((expected[id].weight - weight).abs() < 1e-15);
        }
        cols.reverse();
        assert_eq!(expected, allocate(&cols, &[0, 1, 2, 3], 3, 3).unwrap());
    }

    #[test]
    fn inclusive_close_but_never_one_nanosecond_late() {
        let mut data = bars([1., 2., 4., 2.]);
        let axis = [0, 1, 2, 3];
        let base = allocate(&[col("a", &data)], &axis, 2, 3).unwrap();
        assert!((base["a"].std - 1.5_f64 / 2.0_f64.sqrt()).abs() < 1e-15);
        data[3].available_ns = 4;
        assert!(allocate(&[col("a", &data)], &axis, 2, 3).is_err());
        assert_eq!(base, allocate(&[col("a", &data)], &axis, 2, 4).unwrap());
        data[3].available_ns = 2;
        assert!(allocate(&[col("a", &data)], &axis, 2, 3).is_err());
    }

    #[test]
    fn invalid_windows_missing_columns_and_misalignment_are_rejected() {
        let x = bars([1., 2., 1.]);
        let axis = [0, 1, 2];
        for n in [0, 1, 3, usize::MAX] {
            assert!(allocate(&[col("a", &x)], &axis, n, 2).is_err());
        }
        assert!(allocate(&[], &axis, 2, 2).is_err());
        assert!(allocate(&[col(" ", &x)], &axis, 2, 2).is_err());
        assert!(allocate(&[col("a", &x), col("a", &x)], &axis, 2, 2).is_err());
        assert!(allocate(&[col("a", &x), col("b", &x[..2])], &axis, 2, 2).is_err());
        assert!(allocate(&[col("a", &x)], &axis, 2, 1).is_err());
        let mut shifted = x;
        shifted[1].observed_ns = 0;
        assert!(allocate(&[col("a", &x), col("b", &shifted)], &axis, 2, 2).is_err());
        assert!(allocate(&[col("b", &shifted)], &[0, 0, 2], 2, 2).is_err());
    }

    #[test]
    fn reject_bad_prices_and_zero_volatility_without_equal_weight_fallback() {
        let valid = bars([10., 12., 11.]);
        let invalid = [0., -1., f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
        for bad in invalid.map(|p| [1., p, 2.]).into_iter().chain([
            [1., 1., 1.],
            [1., 2., 4.],
            [f64::MIN_POSITIVE, f64::MAX, 1.],
        ]) {
            assert!(allocate(&[col("a", &valid), col("b", &bars(bad))], &[0, 1, 2], 2, 2).is_err());
        }
    }
}
