//! Every output occupies its input decision slot. Missing operands, zero
//! denominators and incomplete rolling windows yield None.
use super::PitError;
use crate::computed_fields::{indicators, returns::simple_return};
use chrono::{DateTime, Months, Utc};

type Series = Vec<Option<f64>>;

fn check(values: &[Option<f64>], period: usize) -> Result<(), PitError> {
    if period == 0 || values.iter().flatten().any(|v| !v.is_finite()) {
        return Err(PitError::Invalid(
            "expected positive period and finite observations",
        ));
    }
    Ok(())
}

fn lagged(values: &[Option<f64>], n: usize, op: fn(f64, f64) -> f64) -> Result<Series, PitError> {
    check(values, n)?;
    Ok(values
        .iter()
        .enumerate()
        .map(|(i, &x)| {
            let previous = values[i.checked_sub(n)?]?;
            Some(op(x?, previous)).filter(|v| v.is_finite())
        })
        .collect())
}

pub fn period_return(values: &[Option<f64>], n: usize) -> Result<Series, PitError> {
    lagged(values, n, simple_return)
}

pub fn period_diff(values: &[Option<f64>], n: usize) -> Result<Series, PitError> {
    lagged(values, n, |x, y| x - y)
}

/// Calendar YoY on a UTC decision grid. Match the same instant twelve months
/// earlier (Feb 29 maps to Feb 28). No implicit carry across missing sessions.
/// For regularly sampled monthly observations use period_return(values, 12).
pub fn yoy(decisions: &[i64], values: &[Option<f64>]) -> Result<Series, PitError> {
    check(values, 1)?;
    if decisions.len() != values.len() || decisions.windows(2).any(|w| w[0] >= w[1]) {
        return Err(PitError::Invalid(
            "expected a matching increasing decision grid",
        ));
    }
    Ok(decisions
        .iter()
        .enumerate()
        .map(|(i, &ts)| {
            let prior = DateTime::<Utc>::from_timestamp_nanos(ts)
                .checked_sub_months(Months::new(12))?
                .timestamp_nanos_opt()?;
            let j = decisions[..i].binary_search(&prior).ok()?;
            Some(simple_return(values[i]?, values[j]?)).filter(|v| v.is_finite())
        })
        .collect())
}

/// Reuse the engine's inclusive sample standard deviation (ddof=1).
pub fn rolling_zscore(values: &[Option<f64>], window: usize) -> Result<Series, PitError> {
    check(values, window)?;
    if window > values.len() {
        return Ok(vec![None; values.len()]);
    }
    let source: Vec<_> = values.iter().map(|x| x.unwrap_or(f64::NAN)).collect();
    let z = indicators::rolling_zscore(&source, values.len(), 1, window)
        .map_err(|e| PitError::Data(e.to_string()))?;
    Ok(z.iter().map(|&v| v.is_finite().then_some(v)).collect())
}

/// Empirical CDF, including ties and the current observation.
pub fn rolling_percentile_rank(values: &[Option<f64>], window: usize) -> Result<Series, PitError> {
    check(values, window)?;
    let mut result = vec![None; values.len()];
    for (i, slice) in values.windows(window).enumerate() {
        if let Some(x) = slice[window - 1] {
            let count = slice
                .iter()
                .try_fold(0usize, |n, &v| Some(n + usize::from(v? <= x)));
            result[i + window - 1] = count.map(|n| n as f64 / window as f64);
        }
    }
    Ok(result)
}
