use super::returns::simple_return;
use super::{
    collect_history, collect_history_result, field, nan_history, quantile, ComputedFieldError,
    ComputedFieldSpec, DateView, NumericHistory, StoredField,
};
use crate::exchange_calendar::{parse_date_prefix, ExchangeCalendar};
use std::collections::BTreeMap;

#[allow(clippy::too_many_arguments)]
pub(crate) fn compute(
    op: &str,
    spec: &ComputedFieldSpec,
    fields: &BTreeMap<String, StoredField>,
    dates: &DateView<'_>,
    rows: usize,
    cols: usize,
    asset_calendars: Option<&[ExchangeCalendar]>,
) -> Result<NumericHistory, ComputedFieldError> {
    let source_name = spec
        .source
        .as_deref()
        .ok_or_else(|| ComputedFieldError::InvalidParameter(format!("{op} requires source")))?;
    let source = field(fields, source_name)?;
    match op {
        "return.period_to_date" => super::returns::period_to_date(
            source, dates, rows, cols,
            spec.sampling.as_deref().ok_or_else(|| ComputedFieldError::InvalidParameter("period is required".into()))?,
            asset_calendars,
        ),
        "indicator.sma" => rolling_sma(source, rows, cols, spec.required_period()?),
        "indicator.ema" => ema(source, rows, cols, spec.required_period()?),
        "indicator.momentum" => momentum(source, rows, cols, spec.required_period()?),
        "indicator.calendar_return" => calendar_return(
            source,
            dates,
            rows,
            cols,
            spec.sampling.as_deref().ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.calendar_return requires sampling".to_string(),
                )
            })?,
            spec.start_lag.ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.calendar_return requires start_lag".to_string(),
                )
            })?,
            spec.end_lag.ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.calendar_return requires end_lag".to_string(),
                )
            })?,
            asset_calendars,
        ),
        "indicator.volatility" => rolling_volatility(
            source,
            rows,
            cols,
            spec.required_period()?,
            spec.annualize.ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.volatility requires annualize".to_string(),
                )
            })?,
        ),
        "indicator.zscore" => rolling_zscore(source, rows, cols, spec.required_period()?),
        "indicator.percentile" => rolling_percentile(
            source,
            rows,
            cols,
            spec.required_period()?,
            spec.percentile.ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.percentile requires percentile".to_string(),
                )
            })?,
        ),
        "indicator.bollinger" => rolling_bollinger(
            source,
            rows,
            cols,
            spec.required_period()?,
            spec.stddev.ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.bollinger requires stddev".to_string(),
                )
            })?,
            spec.band.as_deref().ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.bollinger requires band".to_string(),
                )
            })?,
        ),
        "indicator.rsi" => match spec.smoothing.as_deref().unwrap_or("simple") {
            "simple" => rolling_rsi(source, rows, cols, spec.required_period()?),
            "wilder" => wilder_rsi(source, rows, cols, spec.required_period()?),
            _ => Err(ComputedFieldError::InvalidParameter("invalid RSI smoothing".into())),
        },
        "indicator.macd" => macd(
            source,
            rows,
            cols,
            spec.fastperiod.ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.macd requires fastperiod".to_string(),
                )
            })?,
            spec.slowperiod.ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.macd requires slowperiod".to_string(),
                )
            })?,
            spec.signalperiod.ok_or_else(|| {
                ComputedFieldError::InvalidParameter(
                    "indicator.macd requires signalperiod".to_string(),
                )
            })?,
            spec.output.as_deref().ok_or_else(|| {
                ComputedFieldError::InvalidParameter("indicator.macd requires output".to_string())
            })?,
        ),
        "indicator.atr" => average_true_range(
            field(
                fields,
                spec.high_source.as_deref().ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(
                        "indicator.atr requires high_source".to_string(),
                    )
                })?,
            )?,
            field(
                fields,
                spec.low_source.as_deref().ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(
                        "indicator.atr requires low_source".to_string(),
                    )
                })?,
            )?,
            field(
                fields,
                spec.close_source.as_deref().ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(
                        "indicator.atr requires close_source".to_string(),
                    )
                })?,
            )?,
            rows,
            cols,
            spec.required_period()?,
            spec.method.as_deref().ok_or_else(|| {
                ComputedFieldError::InvalidParameter("indicator.atr requires method".to_string())
            })?,
        ),
        "rolling.min" | "rolling.max" | "rolling.sum" | "rolling.median" => {
            rolling_aggregate(source, rows, cols, spec.required_period()?, op)
        }
        "rolling.correlation" => rolling_correlation(
            source,
            field(
                fields,
                spec.right_source.as_deref().ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(
                        "rolling.correlation requires right_source".to_string(),
                    )
                })?,
            )?,
            rows,
            cols,
            spec.required_period()?,
        ),
        _ => Err(ComputedFieldError::UnsupportedOperation(op.to_string())),
    }
}

pub(crate) fn rolling_sma(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    rolling_aggregate(source, rows, cols, period, "rolling.mean")
}

pub(crate) fn rolling_aggregate(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
    op: &str,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = nan_history(rows, cols)?;
    let mut values = nan_history(period.min(rows), 1)?;
    for row in period.saturating_sub(1)..rows {
        for col in 0..cols {
            for (offset, idx) in (row + 1 - period..=row).enumerate() {
                values[offset] = source[idx * cols + col];
            }
            if values.iter().any(|value| !value.is_finite()) {
                continue;
            }
            output[row * cols + col] = match op {
                "rolling.min" => values.iter().copied().fold(f64::INFINITY, f64::min),
                "rolling.max" => values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                "rolling.sum" => values.iter().copied().sum(),
                "rolling.median" => {
                    values.sort_unstable_by(f64::total_cmp);
                    quantile(&values, 0.5)
                }
                _ => values.iter().copied().sum::<f64>() / period as f64,
            };
        }
    }
    Ok(output)
}

fn momentum(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = nan_history(rows, cols)?;
    for row in period..rows {
        for col in 0..cols {
            let previous = source[(row - period) * cols + col];
            let current = source[row * cols + col];
            if previous.is_finite() && previous != 0.0 && current.is_finite() {
                output[row * cols + col] = simple_return(current, previous);
            }
        }
    }
    Ok(output)
}

#[allow(clippy::too_many_arguments)]
fn calendar_return(
    source: &[f64],
    dates: &DateView<'_>,
    rows: usize,
    cols: usize,
    sampling: &str,
    start_lag: usize,
    end_lag: usize,
    asset_calendars: Option<&[ExchangeCalendar]>,
) -> Result<NumericHistory, ComputedFieldError> {
    if sampling.trim().to_lowercase() != "month_end" || dates.len() != rows || start_lag <= end_lag
    {
        return Err(ComputedFieldError::InvalidParameter(
            "indicator.calendar_return requires month_end and start_lag > end_lag >= 0".to_string(),
        ));
    }
    let mut output = nan_history(rows, cols)?;
    let capacity = rows.min(start_lag.saturating_add(1));
    let default_calendar = ExchangeCalendar::weekday_only();
    for col in 0..cols {
        let calendar = asset_calendars.map_or(&default_calendar, |c| &c[col]);
        let mut anchors = super::RowHistory::filled(capacity, 0)
            .map_err(ComputedFieldError::Resource)?;
        let mut count = 0usize;
        for row in 0..rows {
            let date = parse_date_prefix(dates.at(row)).ok_or_else(||
                ComputedFieldError::InvalidParameter("invalid calendar return session".into()))?;
            if calendar.is_month_end_trading_day(date) {
                anchors[count % capacity] = row;
                count += 1;
            }
            if count <= start_lag {
                continue;
            }
            let denominator_row = anchors[(count - 1 - start_lag) % capacity];
            let numerator_row = anchors[(count - 1 - end_lag) % capacity];
            let denominator = source[denominator_row * cols + col];
            let numerator = source[numerator_row * cols + col];
            if denominator.is_finite() && denominator != 0.0 && numerator.is_finite() {
                output[row * cols + col] = simple_return(numerator, denominator);
            }
        }
    }
    Ok(output)
}

pub(crate) fn ema(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = nan_history(rows, cols)?;
    let alpha = 2.0 / (period as f64 + 1.0);
    for col in 0..cols {
        let mut previous = f64::NAN;
        let mut count = 0usize;
        for row in 0..rows {
            let value = source[row * cols + col];
            if !value.is_finite() {
                continue;
            }
            count += 1;
            previous = if previous.is_finite() {
                alpha * value + (1.0 - alpha) * previous
            } else {
                value
            };
            if count >= period {
                output[row * cols + col] = previous;
            }
        }
    }
    Ok(output)
}

pub(crate) fn rolling_stats(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<(NumericHistory, NumericHistory), ComputedFieldError> {
    let means = rolling_sma(source, rows, cols, period)?;
    let mut stds = nan_history(rows, cols)?;
    if period <= 1 {
        return Ok((means, stds));
    }
    for row in period - 1..rows {
        for col in 0..cols {
            let mean = means[row * cols + col];
            if !mean.is_finite() {
                continue;
            }
            let values = (row + 1 - period..=row).map(|idx| source[idx * cols + col]);
            stds[row * cols + col] = (values.map(|value| (value - mean).powi(2)).sum::<f64>()
                / (period - 1) as f64)
                .sqrt();
        }
    }
    Ok((means, stds))
}

pub(crate) fn rolling_zscore(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let (means, stds) = rolling_stats(source, rows, cols, period)?;
    collect_history(
        source.iter().enumerate().map(|(idx, value)| {
            if stds[idx].is_finite() && stds[idx] != 0.0 {
                (value - means[idx]) / stds[idx]
            } else {
                f64::NAN
            }
        }),
        rows * cols,
    )
}

fn rolling_percentile(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
    percentile: f64,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = nan_history(rows, cols)?;
    let q = percentile.clamp(0.0, 100.0) / 100.0;
    let mut values = nan_history(period.min(rows), 1)?;
    for row in period.saturating_sub(1)..rows {
        for col in 0..cols {
            for (offset, idx) in (row + 1 - period..=row).enumerate() {
                values[offset] = source[idx * cols + col];
            }
            if values.iter().any(|value| !value.is_finite()) {
                continue;
            }
            values.sort_unstable_by(f64::total_cmp);
            output[row * cols + col] = quantile(&values, q);
        }
    }
    Ok(output)
}

fn rolling_bollinger(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
    width: f64,
    band: &str,
) -> Result<NumericHistory, ComputedFieldError> {
    let (means, stds) = rolling_stats(source, rows, cols, period)?;
    collect_history_result(
        means
            .iter()
            .zip(stds.iter())
            .enumerate()
            .map(|(idx, (mean, stddev))| {
                let deviation = stddev * width;
                match band.trim().to_lowercase().as_str() {
                    "middle" => Ok(*mean),
                    "upper" | "high" => Ok(mean + deviation),
                    "lower" | "low" => Ok(mean - deviation),
                    "width" | "bandwidth" => Ok(if *mean != 0.0 {
                        2.0 * deviation / mean
                    } else {
                        f64::NAN
                    }),
                    "percent_b" | "pct_b" => Ok(if deviation != 0.0 {
                        (source[idx] - (mean - deviation)) / (2.0 * deviation)
                    } else {
                        f64::NAN
                    }),
                    value => Err(ComputedFieldError::InvalidParameter(format!(
                        "indicator.bollinger unsupported band={value}"
                    ))),
                }
            }),
        rows * cols,
    )
}

fn rolling_volatility(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
    annualize: bool,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut returns = nan_history(rows, cols)?;
    for row in 1..rows {
        for col in 0..cols {
            let previous = source[(row - 1) * cols + col];
            let current = source[row * cols + col];
            if previous.is_finite() && previous != 0.0 && current.is_finite() {
                returns[row * cols + col] = simple_return(current, previous);
            }
        }
    }
    let (_, mut stds) = rolling_stats(&returns, rows, cols, period)?;
    if annualize {
        for value in stds.iter_mut() {
            *value *= 252.0_f64.sqrt();
        }
    }
    Ok(stds)
}

fn wilder_rsi(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = nan_history(rows, cols)?;
    for col in 0..cols {
        let (mut gain, mut loss, mut count) = (0.0, 0.0, 0usize);
        for row in 1..rows {
            let idx = row * cols + col;
            let delta = source[idx] - source[idx - cols];
            if !delta.is_finite() {
                // Restart only after a fresh contiguous seed.
                (gain, loss, count) = (0.0, 0.0, 0);
                continue;
            }
            if count < period {
                gain += delta.max(0.0);
                loss += (-delta).max(0.0);
                count += 1;
                if count < period { continue; }
                gain /= period as f64;
                loss /= period as f64;
            } else {
                gain = (gain * (period - 1) as f64 + delta.max(0.0)) / period as f64;
                loss = (loss * (period - 1) as f64 + (-delta).max(0.0)) / period as f64;
            }
            output[idx] = if loss == 0.0 {
                if gain == 0.0 { 50.0 } else { 100.0 }
            } else {
                100.0 * (gain / (gain + loss))
            };
        }
    }
    Ok(output)
}

pub(crate) fn rolling_rsi(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = nan_history(rows, cols)?;
    for row in period..rows {
        for col in 0..cols {
            let mut gain = 0.0;
            let mut loss = 0.0;
            let mut valid = true;
            for idx in row + 1 - period..=row {
                let current = source[idx * cols + col];
                let previous = source[(idx - 1) * cols + col];
                if !current.is_finite() || !previous.is_finite() {
                    valid = false;
                    break;
                }
                let delta = current - previous;
                gain += delta.max(0.0);
                loss += (-delta).max(0.0);
            }
            if valid {
                let average_gain = gain / period as f64;
                let average_loss = loss / period as f64;
                output[row * cols + col] = if average_loss == 0.0 {
                    if average_gain == 0.0 {
                        50.0
                    } else {
                        100.0
                    }
                } else {
                    100.0 - 100.0 / (1.0 + average_gain / average_loss)
                };
            }
        }
    }
    Ok(output)
}

fn macd(
    source: &[f64],
    rows: usize,
    cols: usize,
    fast: usize,
    slow: usize,
    signal_period: usize,
    output: &str,
) -> Result<NumericHistory, ComputedFieldError> {
    if fast == 0 || slow == 0 || signal_period == 0 {
        return Err(ComputedFieldError::InvalidParameter(
            "indicator.macd periods must be positive".to_string(),
        ));
    }
    let fast_values = ema(source, rows, cols, fast)?;
    let slow_values = ema(source, rows, cols, slow)?;
    let line = collect_history(
        fast_values
            .iter()
            .zip(slow_values.iter().copied())
            .map(|(left, right)| {
                if left.is_finite() && right.is_finite() {
                    left - right
                } else {
                    f64::NAN
                }
            }),
        rows * cols,
    )?;
    match output.trim().to_lowercase().as_str() {
        "line" => Ok(line),
        "signal" => ema(&line, rows, cols, signal_period),
        "histogram" => {
            let signal = ema(&line, rows, cols, signal_period)?;
            collect_history(
                line.iter()
                    .zip(signal.iter().copied())
                    .map(|(value, signal)| {
                        if value.is_finite() && signal.is_finite() {
                            value - signal
                        } else {
                            f64::NAN
                        }
                    }),
                rows * cols,
            )
        }
        value => Err(ComputedFieldError::InvalidParameter(format!(
            "indicator.macd unsupported output={value}"
        ))),
    }
}

pub(crate) fn average_true_range(
    high: &[f64],
    low: &[f64],
    close: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
    method: &str,
) -> Result<NumericHistory, ComputedFieldError> {
    let true_range = true_range(high, low, close, rows, cols)?;
    match method.trim().to_lowercase().as_str() {
        "simple" | "sma" | "rolling" => rolling_sma(&true_range, rows, cols, period),
        "ema" => ema(&true_range, rows, cols, period),
        "wilder" | "rma" => wilder_average(&true_range, rows, cols, period),
        value => Err(ComputedFieldError::InvalidParameter(format!(
            "indicator.atr unsupported method={value}"
        ))),
    }
}

pub(crate) fn true_range(
    high: &[f64],
    low: &[f64],
    close: &[f64],
    rows: usize,
    cols: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut true_range = nan_history(rows, cols)?;
    for row in 0..rows {
        for col in 0..cols {
            let idx = row * cols + col;
            if !high[idx].is_finite() || !low[idx].is_finite() {
                continue;
            }
            let mut value = high[idx] - low[idx];
            if row > 0 {
                let previous = close[(row - 1) * cols + col];
                if previous.is_finite() {
                    value = value
                        .max((high[idx] - previous).abs())
                        .max((low[idx] - previous).abs());
                }
            }
            true_range[idx] = value;
        }
    }
    Ok(true_range)
}

fn wilder_average(
    source: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = nan_history(rows, cols)?;
    for col in 0..cols {
        let (mut sum, mut count, mut previous) = (0.0, 0usize, f64::NAN);
        for row in 0..rows {
            let idx = row * cols + col;
            let value = source[idx];
            if !value.is_finite() {
                continue;
            }
            if count < period {
                sum += value;
                count += 1;
                if count == period {
                    previous = sum / period as f64;
                    output[idx] = previous;
                }
            } else {
                previous = (previous * (period - 1) as f64 + value) / period as f64;
                output[idx] = previous;
            }
        }
    }
    Ok(output)
}

fn rolling_correlation(
    left: &[f64],
    right: &[f64],
    rows: usize,
    cols: usize,
    period: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = nan_history(rows, cols)?;
    let mut left_window = nan_history(period.min(rows), 1)?;
    let mut right_window = nan_history(period.min(rows), 1)?;
    for row in period.saturating_sub(1)..rows {
        for col in 0..cols {
            for (offset, idx) in (row + 1 - period..=row).enumerate() {
                left_window[offset] = left[idx * cols + col];
                right_window[offset] = right[idx * cols + col];
            }
            if left_window
                .iter()
                .zip(right_window.iter())
                .any(|(x, y)| !x.is_finite() || !y.is_finite())
            {
                continue;
            }
            let mean_x = left_window.iter().sum::<f64>() / period as f64;
            let mean_y = right_window.iter().sum::<f64>() / period as f64;
            let covariance = left_window
                .iter()
                .zip(right_window.iter())
                .map(|(x, y)| (x - mean_x) * (y - mean_y))
                .sum::<f64>();
            let variance_x = left_window
                .iter()
                .map(|x| (x - mean_x).powi(2))
                .sum::<f64>();
            let variance_y = right_window
                .iter()
                .map(|y| (y - mean_y).powi(2))
                .sum::<f64>();
            let denominator = (variance_x * variance_y).sqrt();
            if denominator > 0.0 {
                output[row * cols + col] = covariance / denominator;
            }
        }
    }
    Ok(output)
}

#[cfg(test)]
mod xm0c_tests {
    use super::{rolling_stats, rolling_zscore};

    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-12,
            "actual={actual} expected={expected}"
        );
    }

    #[test]
    fn rolling_zscore_uses_inclusive_current_row_and_sample_ddof1() {
        let source: Vec<f64> = (1..=250).map(|value| value as f64).collect();
        let (means, stds) = rolling_stats(&source, 250, 1, 250).unwrap();
        let zscores = rolling_zscore(&source, 250, 1, 250).unwrap();

        assert!(means[..249].iter().all(|value| value.is_nan()));
        assert!(stds[..249].iter().all(|value| value.is_nan()));
        assert_close(means[249], 125.5);
        assert_close(stds[249], 72.31297716638879);
        assert_close(zscores[249], 1.721682675483424);
    }

    #[test]
    fn rolling_zscore_251st_window_and_future_mutation_are_prefix_stable() {
        let mut source: Vec<f64> = (1..=252).map(|value| value as f64).collect();
        source[250] = 1000.0;
        let before = rolling_zscore(&source, 252, 1, 250).unwrap();
        assert_close(before[249], 1.721682675483424);
        assert_close(before[250], 9.600139138647917);

        let truncated = rolling_zscore(&source[..251], 251, 1, 250).unwrap();
        for (full, prefix) in before[..251].iter().zip(truncated.iter()) {
            if full.is_nan() && prefix.is_nan() {
                continue;
            }
            assert_eq!(full, prefix);
        }

        source[251] = -1000.0;
        let after = rolling_zscore(&source, 252, 1, 250).unwrap();
        for (full, mutated) in before[..251].iter().zip(after[..251].iter()) {
            if full.is_nan() && mutated.is_nan() {
                continue;
            }
            assert_eq!(full, mutated);
        }
    }

    #[test]
    fn rolling_zscore_keeps_warmup_and_invalid_windows_unavailable() {
        let constant = vec![7.0; 250];
        let constant_zscores = rolling_zscore(&constant, 250, 1, 250).unwrap();
        assert!(constant_zscores.iter().all(|value| value.is_nan()));

        let mut with_nan: Vec<f64> = (1..=250).map(|value| value as f64).collect();
        with_nan[100] = f64::NAN;
        let invalid = rolling_zscore(&with_nan, 250, 1, 250).unwrap();
        assert!(invalid.iter().all(|value| value.is_nan()));
    }

    #[test]
    fn wilder_rsi_seed_recursion_gap_and_extremes() {
        let data = [100., 102., 101., 100., f64::NAN, 1., 1., 1., 2.];
        let v = super::wilder_rsi(&data, data.len(), 1, 2).unwrap();
        assert!(v[0].is_nan() && v[1].is_nan());
        assert!((v[2] - 200.0 / 3.0).abs() < 1e-12);
        assert_eq!(v[3], 40.0);
        assert_eq!(super::rolling_rsi(&data, data.len(), 1, 2).unwrap()[3], 0.0);
        assert!((4..7).all(|i| v[i].is_nan()));
        assert_eq!((v[7], v[8]), (50.0, 100.0));
        assert_eq!(super::wilder_rsi(&[3., 2., 1.], 3, 1, 2).unwrap()[2], 0.0);
    }

    #[test]
    fn rolling_rsi_returns_neutral_50_for_flat_window_and_100_for_pure_gains() {
        let flat = vec![100.0; 6];
        let rsi_flat = super::rolling_rsi(&flat, 6, 1, 3).unwrap();
        assert!(rsi_flat[..3].iter().all(|v| v.is_nan()));
        for &value in &rsi_flat[3..] {
            assert_close(value, 50.0);
        }

        let rising = vec![100.0, 101.0, 102.0, 103.0, 104.0];
        let rsi_rising = super::rolling_rsi(&rising, 5, 1, 3).unwrap();
        assert_close(rsi_rising[3], 100.0);
        assert_close(rsi_rising[4], 100.0);

        let falling = vec![104.0, 103.0, 102.0, 101.0, 100.0];
        let rsi_falling = super::rolling_rsi(&falling, 5, 1, 3).unwrap();
        assert_close(rsi_falling[3], 0.0);
        assert_close(rsi_falling[4], 0.0);
    }
}
