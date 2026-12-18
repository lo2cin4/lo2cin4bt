use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum ReturnSeriesError {
    #[error("return series requires at least one price")]
    EmptySeries,
    #[error("open and close price arrays must have equal non-zero length")]
    InvalidSessionLength,
    #[error("non-finite price in {field} at row {row}")]
    NonFinitePrice { field: &'static str, row: usize },
    #[error("price must be positive in {field} at row {row}")]
    NonPositivePrice { field: &'static str, row: usize },
}

#[derive(Clone, Debug, PartialEq)]
pub struct PeriodReturnSeries {
    pub simple: Vec<f64>,
    pub logarithmic: Vec<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SessionReturnSeries {
    pub overnight: Vec<f64>,
    pub intraday: Vec<f64>,
}

pub fn period_return_series(prices: &[f64]) -> Result<PeriodReturnSeries, ReturnSeriesError> {
    validate_prices(prices, "price")?;
    let mut simple = vec![0.0; prices.len()];
    let mut logarithmic = vec![0.0; prices.len()];
    for row in 1..prices.len() {
        simple[row] = simple_return(prices[row], prices[row - 1]);
        logarithmic[row] = logarithmic_return(prices[row], prices[row - 1]);
    }
    Ok(PeriodReturnSeries {
        simple,
        logarithmic,
    })
}

pub fn session_return_series(
    open: &[f64],
    close: &[f64],
) -> Result<SessionReturnSeries, ReturnSeriesError> {
    if open.is_empty() || open.len() != close.len() {
        return Err(ReturnSeriesError::InvalidSessionLength);
    }
    validate_prices(open, "open")?;
    validate_prices(close, "close")?;

    let mut overnight = vec![0.0; open.len()];
    let mut intraday = vec![0.0; open.len()];
    for row in 0..open.len() {
        if row > 0 {
            overnight[row] = simple_return(open[row], close[row - 1]);
        }
        intraday[row] = simple_return(close[row], open[row]);
    }
    Ok(SessionReturnSeries {
        overnight,
        intraday,
    })
}

fn validate_prices(prices: &[f64], field: &'static str) -> Result<(), ReturnSeriesError> {
    if prices.is_empty() {
        return Err(ReturnSeriesError::EmptySeries);
    }
    for (row, price) in prices.iter().enumerate() {
        if !price.is_finite() {
            return Err(ReturnSeriesError::NonFinitePrice { field, row });
        }
        if *price <= 0.0 {
            return Err(ReturnSeriesError::NonPositivePrice { field, row });
        }
    }
    Ok(())
}

pub fn simple_return(current: f64, previous: f64) -> f64 {
    current / previous - 1.0
}

/// Chain consecutive gross returns within a session, before separate cost drag.
pub(crate) fn compound_return(prior: f64, next: f64) -> f64 {
    (1.0 + prior) * (1.0 + next) - 1.0
}

pub fn annualized_return(total_return: f64, years: f64) -> f64 {
    if years <= 0.0 || !years.is_finite() {
        f64::NAN
    } else {
        (1.0 + total_return).powf(1.0 / years) - 1.0
    }
}

pub fn excess_return(strategy_return: f64, benchmark_return: f64) -> f64 {
    strategy_return - benchmark_return
}

fn logarithmic_return(current: f64, previous: f64) -> f64 {
    (current / previous).ln()
}

pub(crate) fn period_to_date(
    prices: &[f64],
    dates: &super::DateView<'_>,
    rows: usize,
    cols: usize,
    period: &str,
    calendars: Option<&[crate::exchange_calendar::ExchangeCalendar]>,
) -> Result<super::NumericHistory, super::ComputedFieldError> {
    use super::ComputedFieldError::InvalidParameter;
    use crate::calendar_schedule::Period;
    let period = match period {
        "month" => Period::Month,
        "quarter" => Period::Quarter,
        "year" => Period::Year,
        _ => return Err(InvalidParameter("invalid return.period_to_date period".into())),
    };
    let calendars = calendars.filter(|items| items.len() == cols)
        .ok_or_else(|| InvalidParameter("period-to-date requires each asset's calendar".into()))?;
    if dates.len() != rows || rows.checked_mul(cols) != Some(prices.len()) {
        return Err(InvalidParameter("period-to-date input dimensions differ".into()));
    }
    let mut result = super::nan_history(rows, cols)?;
    let mut last_session = vec![None; cols];
    let mut base = vec![f64::NAN; cols];
    let mut previous_period = None;
    let mut previous_label = None;
    for row in 0..rows {
        let date = crate::exchange_calendar::parse_strict_iso_date(dates.at(row))
            .map_err(InvalidParameter)?;
        if previous_label.is_some_and(|prior| prior >= date) {
            return Err(InvalidParameter("period-to-date requires increasing daily session labels".into()));
        }
        let start = period.start(date);
        for (col, calendar) in calendars.iter().enumerate() {
            if previous_period != Some(start) {
                let mut expected = start.pred_opt();
                let prior_start = expected.map(|d| period.start(d));
                while let Some(day) = expected {
                    if Some(period.start(day)) != prior_start {
                        expected = None;
                        break;
                    }
                    if calendar.is_trading_day(day) { break; }
                    expected = day.pred_opt();
                }
                base[col] = last_session[col].filter(|(label, _)| Some(*label) == expected)
                    .map_or(f64::NAN, |(_, close)| close);
            }
            if calendar.is_trading_day(date) {
                let index = row * cols + col;
                let close = prices[index];
                if close.is_finite() && close > 0.0 && base[col].is_finite() && base[col] > 0.0 {
                    result[index] = simple_return(close, base[col]);
                }
                last_session[col] = Some((date, close));
            }
        }
        previous_period = Some(start);
        previous_label = Some(date);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use approx::assert_abs_diff_eq;

    #[test]
    fn period_returns_match_simple_and_logarithmic_contracts() {
        let result = period_return_series(&[100.0, 110.0, 99.0]).expect("valid prices");

        assert_eq!(result.simple[0], 0.0);
        assert_abs_diff_eq!(result.simple[1], 0.1, epsilon = 1e-12);
        assert_abs_diff_eq!(result.simple[2], -0.1, epsilon = 1e-12);
        assert_abs_diff_eq!(result.logarithmic[1], 1.1_f64.ln(), epsilon = 1e-12);
        assert_abs_diff_eq!(result.logarithmic[2], 0.9_f64.ln(), epsilon = 1e-12);
    }

    #[test]
    fn session_returns_separate_overnight_and_intraday_movements() {
        let result = session_return_series(&[100.0, 108.0, 99.0], &[105.0, 110.0, 101.0])
            .expect("valid session prices");

        assert_eq!(result.overnight[0], 0.0);
        assert_abs_diff_eq!(result.overnight[1], 108.0 / 105.0 - 1.0, epsilon = 1e-12);
        assert_abs_diff_eq!(result.overnight[2], 99.0 / 110.0 - 1.0, epsilon = 1e-12);
        assert_abs_diff_eq!(result.intraday[0], 0.05, epsilon = 1e-12);
        assert_abs_diff_eq!(result.intraday[1], 110.0 / 108.0 - 1.0, epsilon = 1e-12);
        assert_abs_diff_eq!(result.intraday[2], 101.0 / 99.0 - 1.0, epsilon = 1e-12);
    }

    #[test]
    fn non_positive_prices_fail_closed() {
        assert_eq!(
            period_return_series(&[0.0, 10.0]),
            Err(ReturnSeriesError::NonPositivePrice {
                field: "price",
                row: 0
            })
        );
        assert_eq!(
            session_return_series(&[0.0, 10.0], &[5.0, 12.0]),
            Err(ReturnSeriesError::NonPositivePrice {
                field: "open",
                row: 0
            })
        );
    }

    #[test]
    fn non_finite_prices_fail_closed() {
        assert_eq!(
            period_return_series(&[100.0, f64::NAN]),
            Err(ReturnSeriesError::NonFinitePrice {
                field: "price",
                row: 1
            })
        );
    }

    #[test]
    fn annualized_return_is_centralized_and_fails_closed_for_invalid_years() {
        assert_abs_diff_eq!(
            annualized_return(0.21, 2.0),
            1.21_f64.sqrt() - 1.0,
            epsilon = 1e-12
        );
        assert!(annualized_return(0.21, 0.0).is_nan());
        assert!(annualized_return(0.21, f64::NAN).is_nan());
        assert_abs_diff_eq!(excess_return(0.12, 0.05), 0.07, epsilon = 1e-12);
    }
}


#[cfg(test)]
mod period_to_date_tests {
    use super::*;
    use crate::computed_fields::DateView;
    use crate::exchange_calendar::ExchangeCalendar;

    #[test]
    fn previous_official_close_is_required_and_future_prices_do_not_enter() {
        let labels = ["2023-12-29", "2024-01-02", "2024-02-01", "2024-04-01"].map(str::to_owned);
        let dates = DateView::Slice(&labels);
        let calendars = [ExchangeCalendar::weekday_only()];
        for (period, expected) in [
            ("month", [false, true, false, false]),
            ("quarter", [false, true, true, false]),
            ("year", [false, true, true, true]),
        ] {
            let prices = [100.0, 105.0, 110.0, 80.0];
            let values = period_to_date(&prices, &dates, 4, 1, period, Some(&calendars)).unwrap();
            for row in 0..4 {
                if expected[row] {
                    assert!((values[row] - (prices[row] / 100.0 - 1.0)).abs() < 1e-12);
                } else {
                    assert!(values[row].is_nan());
                }
            }
        }
    }
}
