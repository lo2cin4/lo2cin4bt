//! Build the clock independently of the NAV history so even gaps common to
//! every sleeve, or missing window endpoints, cannot shrink the comparison.
use super::{CompositionError, PeriodicConfig, SessionSchedule, StrategySource};
use crate::composition::{
    accounting::new_period, RebalanceSchedule, SamplingPeriod, MAX_ALIGNED_POINTS,
};
use crate::static_exchange_calendars::{
    static_sessions_in_range, verify_embedded_calendar_checksums, StaticCalendarId,
    StaticSessionWindow,
};
use chrono::{DateTime, NaiveDate, Utc};
use CompositionError::Preflight;

pub(super) struct Grid {
    pub windows: Vec<StaticSessionWindow>,
    pub rebalance: Vec<bool>,
    /// First exact observation in each source. All subsequent rows are contiguous.
    pub offsets: Vec<usize>,
}

fn date(label: &str) -> Result<NaiveDate, CompositionError> {
    label
        .parse::<NaiveDate>()
        .ok()
        .filter(|d| label.len() == 10 && d.to_string() == label)
        .ok_or_else(|| Preflight(format!("invalid session date {label}, expected YYYY-MM-DD")))
}

fn schedule(
    rule: &SessionSchedule,
    windows: &[StaticSessionWindow],
) -> Result<Vec<bool>, CompositionError> {
    let mut mask = vec![false; windows.len()];
    let frequency = match rule {
        SessionSchedule::Quarterly => RebalanceSchedule::Quarterly,
        SessionSchedule::Yearly => RebalanceSchedule::Yearly,
        SessionSchedule::Explicit { dates } => {
            if dates.is_empty() {
                return Err(Preflight("empty explicit rebalance dates".into()));
            }
            let mut previous = 0;
            for label in dates {
                let i = windows
                    .binary_search_by_key(&date(label)?, |w| w.date)
                    .map_err(|_| {
                        Preflight(format!("{label} is not an in-window trading session"))
                    })?;
                if i <= previous {
                    return Err(Preflight(format!(
                        "rebalance dates must increase strictly after the initial session: {label}"
                    )));
                }
                mask[i] = true;
                previous = i;
            }
            return Ok(mask);
        }
    };
    for (i, pair) in windows.windows(2).enumerate() {
        mask[i + 1] = new_period(frequency, pair[0].date, pair[1].date);
    }
    Ok(mask)
}

pub(super) fn resolve(
    config: &PeriodicConfig,
    sources: &[StrategySource],
    cancelled: &dyn Fn() -> bool,
) -> Result<Grid, CompositionError> {
    let start = date(&config.start_date)?;
    let end = date(&config.end_date)?;
    if start >= end || (end - start).num_days() >= MAX_ALIGNED_POINTS as i64 {
        return Err(Preflight("invalid or oversized session window".into()));
    }
    verify_embedded_calendar_checksums().map_err(|e| Preflight(e.to_string()))?;
    let windows = static_sessions_in_range(config.calendar_id, start, end)
        .map_err(|e| Preflight(e.to_string()))?;
    if windows.len() < 2 {
        return Err(Preflight("at least two trading sessions required".into()));
    }
    let rebalance = schedule(&config.schedule, &windows)?;
    // All embedded exchange closes fall on their session label in UTC except
    // for the continuous 24-hour market, whose close is next-day midnight.
    let midnight = |d: NaiveDate| {
        d.and_time(chrono::NaiveTime::MIN)
            .and_utc()
            .timestamp_millis()
    };
    let shift = if config.calendar_id == StaticCalendarId::Crypto247 {
        86_400_000
    } else {
        0
    };
    let from = midnight(start) + shift;
    let until = midnight(end) + shift + 86_400_000;
    let mut offsets = Vec::with_capacity(sources.len());
    for source in sources {
        let fail = |message| CompositionError::Source {
            source_id: format!(
                "{} / {}",
                source.identity.run_id, source.identity.candidate_id
            ),
            message,
        };
        if source.period != (SamplingPeriod::Fixed { seconds: 86_400 })
            || source.valuation_currency != sources[0].valuation_currency
        {
            return Err(fail(
                "requires daily NAV and identical valuation currency".into(),
            ));
        }
        let rows = &source.observations;
        let offset = rows.partition_point(|row| row.time_ms < from);
        for (i, window) in windows.iter().enumerate() {
            if cancelled() {
                return Err(CompositionError::Cancelled);
            }
            let observed = rows.get(offset + i).map(|row| row.time_ms);
            if observed != Some(window.close_utc.timestamp_millis()) {
                let found = observed
                    .and_then(DateTime::<Utc>::from_timestamp_millis)
                    .map_or_else(|| "no observation".to_owned(), |time| time.to_rfc3339());
                return Err(fail(format!(
                    "expected {} session {} close {}, found {found}",
                    config.calendar_id.as_str(),
                    window.session_label,
                    window.close_utc
                )));
            }
        }
        if let Some(extra) = rows
            .get(offset + windows.len())
            .filter(|r| r.time_ms < until)
        {
            let found = DateTime::<Utc>::from_timestamp_millis(extra.time_ms)
                .map_or_else(|| extra.time_ms.to_string(), |time| time.to_rfc3339());
            return Err(fail(format!("unexpected non-session NAV at {found}")));
        }
        offsets.push(offset);
    }
    Ok(Grid {
        windows,
        rebalance,
        offsets,
    })
}
