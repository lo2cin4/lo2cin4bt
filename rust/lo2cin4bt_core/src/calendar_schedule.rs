//! Schedules are keyed by the sealed exchange session, including for UTC event rows.
use chrono::{Datelike, NaiveDate};

/// Inline, pre-resolved sessions only. Membership in the sealed execution
/// calendar is checked later, when the active session range is known.
pub(crate) fn explicit_event_dates(condition: &serde_json::Value) -> Result<Vec<&str>, String> {
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct EventDate<'a> {
        op: &'a str,
        dates: Vec<&'a str>,
        #[serde(default = "skip")]
        adjustment_policy: &'a str,
    }
    fn skip() -> &'static str {
        "skip"
    }

    let event = EventDate::deserialize(condition)
        .map_err(|e| format!("invalid calendar.event_date: {e}"))?;
    if event.op != "calendar.event_date" || event.adjustment_policy != "skip" || event.dates.is_empty()
    {
        return Err("calendar.event_date requires nonempty inline dates and only supports skip".into());
    }
    let mut seen = std::collections::BTreeSet::new();
    for &label in &event.dates {
        crate::exchange_calendar::parse_strict_iso_date(label)?;
        if !seen.insert(label) {
            return Err("calendar.event_date requires unique dates".into());
        }
    }
    Ok(event.dates)
}

#[derive(Clone, Copy)]
pub(crate) enum Period {
    Month,
    Quarter,
    Year,
}

impl Period {
    pub(crate) fn start(self, date: NaiveDate) -> NaiveDate {
        let month = match self {
            Self::Month => date.month(),
            Self::Quarter => date.month0() / 3 * 3 + 1,
            Self::Year => 1,
        };
        NaiveDate::from_ymd_opt(date.year(), month, 1).expect("valid period start")
    }
}

pub(crate) fn boundary_flags(labels: &[String], trigger: &str, calendar: &crate::exchange_calendar::ExchangeCalendar) -> Result<Vec<bool>, String> {
    use Period::*;
    let (period, start) = match trigger {
        "calendar.month_start" => (Month, true),
        "calendar.month_end" => (Month, false),
        "calendar.quarter_start" => (Quarter, true),
        "calendar.quarter_end" => (Quarter, false),
        "calendar.year_start" => (Year, true),
        "calendar.year_end" => (Year, false),
        _ => return Err(format!("unsupported rebalance trigger {trigger}")),
    };
    let mut previous = None;
    labels.iter().map(|label| {
        let date = crate::exchange_calendar::parse_strict_iso_date(label)?;
        if previous.is_some_and(|prior| prior >= date) || !calendar.is_trading_day(date) {
            return Err(format!("expected increasing official sessions at {label}"));
        }
        previous = Some(date);
        let adjacent = |d: NaiveDate| if start { d.pred_opt() } else { d.succ_opt() };
        let mut day = adjacent(date);
        while let Some(other) = day {
            if period.start(other) != period.start(date) { break; }
            if calendar.is_trading_day(other) { return Ok(false); }
            day = adjacent(other);
        }
        Ok(true)
    }).collect()
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionWindow {
    offset_days: Vec<i32>,
    #[serde(default)]
    same_week: bool,
    #[serde(default)]
    same_month: bool,
}

#[derive(serde::Deserialize)]
#[serde(tag = "op", deny_unknown_fields)]
enum Schedule {
    #[serde(rename = "calendar.month_nth_trading_day")]
    MonthNth { ordinal: std::num::NonZeroU32 },
    #[serde(rename = "calendar.weekday")]
    Weekday { weekday: String, window: Option<SessionWindow> },
}

pub(crate) fn validate_schedule_shape(trigger: &serde_json::Value) -> Result<(), String> {
    use serde::Deserialize;
    Schedule::deserialize(trigger)
        .map(|_| ())
        .map_err(|e| e.to_string())
}

pub(crate) fn scheduled_flags(
    labels: &[String],
    trigger: &serde_json::Value,
    calendar: &crate::exchange_calendar::ExchangeCalendar,
) -> Result<Vec<bool>, String> {
    let rule: Schedule = serde_json::from_value(trigger.clone()).map_err(|e| e.to_string())?;
    let weekday = if let Schedule::Weekday { weekday, window } = &rule {
        if window.as_ref().is_some_and(|w| w.offset_days.is_empty()) {
            return Err("empty official day window".into());
        }
        Some(weekday.parse::<chrono::Weekday>().map_err(|_| "invalid weekday".to_string())?)
    } else { None };
    let dates: Vec<_> = labels.iter().map(|label| crate::exchange_calendar::parse_strict_iso_date(label))
        .collect::<Result<_, _>>()?;
    for (i, &date) in dates.iter().enumerate() {
        if !calendar.is_trading_day(date) {
            return Err(format!("unexpected market row on official holiday {date}"));
        }
        if i > 0 {
            let prev = dates[i - 1];
            if prev >= date { return Err(format!("unordered market session {date}")); }
            let mut next = prev.succ_opt();
            while let Some(day) = next.filter(|d| *d < date) {
                if calendar.is_trading_day(day) { return Err(format!("missing official market session {day}")); }
                next = day.succ_opt();
            }
        }
    }
    dates.iter().map(|&date| match &rule {
        Schedule::MonthNth { ordinal } => {
            let count = (1..=date.day()).filter(|&day| calendar.is_trading_day(date.with_day(day).unwrap())).count();
            Ok(count == ordinal.get() as usize)
        }
        Schedule::Weekday { window, .. } => {
            if Some(date.weekday()) != weekday { return Ok(false); }
            let Some(window) = window else { return Ok(true); };
            let days: Vec<_> = window.offset_days.iter().map(|&n| date.checked_add_signed(chrono::Duration::days(i64::from(n)))
                .ok_or_else(|| "date offset overflow".to_string())).collect::<Result<_,_>>()?;
            if days.iter().any(|&day| !calendar.is_trading_day(day)
                || (window.same_week && day.iso_week() != date.iso_week())
                || (window.same_month && Period::Month.start(day) != Period::Month.start(date))) {
                return Ok(false);
            }
            if let Some(day) = days.iter().find(|day| dates.binary_search(day).is_err()) {
                return Err(format!("missing official market session {day}"));
            }
            Ok(true)
        }
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange_calendar::{ExchangeCalendar, ExchangeCalendarId};
    use serde_json::json;

    #[test]
    fn ordinal_counts_official_sessions_before_slice_and_detects_missing_quotes() {
        let cal = ExchangeCalendar::new(ExchangeCalendarId::Xnys);
        let labels = ["2024-07-02", "2024-07-03", "2024-07-05"].map(str::to_owned);
        let rule = json!({"op":"calendar.month_nth_trading_day","ordinal":3});
        assert_eq!(scheduled_flags(&labels, &rule, &cal).unwrap(), [false, true, false]);
        assert!(scheduled_flags(&[labels[0].clone(),labels[2].clone()], &rule, &cal).is_err());
        let absent = json!({"op":"calendar.month_nth_trading_day","ordinal":32});
        assert_eq!(scheduled_flags(&labels, &absent, &cal).unwrap(), [false;3]);
    }

    #[test]
    fn weekday_window_distinguishes_holiday_from_missing_market_row() {
        let cal = ExchangeCalendar::new(ExchangeCalendarId::Xnys);
        let rule = json!({"op":"calendar.weekday","weekday":"wednesday",
            "window":{"offset_days":[0,1,2],"same_week":true,"same_month":true}});
        for (labels, expected) in [
            (["2024-07-03","2024-07-05","2024-07-08"],false),
            (["2024-07-10","2024-07-11","2024-07-12"],true),
        ] {
            assert_eq!(scheduled_flags(&labels.map(str::to_owned), &rule, &cal).unwrap()[0], expected);
        }
        assert!(scheduled_flags(&["2024-07-10","2024-07-12"].map(str::to_owned), &rule, &cal).is_err());
    }
}
