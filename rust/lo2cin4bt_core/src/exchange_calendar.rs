//! Deterministic exchange trading-day calendars and month-end detection.
//!
//! Supports six canonical calendars (`CRYPTO_24_7`, `WEEKDAY_ONLY`, `XNYS`,
//! `XHKG`, `XBSP`, `EXPLICIT`) plus per-calendar or per-symbol `extra_holidays` and
//! `extra_trading_days` overrides.

use std::collections::BTreeSet;

use chrono::{Datelike, Duration, NaiveDate, Weekday};
use serde::{Deserialize, Serialize};

use crate::engine_request::DataRequirementsV2;
use crate::static_exchange_calendars::xbsp;

pub const SUPPORTED_CALENDAR_IDS: [&str; 6] = [
    "CRYPTO_24_7",
    "XNYS",
    "XHKG",
    "XBSP",
    "WEEKDAY_ONLY",
    "EXPLICIT",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ExchangeCalendarId {
    #[serde(rename = "CRYPTO_24_7")]
    Crypto247,
    #[serde(rename = "WEEKDAY_ONLY")]
    WeekdayOnly,
    #[serde(rename = "XNYS")]
    Xnys,
    #[serde(rename = "XHKG")]
    Xhkg,
    #[serde(rename = "XBSP")]
    Xbsp,
    #[serde(rename = "EXPLICIT")]
    Explicit,
}

impl ExchangeCalendarId {
    /// Strict uppercase parser used for config and EngineRequest validation.
    pub fn parse_strict(value: &str) -> Result<Self, String> {
        match value {
            "CRYPTO_24_7" => Ok(Self::Crypto247),
            "WEEKDAY_ONLY" => Ok(Self::WeekdayOnly),
            "XNYS" => Ok(Self::Xnys),
            "XHKG" => Ok(Self::Xhkg),
            "XBSP" => Ok(Self::Xbsp),
            "EXPLICIT" => Ok(Self::Explicit),
            other => Err(format!(
                "unsupported exchange calendar id '{other}'; supported values: {}",
                SUPPORTED_CALENDAR_IDS.join(", ")
            )),
        }
    }

    /// Maps an existing `bar_time.session_model.calendar_id` to an
    /// `ExchangeCalendarId` when recognized; returns `None` for other
    /// exchange calendars so callers can fall back to `WEEKDAY_ONLY`.
    pub fn from_bar_time_calendar_id(value: &str) -> Option<Self> {
        match value.trim().to_ascii_uppercase().as_str() {
            "CRYPTO_24_7" | "24_7" | "CRYPTO" => Some(Self::Crypto247),
            "WEEKDAY_ONLY" => Some(Self::WeekdayOnly),
            "XNYS" | "NYSE" => Some(Self::Xnys),
            "XHKG" | "HKEX" => Some(Self::Xhkg),
            "XBSP" => Some(Self::Xbsp),
            "EXPLICIT" => Some(Self::Explicit),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Crypto247 => "CRYPTO_24_7",
            Self::WeekdayOnly => "WEEKDAY_ONLY",
            Self::Xnys => "XNYS",
            Self::Xhkg => "XHKG",
            Self::Xbsp => "XBSP",
            Self::Explicit => "EXPLICIT",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CalendarOverrideV1 {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present_value")]
    pub extra_holidays: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present_value")]
    pub extra_trading_days: Option<Vec<String>>,
}

pub(crate) fn present_value<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl CalendarOverrideV1 {
    pub fn validate(&self, label: &str) -> Result<(), String> {
        let mut holidays = BTreeSet::new();
        for raw in self.extra_holidays.iter().flatten() {
            let parsed = parse_strict_iso_date(raw).map_err(|err| {
                format!("{label}.extra_holidays contains invalid date '{raw}': {err}")
            })?;
            holidays.insert(parsed);
        }
        for raw in self.extra_trading_days.iter().flatten() {
            let parsed = parse_strict_iso_date(raw).map_err(|err| {
                format!("{label}.extra_trading_days contains invalid date '{raw}': {err}")
            })?;
            if holidays.contains(&parsed) {
                return Err(format!(
                    "{label} cannot declare '{raw}' in both extra_holidays and extra_trading_days"
                ));
            }
        }
        Ok(())
    }

    fn parsed_sets(&self) -> Result<(BTreeSet<NaiveDate>, BTreeSet<NaiveDate>), String> {
        let mut holidays = BTreeSet::new();
        for raw in self.extra_holidays.iter().flatten() {
            holidays.insert(parse_strict_iso_date(raw)?);
        }
        let mut trading_days = BTreeSet::new();
        for raw in self.extra_trading_days.iter().flatten() {
            trading_days.insert(parse_strict_iso_date(raw)?);
        }
        Ok((holidays, trading_days))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeCalendar {
    id: ExchangeCalendarId,
    extra_holidays: BTreeSet<NaiveDate>,
    extra_trading_days: BTreeSet<NaiveDate>,
}

impl ExchangeCalendar {
    pub fn new(id: ExchangeCalendarId) -> Self {
        Self {
            id,
            extra_holidays: BTreeSet::new(),
            extra_trading_days: BTreeSet::new(),
        }
    }

    pub fn weekday_only() -> Self {
        Self::new(ExchangeCalendarId::WeekdayOnly)
    }

    pub fn with_overrides(
        id: ExchangeCalendarId,
        extra_holidays: BTreeSet<NaiveDate>,
        extra_trading_days: BTreeSet<NaiveDate>,
    ) -> Self {
        Self {
            id,
            extra_holidays,
            extra_trading_days,
        }
    }

    pub fn id(&self) -> ExchangeCalendarId {
        self.id
    }

    pub fn is_trading_day(&self, date: NaiveDate) -> bool {
        if self.extra_trading_days.contains(&date) {
            return true;
        }
        if self.extra_holidays.contains(&date) {
            return false;
        }
        match self.id {
            ExchangeCalendarId::Crypto247 => true,
            ExchangeCalendarId::WeekdayOnly | ExchangeCalendarId::Explicit => !is_weekend(date),
            ExchangeCalendarId::Xnys => !is_weekend(date) && !is_xnys_holiday(date),
            ExchangeCalendarId::Xhkg => !is_weekend(date) && !is_xhkg_holiday(date),
            ExchangeCalendarId::Xbsp => xbsp::is_trading_day(date),
        }
    }

    /// Stop at the start of a bounded exchange calendar even if the caller
    /// requests a lag or a previous period beyond its published coverage.
    pub(crate) fn previous_session(&self, date: NaiveDate) -> Option<NaiveDate> {
        let mut day = date.pred_opt()?;
        while !self.is_trading_day(day) {
            if self.id == ExchangeCalendarId::Xbsp && !xbsp::covered(day) {
                return None;
            }
            day = day.pred_opt()?;
        }
        Some(day)
    }

    /// Require consecutive official sessions, including any calendar overrides.
    /// The caller decides which history or scoring range the labels must cover.
    pub(crate) fn check_session_sequence(&self, labels: &[String]) -> Result<(), String> {
        let mut previous: Option<NaiveDate> = None;
        for label in labels {
            let date = parse_strict_iso_date(label)?;
            if !self.is_trading_day(date) {
                return Err("non-session in financial window".into());
            }
            if let Some(prior) = previous {
                let mut next = prior.succ_opt().ok_or("session overflow")?;
                while next < date && !self.is_trading_day(next) {
                    next = next.succ_opt().ok_or("session overflow")?;
                }
                if next != date {
                    return Err("missing official market session".into());
                }
            }
            previous = Some(date);
        }
        Ok(())
    }

    /// True iff `date` is a trading day AND no later calendar date in the same
    /// `(year, month)` is a trading day.
    pub fn is_month_end_trading_day(&self, date: NaiveDate) -> bool {
        if !self.is_trading_day(date) {
            return false;
        }
        let mut cursor = date.succ_opt();
        while let Some(next_date) = cursor {
            if next_date.year() != date.year() || next_date.month() != date.month() {
                break;
            }
            if self.is_trading_day(next_date) {
                return false;
            }
            cursor = next_date.succ_opt();
        }
        true
    }

    /// Deterministic canonical key suitable for computed-field cache hashing.
    pub fn canonical_cache_key(&self) -> String {
        if self.extra_holidays.is_empty() && self.extra_trading_days.is_empty() {
            return self.id.as_str().to_string();
        }
        let holidays = self
            .extra_holidays
            .iter()
            .map(|date| date.format("%Y-%m-%d").to_string())
            .collect::<Vec<_>>()
            .join(",");
        let trading = self
            .extra_trading_days
            .iter()
            .map(|date| date.format("%Y-%m-%d").to_string())
            .collect::<Vec<_>>()
            .join(",");
        format!("{}|H:{holidays}|T:{trading}", self.id.as_str())
    }
}

/// Validates optional calendar fields on `DataRequirementsV2` fail-closed.
pub fn validate_data_requirements_calendars(
    data_requirements: &DataRequirementsV2,
) -> Result<(), String> {
    xbsp::validate_requirements(data_requirements)?;
    if let Some(calendar) = data_requirements.calendar.as_deref() {
        ExchangeCalendarId::parse_strict(calendar)
            .map_err(|err| format!("data_requirements.calendar: {err}"))?;
    }
    let symbol_set: BTreeSet<&str> = data_requirements
        .symbols
        .iter()
        .map(String::as_str)
        .collect();
    if let Some(asset_calendars) = data_requirements.asset_calendars.as_ref() {
        for (symbol, calendar_id) in asset_calendars {
            if symbol.trim().is_empty() {
                return Err(
                    "data_requirements.asset_calendars contains an empty symbol key".to_string(),
                );
            }
            if !symbol_set.contains(symbol.as_str()) {
                return Err(format!(
                    "data_requirements.asset_calendars references unknown symbol '{symbol}'"
                ));
            }
            ExchangeCalendarId::parse_strict(calendar_id).map_err(|err| {
                format!("data_requirements.asset_calendars['{symbol}']: {err}")
            })?;
        }
    }
    if let Some(calendar_overrides) = data_requirements.calendar_overrides.as_ref() {
        for (key, spec) in calendar_overrides {
            if key.trim().is_empty() {
                return Err(
                    "data_requirements.calendar_overrides contains an empty key".to_string(),
                );
            }
            let is_known_calendar = ExchangeCalendarId::parse_strict(key).is_ok();
            let is_known_symbol = symbol_set.contains(key.as_str());
            if !is_known_calendar && !is_known_symbol {
                return Err(format!(
                    "data_requirements.calendar_overrides key '{key}' must be a supported calendar id or declared symbol"
                ));
            }
            spec.validate(&format!("data_requirements.calendar_overrides['{key}']"))?;
        }
    }
    Ok(())
}

/// Resolves one `ExchangeCalendar` per symbol in `data_requirements.symbols`.
///
/// Resolution priority per symbol:
/// 1. `data_requirements.asset_calendars[symbol]`
/// 2. `data_requirements.calendar`
/// 3. `data_requirements.bar_time.session_model.calendar_id` (if recognized)
/// 4. Fallback: `WEEKDAY_ONLY`
pub fn resolve_asset_calendars(
    data_requirements: &DataRequirementsV2,
) -> Result<Vec<ExchangeCalendar>, String> {
    let default_calendar_id = if let Some(explicit_default) = data_requirements.calendar.as_deref()
    {
        ExchangeCalendarId::parse_strict(explicit_default)?
    } else {
        ExchangeCalendarId::from_bar_time_calendar_id(
            &data_requirements.bar_time.session_model.calendar_id,
        )
        .unwrap_or(ExchangeCalendarId::WeekdayOnly)
    };

    let mut resolved = Vec::with_capacity(data_requirements.symbols.len());
    for symbol in &data_requirements.symbols {
        let calendar_id = if let Some(per_asset) = data_requirements
            .asset_calendars
            .as_ref()
            .and_then(|map| map.get(symbol))
        {
            ExchangeCalendarId::parse_strict(per_asset)?
        } else {
            default_calendar_id
        };

        let mut extra_holidays = BTreeSet::new();
        let mut extra_trading_days = BTreeSet::new();

        if let Some(overrides) = data_requirements.calendar_overrides.as_ref() {
            if let Some(cal_override) = overrides.get(calendar_id.as_str()) {
                let (holidays, trading) = cal_override.parsed_sets()?;
                extra_holidays.extend(holidays);
                extra_trading_days.extend(trading);
            }
            if let Some(sym_override) = overrides.get(symbol) {
                let (holidays, trading) = sym_override.parsed_sets()?;
                for day in &holidays {
                    extra_trading_days.remove(day);
                }
                for day in &trading {
                    extra_holidays.remove(day);
                }
                extra_holidays.extend(holidays);
                extra_trading_days.extend(trading);
            }
        }

        resolved.push(ExchangeCalendar::with_overrides(
            calendar_id,
            extra_holidays,
            extra_trading_days,
        ));
    }
    Ok(resolved)
}

pub fn canonical_calendars_cache_key(calendars: Option<&[ExchangeCalendar]>) -> String {
    match calendars {
        None => "DEFAULT:WEEKDAY_ONLY".to_string(),
        Some(list) => list
            .iter()
            .map(ExchangeCalendar::canonical_cache_key)
            .collect::<Vec<_>>()
            .join(";"),
    }
}

pub fn parse_strict_iso_date(value: &str) -> Result<NaiveDate, String> {
    if value.len() != 10 || !value.is_ascii() {
        return Err("expected strict YYYY-MM-DD format".to_string());
    }
    let parsed = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .map_err(|_| "expected strict YYYY-MM-DD format".to_string())?;
    if parsed.year() < 1 || parsed.format("%Y-%m-%d").to_string() != value {
        return Err("expected strict YYYY-MM-DD format".to_string());
    }
    Ok(parsed)
}

pub fn parse_date_prefix(value: &str) -> Option<NaiveDate> {
    let prefix = value.get(..10)?;
    parse_strict_iso_date(prefix).ok()
}

/// Anonymous Gregorian Easter algorithm (Meeus/Jones/Butcher).
pub fn easter_sunday(year: i32) -> NaiveDate {
    let a = year.rem_euclid(19);
    let b = year.div_euclid(100);
    let c = year.rem_euclid(100);
    let d = b.div_euclid(4);
    let e = b.rem_euclid(4);
    let f = (b + 8).div_euclid(25);
    let g = (b - f + 1).div_euclid(3);
    let h = (19 * a + b - d - g + 15).rem_euclid(30);
    let i = c.div_euclid(4);
    let k = c.rem_euclid(4);
    let l = (32 + 2 * e + 2 * i - h - k).rem_euclid(7);
    let m = (a + 11 * h + 22 * l).div_euclid(451);
    let month = (h + l - 7 * m + 114).div_euclid(31) as u32;
    let day = ((h + l - 7 * m + 114).rem_euclid(31) + 1) as u32;
    NaiveDate::from_ymd_opt(year, month, day).expect("valid Gregorian Easter Sunday")
}

fn is_weekend(date: NaiveDate) -> bool {
    matches!(date.weekday(), Weekday::Sat | Weekday::Sun)
}

fn observed_us_fixed(year: i32, month: u32, day: u32) -> NaiveDate {
    let date = NaiveDate::from_ymd_opt(year, month, day).expect("valid fixed US holiday date");
    match date.weekday() {
        Weekday::Sat => date - Duration::days(1),
        Weekday::Sun => date + Duration::days(1),
        _ => date,
    }
}

fn nth_weekday_of_month(year: i32, month: u32, weekday: Weekday, nth: u32) -> NaiveDate {
    let first = NaiveDate::from_ymd_opt(year, month, 1).expect("valid first of month");
    let offset = (weekday.num_days_from_monday() as i64
        - first.weekday().num_days_from_monday() as i64)
        .rem_euclid(7);
    first + Duration::days(offset + 7 * (nth as i64 - 1))
}

fn last_weekday_of_month(year: i32, month: u32, weekday: Weekday) -> NaiveDate {
    let next_month_first = if month == 12 {
        NaiveDate::from_ymd_opt(year + 1, 1, 1).expect("valid next year jan 1")
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1).expect("valid next month first")
    };
    let last = next_month_first - Duration::days(1);
    let offset = (last.weekday().num_days_from_monday() as i64
        - weekday.num_days_from_monday() as i64)
        .rem_euclid(7);
    last - Duration::days(offset)
}

fn is_xnys_holiday(date: NaiveDate) -> bool {
    let year = date.year();
    // New Year's Day (NYSE Rule 7.2: observed Monday if Jan 1 is Sunday;
    // never observed on preceding Dec 31 if Jan 1 is Saturday).
    let jan1 = NaiveDate::from_ymd_opt(year, 1, 1).expect("valid jan 1");
    let new_years_observed = match jan1.weekday() {
        Weekday::Sun => Some(jan1 + Duration::days(1)),
        Weekday::Sat => None,
        _ => Some(jan1),
    };
    if new_years_observed == Some(date) {
        return true;
    }
    // MLK Jr. Day: 3rd Monday of January (observed by NYSE since 1998).
    if year >= 1998 && date == nth_weekday_of_month(year, 1, Weekday::Mon, 3) {
        return true;
    }
    // Washington's Birthday / Presidents' Day: 3rd Monday of February.
    if date == nth_weekday_of_month(year, 2, Weekday::Mon, 3) {
        return true;
    }
    // Good Friday: 2 days before Easter Sunday.
    if date == easter_sunday(year) - Duration::days(2) {
        return true;
    }
    // Memorial Day: last Monday of May.
    if date == last_weekday_of_month(year, 5, Weekday::Mon) {
        return true;
    }
    // Juneteenth National Independence Day: June 19 observed (NYSE since 2022).
    if year >= 2022 && date == observed_us_fixed(year, 6, 19) {
        return true;
    }
    // Independence Day: July 4 observed.
    if date == observed_us_fixed(year, 7, 4) {
        return true;
    }
    // Labor Day: 1st Monday of September.
    if date == nth_weekday_of_month(year, 9, Weekday::Mon, 1) {
        return true;
    }
    // Thanksgiving Day: 4th Thursday of November.
    if date == nth_weekday_of_month(year, 11, Weekday::Thu, 4) {
        return true;
    }
    // Christmas Day: December 25 observed.
    if date == observed_us_fixed(year, 12, 25) {
        return true;
    }
    false
}

fn observed_hk_sunday_to_monday(year: i32, month: u32, day: u32) -> Option<NaiveDate> {
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    match date.weekday() {
        Weekday::Sat => None,
        Weekday::Sun => Some(date + Duration::days(1)),
        _ => Some(date),
    }
}

fn is_xhkg_holiday(date: NaiveDate) -> bool {
    let year = date.year();
    // Algorithmic Gregorian & Easter holidays under HK General Holidays Ordinance.
    if observed_hk_sunday_to_monday(year, 1, 1) == Some(date) {
        return true;
    }
    let easter = easter_sunday(year);
    if date == easter - Duration::days(2) || date == easter + Duration::days(1) {
        return true;
    }
    if observed_hk_sunday_to_monday(year, 5, 1) == Some(date) {
        return true;
    }
    if observed_hk_sunday_to_monday(year, 7, 1) == Some(date) {
        return true;
    }
    if observed_hk_sunday_to_monday(year, 10, 1) == Some(date) {
        return true;
    }
    if date.month() == 12 {
        let christmas = NaiveDate::from_ymd_opt(year, 12, 25).expect("valid Christmas Day");
        let first_after_christmas = if christmas.weekday() == Weekday::Sat { 27 } else { 26 };
        if matches!(date.day(), 25) || date.day() == first_after_christmas
            || (christmas.weekday() == Weekday::Sun && date.day() == 27)
        {
            return true;
        }
    }
    // Lunar / Chinese calendar & gazetted HK public holidays (2015-2030).
    is_xhkg_lunar_holiday(year, date.month(), date.day())
}

/// Hong Kong variable holiday dates and selected historical closures (2015–2030).
/// Dates after 2027 are projections using the HKO lunar calendar and current
/// substitution rules, pending the published HKEX securities schedules.
/// Additional years or ad-hoc closures (e.g. typhoons) can be declared via
/// `calendar_overrides`.
fn is_xhkg_lunar_holiday(year: i32, month: u32, day: u32) -> bool {
    let dates: &[(u32, u32)] = match year {
        2015 => &[
            (2, 19), (2, 20), (4, 7), (5, 25), (9, 3), (9, 28), (10, 21),
        ],
        2016 => &[
            (2, 8), (2, 9), (2, 10), (4, 4), (6, 9), (8, 2), (9, 16), (10, 10), (10, 21),
        ],
        2017 => &[
            (1, 30), (1, 31), (4, 4), (5, 3), (5, 30), (8, 23), (10, 5),
        ],
        2018 => &[
            (2, 16), (2, 19), (4, 5), (5, 22), (6, 18), (9, 25), (10, 17),
        ],
        2019 => &[
            (2, 5), (2, 6), (2, 7), (4, 5), (5, 13), (6, 7), (10, 7),
        ],
        2020 => &[
            (1, 27), (1, 28), (4, 30), (6, 25), (10, 2), (10, 13), (10, 26),
        ],
        2021 => &[
            (2, 12), (2, 15), (4, 6), (5, 19), (6, 14), (9, 22), (10, 13), (10, 14),
        ],
        2022 => &[
            (2, 1), (2, 2), (2, 3), (4, 5), (5, 9), (6, 3), (9, 12), (10, 4),
        ],
        2023 => &[
            (1, 23), (1, 24), (1, 25), (4, 5), (5, 26), (6, 22), (7, 17), (10, 23),
        ],
        2024 => &[
            (2, 12), (2, 13), (4, 4), (5, 15), (6, 10), (9, 6), (9, 18), (10, 11),
        ],
        2025 => &[
            (1, 29), (1, 30), (1, 31), (4, 4), (5, 5), (10, 7), (10, 29),
        ],
        2026 => &[
            (2, 17), (2, 18), (2, 19), (4, 7), (5, 25), (6, 19), (10, 19),
        ],
        2027 => &[
            (2, 8), (2, 9), (4, 5), (5, 13), (6, 9), (9, 16), (10, 8),
        ],
        2028 => &[
            (1, 26), (1, 27), (1, 28), (4, 4), (5, 2), (5, 29), (10, 4), (10, 26),
        ],
        2029 => &[
            (2, 13), (2, 14), (2, 15), (4, 4), (5, 21), (9, 24), (10, 16),
        ],
        2030 => &[
            (2, 4), (2, 5), (2, 6), (4, 5), (5, 9), (6, 5), (9, 13),
        ],
        _ => &[],
    };
    dates.contains(&(month, day))
}

/// Convenience helper for tests/callers building a calendar map by symbol.
#[cfg(test)]
pub(crate) fn calendars_for_ids(ids: &[ExchangeCalendarId]) -> Vec<ExchangeCalendar> {
    ids.iter().copied().map(ExchangeCalendar::new).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(y: i32, m: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, day).unwrap()
    }

    #[test]
    fn crypto_24_7_treats_every_calendar_day_as_trading_day() {
        let cal = ExchangeCalendar::new(ExchangeCalendarId::Crypto247);
        assert!(cal.is_trading_day(d(2024, 3, 30))); // Saturday
        assert!(cal.is_trading_day(d(2024, 3, 31))); // Sunday
        assert!(cal.is_month_end_trading_day(d(2024, 3, 31)));
        assert!(!cal.is_month_end_trading_day(d(2024, 3, 28)));
        assert!(!cal.is_month_end_trading_day(d(2024, 3, 29)));
        assert!(!cal.is_month_end_trading_day(d(2024, 3, 15)));
    }

    #[test]
    fn weekday_only_skips_weekends_only() {
        let cal = ExchangeCalendar::new(ExchangeCalendarId::WeekdayOnly);
        assert!(cal.is_trading_day(d(2024, 3, 29))); // Friday
        assert!(!cal.is_trading_day(d(2024, 3, 30))); // Saturday
        assert!(!cal.is_trading_day(d(2024, 3, 31))); // Sunday
        assert!(cal.is_month_end_trading_day(d(2024, 3, 29)));
        assert!(!cal.is_month_end_trading_day(d(2024, 3, 28)));
        assert!(!cal.is_month_end_trading_day(d(2024, 3, 15)));
    }

    #[test]
    fn xnys_detects_good_friday_2024_and_other_nyse_holidays() {
        let cal = ExchangeCalendar::new(ExchangeCalendarId::Xnys);
        assert_eq!(easter_sunday(2024), d(2024, 3, 31));
        assert!(!cal.is_trading_day(d(2024, 3, 29))); // Good Friday
        assert!(cal.is_trading_day(d(2024, 3, 28)));
        assert!(cal.is_month_end_trading_day(d(2024, 3, 28)));
        assert!(!cal.is_month_end_trading_day(d(2024, 3, 29)));
        assert!(!cal.is_month_end_trading_day(d(2024, 3, 15)));
        // Other NYSE holidays in 2024:
        assert!(!cal.is_trading_day(d(2024, 1, 1))); // New Year's Day
        assert!(!cal.is_trading_day(d(2024, 1, 15))); // MLK Day
        assert!(!cal.is_trading_day(d(2024, 2, 19))); // Presidents' Day
        assert!(!cal.is_trading_day(d(2024, 5, 27))); // Memorial Day
        assert!(!cal.is_trading_day(d(2024, 6, 19))); // Juneteenth
        assert!(!cal.is_trading_day(d(2024, 7, 4))); // Independence Day
        assert!(!cal.is_trading_day(d(2024, 9, 2))); // Labor Day
        assert!(!cal.is_trading_day(d(2024, 11, 28))); // Thanksgiving
        assert!(!cal.is_trading_day(d(2024, 12, 25))); // Christmas
        // Pre-2022 Juneteenth was a trading day on NYSE:
        assert!(cal.is_trading_day(d(2021, 6, 18)));
        // NYSE Rule 7.2: Dec 31, 2021 was OPEN even though Jan 1, 2022 was Saturday:
        assert!(cal.is_trading_day(d(2021, 12, 31)));
        assert!(cal.is_month_end_trading_day(d(2021, 12, 31)));
    }

    #[test]
    fn xhkg_handles_lunar_holidays_and_extra_holiday_override() {
        let base = ExchangeCalendar::new(ExchangeCalendarId::Xhkg);
        assert!(!base.is_trading_day(d(2024, 2, 12))); // Lunar New Year
        assert!(!base.is_trading_day(d(2024, 3, 29))); // Good Friday
        assert!(!base.is_trading_day(d(2024, 4, 1))); // Easter Monday
        assert!(!base.is_trading_day(d(2024, 4, 4))); // Ching Ming
        assert!(!base.is_trading_day(d(2024, 5, 15))); // Buddha's Birthday
        assert!(!base.is_trading_day(d(2024, 6, 10))); // Tuen Ng
        assert!(!base.is_trading_day(d(2024, 9, 18))); // Day after Mid-Autumn
        assert!(!base.is_trading_day(d(2024, 10, 11))); // Chung Yeung
        assert!(base.is_month_end_trading_day(d(2024, 3, 28)));
        assert!(base.is_month_end_trading_day(d(2024, 9, 30)));
        assert!(!base.is_month_end_trading_day(d(2024, 9, 27)));

        // Ad-hoc typhoon closure on 2024-09-30 shifts Sep 2024 month-end to Fri 2024-09-27.
        let with_typhoon = ExchangeCalendar::with_overrides(
            ExchangeCalendarId::Xhkg,
            BTreeSet::from([d(2024, 9, 30)]),
            BTreeSet::new(),
        );
        assert!(!with_typhoon.is_trading_day(d(2024, 9, 30)));
        assert!(with_typhoon.is_month_end_trading_day(d(2024, 9, 27)));
    }

    #[test]
    fn explicit_calendar_supports_custom_holidays_and_extra_trading_days() {
        let cal = ExchangeCalendar::with_overrides(
            ExchangeCalendarId::Explicit,
            BTreeSet::from([d(2024, 3, 29)]),
            BTreeSet::from([d(2024, 3, 30)]),
        );
        assert!(!cal.is_trading_day(d(2024, 3, 29)));
        assert!(cal.is_trading_day(d(2024, 3, 30))); // Saturday promoted to trading day
        assert!(cal.is_month_end_trading_day(d(2024, 3, 30)));
        assert!(!cal.is_month_end_trading_day(d(2024, 3, 28)));
    }

    #[test]
    fn session_sequence_obeys_overrides_and_rejects_gaps_or_duplicates() {
        let calendar = ExchangeCalendar::with_overrides(
            ExchangeCalendarId::Explicit,
            BTreeSet::from([d(2024, 3, 29)]),
            BTreeSet::from([d(2024, 3, 30)]),
        );
        let check = |labels: &[&str]| {
            calendar
                .check_session_sequence(&labels.iter().map(|s| s.to_string()).collect::<Vec<_>>())
        };
        check(&["2024-03-28", "2024-03-30", "2024-04-01"]).unwrap();
        assert!(check(&["2024-03-28", "2024-04-01"]).is_err());
        assert!(check(&["2024-03-29"]).is_err());
        assert!(check(&["2024-03-30", "2024-03-30"]).is_err());
        assert!(check(&["2024-04-01", "2024-03-30"]).is_err());
        assert!(check(&["2024-3-28"]).is_err());
    }

    #[test]
    fn canonical_cache_key_distinguishes_calendars_and_overrides() {
        let xnys = ExchangeCalendar::new(ExchangeCalendarId::Xnys);
        let crypto = ExchangeCalendar::new(ExchangeCalendarId::Crypto247);
        let xhkg_base = ExchangeCalendar::new(ExchangeCalendarId::Xhkg);
        let xhkg_override = ExchangeCalendar::with_overrides(
            ExchangeCalendarId::Xhkg,
            BTreeSet::from([d(2024, 9, 30)]),
            BTreeSet::new(),
        );
        assert_ne!(xnys.canonical_cache_key(), crypto.canonical_cache_key());
        assert_ne!(
            xhkg_base.canonical_cache_key(),
            xhkg_override.canonical_cache_key()
        );
    }

    #[test]
    fn strict_iso_date_rejects_malformed_dates() {
        assert!(parse_strict_iso_date("2024-03-28").is_ok());
        assert!(parse_strict_iso_date("0000-01-01").is_err());
        assert!(parse_strict_iso_date("2024-3-28").is_err());
        assert!(parse_strict_iso_date("2024-02-30").is_err());
        assert!(parse_strict_iso_date("2024/03/28").is_err());
        assert!(parse_strict_iso_date("2024-03-28T00:00:00Z").is_err());
    }

    #[test]
    fn xhkg_accounts_for_christmas_substitution_and_month_end_buddha_holiday() {
        let cal = ExchangeCalendar::new(ExchangeCalendarId::Xhkg);
        assert!(!cal.is_trading_day(d(2021, 12, 27)));
        assert!(cal.is_trading_day(d(2021, 12, 28)));
        assert!(!cal.is_trading_day(d(2020, 4, 30)));
        assert!(cal.is_month_end_trading_day(d(2020, 4, 29)));
        assert!(!cal.is_trading_day(d(2021, 10, 13)));
        assert!(!cal.is_trading_day(d(2029, 9, 24)));
    }
}
