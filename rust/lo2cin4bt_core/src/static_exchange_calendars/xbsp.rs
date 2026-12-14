//! B3 regular cash equities, including the closing auction. No after-market,
//! derivatives or ETF-specific closing calls. Local times from B3's holiday
//! calendars and change-of-hours circulars. The UTC offset follows IANA
//! America/Sao_Paulo (https://data.iana.org/time-zones/tzdb/southamerica).
//! Versions describe the whole schedule, including exceptional trading days.

use super::{CompactSession, LoadedStaticTable, StaticCalendarId, StaticCalendarMetadata};
use crate::engine_request::{BarSessionScopeV1, DataRequirementsV2, ExternalFeatureSourceV1};
use crate::exchange_calendar::{easter_sunday, parse_strict_iso_date};
use chrono::{DateTime, Datelike, Duration, FixedOffset, NaiveDate, Utc, Weekday};
use std::collections::BTreeSet;

const ID: StaticCalendarId = StaticCalendarId::Xbsp;
pub(crate) const VERSION: &str = "b3_equities.2016-2026.v1";
const FIRST_YEAR: i32 = 2016;
// B3 changes the close separately from the local clock. MMDD intervals in
// which the closing call ends at 17:00 instead of 18:00, end exclusive.
// See BM&FBOVESPA 017/2016-DP, 094/2016-DP, 008/2017-DP, 012/2017-DO,
// B3 007/2018-PRE, 047/2018-PRE, 002/2019-VOP, 070/2019-PRE and subsequent
// March/November timetables. Never extrapolate unannounced closing hours.
const STANDARD_CLOSE: &[(u32, u32)] = &[
    (314, 1017), // 2016
    (313, 1016),
    (312, 1105),
    (311, 1104),
    (309, 1103),
    (315, 1108),
    (314, 1107),
    (313, 1106),
    (311, 1104),
    (310, 1103),
    (309, 1103), // 2026
];

pub(crate) fn covered(day: NaiveDate) -> bool {
    (FIRST_YEAR..FIRST_YEAR + STANDARD_CLOSE.len() as i32).contains(&day.year())
}

/// The October (November in 2018) spring transition was at 00:00 -03.
/// The February autumn transition was at 00:00 -02. No DST since Feb 2019.
pub fn sao_paulo_offset(utc: DateTime<Utc>) -> Option<FixedOffset> {
    if !covered(utc.date_naive()) {
        return None;
    }
    let t = utc.naive_utc();
    let transition = |month, day, hour| {
        NaiveDate::from_ymd_opt(utc.year(), month, day)
            .unwrap()
            .and_hms_opt(hour, 0, 0)
            .unwrap()
    };
    let dst = match utc.year() {
        2016 => t < transition(2, 21, 2) || t >= transition(10, 16, 3),
        2017 => t < transition(2, 19, 2) || t >= transition(10, 15, 3),
        2018 => t < transition(2, 18, 2) || t >= transition(11, 4, 3),
        2019 => t < transition(2, 17, 2),
        _ => false,
    };
    FixedOffset::west_opt(if dst { 7200 } else { 10800 })
}

pub(crate) fn is_trading_day(day: NaiveDate) -> bool {
    if !covered(day) || matches!(day.weekday(), Weekday::Sat | Weekday::Sun) {
        return false;
    }
    let year = day.year();
    let md = day.month() * 100 + day.day();
    // Last banking weekday is closed even when Dec 31 falls on a weekend.
    if matches!(
        md,
        101 | 421 | 501 | 907 | 1012 | 1102 | 1115 | 1224 | 1225 | 1231
    ) || (md >= 1229 && day.weekday() == Weekday::Fri)
    {
        return false;
    }
    // B3 072/2020-PRE and 150/2020-PRE. Municipal/state holidays ceased
    // interrupting sessions in 2022. Nov 20 became national in 2024.
    if (md == 125 && year <= 2021)
        || (matches!(md, 709 | 1120) && year <= 2021 && year != 2020)
        || (md == 1120 && year >= 2024)
    {
        return false;
    }
    // Carnival Monday/Tuesday, Good Friday and Corpus Christi.
    !matches!((day - easter_sunday(year)).num_days(), -48 | -47 | -2 | 60)
}

pub(super) fn compile() -> LoadedStaticTable {
    let coverage_start = NaiveDate::from_ymd_opt(FIRST_YEAR, 1, 1).unwrap();
    let coverage_end_inclusive =
        NaiveDate::from_ymd_opt(FIRST_YEAR + STANDARD_CLOSE.len() as i32 - 1, 12, 31).unwrap();
    let mut sessions = Vec::new();
    for day in coverage_start
        .iter_days()
        .take_while(|d| *d <= coverage_end_inclusive)
        .filter(|d| is_trading_day(*d))
    {
        let (from, to) = STANDARD_CLOSE[(day.year() - FIRST_YEAR) as usize];
        let md = day.month() * 100 + day.day();
        let close = if (from..to).contains(&md) { 17 } else { 18 };
        let open = if (day - easter_sunday(day.year())).num_days() == -46 {
            13
        } else {
            10
        };
        // Offset changes happen overnight. A noon UTC probe is unambiguous
        // and the same offset holds through the regular session.
        let offset = sao_paulo_offset(day.and_hms_opt(12, 0, 0).unwrap().and_utc()).unwrap();
        let start = day
            .and_hms_opt(open, 0, 0)
            .unwrap()
            .and_local_timezone(offset)
            .single()
            .unwrap();
        sessions.push(CompactSession {
            date_ord: day.num_days_from_ce(),
            open_utc_sec: start.timestamp(),
            duration_sec: i64::from(close - open) * 3600,
            // Ash Wednesday is a late open. Both seasonal closes are regular.
            is_early_close: false,
        });
    }
    let metadata = StaticCalendarMetadata {
        calendar_id: ID.as_str().to_owned(),
        timezone: ID.timezone().to_owned(),
        source_rules_version: VERSION.to_owned(),
        coverage_start: Some(coverage_start),
        coverage_end_inclusive: Some(coverage_end_inclusive),
        first_session: NaiveDate::from_num_days_from_ce_opt(sessions.first().unwrap().date_ord),
        last_session: NaiveDate::from_num_days_from_ce_opt(sessions.last().unwrap().date_ord),
        session_count: Some(sessions.len()),
        regular_duration_sec: 7 * 3600,
        early_close_count: 0,
        sha256: None,
    };
    LoadedStaticTable {
        metadata,
        coverage_start,
        coverage_end_inclusive,
        sessions,
    }
}

/// Ticker class codes in an equity universe. Suffix 11 also appears on other
/// products. Only an explicit universe record can establish unit membership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShareClass {
    Ordinary,
    Preferred,
    PreferredA,
    PreferredB,
    PreferredC,
    PreferredD,
    UnitOrFund,
}

pub fn share_class(symbol: &str) -> Option<ShareClass> {
    let ticker = symbol.strip_suffix(".SA").unwrap_or(symbol);
    let issuer = ticker.get(..4)?;
    if !issuer
        .bytes()
        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
    {
        return None;
    }
    Some(match &ticker[4..] {
        "3" => ShareClass::Ordinary,
        "4" => ShareClass::Preferred,
        "5" => ShareClass::PreferredA,
        "6" => ShareClass::PreferredB,
        "7" => ShareClass::PreferredC,
        "8" => ShareClass::PreferredD,
        "11" => ShareClass::UnitOrFund,
        _ => return None,
    })
}

/// B3's broad index code. IBRX on its own refers to the different IBrX 50.
/// https://www.b3.com.br/pt_br/noticias/b3-nos-indices.htm
pub const IBRX_100_SYMBOL: &str = "IBXX";

/// Resolve an index name or a provider spelling to the exchange code,
/// retaining share-class suffixes. This is a comparison key only. Never
/// derive an entity ID or historical membership from today's ticker.
pub fn instrument_key(symbol: &str) -> &str {
    match symbol {
        "IBrX-100" | "IBrX 100" | "IBRX-100" | "IBRX 100" | "IBRX100" => IBRX_100_SYMBOL,
        _ if share_class(symbol).is_some() => symbol.strip_suffix(".SA").unwrap_or(symbol),
        _ => symbol,
    }
}

fn check_range(start: Option<&str>, end_exclusive: Option<&str>) -> Result<(), String> {
    let parse = |s: &str| crate::strategy_compiler::instant(s).map_err(|e| e.to_string());
    let start = start.map(parse).transpose()?;
    let end = end_exclusive.map(parse).transpose()?;
    if start.is_some_and(|t| !covered(t.date_naive()))
        || end.is_some_and(|t| {
            t.checked_sub_signed(Duration::nanoseconds(1))
                .is_none_or(|t| !covered(t.date_naive()))
        })
        || start.zip(end).is_some_and(|(a, b)| a >= b)
    {
        return Err(format!("invalid XBSP calendar window for {VERSION}"));
    }
    Ok(())
}

pub(crate) fn validate_requirements(data: &DataRequirementsV2) -> Result<(), String> {
    let session = &data.bar_time.session_model;
    let execution = session.calendar_id == ID.as_str();
    if execution {
        if session.timezone != ID.timezone() || session.session_scope != BarSessionScopeV1::Regular
        {
            return Err("XBSP requires regular America/Sao_Paulo sessions".into());
        }
        let mut keys = BTreeSet::new();
        for symbol in &data.symbols {
            if !keys.insert(instrument_key(symbol)) {
                return Err(format!("duplicate XBSP listing: {symbol}"));
            }
        }
    }
    if execution
        || data.calendar.as_deref() == Some(ID.as_str())
        || data
            .asset_calendars
            .as_ref()
            .is_some_and(|ids| ids.values().any(|id| id == ID.as_str()))
    {
        check_range(data.start_date.as_deref(), data.end_date.as_deref())?;
    }
    for feature in &data.external_features {
        if feature.calendar_id == ID.as_str() {
            if feature.timezone != ID.timezone() {
                return Err("XBSP reference requires America/Sao_Paulo".into());
            }
            if let ExternalFeatureSourceV1::ProviderBars { window, .. } = &feature.source {
                check_range(Some(&window.start), Some(&window.end_exclusive))?;
            }
        }
    }
    Ok(())
}

/// A supplied or replayed session file must match the same exchange schedule
/// used at acquisition, including its holidays and every intervening session.
pub(crate) fn validate_session(
    label: &str,
    open: i64,
    close: i64,
    kind: &str,
    previous: Option<&str>,
) -> Result<(), String> {
    let date = parse_strict_iso_date(label)?;
    let session = super::static_session_window(ID, date)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("XBSP closed on {label}"))?;
    if session.open_utc.timestamp_nanos_opt() != Some(open)
        || session.close_utc.timestamp_nanos_opt() != Some(close)
        || kind != "regular"
    {
        return Err(format!("XBSP session times or kind differ on {label}"));
    }
    if let Some(previous) = previous {
        let prior = parse_strict_iso_date(previous)?;
        if prior >= date
            || prior
                .iter_days()
                .skip(1)
                .take_while(|d| *d < date)
                .any(is_trading_day)
        {
            return Err(format!("XBSP session gap or ordering error before {label}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange_calendar::{ExchangeCalendar, ExchangeCalendarId};
    use crate::static_exchange_calendars::{
        static_calendar_metadata, static_session_for_utc_instant, static_session_window,
        static_sessions_in_range, StaticCalendarError,
    };
    use chrono::TimeZone;

    #[test]
    fn g26_b3_xbsp_calendar_sao_paulo_clock() {
        let metadata = static_calendar_metadata(StaticCalendarId::parse_strict("XBSP").unwrap());
        let registry: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../runtime_contracts/calendar_registry.json"
        ))
        .unwrap();
        let registration = &registry["XBSP"];
        assert_eq!(registration["timezone"], "America/Sao_Paulo");
        assert_eq!(registration["timezone"], metadata.timezone);
        assert_eq!(registration["versions"][0], metadata.source_rules_version);
        assert_eq!(
            registration["coverage_start"],
            metadata.coverage_start.unwrap().to_string()
        );
        assert_eq!(
            registration["coverage_end_exclusive"],
            metadata
                .coverage_end_inclusive
                .unwrap()
                .succ_opt()
                .unwrap()
                .to_string()
        );
        assert_eq!(registration["independent"], true);
        assert_eq!(registration["execution"], true);
        let calendar = ExchangeCalendar::new(ExchangeCalendarId::parse_strict("XBSP").unwrap());
        let day = |date: &str| parse_strict_iso_date(date).unwrap();
        let stamp = |s: &str| s.parse::<DateTime<Utc>>().unwrap();
        // IANA Brazil spring-forward and last fall-back, exact UTC boundaries.
        for (instant, hours) in [
            ("2018-11-04T02:59:59.999999999Z", -3),
            ("2018-11-04T03:00:00Z", -2),
            ("2019-02-17T01:59:59.999999999Z", -2),
            ("2019-02-17T02:00:00Z", -3),
            ("2019-11-04T03:00:00Z", -3),
        ] {
            assert_eq!(
                sao_paulo_offset(stamp(instant)).unwrap().local_minus_utc(),
                hours * 3600
            );
        }
        // Local 10:00 open (13:00 on Ash Wednesday), with the closing call
        // at 17:00 or 18:00 according to the distinct trading timetable.
        for (date, open, close) in [
            ("2016-10-17", 12, 20),
            ("2017-02-20", 13, 21),
            ("2018-11-01", 13, 20),
            ("2018-11-05", 12, 20),
            ("2019-02-15", 12, 20),
            ("2019-02-18", 13, 21),
            ("2019-03-11", 13, 20),
            ("2020-07-09", 13, 20),
            ("2020-11-20", 13, 21),
            ("2023-11-20", 13, 21),
            ("2024-01-25", 13, 21),
            ("2024-02-14", 16, 21),
            ("2024-07-09", 13, 20),
            ("2026-02-18", 16, 21),
            ("2026-03-09", 13, 20),
            ("2026-11-03", 13, 21),
        ] {
            let d = day(date);
            assert!(calendar.is_trading_day(d));
            let window = static_session_window(ID, d).unwrap().unwrap();
            let utc = |hour| Utc.from_utc_datetime(&d.and_hms_opt(hour, 0, 0).unwrap());
            assert_eq!(window.open_utc, utc(open));
            assert_eq!(window.close_utc, utc(close));
            assert!(!window.is_early_close);
            assert_eq!(
                static_session_for_utc_instant(ID, utc(close), true).unwrap(),
                Some(window)
            );
            assert_eq!(
                static_session_for_utc_instant(ID, utc(close), false).unwrap(),
                None
            );
        }
        for date in [
            "2018-11-02",
            "2019-01-25",
            "2020-06-11",
            "2021-07-09",
            "2023-12-29",
            "2024-02-12",
            "2024-02-13",
            "2024-03-29",
            "2024-05-30",
            "2024-11-20",
            "2025-04-21",
            "2026-09-07",
            "2026-12-24",
            "2026-12-31",
        ] {
            assert!(!calendar.is_trading_day(day(date)), "{date}");
            assert_eq!(static_session_window(ID, day(date)).unwrap(), None);
        }
        assert!(calendar.is_month_end_trading_day(day("2023-12-28")));
        let windows = static_sessions_in_range(ID, day("2024-02-09"), day("2024-02-14")).unwrap();
        assert_eq!(windows.len(), 2);
        let open = windows[1].open_utc.timestamp_nanos_opt().unwrap();
        let close = windows[1].close_utc.timestamp_nanos_opt().unwrap();
        validate_session("2024-02-14", open, close, "regular", Some("2024-02-09")).unwrap();
        assert!(validate_session("2024-02-14", open - 1, close, "regular", None).is_err());
        assert!(
            validate_session("2024-02-14", open, close, "regular", Some("2024-02-08")).is_err()
        );
        assert_eq!(calendar.previous_session(day("2016-01-04")), None);
        assert!(matches!(
            static_session_window(ID, day("2027-01-01")),
            Err(StaticCalendarError::OutsideCoverage { .. })
        ));
        assert_eq!(instrument_key("PETR3.SA"), "PETR3");
        assert_ne!(instrument_key("PETR3"), instrument_key("PETR4.SA"));
        assert_eq!(share_class("PETR3.SA"), Some(ShareClass::Ordinary));
        assert_eq!(share_class("PETR4"), Some(ShareClass::Preferred));
        assert_eq!(share_class("USIM5"), Some(ShareClass::PreferredA));
        assert_eq!(share_class("USIM6"), Some(ShareClass::PreferredB));
        assert_eq!(share_class("BPAC11.SA"), Some(ShareClass::UnitOrFund));
        assert_eq!(share_class("IBXX"), None);
        assert_eq!(instrument_key("IBrX-100"), "IBXX");
        assert_ne!(instrument_key("IBRX"), instrument_key("IBrX 100"));
    }
}
