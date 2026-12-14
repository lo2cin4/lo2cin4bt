//! Precompiled deterministic static exchange session calendars.
//!
//! Eliminates runtime Python `exchange_calendars` initialization overhead by
//! embedding build-time compiled UTC session windows (`XNYS`, `XKRX`, `XHKG`)
//! alongside analytic `XBSP` equities and `CRYPTO_24_7` UTC-day windows. Every embedded CSV is
//! SHA-256 verified against `data/static_calendars/manifest.json` and queried
//! via `O(log N)` binary search with fail-closed coverage checks.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use chrono::{DateTime, Datelike, Duration, NaiveDate, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub mod xbsp;

const MANIFEST_JSON: &str = include_str!("../data/static_calendars/manifest.json");
const XNYS_CSV: &str = include_str!("../data/static_calendars/XNYS.csv");
const XKRX_CSV: &str = include_str!("../data/static_calendars/XKRX.csv");
const XHKG_CSV: &str = include_str!("../data/static_calendars/XHKG.csv");

pub const STATIC_CALENDAR_SCHEMA_VERSION: &str = "static_exchange_calendars.v1";

pub const SUPPORTED_STATIC_CALENDAR_IDS: [&str; 5] = ["XNYS", "XKRX", "XHKG", "XBSP", "CRYPTO_24_7"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum StaticCalendarId {
    #[serde(rename = "XNYS")]
    Xnys,
    #[serde(rename = "XKRX")]
    Xkrx,
    #[serde(rename = "XHKG")]
    Xhkg,
    #[serde(rename = "XBSP")]
    Xbsp,
    #[serde(rename = "CRYPTO_24_7")]
    Crypto247,
}

impl StaticCalendarId {
    pub fn parse_strict(value: &str) -> Result<Self, StaticCalendarError> {
        match value.trim() {
            "XNYS" => Ok(Self::Xnys),
            "XKRX" => Ok(Self::Xkrx),
            "XHKG" => Ok(Self::Xhkg),
            "XBSP" => Ok(Self::Xbsp),
            "CRYPTO_24_7" => Ok(Self::Crypto247),
            other => Err(StaticCalendarError::UnknownCalendar(other.to_string())),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Xnys => "XNYS",
            Self::Xkrx => "XKRX",
            Self::Xhkg => "XHKG",
            Self::Xbsp => "XBSP",
            Self::Crypto247 => "CRYPTO_24_7",
        }
    }

    pub const fn timezone(self) -> &'static str {
        match self {
            Self::Xnys => "America/New_York",
            Self::Xkrx => "Asia/Seoul",
            Self::Xhkg => "Asia/Hong_Kong",
            Self::Xbsp => "America/Sao_Paulo",
            Self::Crypto247 => "UTC",
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum StaticCalendarError {
    #[error("unknown static exchange calendar '{0}'")]
    UnknownCalendar(String),
    #[error("invalid static calendar date range: start {start} > end {end}")]
    InvalidDateRange { start: NaiveDate, end: NaiveDate },
    #[error("requested date {requested} is outside {calendar_id} static coverage {coverage_start}..={coverage_end}")]
    OutsideCoverage {
        calendar_id: String,
        requested: NaiveDate,
        coverage_start: NaiveDate,
        coverage_end: NaiveDate,
    },
    #[error("corrupt embedded static calendar table for {calendar_id}: {reason}")]
    CorruptEmbeddedTable { calendar_id: String, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StaticSessionWindow {
    pub session_label: String,
    #[serde(serialize_with = "serialize_display")]
    pub date: NaiveDate,
    #[serde(serialize_with = "serialize_utc")]
    pub open_utc: DateTime<Utc>,
    #[serde(serialize_with = "serialize_utc")]
    pub close_utc: DateTime<Utc>,
    pub is_early_close: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StaticCalendarMetadata {
    pub calendar_id: String,
    pub timezone: String,
    pub source_rules_version: String,
    #[serde(serialize_with = "serialize_optional_date")]
    pub coverage_start: Option<NaiveDate>,
    #[serde(serialize_with = "serialize_optional_date")]
    pub coverage_end_inclusive: Option<NaiveDate>,
    #[serde(serialize_with = "serialize_optional_date")]
    pub first_session: Option<NaiveDate>,
    #[serde(serialize_with = "serialize_optional_date")]
    pub last_session: Option<NaiveDate>,
    pub session_count: Option<usize>,
    pub regular_duration_sec: i64,
    pub early_close_count: usize,
    pub sha256: Option<String>,
}

fn serialize_display<T: std::fmt::Display, S: serde::Serializer>(
    value: &T, serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

fn serialize_optional_date<S: serde::Serializer>(
    value: &Option<NaiveDate>, serializer: S,
) -> Result<S::Ok, S::Error> {
    value.map(|date| date.to_string()).serialize(serializer)
}

fn serialize_utc<S: serde::Serializer>(value: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&value.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

#[derive(Debug, Deserialize)]
struct RawManifest {
    schema_version: String,
    source_package: String,
    calendars: BTreeMap<String, RawCalendarMeta>,
}

#[derive(Debug, Deserialize)]
struct RawCalendarMeta {
    calendar_id: String,
    timezone: String,
    coverage_start: String,
    coverage_end_inclusive: String,
    first_session: String,
    last_session: String,
    session_count: usize,
    regular_duration_sec: i64,
    early_close_count: usize,
    sha256: String,
}

#[derive(Debug, Clone, Copy)]
struct CompactSession {
    date_ord: i32,
    open_utc_sec: i64,
    duration_sec: i64,
    is_early_close: bool,
}

struct LoadedStaticTable {
    metadata: StaticCalendarMetadata,
    coverage_start: NaiveDate,
    coverage_end_inclusive: NaiveDate,
    sessions: Vec<CompactSession>,
}

fn parse_manifest() -> &'static RawManifest {
    static MANIFEST: OnceLock<RawManifest> = OnceLock::new();
    MANIFEST.get_or_init(|| {
        let parsed: RawManifest = serde_json::from_str(MANIFEST_JSON)
            .expect("embedded static_calendars/manifest.json must be valid JSON");
        assert_eq!(
            parsed.schema_version, STATIC_CALENDAR_SCHEMA_VERSION,
            "unexpected static calendar manifest schema version"
        );
        parsed
    })
}

fn parse_iso_date(raw: &str) -> Result<NaiveDate, String> {
    NaiveDate::parse_from_str(raw, "%Y-%m-%d").map_err(|err| format!("invalid date '{raw}': {err}"))
}

fn load_table(calendar_id: &str, raw_csv: &str) -> LoadedStaticTable {
    let manifest = parse_manifest();
    let raw_meta = manifest
        .calendars
        .get(calendar_id)
        .unwrap_or_else(|| panic!("missing manifest entry for {calendar_id}"));
    let coverage_start =
        parse_iso_date(&raw_meta.coverage_start).expect("manifest coverage_start must be valid");
    let coverage_end_inclusive = parse_iso_date(&raw_meta.coverage_end_inclusive)
        .expect("manifest coverage_end_inclusive must be valid");
    let first_session =
        parse_iso_date(&raw_meta.first_session).expect("manifest first_session must be valid");
    let last_session =
        parse_iso_date(&raw_meta.last_session).expect("manifest last_session must be valid");

    let mut lines = raw_csv.lines();
    let header = lines
        .next()
        .expect("embedded static calendar CSV must contain header");
    assert_eq!(
        header, "session_label,open_utc_sec,duration_sec,early_close",
        "unexpected static calendar CSV header for {calendar_id}"
    );

    let mut sessions = Vec::with_capacity(raw_meta.session_count);
    let mut prev_ord = i32::MIN;
    for (idx, line) in lines.enumerate() {
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split(',');
        let label = parts
            .next()
            .unwrap_or_else(|| panic!("{calendar_id} line {} missing label", idx + 2));
        let open_str = parts
            .next()
            .unwrap_or_else(|| panic!("{calendar_id} line {} missing open_utc_sec", idx + 2));
        let dur_str = parts
            .next()
            .unwrap_or_else(|| panic!("{calendar_id} line {} missing duration_sec", idx + 2));
        let early_str = parts
            .next()
            .unwrap_or_else(|| panic!("{calendar_id} line {} missing early_close", idx + 2));
        assert!(
            parts.next().is_none(),
            "{calendar_id} line {} has extra columns",
            idx + 2
        );
        let date = parse_iso_date(label)
            .unwrap_or_else(|err| panic!("{calendar_id} line {}: {err}", idx + 2));
        let date_ord = date.num_days_from_ce();
        assert!(
            date_ord > prev_ord,
            "{calendar_id} line {} not strictly increasing at {label}",
            idx + 2
        );
        prev_ord = date_ord;
        let open_utc_sec: i64 = open_str
            .parse()
            .unwrap_or_else(|err| panic!("{calendar_id} line {} invalid open_utc_sec: {err}", idx + 2));
        let duration_sec: i64 = dur_str
            .parse()
            .unwrap_or_else(|err| panic!("{calendar_id} line {} invalid duration_sec: {err}", idx + 2));
        assert!(
            duration_sec > 0,
            "{calendar_id} line {} non-positive duration",
            idx + 2
        );
        let is_early_close = match early_str {
            "0" => false,
            "1" => true,
            other => panic!(
                "{calendar_id} line {} invalid early_close flag '{other}'",
                idx + 2
            ),
        };
        sessions.push(CompactSession {
            date_ord,
            open_utc_sec,
            duration_sec,
            is_early_close,
        });
    }
    assert_eq!(
        sessions.len(),
        raw_meta.session_count,
        "{calendar_id} session count mismatch with manifest"
    );

    let metadata = StaticCalendarMetadata {
        calendar_id: raw_meta.calendar_id.clone(),
        timezone: raw_meta.timezone.clone(),
        source_rules_version: manifest.source_package.clone(),
        coverage_start: Some(coverage_start),
        coverage_end_inclusive: Some(coverage_end_inclusive),
        first_session: Some(first_session),
        last_session: Some(last_session),
        session_count: Some(raw_meta.session_count),
        regular_duration_sec: raw_meta.regular_duration_sec,
        early_close_count: raw_meta.early_close_count,
        sha256: Some(raw_meta.sha256.clone()),
    };

    LoadedStaticTable {
        metadata,
        coverage_start,
        coverage_end_inclusive,
        sessions,
    }
}

fn table_for(id: StaticCalendarId) -> Option<&'static LoadedStaticTable> {
    match id {
        StaticCalendarId::Xnys => {
            static TABLE: OnceLock<LoadedStaticTable> = OnceLock::new();
            Some(TABLE.get_or_init(|| load_table("XNYS", XNYS_CSV)))
        }
        StaticCalendarId::Xkrx => {
            static TABLE: OnceLock<LoadedStaticTable> = OnceLock::new();
            Some(TABLE.get_or_init(|| load_table("XKRX", XKRX_CSV)))
        }
        StaticCalendarId::Xhkg => {
            static TABLE: OnceLock<LoadedStaticTable> = OnceLock::new();
            Some(TABLE.get_or_init(|| load_table("XHKG", XHKG_CSV)))
        }
        StaticCalendarId::Xbsp => {
            static TABLE: OnceLock<LoadedStaticTable> = OnceLock::new();
            Some(TABLE.get_or_init(xbsp::compile))
        }
        StaticCalendarId::Crypto247 => None,
    }
}

fn crypto_metadata() -> &'static StaticCalendarMetadata {
    static META: OnceLock<StaticCalendarMetadata> = OnceLock::new();
    META.get_or_init(|| StaticCalendarMetadata {
        calendar_id: "CRYPTO_24_7".to_string(),
        timezone: "UTC".to_string(),
        source_rules_version: "crypto_24_7.v1".to_string(),
        coverage_start: None,
        coverage_end_inclusive: None,
        first_session: None,
        last_session: None,
        session_count: None,
        regular_duration_sec: 86_400,
        early_close_count: 0,
        sha256: None,
    })
}

fn materialize_window(entry: CompactSession) -> StaticSessionWindow {
    let date = NaiveDate::from_num_days_from_ce_opt(entry.date_ord)
        .expect("embedded date_ord must decode to NaiveDate");
    let open_utc = Utc
        .timestamp_opt(entry.open_utc_sec, 0)
        .single()
        .expect("embedded open_utc_sec must decode to UTC DateTime");
    let close_utc = open_utc + Duration::seconds(entry.duration_sec);
    StaticSessionWindow {
        session_label: date.format("%Y-%m-%d").to_string(),
        date,
        open_utc,
        close_utc,
        is_early_close: entry.is_early_close,
    }
}

fn crypto_window_for_date(date: NaiveDate) -> StaticSessionWindow {
    let open_naive = date
        .and_hms_opt(0, 0, 0)
        .expect("valid midnight for NaiveDate");
    let open_utc = Utc.from_utc_datetime(&open_naive);
    let close_utc = open_utc + Duration::days(1);
    StaticSessionWindow {
        session_label: date.format("%Y-%m-%d").to_string(),
        date,
        open_utc,
        close_utc,
        is_early_close: false,
    }
}

fn check_coverage(
    table: &LoadedStaticTable,
    date: NaiveDate,
) -> Result<(), StaticCalendarError> {
    if date < table.coverage_start || date > table.coverage_end_inclusive {
        return Err(StaticCalendarError::OutsideCoverage {
            calendar_id: table.metadata.calendar_id.clone(),
            requested: date,
            coverage_start: table.coverage_start,
            coverage_end: table.coverage_end_inclusive,
        });
    }
    Ok(())
}

/// Returns metadata and coverage bounds for a static exchange calendar.
pub fn static_calendar_metadata(id: StaticCalendarId) -> &'static StaticCalendarMetadata {
    match table_for(id) {
        Some(table) => &table.metadata,
        None => crypto_metadata(),
    }
}

/// Resolves a single calendar date to its exact UTC open/close session window,
/// or `Ok(None)` if `date` is a holiday or weekend within coverage.
///
/// Fails closed with `StaticCalendarError::OutsideCoverage` when `date` falls
/// outside the precompiled coverage window.
pub fn static_session_window(
    id: StaticCalendarId,
    date: NaiveDate,
) -> Result<Option<StaticSessionWindow>, StaticCalendarError> {
    let Some(table) = table_for(id) else {
        return Ok(Some(crypto_window_for_date(date)));
    };
    check_coverage(table, date)?;
    let target = date.num_days_from_ce();
    match table
        .sessions
        .binary_search_by_key(&target, |entry| entry.date_ord)
    {
        Ok(idx) => Ok(Some(materialize_window(table.sessions[idx]))),
        Err(_) => Ok(None),
    }
}

/// Returns `true` iff `date` is an official trading session inside coverage.
pub fn static_is_trading_day(
    id: StaticCalendarId,
    date: NaiveDate,
) -> Result<bool, StaticCalendarError> {
    Ok(static_session_window(id, date)?.is_some())
}

/// Resolves all official sessions with `start <= session_date <= end_inclusive`.
pub fn static_sessions_in_range(
    id: StaticCalendarId,
    start: NaiveDate,
    end_inclusive: NaiveDate,
) -> Result<Vec<StaticSessionWindow>, StaticCalendarError> {
    if start > end_inclusive {
        return Err(StaticCalendarError::InvalidDateRange {
            start,
            end: end_inclusive,
        });
    }
    let Some(table) = table_for(id) else {
        let mut windows = Vec::new();
        let mut cursor = start;
        while cursor <= end_inclusive {
            windows.push(crypto_window_for_date(cursor));
            match cursor.succ_opt() {
                Some(next) => cursor = next,
                None => break,
            }
        }
        return Ok(windows);
    };
    check_coverage(table, start)?;
    check_coverage(table, end_inclusive)?;

    let start_ord = start.num_days_from_ce();
    let end_ord = end_inclusive.num_days_from_ce();
    let first_idx = table
        .sessions
        .partition_point(|entry| entry.date_ord < start_ord);
    let mut windows = Vec::new();
    for &entry in &table.sessions[first_idx..] {
        if entry.date_ord > end_ord {
            break;
        }
        windows.push(materialize_window(entry));
    }
    Ok(windows)
}

/// Resolves the unique session containing `instant`.
///
/// - When `bar_close_inclusive == false` (bar-open convention): matches
///   `open_utc <= instant < close_utc`.
/// - When `bar_close_inclusive == true` (bar-close convention): matches
///   `open_utc < instant <= close_utc`.
pub fn static_session_for_utc_instant(
    id: StaticCalendarId,
    instant: DateTime<Utc>,
    bar_close_inclusive: bool,
) -> Result<Option<StaticSessionWindow>, StaticCalendarError> {
    let Some(table) = table_for(id) else {
        let mut date = instant.date_naive();
        if bar_close_inclusive {
            let midnight = Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).expect("midnight"));
            if instant == midnight {
                date = date.pred_opt().expect("valid previous date");
            }
        }
        return Ok(Some(crypto_window_for_date(date)));
    };

    let approx_date = instant.date_naive();
    check_coverage(table, approx_date)?;

    // Binary search by open_utc_sec; check the candidate and adjacent sessions
    // because UTC dates can straddle exchange local midnight (e.g., XHKG/XKRX).
    let instant_sec = instant.timestamp();
    let pos = table
        .sessions
        .partition_point(|entry| entry.open_utc_sec <= instant_sec);
    let start_idx = pos.saturating_sub(2);
    let end_idx = (pos + 2).min(table.sessions.len());

    for &entry in &table.sessions[start_idx..end_idx] {
        let window = materialize_window(entry);
        let inside = if bar_close_inclusive {
            window.open_utc < instant && instant <= window.close_utc
        } else {
            window.open_utc <= instant && instant < window.close_utc
        };
        if inside {
            return Ok(Some(window));
        }
    }
    Ok(None)
}

/// Verifies every embedded CSV table against the SHA-256 checksum recorded in
/// `data/static_calendars/manifest.json` (line-ending normalized to LF).
pub fn verify_embedded_calendar_checksums() -> Result<(), StaticCalendarError> {
    let manifest = parse_manifest();
    for (calendar_id, raw_csv) in [
        ("XNYS", XNYS_CSV),
        ("XKRX", XKRX_CSV),
        ("XHKG", XHKG_CSV),
    ] {
        let expected = manifest
            .calendars
            .get(calendar_id)
            .ok_or_else(|| StaticCalendarError::CorruptEmbeddedTable {
                calendar_id: calendar_id.to_string(),
                reason: "missing manifest entry".to_string(),
            })?;
        let normalized = raw_csv.replace("\r\n", "\n");
        let actual = format!("{:x}", Sha256::digest(normalized.as_bytes()));
        if actual != expected.sha256 {
            return Err(StaticCalendarError::CorruptEmbeddedTable {
                calendar_id: calendar_id.to_string(),
                reason: format!(
                    "sha256 mismatch: expected {}, got {actual}",
                    expected.sha256
                ),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ymd(y: i32, m: u32, d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, d).unwrap()
    }

    #[test]
    fn embedded_calendar_checksums_match_manifest() {
        verify_embedded_calendar_checksums().expect("embedded checksums must match manifest");
    }

    #[test]
    fn xnys_detects_early_close_holidays_and_dst_shift() {
        // 2024-07-03: US Independence Day eve early close (09:30..13:00 EDT = 13:30..17:00 UTC)
        let july3 = static_session_window(StaticCalendarId::Xnys, ymd(2024, 7, 3))
            .unwrap()
            .expect("2024-07-03 is a session");
        assert_eq!(july3.open_utc, Utc.with_ymd_and_hms(2024, 7, 3, 13, 30, 0).unwrap());
        assert_eq!(july3.close_utc, Utc.with_ymd_and_hms(2024, 7, 3, 17, 0, 0).unwrap());
        assert!(july3.is_early_close);

        // 2024-07-04: Independence Day holiday
        assert!(static_session_window(StaticCalendarId::Xnys, ymd(2024, 7, 4))
            .unwrap()
            .is_none());

        // Winter EST (2024-01-02): 09:30..16:00 EST = 14:30..21:00 UTC
        let jan2 = static_session_window(StaticCalendarId::Xnys, ymd(2024, 1, 2))
            .unwrap()
            .expect("2024-01-02 is a session");
        assert_eq!(jan2.open_utc, Utc.with_ymd_and_hms(2024, 1, 2, 14, 30, 0).unwrap());
        assert_eq!(jan2.close_utc, Utc.with_ymd_and_hms(2024, 1, 2, 21, 0, 0).unwrap());
        assert!(!jan2.is_early_close);
    }

    #[test]
    fn xkrx_and_xhkg_lookup_and_utc_instant_resolution() {
        // XKRX 2024-01-02: first trading day of 2024 opens 1 hour late (10:00 KST = 01:00 UTC)
        // or normal 09:00..15:30 KST = 00:00..06:30 UTC; verify session exists and UTC instant maps back.
        let xkrx = static_session_window(StaticCalendarId::Xkrx, ymd(2024, 1, 3))
            .unwrap()
            .expect("2024-01-03 XKRX session");
        assert_eq!(xkrx.session_label, "2024-01-03");
        let resolved_open = static_session_for_utc_instant(
            StaticCalendarId::Xkrx,
            xkrx.open_utc,
            false,
        )
        .unwrap()
        .expect("bar_open at open_utc resolves");
        assert_eq!(resolved_open.session_label, "2024-01-03");
        let resolved_close = static_session_for_utc_instant(
            StaticCalendarId::Xkrx,
            xkrx.close_utc,
            true,
        )
        .unwrap()
        .expect("bar_close at close_utc resolves");
        assert_eq!(resolved_close.session_label, "2024-01-03");
        assert!(static_session_for_utc_instant(
            StaticCalendarId::Xkrx,
            xkrx.close_utc,
            false,
        )
        .unwrap()
        .is_none());

        // XHKG 2024-01-02: regular HKEX session (09:30..16:00 HKT = 01:30..08:00 UTC)
        let xhkg = static_session_window(StaticCalendarId::Xhkg, ymd(2024, 1, 2))
            .unwrap()
            .expect("2024-01-02 XHKG session");
        assert_eq!(xhkg.open_utc, Utc.with_ymd_and_hms(2024, 1, 2, 1, 30, 0).unwrap());
        assert_eq!(xhkg.close_utc, Utc.with_ymd_and_hms(2024, 1, 2, 8, 0, 0).unwrap());
    }

    #[test]
    fn fails_closed_outside_coverage_and_supports_crypto_24_7() {
        let err = static_session_window(StaticCalendarId::Xnys, ymd(1985, 1, 2)).unwrap_err();
        assert!(matches!(err, StaticCalendarError::OutsideCoverage { .. }));

        let crypto = static_sessions_in_range(
            StaticCalendarId::Crypto247,
            ymd(2024, 7, 3),
            ymd(2024, 7, 5),
        )
        .unwrap();
        assert_eq!(crypto.len(), 3);
        assert_eq!(crypto[1].session_label, "2024-07-04");
        assert_eq!(
            crypto[1].close_utc - crypto[1].open_utc,
            Duration::hours(24)
        );
    }
}
