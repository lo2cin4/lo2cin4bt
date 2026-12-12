//! One immutable observation period per UTC observation instant, one ledger per
//! series. A later revision must supply a new source row ID. Callers authenticate
//! publication evidence and checkpoint bytes against their source manifests.
use super::reference_is_fresh;
use crate::static_exchange_calendars::{
    static_calendar_metadata, static_sessions_in_range, StaticCalendarId,
};
use chrono::{DateTime, NaiveDate};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::BTreeMap;

const SCHEMA: &str = "vintage-ledger.v1";

/// Unverified publication estimates must use FirstSeen. A verified release
/// requires a source evidence identifier, not an assumed processing delay.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "basis", rename_all = "snake_case", deny_unknown_fields)]
pub enum Publication {
    FirstSeen,
    Verified {
        published_at: String,
        evidence_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Vintage {
    pub series_id: String,
    pub source_row_id: String,
    pub observed_at: String,
    pub first_seen_at: String,
    pub publication: Publication,
    pub value: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Selection {
    pub source_row_id: String,
    pub observed_ns: i64,
    pub first_seen_ns: i64,
    pub publication: Publication,
    pub available_ns: i64,
    pub research_latency_ns: i64,
    pub eligible_ns: i64,
    pub value: f64,
}

#[derive(Debug, PartialEq)]
pub enum Window {
    Ready(Vec<Selection>),
    Warmup { available: usize },
    Stale { latest_available_ns: i64 },
}

// Match the kernel's binary ascending source_row_id tie break. Reverse makes
// the smallest ID win when scanning backwards from the decision time.
type Revisions = BTreeMap<(i64, Reverse<String>), Selection>;

pub struct Ledger {
    series_id: String,
    research_latency_ns: i64,
    rows: BTreeMap<String, Vintage>,
    periods: BTreeMap<i64, Revisions>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    schema: String,
    series_id: String,
    research_latency_ns: i64,
    rows: Vec<Vintage>,
}

/// Require an explicit UTC offset. Reject unknown offsets, leap seconds and
/// precision beyond nanoseconds instead of lossily rounding to an earlier time.
pub fn timestamp_ns(text: &str) -> Result<i64, String> {
    if text.ends_with("-00:00")
        || text
            .split_once('.')
            .is_some_and(|(_, digits)| digits.bytes().take_while(u8::is_ascii_digit).count() > 9)
    {
        return Err(format!("invalid offset or timestamp precision: {text}"));
    }
    let dt = DateTime::parse_from_rfc3339(text)
        .map_err(|e| format!("invalid RFC3339 timestamp: {e}"))?;
    if dt.timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err("leap seconds unsupported".into());
    }
    dt.timestamp_nanos_opt()
        .ok_or_else(|| "timestamp outside nanosecond range".into())
}

impl Ledger {
    pub fn new(series_id: &str, research_latency_ns: i64) -> Result<Self, String> {
        if series_id.trim().is_empty() || research_latency_ns < 0 {
            return Err("missing series or negative research latency".into());
        }
        Ok(Self {
            series_id: series_id.to_owned(),
            research_latency_ns,
            rows: BTreeMap::new(),
            periods: BTreeMap::new(),
        })
    }

    pub fn insert(&mut self, row: Vintage) -> Result<(), String> {
        if row.series_id != self.series_id
            || row.source_row_id.trim().is_empty()
            || self.rows.contains_key(&row.source_row_id)
            || !row.value.is_finite()
        {
            return Err("invalid series, duplicate or missing row ID, or nonfinite value".into());
        }
        let observed_ns = timestamp_ns(&row.observed_at)?;
        let first_seen_ns = timestamp_ns(&row.first_seen_at)?;
        let available_ns = match &row.publication {
            Publication::FirstSeen => first_seen_ns,
            Publication::Verified {
                published_at,
                evidence_id,
            } => {
                if evidence_id.trim().is_empty() {
                    return Err("missing release evidence".into());
                }
                timestamp_ns(published_at)?
            }
        };
        if observed_ns > available_ns || available_ns > first_seen_ns {
            return Err("expected observed_at <= available_at <= first_seen_at".into());
        }
        let eligible_ns = available_ns
            .checked_add(self.research_latency_ns)
            .ok_or("research latency overflows clock")?;
        let selection = Selection {
            source_row_id: row.source_row_id.clone(),
            observed_ns,
            first_seen_ns,
            publication: row.publication.clone(),
            available_ns,
            research_latency_ns: self.research_latency_ns,
            eligible_ns,
            value: row.value,
        };
        self.periods
            .entry(observed_ns)
            .or_default()
            .insert((eligible_ns, Reverse(row.source_row_id.clone())), selection);
        self.rows.insert(row.source_row_id.clone(), row);
        Ok(())
    }

    /// Return the last N distinct visible observations in chronological order.
    /// Freshness applies to the latest observation's real availability. Historical
    /// warmup rows need not themselves be fresh at the current decision.
    pub fn window(
        &self,
        decision_at: &str,
        periods: usize,
        max_age_ns: i64,
    ) -> Result<Window, String> {
        let decision = timestamp_ns(decision_at)?;
        if periods == 0 || max_age_ns < 0 {
            return Err("invalid window or maximum age".into());
        }
        let mut selected: Vec<_> = self.visible_at(decision).take(periods).cloned().collect();
        if selected.len() < periods {
            return Ok(Window::Warmup {
                available: selected.len(),
            });
        }
        let latest_available_ns = selected[0].available_ns;
        if !reference_is_fresh(decision, latest_available_ns, max_age_ns)? {
            return Ok(Window::Stale {
                latest_available_ns,
            });
        }
        selected.reverse();
        Ok(Window::Ready(selected))
    }

    /// Persist only input evidence. Rebuild eligibility and tie indexes on restore.
    pub fn checkpoint(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&Checkpoint {
            schema: SCHEMA.into(),
            series_id: self.series_id.clone(),
            research_latency_ns: self.research_latency_ns,
            rows: self.rows.values().cloned().collect(),
        })
        .map_err(|e| e.to_string())
    }

    pub fn restore(bytes: &[u8]) -> Result<Self, String> {
        let state: Checkpoint = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if state.schema != SCHEMA {
            return Err("unknown vintage checkpoint schema".into());
        }
        let mut book = Self::new(&state.series_id, state.research_latency_ns)?;
        for row in state.rows {
            book.insert(row)?;
        }
        Ok(book)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Open,
    Close,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClockSpec {
    schema: String,
    calendar: StaticCalendarId,
    timezone: String,
    start: String,
    end: String,
    phase: Phase,
    research_delay_sessions: usize,
    rules_version: String,
    calendar_sha256: Option<String>,
}

/// Shared destination grid. Supply a range including all warmup and delay
/// sessions. Rebuild from the engine's official calendar on restart.
pub struct SessionClock {
    spec: ClockSpec,
    points: Vec<(String, i64)>,
}

impl SessionClock {
    pub fn new(
        calendar: StaticCalendarId,
        timezone: &str,
        start: &str,
        end: &str,
        phase: Phase,
        research_delay_sessions: usize,
    ) -> Result<Self, String> {
        if timezone != calendar.timezone() {
            return Err("timezone conflicts with destination calendar".into());
        }
        let date = |label: &str| {
            let parsed = NaiveDate::parse_from_str(label, "%Y-%m-%d").map_err(|e| e.to_string())?;
            if label != parsed.to_string()
                || parsed
                    .and_hms_opt(0, 0, 0)
                    .and_then(|t| t.and_utc().timestamp_nanos_opt())
                    .is_none()
            {
                return Err("expected canonical nanosecond-range session date".to_string());
            }
            Ok(parsed)
        };
        let sessions = static_sessions_in_range(calendar, date(start)?, date(end)?)
            .map_err(|e| e.to_string())?;
        if sessions.is_empty() {
            return Err("no sessions in requested date range".into());
        }
        let mut points = Vec::with_capacity(sessions.len());
        for session in sessions {
            let instant = match phase {
                Phase::Open => session.open_utc,
                Phase::Close => session.close_utc,
            };
            points.push((
                session.session_label,
                instant
                    .timestamp_nanos_opt()
                    .ok_or("session clock overflow")?,
            ));
        }
        let metadata = static_calendar_metadata(calendar);
        let spec = ClockSpec {
            schema: "vintage-session-clock.v1".into(),
            calendar,
            timezone: timezone.into(),
            start: start.into(),
            end: end.into(),
            phase,
            research_delay_sessions,
            rules_version: metadata.source_rules_version.clone(),
            calendar_sha256: metadata.sha256.clone(),
        };
        Ok(Self { spec, points })
    }

    pub fn checkpoint(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&self.spec).map_err(|e| e.to_string())
    }

    pub fn restore(bytes: &[u8]) -> Result<Self, String> {
        let spec: ClockSpec = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        let clock = Self::new(
            spec.calendar,
            &spec.timezone,
            &spec.start,
            &spec.end,
            spec.phase,
            spec.research_delay_sessions,
        )?;
        if spec.schema != clock.spec.schema
            || spec.rules_version != clock.spec.rules_version
            || spec.calendar_sha256 != clock.spec.calendar_sha256
        {
            return Err("session clock contract or calendar changed".into());
        }
        Ok(clock)
    }
}

#[derive(Debug, PartialEq, Serialize)]
pub struct DailySelection {
    pub series_id: String,
    pub calendar: StaticCalendarId,
    pub phase: Phase,
    pub decision_session: String,
    pub decision_ns: i64,
    pub sample_session: String,
    pub sample_ns: i64,
    pub research_delay_sessions: usize,
    pub selection: Selection,
}

#[derive(Debug, PartialEq)]
pub enum DailyWindow {
    Ready(Vec<DailySelection>),
    Warmup {
        available: usize,
    },
    Stale {
        decision_ns: i64,
        latest_available_ns: i64,
    },
}

impl Ledger {
    /// Sample each destination session independently, then shift that series
    /// by N official sessions. A revision released after a historical sample
    /// never changes it. Unlike window(), repeated observations count here.
    pub fn session_window(
        &self,
        clock: &SessionClock,
        decision_session: &str,
        periods: usize,
        max_age_ns: i64,
    ) -> Result<DailyWindow, String> {
        if periods == 0 || max_age_ns < 0 {
            return Err("invalid daily window or maximum age".into());
        }
        let index = clock
            .points
            .binary_search_by(|(label, _)| label.as_str().cmp(decision_session))
            .map_err(|_| "decision must be an official session within the clock range")?;
        let delay = clock.spec.research_delay_sessions;
        let mut days = Vec::new();
        for i in (delay..=index).rev().take(periods) {
            let (decision_label, decision_ns) = &clock.points[i];
            let (sample_label, sample_ns) = &clock.points[i - delay];
            let Some(hit) = self.visible_at(*sample_ns).next() else {
                break;
            };
            if !reference_is_fresh(*decision_ns, hit.available_ns, max_age_ns)? {
                return Ok(DailyWindow::Stale {
                    decision_ns: *decision_ns,
                    latest_available_ns: hit.available_ns,
                });
            }
            days.push(DailySelection {
                series_id: self.series_id.clone(),
                calendar: clock.spec.calendar,
                phase: clock.spec.phase,
                decision_session: decision_label.clone(),
                decision_ns: *decision_ns,
                sample_session: sample_label.clone(),
                sample_ns: *sample_ns,
                research_delay_sessions: delay,
                selection: hit.clone(),
            });
        }
        if days.len() < periods {
            return Ok(DailyWindow::Warmup {
                available: days.len(),
            });
        }
        days.reverse();
        Ok(DailyWindow::Ready(days))
    }

    fn visible_at(&self, cutoff: i64) -> impl Iterator<Item = &Selection> {
        self.periods
            .range(..=cutoff)
            .rev()
            .filter_map(move |(_, revisions)| {
                revisions
                    .range(..=(cutoff, Reverse(String::new())))
                    .next_back()
                    .map(|(_, row)| row)
            })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    const OPEN: &str = "2026-01-02T09:30:00-05:00";
    const NOW: &str = "2026-01-02T14:30:00Z";
    const LATER: &str = "2026-01-02T14:30:00.000000001Z";

    fn row(id: &str, seen: &str, value: f64) -> Vintage {
        Vintage {
            series_id: "rate".into(),
            source_row_id: id.into(),
            observed_at: "2026-01-01T00:00:00Z".into(),
            first_seen_at: seen.into(),
            publication: Publication::FirstSeen,
            value,
        }
    }

    fn ledger(delay: i64) -> Ledger {
        Ledger::new("rate", delay).unwrap()
    }

    fn values(book: &Ledger, at: &str, n: usize) -> Vec<Selection> {
        let Window::Ready(rows) = book.window(at, n, i64::MAX).unwrap() else {
            panic!("expected ready window")
        };
        rows
    }

    #[test]
    fn first_seen_and_verified_publication_have_distinct_clocks() {
        let mut book = ledger(0);
        let mut item = row("a", LATER, 2.0);
        book.insert(item.clone()).unwrap();
        assert_eq!(
            book.window(OPEN, 1, 0).unwrap(),
            Window::Warmup { available: 0 }
        );
        assert_eq!(values(&book, LATER, 1)[0].value, 2.0);
        item.source_row_id = "b".into();
        item.publication = Publication::Verified {
            published_at: NOW.into(),
            evidence_id: "release-1".into(),
        };
        book.insert(item).unwrap();
        let hit = &values(&book, OPEN, 1)[0];
        assert_eq!(hit.source_row_id, "b");
        assert_eq!(hit.available_ns, timestamp_ns(OPEN).unwrap());
        assert_eq!(hit.first_seen_ns, hit.available_ns + 1);
    }

    #[test]
    fn revisions_are_point_in_time_and_future_input_preserves_prefix() {
        let mut book = ledger(0);
        book.insert(row("old", OPEN, 1.0)).unwrap();
        let mut second = row("new-period", NOW, 2.0);
        second.observed_at = "2026-01-02T00:00:00Z".into();
        book.insert(second).unwrap();
        let prefix = values(&book, NOW, 2);
        book.insert(row("revision", LATER, 3.0)).unwrap();
        assert_eq!(values(&book, NOW, 2), prefix);
        assert_eq!(prefix[0].value, 1.0);
        assert_eq!(
            values(&book, LATER, 2)
                .iter()
                .map(|x| x.value)
                .collect::<Vec<_>>(),
            [3.0, 2.0]
        );
        assert_eq!(values(&book, LATER, 1)[0].value, 2.0);
    }

    #[test]
    fn research_delay_does_not_replace_actual_availability_or_freshness() {
        let mut book = ledger(1);
        book.insert(row("a", NOW, 1.0)).unwrap();
        assert_eq!(
            book.window(NOW, 1, 10).unwrap(),
            Window::Warmup { available: 0 }
        );
        let hit = &values(&book, LATER, 1)[0];
        assert_eq!(hit.eligible_ns, hit.available_ns + 1);
        assert_eq!(
            book.window(LATER, 1, 0).unwrap(),
            Window::Stale {
                latest_available_ns: hit.available_ns
            }
        );
        assert!(matches!(
            book.window(LATER, 1, 1).unwrap(),
            Window::Ready(_)
        ));
        assert_eq!(
            book.window(LATER, 2, 1).unwrap(),
            Window::Warmup { available: 1 }
        );
    }

    #[test]
    fn restart_and_ties_are_independent_of_ingestion_order() {
        let a = row("a", NOW, 1.0);
        let b = row("b", OPEN, 2.0);
        let mut first = ledger(0);
        first.insert(b.clone()).unwrap();
        let mut resumed = Ledger::restore(&first.checkpoint().unwrap()).unwrap();
        resumed.insert(a.clone()).unwrap();
        let mut second = ledger(0);
        second.insert(a.clone()).unwrap();
        second.insert(b).unwrap();
        assert_eq!(values(&resumed, NOW, 1)[0].source_row_id, "a");
        assert_eq!(resumed.checkpoint().unwrap(), second.checkpoint().unwrap());
        assert!(resumed.insert(a).is_err());
        assert_eq!(resumed.checkpoint().unwrap(), second.checkpoint().unwrap());
    }

    #[test]
    fn invalid_sources_and_corrupt_checkpoints_fail_closed() {
        let mut book = ledger(0);
        assert!(Ledger::new("rate", -1).is_err());
        assert!(book.window(NOW, 0, 0).is_err());
        assert!(book.window(NOW, 1, -1).is_err());
        for bad in [
            "2026-01-02T14:30:00",
            "2026-02-30T14:30:00Z",
            "2026-01-01T00:00:00-00:00",
            "2026-01-02T14:30:00.0000000001Z",
            "9999-01-01T00:00:00Z",
        ] {
            assert!(book.insert(row("bad", bad, 1.0)).is_err(), "{bad}");
            assert!(book.window(bad, 1, 0).is_err());
        }
        assert!(book.insert(row("n", NOW, f64::NAN)).is_err());
        assert!(book.insert(row("f", NOW, f64::INFINITY)).is_err());
        let mut item = row("a", NOW, 1.0);
        item.series_id = "wrong".into();
        assert!(book.insert(item).is_err());
        let mut item = row("a", NOW, 1.0);
        item.publication = Publication::Verified {
            published_at: LATER.into(),
            evidence_id: "release".into(),
        };
        assert!(book.insert(item).is_err());
        assert!(ledger(i64::MAX).insert(row("x", NOW, 1.0)).is_err());
        book.insert(row("a", NOW, 1.0)).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&book.checkpoint().unwrap()).unwrap();
        for (field, bad) in [
            ("schema", serde_json::json!("v0")),
            ("research_latency_ns", serde_json::json!(-1)),
            (
                "rows",
                serde_json::json!([saved["rows"][0], saved["rows"][0]]),
            ),
        ] {
            let mut corrupt = saved.clone();
            corrupt[field] = bad;
            assert!(Ledger::restore(&serde_json::to_vec(&corrupt).unwrap()).is_err());
        }
    }

    #[test]
    fn checkpoint_preserves_pending_revision_and_release_evidence() {
        let mut book = ledger(1);
        book.insert(row("base", "2026-01-02T14:29:59Z", 1.0))
            .unwrap();
        let mut next = row("update", LATER, 2.0);
        next.publication = Publication::Verified {
            published_at: NOW.into(),
            evidence_id: "release-2".into(),
        };
        book.insert(next).unwrap();
        let restored = Ledger::restore(&book.checkpoint().unwrap()).unwrap();
        for (at, expected) in [(OPEN, 1.0), (LATER, 2.0)] {
            let hit = values(&restored, at, 1);
            assert_eq!(hit, values(&book, at, 1));
            assert_eq!(hit[0].value, expected);
        }
        assert!(matches!(&values(&restored,LATER,1)[0].publication,
            Publication::Verified {evidence_id,..} if evidence_id=="release-2"));
    }

    #[test]
    fn no_release_before_observation_or_without_evidence() {
        let mut book = ledger(0);
        for (published_at, evidence_id) in [("2025-12-31T23:59:59Z", "source"), (OPEN, " ")] {
            let mut item = row("a", NOW, 1.0);
            item.publication = Publication::Verified {
                published_at: published_at.into(),
                evidence_id: evidence_id.into(),
            };
            assert!(book.insert(item).is_err());
        }
        assert_eq!(
            book.window(NOW, 1, 1).unwrap(),
            Window::Warmup { available: 0 }
        );
    }

    fn ny(delay: usize) -> SessionClock {
        SessionClock::new(
            StaticCalendarId::Xnys,
            "America/New_York",
            "2026-03-06",
            "2026-03-11",
            Phase::Open,
            delay,
        )
        .unwrap()
    }

    #[test]
    fn daily_asof_across_dst_weekend_and_restart() {
        let clock = ny(2);
        let mut book = ledger(0);
        let friday = "2026-03-06T09:30:00-05:00";
        book.insert(row("fri", friday, 1.0)).unwrap();
        assert_eq!(
            book.session_window(&clock, "2026-03-09", 1, i64::MAX)
                .unwrap(),
            DailyWindow::Warmup { available: 0 }
        );
        let before = book
            .session_window(&clock, "2026-03-10", 1, i64::MAX)
            .unwrap();
        book.insert(row("rev", "2026-03-06T14:30:00.000000001Z", 2.0))
            .unwrap();
        assert_eq!(
            before,
            book.session_window(&clock, "2026-03-10", 1, i64::MAX)
                .unwrap()
        );
        let resumed = Ledger::restore(&book.checkpoint().unwrap()).unwrap();
        let restored = SessionClock::restore(&clock.checkpoint().unwrap()).unwrap();
        let result = resumed
            .session_window(&restored, "2026-03-11", 2, i64::MAX)
            .unwrap();
        assert_eq!(
            result,
            book.session_window(&clock, "2026-03-11", 2, i64::MAX)
                .unwrap()
        );
        let DailyWindow::Ready(days) = result else {
            panic!()
        };
        assert_eq!(days[0].sample_ns, timestamp_ns(friday).unwrap());
        assert_eq!(
            days[0].decision_ns,
            timestamp_ns("2026-03-10T09:30:00-04:00").unwrap()
        );
        assert_eq!(days[0].research_delay_sessions, 2);
        assert_eq!(days[0].selection.value, 1.0);
        assert_eq!(days[1].selection.value, 2.0);
        assert_eq!(
            days[1].sample_ns,
            timestamp_ns("2026-03-09T13:30:00Z").unwrap()
        );
        assert!(matches!(
            book.session_window(&clock, "2026-03-10", 1, 86_400_000_000_000)
                .unwrap(),
            DailyWindow::Stale { .. }
        ));
    }

    #[test]
    fn independent_sources_share_official_cutoffs_without_future_data() {
        let clock = ny(0);
        let mut book = ledger(0);
        book.insert(row("early", "2026-03-06T22:30:00+08:00", 3.0))
            .unwrap();
        let mut other = Ledger::new("other", 0).unwrap();
        let mut late = row("late", "2026-03-06T14:30:00.000000001Z", 4.0);
        late.series_id = "other".into();
        other.insert(late).unwrap();
        assert_eq!(
            other
                .session_window(&clock, "2026-03-06", 1, i64::MAX)
                .unwrap(),
            DailyWindow::Warmup { available: 0 }
        );
        assert_eq!(
            other
                .session_window(&clock, "2026-03-09", 2, i64::MAX)
                .unwrap(),
            DailyWindow::Warmup { available: 1 }
        );
        let DailyWindow::Ready(days) = book
            .session_window(&clock, "2026-03-09", 2, i64::MAX)
            .unwrap()
        else {
            panic!()
        };
        let DailyWindow::Ready(second) = other
            .session_window(&clock, "2026-03-09", 1, i64::MAX)
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(days[1].decision_ns, second[0].decision_ns);
        assert_eq!(days[0].selection, days[1].selection);
        assert_eq!(second[0].selection.value, 4.0);
    }

    #[test]
    fn early_close_holiday_wrong_zone_and_tampered_clock() {
        let clock = SessionClock::new(
            StaticCalendarId::Xnys,
            "America/New_York",
            "2026-11-25",
            "2026-11-30",
            Phase::Close,
            1,
        )
        .unwrap();
        let mut book = ledger(0);
        book.insert(row("release", "2026-11-27T18:00:00Z", 4.0))
            .unwrap();
        book.insert(row("after", "2026-11-27T18:00:00.000000001Z", 5.0))
            .unwrap();
        let DailyWindow::Ready(days) = book
            .session_window(&clock, "2026-11-30", 1, i64::MAX)
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(days[0].selection.value, 4.0);
        for day in ["2026-11-26", "2026-11-28", "2026-11-31", "2026-12-01"] {
            assert!(book.session_window(&clock, day, 1, 0).is_err());
        }
        assert!(SessionClock::new(
            StaticCalendarId::Xnys,
            "UTC",
            "2026-01-02",
            "2026-02-03",
            Phase::Open,
            1
        )
        .is_err());
        assert!(SessionClock::new(
            StaticCalendarId::Xnys,
            "America/New_York",
            "1989-12-29",
            "1990-01-04",
            Phase::Open,
            1
        )
        .is_err());
        let mut saved: serde_json::Value =
            serde_json::from_slice(&clock.checkpoint().unwrap()).unwrap();
        saved["rules_version"] = serde_json::json!("changed");
        assert!(SessionClock::restore(&serde_json::to_vec(&saved).unwrap()).is_err());
    }
}
