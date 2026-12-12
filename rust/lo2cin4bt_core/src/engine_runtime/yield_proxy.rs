//! ACT/360 synthetic quote. Only the account engine may turn a quote into
//! holdings or fees. Missing rates do not imply a zero rate.
use chrono::NaiveDate;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Point {
    pub session: NaiveDate,
    pub open: f64,
    pub close: f64,
    pub days: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct Rate<'a> {
    pub row_id: &'a str,
    pub observed_ns: i64,
    pub eligible_ns: i64,
    pub sample_cutoff_ns: i64,
    pub percent: f64,
}

impl Point {
    /// Require one consecutive opening observation from the shared as-of clock.
    /// A holiday changes the number of accrual days, never the rate lag.
    pub fn advance(
        self,
        rate: &crate::market_data_kernel::vintage::DailySelection,
    ) -> Result<Self, String> {
        use crate::market_data_kernel::vintage::Phase;
        use crate::static_exchange_calendars::static_sessions_in_range;
        let session = NaiveDate::parse_from_str(&rate.decision_session, "%Y-%m-%d")
            .map_err(|e| e.to_string())?;
        if rate.phase != Phase::Open || rate.series_id.trim().is_empty() || session <= self.session
        {
            return Err("expected a later official opening".into());
        }
        let sessions = static_sessions_in_range(rate.calendar, self.session, session)
            .map_err(|e| e.to_string())?;
        let [first, next] = sessions.as_slice() else {
            return Err("nonconsecutive proxy sessions".into());
        };
        if first.date != self.session
            || next.date != session
            || next.open_utc.timestamp_nanos_opt() != Some(rate.decision_ns)
        {
            return Err("proxy session clock differs".into());
        }
        let sample = NaiveDate::parse_from_str(&rate.sample_session, "%Y-%m-%d")
            .map_err(|e| e.to_string())?;
        let range =
            static_sessions_in_range(rate.calendar, sample, session).map_err(|e| e.to_string())?;
        if range.len().checked_sub(1) != Some(rate.research_delay_sessions)
            || range.first().is_none_or(|s| {
                s.date != sample || s.open_utc.timestamp_nanos_opt() != Some(rate.sample_ns)
            })
        {
            return Err("proxy sample or delay differs from official session grid".into());
        }
        let hit = &rate.selection;
        self.next(
            session,
            rate.decision_ns,
            Rate {
                row_id: &hit.source_row_id,
                observed_ns: hit.observed_ns,
                eligible_ns: hit.eligible_ns,
                sample_cutoff_ns: rate.sample_ns,
                percent: hit.value,
            },
        )
    }

    pub fn start(session: NaiveDate, level: f64) -> Result<Self, String> {
        if !level.is_finite() || level <= 0.0 {
            return Err("invalid initial proxy price".into());
        }
        Ok(Self {
            session,
            open: level,
            close: level,
            days: 0,
        })
    }

    /// Supply consecutive official sessions. The sample cutoff is resolved by
    /// the shared session clock before the observation enters this function.
    pub fn next(self, session: NaiveDate, open_ns: i64, rate: Rate<'_>) -> Result<Self, String> {
        if rate.row_id.trim().is_empty()
            || rate.eligible_ns < rate.observed_ns
            || rate.eligible_ns > rate.sample_cutoff_ns
            || rate.sample_cutoff_ns > open_ns
        {
            return Err("missing or unavailable proxy observation".into());
        }
        let days = (session - self.session).num_days();
        if days <= 0 || !rate.percent.is_finite() || self.open != self.close || self.close <= 0.0 {
            return Err("invalid proxy interval or rate".into());
        }
        let price = self.close * (1.0 + rate.percent * days as f64 / 36_000.0);
        if price <= 0.0 || !price.is_finite() {
            return Err("invalid accrued proxy price".into());
        }
        Ok(Self {
            session,
            open: price,
            close: price,
            days,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn day(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }
    fn rate() -> Rate<'static> {
        Rate {
            row_id: "r",
            observed_ns: 1,
            eligible_ns: 2,
            sample_cutoff_ns: 2,
            percent: 3.6,
        }
    }
    #[test]
    fn delayed_open_requires_consecutive_sessions() {
        use crate::market_data_kernel::vintage::{
            DailyWindow, Ledger, Phase, Publication, SessionClock, Vintage,
        };
        use crate::static_exchange_calendars::StaticCalendarId;
        let mut ledger = Ledger::new("bill", 0).unwrap();
        ledger
            .insert(Vintage {
                series_id: "bill".into(),
                source_row_id: "r1".into(),
                observed_at: "2023-12-28T14:00:00Z".into(),
                first_seen_at: "2023-12-28T14:30:00Z".into(),
                publication: Publication::FirstSeen,
                value: 3.6,
            })
            .unwrap();
        let clock = SessionClock::new(
            StaticCalendarId::Xnys,
            "America/New_York",
            "2023-12-28",
            "2024-01-03",
            Phase::Open,
            2,
        )
        .unwrap();
        let window = ledger
            .session_window(&clock, "2024-01-03", 2, 7 * 86_400_000_000_000)
            .unwrap();
        let DailyWindow::Ready(rows) = window else {
            panic!("missing daily rates")
        };
        assert_eq!(rows[0].sample_session, "2023-12-28");
        let start = Point::start(day("2023-12-29"), 1.0).unwrap();
        assert!(start.advance(&rows[1]).is_err());
        let next = start.advance(&rows[0]).unwrap();
        assert_eq!(next.close, 1.0004);
        assert_eq!(next.advance(&rows[1]).unwrap().days, 1);
    }

    #[test]
    fn inception_and_long_weekend() {
        let start = Point::start(day("2023-12-29"), 1.0).unwrap();
        assert_eq!((start.open, start.close, start.days), (1.0, 1.0, 0));
        let next = start.next(day("2024-01-02"), 3, rate()).unwrap();
        assert_eq!(next.days, 4);
        assert_eq!(next.open, 1.0004);
        assert_eq!(next.open, next.close);
        let later = next.next(day("2024-01-03"), 4, rate()).unwrap();
        assert_eq!(later.close, 1.0004 * 1.0001);
        assert!(later.next(later.session, 5, rate()).is_err());
    }
    #[test]
    fn availability_and_units() {
        let start = Point::start(day("2024-02-28"), 100.0).unwrap();
        let date = day("2024-03-01");
        assert_eq!(start.next(date, 3, rate()).unwrap().days, 2);
        for bad in [
            Rate {
                eligible_ns: 3,
                ..rate()
            },
            Rate {
                sample_cutoff_ns: 4,
                ..rate()
            },
            Rate {
                row_id: "",
                ..rate()
            },
            Rate {
                percent: f64::NAN,
                ..rate()
            },
            Rate {
                percent: -18000.0,
                ..rate()
            },
        ] {
            assert!(start.next(date, 3, bad).is_err());
        }
        assert!(
            start
                .next(
                    date,
                    3,
                    Rate {
                        percent: -0.1,
                        ..rate()
                    }
                )
                .unwrap()
                .close
                < 100.0
        );
    }
}
