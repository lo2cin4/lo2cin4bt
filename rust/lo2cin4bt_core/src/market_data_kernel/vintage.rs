//! One immutable observation period per UTC observation instant, one ledger per
//! series. A later revision must supply a new source row ID. Callers authenticate
//! publication evidence and checkpoint bytes against their source manifests.
use super::reference_is_fresh;
use chrono::DateTime;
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
        let mut selected = Vec::new();
        for revisions in self.periods.range(..=decision).rev().map(|(_, v)| v) {
            if let Some((_, row)) = revisions
                .range(..=(decision, Reverse(String::new())))
                .next_back()
            {
                selected.push(row.clone());
                if selected.len() == periods {
                    break;
                }
            }
        }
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
}
