use super::PitError;
use crate::exchange_calendar::parse_strict_iso_date;
use chrono::{DateTime, Days, NaiveDate, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeriesKey {
    pub series_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entity_id: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct PitRow {
    pub obs_date: NaiveDate,
    pub released_at: Option<i64>,
    pub first_seen_at: Option<i64>,
    pub available_at: Option<i64>,
    /// Optional source assertion, never an authority for visibility.
    pub visible_ts: Option<i64>,
    pub is_final: bool,
    pub revision_seq: u64,
    pub value: Option<f64>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PitReadOptions {
    /// Model publication only for explicit backfills without a release clock.
    pub backfill_lag_days: Option<u32>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BackfillAudit {
    pub backfill_lag_days: u32,
    /// Distinct final source rows admitted by the last decision, before carry.
    pub backfill_lag_rows: usize,
}

#[derive(Debug, Default)]
pub struct PitDataset {
    pub(super) source_sha256: String,
    pub(super) series: BTreeMap<SeriesKey, Vec<PitRow>>,
    options: PitReadOptions,
    // Indexed separately to preserve raw source clocks and strict PitRow semantics.
    modeled: BTreeMap<SeriesKey, BTreeMap<usize, i64>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PitManifest {
    pub schema_version: PitVersion,
    pub source_sha256: String,
    pub series: BTreeMap<String, SeriesPolicy>,
}

#[derive(Debug, Deserialize)]
pub enum PitVersion {
    #[serde(rename = "pit_data.v1")]
    V1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeriesPolicy {
    /// Maximum age in UTC calendar days. Zero allows same-day use only.
    pub ffill_limit: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lag_days: Option<u32>,
    pub allow_zero_streak: bool,
    pub breakpoints: Vec<Breakpoint>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Breakpoint {
    #[serde(deserialize_with = "date", serialize_with = "write_date")]
    pub start: NaiveDate,
    #[serde(deserialize_with = "date", serialize_with = "write_date")]
    pub end: NaiveDate,
    pub action: BreakAction,
}

fn write_date<S: Serializer>(date: &NaiveDate, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(date)
}

fn date<'de, D: Deserializer<'de>>(d: D) -> Result<NaiveDate, D::Error> {
    parse_strict_iso_date(&String::deserialize(d)?).map_err(serde::de::Error::custom)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BreakAction {
    Flag,
    Cut,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AlignedPoint {
    pub decision_ts: i64,
    pub obs_date: Option<NaiveDate>,
    pub revision_seq: Option<u64>,
    pub visible_ts: Option<i64>,
    /// Latest time required to select this vintage, including withdrawals
    /// of later periods. Carry age still uses the source's visible_ts.
    pub selection_ts: Option<i64>,
    pub value: Option<f64>,
    pub days_since_last_update: Option<u32>,
    /// True when the cleaned value is unavailable, including expired carry.
    pub is_missing: bool,
    pub is_stale: bool,
    pub is_filled: bool,
    pub is_zero_anomaly: bool,
    pub is_breakpoint: bool,
}

impl PitRow {
    pub fn visibility(&self, lag_days: Option<u32>) -> Result<i64, PitError> {
        if lag_days == Some(0) {
            return Err(PitError::Invalid("lag_days must be positive"));
        }
        // Without a verified release, a declared conservative lag is a floor.
        // It cannot move a later receipt or processing timestamp earlier.
        let mut release = self.released_at;
        if let (None, Some(days)) = (release, lag_days) {
            release = Some(
                self.obs_date
                    .checked_add_days(Days::new(days.into()))
                    .and_then(|d| d.and_hms_opt(0, 0, 0))
                    .and_then(|dt| dt.and_utc().timestamp_nanos_opt())
                    .ok_or(PitError::Invalid("lag_days outside timestamp range"))?,
            );
        }
        let visible = release.max(self.first_seen_at).ok_or(PitError::Invalid(
            "missing release, receipt and explicit lag",
        ))?;
        let visible = self.available_at.map_or(visible, |ts| ts.max(visible));
        if self.visible_ts.is_some_and(|source| source != visible) {
            return Err(PitError::Invalid("visible_ts disagrees with source clocks"));
        }
        Ok(visible)
    }
}

impl PitDataset {
    pub(super) fn new(options: PitReadOptions) -> Self {
        Self {
            options,
            ..Self::default()
        }
    }

    pub(super) fn push(
        &mut self,
        key: SeriesKey,
        row: PitRow,
        backfill: bool,
    ) -> Result<(), PitError> {
        if let (true, None, Some(days)) =
            (backfill, row.released_at, self.options.backfill_lag_days)
        {
            let ts = row
                .obs_date
                .checked_add_days(Days::new(days.into()))
                .and_then(|d| d.and_hms_nano_opt(23, 59, 59, 999_999_999))
                .and_then(|dt| dt.and_utc().timestamp_nanos_opt())
                .ok_or(PitError::Invalid("backfill lag outside timestamp range"))?;
            let index = self.series.get(&key).map_or(0, Vec::len);
            self.modeled
                .entry(key.clone())
                .or_default()
                .insert(index, ts);
        }
        self.series.entry(key).or_default().push(row);
        Ok(())
    }

    pub fn backfill_audit<'a>(
        &self,
        inputs: impl Iterator<Item = &'a SeriesKey>,
        through: i64,
    ) -> Option<BackfillAudit> {
        let backfill_lag_days = self.options.backfill_lag_days?;
        let keys: BTreeSet<_> = inputs.collect();
        let backfill_lag_rows = keys
            .into_iter()
            .filter_map(|key| self.modeled.get(key))
            .flat_map(|rows| rows.values())
            .filter(|&&ts| ts <= through)
            .count();
        Some(BackfillAudit {
            backfill_lag_days,
            backfill_lag_rows,
        })
    }

    pub fn source_sha256(&self) -> &str {
        &self.source_sha256
    }

    pub fn series(&self) -> &BTreeMap<SeriesKey, Vec<PitRow>> {
        &self.series
    }

    pub fn align(
        &self,
        manifest: &PitManifest,
        decisions: &[i64],
    ) -> Result<BTreeMap<SeriesKey, Vec<AlignedPoint>>, PitError> {
        if self.source_sha256 != manifest.source_sha256 {
            return Err(PitError::Invalid("source_sha256 mismatch"));
        }
        let ids: BTreeSet<_> = self.series.keys().map(|key| &key.series_id).collect();
        if ids.is_empty() || !ids.iter().copied().eq(manifest.series.keys()) {
            return Err(PitError::Invalid("manifest and Parquet series differ"));
        }
        self.series
            .iter()
            .map(|(key, rows)| {
                let points = align_rows(
                    rows,
                    decisions,
                    &manifest.series[&key.series_id],
                    self.modeled.get(key),
                )
                .map_err(|e| PitError::Data(format!("{key:?}: {e}")))?;
                Ok((key.clone(), points))
            })
            .collect()
    }
}

fn day(ts: i64) -> NaiveDate {
    DateTime::<Utc>::from_timestamp_nanos(ts).date_naive()
}

/// Align one series/entity. Release order determines admission. Only then can
/// observation dates order the periods and revision numbers order their vintages.
pub fn align_pit(
    rows: &[PitRow],
    decisions: &[i64],
    policy: &SeriesPolicy,
) -> Result<Vec<AlignedPoint>, PitError> {
    align_rows(rows, decisions, policy, None)
}

fn align_rows(
    rows: &[PitRow],
    decisions: &[i64],
    policy: &SeriesPolicy,
    modeled: Option<&BTreeMap<usize, i64>>,
) -> Result<Vec<AlignedPoint>, PitError> {
    if decisions.windows(2).any(|w| w[0] >= w[1]) {
        return Err(PitError::Invalid("decision times must increase"));
    }
    if policy.lag_days == Some(0) || policy.breakpoints.iter().any(|b| b.start > b.end) {
        return Err(PitError::Invalid("invalid lag or breakpoint interval"));
    }
    let mut events = Vec::new();
    let mut revisions = BTreeSet::new();
    for (index, row) in rows.iter().enumerate().filter(|(_, r)| r.is_final) {
        if row.value.is_some_and(|v| !v.is_finite())
            || !revisions.insert((row.obs_date, row.revision_seq))
        {
            return Err(PitError::Invalid(
                "nonfinite value or duplicate final revision",
            ));
        }
        let visible = match modeled.and_then(|times| times.get(&index)) {
            Some(&ts) => {
                // A supplied assertion still describes the original source clocks.
                if row.visible_ts.is_some() {
                    row.visibility(policy.lag_days)?;
                }
                ts
            }
            None => row.visibility(policy.lag_days)?,
        };
        events.push((visible, row));
    }
    events.sort_unstable_by_key(|&(ts, row)| (ts, row.obs_date, row.revision_seq));
    let mut events = events.into_iter().peekable();
    let mut periods = BTreeMap::<NaiveDate, (i64, &PitRow)>::new();
    let mut result = Vec::with_capacity(decisions.len());
    for &decision_ts in decisions {
        while let Some((ts, row)) = events.next_if(|&(ts, _)| ts <= decision_ts) {
            if periods
                .get(&row.obs_date)
                .is_none_or(|(_, old)| old.revision_seq < row.revision_seq)
            {
                periods.insert(row.obs_date, (ts, row));
            }
        }

        // A null revision withdraws its period's value. Only a distinct earlier
        // observation can supply a bounded fill, never the superseded revision.
        let mut latest = periods.values().rev().copied();
        let mut selection_ts = None;
        let selected = latest.find(|&(ts, row)| {
            selection_ts = selection_ts.max(Some(ts));
            row.value.is_some()
        });
        let today = day(decision_ts);
        let obs_date = selected.map(|(_, r)| r.obs_date);
        let visible_ts = selected.map(|(ts, _)| ts);
        let age = visible_ts.map(|ts| (today - day(ts)).num_days() as u32);
        let is_stale = age.is_some_and(|n| n > policy.ffill_limit);
        let mut value = selected.and_then(|(_, r)| r.value);
        let mut is_breakpoint = false;
        let mut cut = false;
        for b in &policy.breakpoints {
            let interval = b.start..=b.end;
            let inside =
                interval.contains(&today) || obs_date.is_some_and(|d| interval.contains(&d));
            // A cut also blocks carry from before a gap, even on sparse grids
            // with no decision timestamp inside that interval.
            let crosses = today > b.end && obs_date.is_some_and(|d| d < b.start);
            let blocked = b.action == BreakAction::Cut && (inside || crosses);
            is_breakpoint |= inside || blocked;
            cut |= blocked;
        }
        if cut || is_stale {
            value = None;
        }
        // Count consecutive observed periods within one regime only. Never
        // count carried days or revisions twice, or relabel the first zero.
        let is_zero_anomaly = !policy.allow_zero_streak
            && value == Some(0.0)
            && latest.next().is_some_and(|(_, prev)| {
                prev.value == Some(0.0)
                    && !policy.breakpoints.iter().any(|b| {
                        b.action == BreakAction::Cut && prev.obs_date <= b.end && today >= b.start
                    })
            });
        result.push(AlignedPoint {
            decision_ts,
            obs_date,
            visible_ts,
            selection_ts: selected.and(selection_ts),
            value,
            revision_seq: selected.map(|(_, r)| r.revision_seq),
            days_since_last_update: age,
            is_missing: value.is_none(),
            is_stale,
            is_filled: value.is_some()
                && (age != Some(0) || periods.last_key_value().map(|(d, _)| *d) != obs_date),
            is_zero_anomaly,
            is_breakpoint,
        });
    }
    Ok(result)
}
