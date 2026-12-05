//! Pure projection of complete, caller-verified native valuation rows. No IO.
use chrono::NaiveDate;
use crate::statistics::{nearest_rank, lower_tail_mean, standardized_moment};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_VALUATIONS: usize = 200_000;
pub const MAX_DISPLAY_POINTS: usize = 2_000;
pub const MAX_RECOVERY_SEGMENTS: usize = 20;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ValuationRow {
    pub observation_time_ns: String,
    pub session_label: String,
    pub opening_equity_anchor: bool,
    pub equity_atoms: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EquityReportInput {
    pub run_id: String,
    pub candidate_id: String,
    pub source_hash: String,
    pub currency: String,
    pub money_scale: u32,
    pub valuations: Option<Vec<ValuationRow>>,
    #[serde(default)]
    pub score_window: Option<ScoreWindow>,
    #[serde(default)]
    pub position_intervals: Option<PositionIntervalsInput>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScoreWindow {
    pub start_time_ns: String,
    pub end_time_ns: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PositionInterval {
    pub instrument: String,
    pub cycle_id: String,
    pub entry_time_ns: String,
    pub exit_time_ns: Option<String>,
    pub completed: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PositionIntervalsInput {
    pub source_hash: Option<String>,
    pub intervals: Option<Vec<PositionInterval>>,
    pub unavailable_reason: Option<String>,
}

fn position_exposure(window: Option<&ScoreWindow>, input: Option<&PositionIntervalsInput>,
    times: &[i64], valuation_hash: &str) -> Result<serde_json::Value, String> {
    use serde_json::json;
    let unavailable = |reason: &str| json!({"available":false,"value":null,"reason":reason,
        "definition":"clipped_union_held_duration_over_scored_observation_duration.v1","unit":"fraction"});
    let Some(window) = window else { return Ok(unavailable("formal_scored_window_not_generated")); };
    let start = integer(&window.start_time_ns)?;
    let end = integer(&window.end_time_ns)?;
    if start > end || times.first() != Some(&start) || times.last() != Some(&end) {
        return Err("exposure score window differs from complete valuation endpoints".into());
    }
    if start == end { return Ok(unavailable("zero_scored_duration")); }
    let Some(input) = input else { return Ok(unavailable("complete_verified_position_intervals_not_generated")); };
    let Some(intervals) = &input.intervals else {
        return Ok(unavailable(input.unavailable_reason.as_deref().unwrap_or("complete_verified_position_intervals_not_generated")));
    };
    let hash = input.source_hash.as_deref().ok_or("position intervals source hash missing")?;
    let digest = hash.strip_prefix("sha256:").unwrap_or(hash);
    if digest.len()!=64 || !digest.bytes().all(|b|b.is_ascii_hexdigit()) || input.unavailable_reason.is_some() {
        return Err("position intervals source identity invalid".into());
    }
    if intervals.len()>20_000 { return Ok(unavailable("cycle_budget_exceeded")); }
    let mut ids = BTreeSet::new();
    let mut clipped = Vec::new();
    for interval in intervals {
        if interval.instrument.is_empty() || interval.cycle_id.is_empty()
            || interval.instrument.chars().any(char::is_control) || interval.cycle_id.chars().any(char::is_control)
            || !ids.insert((&interval.instrument, &interval.cycle_id))
            || interval.completed != interval.exit_time_ns.is_some() {
            return Err("position interval identity/completion differs".into());
        }
        let entry = integer(&interval.entry_time_ns)?;
        let exit = interval.exit_time_ns.as_deref().map(integer).transpose()?;
        if exit.is_some_and(|exit| exit < entry) { return Err("position interval exit precedes entry".into()); }
        let left = entry.max(start);
        let right = exit.unwrap_or(end).min(end);
        if left < right { clipped.push((left,right)); }
    }
    clipped.sort_unstable();
    let mut held = 0i128;
    let mut merged: Option<(i64,i64)> = None;
    for (left,right) in clipped {
        match merged {
            Some((a,b)) if left <= b => merged=Some((a,b.max(right))),
            Some((a,b)) => { held += i128::from(b)-i128::from(a); merged=Some((left,right)); },
            None => merged=Some((left,right)),
        }
    }
    if let Some((a,b))=merged { held += i128::from(b)-i128::from(a); }
    let scored = i128::from(end)-i128::from(start);
    Ok(json!({"available":true,"value":held as f64/scored as f64,"reason":null,
        "definition":"clipped_union_held_duration_over_scored_observation_duration.v1","unit":"fraction",
        "held_duration_ns":held.to_string(),"scored_duration_ns":scored.to_string(),
        "start_time_ns":window.start_time_ns,"end_time_ns":window.end_time_ns,
        "cycle_count":intervals.len(),"source_hashes":[valuation_hash,hash]}))
}

#[derive(Debug, Serialize)]
pub struct PeriodReturn {
    pub period: String,
    pub coverage: &'static str,
    pub partial: bool,
    pub first_session_label: String,
    pub last_session_label: String,
    pub observation_count: usize,
    pub baseline_equity_atoms: String,
    pub ending_equity_atoms: String,
    pub simple_return: Option<f64>,
    pub reason: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct RecoverySegment {
    pub peak_row_index: usize,
    pub first_underwater_row_index: usize,
    pub recovery_row_index: Option<usize>,
    pub peak_time_ns: String,
    pub recovery_time_ns: Option<String>,
    pub observed_until_time_ns: String,
    pub duration_ns: String,
    pub status: &'static str,
}

#[derive(Clone, Debug, Serialize)]
pub struct MaximumDrawdownSegment {
    pub peak_row_index: usize,
    pub first_underwater_row_index: usize,
    pub trough_row_index: usize,
    pub recovery_row_index: Option<usize>,
    pub peak_time_ns: String,
    pub trough_time_ns: String,
    pub recovery_time_ns: Option<String>,
    pub observed_until_time_ns: String,
    pub duration_ns: String,
    /// Signed fraction equal to statistics.maximum_drawdown, e.g. -0.166 means 16.6% below peak.
    pub drawdown: f64,
    pub status: &'static str,
}

#[derive(Debug, Serialize)]
pub struct EquityPoint {
    pub row_index: usize,
    pub observation_time_ns: String,
    pub session_label: String,
    pub opening_equity_anchor: bool,
    pub equity_atoms: String,
    pub running_peak_atoms: String,
    /// Signed fraction, e.g. -0.2 means 20% below the running positive peak.
    pub drawdown: Option<f64>,
    pub drawdown_reason: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct EquityStatistics {
    pub opening_equity_atoms: String,
    pub terminal_equity_atoms: String,
    pub start_time_ns: String,
    pub end_time_ns: String,
    pub total_simple_return: Option<f64>,
    pub total_return_reason: Option<&'static str>,
    pub maximum_drawdown: Option<f64>,
    pub maximum_drawdown_reason: Option<&'static str>,
    pub average_drawdown: Option<f64>,
    pub average_drawdown_reason: Option<&'static str>,
    pub recovery_factor: Option<f64>,
    pub recovery_factor_reason: Option<&'static str>,
    pub recovered_duration_p75_ns: Option<String>,
    pub recovered_duration_p90_ns: Option<String>,
    pub recovery_percentile_reason: Option<&'static str>,
    pub deepest_drawdown_row_index: Option<usize>,
    pub recovery_segment_count: usize,
    pub recovered_segment_count: usize,
    pub longest_observed_duration_ns: String,
}

#[derive(Debug, Serialize)]
pub struct EquityReport {
    pub observation_risk: serde_json::Value,
    pub exposure: serde_json::Value,
    pub schema_version: &'static str,
    pub run_id: String,
    pub candidate_id: String,
    pub source_hash: String,
    pub scope: &'static str,
    pub currency: String,
    pub money_scale: u32,
    pub available: bool,
    pub reason: Option<&'static str>,
    pub capability_status: &'static str,
    pub valuation_row_count: usize,
    pub definitions: BTreeMap<&'static str, &'static str>,
    pub statistics: Option<EquityStatistics>,
    pub months: Vec<PeriodReturn>,
    pub years: Vec<PeriodReturn>,
    pub maximum_drawdown_segment: Option<MaximumDrawdownSegment>,
    pub recovery_segments: Vec<RecoverySegment>,
    pub recovery_segments_omitted_count: usize,
    pub display_points: Vec<EquityPoint>,
}

fn integer(value: &str) -> Result<i64, String> {
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err("expected exact i64 decimal string".into());
    }
    value
        .parse()
        .map_err(|_| "exact i64 value out of range".into())
}

fn simple_return(end: i64, baseline: i64) -> Option<f64> {
    (baseline > 0).then(|| (i128::from(end) - i128::from(baseline)) as f64 / baseline as f64)
}

fn observation_risk(_times: &[i64], values: &[i64]) -> serde_json::Value {
    use serde_json::json;
    let n=values.len().saturating_sub(1);
    let unavailable=|reason|json!({"available":false,"reason":reason,"sample_count":n,"signed_return_p05":null,"worst_05_mean_return":null,"signed_return_p01":null,"worst_01_mean_return":null,"skewness":null,"excess_kurtosis":null,"moments_reason":reason,"distribution_method":"saved_account_return_population_moments_and_nearest_rank_p01.v1","frequency":"unverified","unit":"fraction_per_observation","method":"adjacent_saved_valuations_nearest_rank_p05_and_mean_lowest_ceil_0.05N.v2"});
    if n==0 {return unavailable("fewer_than_two_valuations");}
    // The caller verifies nondecreasing timestamps. Adjacent saved records may
    // share a timestamp; their native order, not elapsed time, defines a change.
    let mut returns=Vec::with_capacity(n);
    for pair in values.windows(2) {
        let Some(value)=simple_return(pair[1],pair[0]) else {return unavailable("non_positive_return_denominator");};
        returns.push(value);
    }
    returns.sort_by(f64::total_cmp);
    let tail_count=n.div_ceil(20);
    let mean = returns.iter().sum::<f64>() / n as f64;
    let std = (returns.iter().map(|v| (v-mean).powi(2)).sum::<f64>() / n as f64).sqrt();
    let constant = returns.iter().all(|v| *v == returns[0]);
    let moments_reason = if n < 2 { Some("insufficient_return_observations") }
        else if constant || std == 0.0 { Some("zero_return_volatility") }
        else if !std.is_finite() { Some("non_finite_return_moments") } else { None };
    let skew = moments_reason.is_none().then(|| standardized_moment(&returns, mean, std, 3));
    let kurtosis = moments_reason.is_none().then(|| standardized_moment(&returns, mean, std, 4) - 3.0);

    json!({"available":true,"reason":null,"sample_count":n,"tail_sample_count":tail_count,
        "signed_return_p05":returns[tail_count-1],"worst_05_mean_return":returns[..tail_count].iter().sum::<f64>()/tail_count as f64,
        "signed_return_p01":nearest_rank(&returns,0.01),"worst_01_mean_return":lower_tail_mean(&returns,0.01),
        "tail_01_sample_count":n.div_ceil(100),"skewness":skew,"excess_kurtosis":kurtosis,"moments_reason":moments_reason,
        "distribution_method":"saved_account_return_population_moments_and_nearest_rank_p01.v1",
        "moment_definition":"population_mean_standardized_third_and_fourth_central_moment_minus_three",
        "frequency":"adjacent_saved_account_valuations","unit":"fraction_per_observation",
        "population":"all_adjacent_native_account_equity_returns_including_opening_anchor_denominator",
        "method":"adjacent_saved_valuations_nearest_rank_p05_and_mean_lowest_ceil_0.05N.v2","annualized":false})
}

#[cfg(test)]
mod observation_metric_tests {
    use super::*;
    #[test]
    fn m_account_tail_oracle_and_fail_closed_denominators() {
        // 40 intervals: -20%, -10%, then 38 zero returns. ceil(5%*40)=2.
        let mut values=vec![10000,8000]; values.extend(std::iter::repeat_n(7200,39));
        let times=(0..41).map(|i|i*100).collect::<Vec<_>>();
        let r=observation_risk(&times,&values);
        assert_eq!(r["sample_count"],40);assert_eq!(r["tail_sample_count"],2);
        assert!((r["signed_return_p05"].as_f64().unwrap()+0.10).abs()<1e-12);
        assert!((r["worst_05_mean_return"].as_f64().unwrap()+0.15).abs()<1e-12);
        assert_eq!(r["frequency"],"adjacent_saved_account_valuations");
        assert_eq!(r["method"],"adjacent_saved_valuations_nearest_rank_p05_and_mean_lowest_ceil_0.05N.v2");
        assert!(r.get("interval_ns").is_none());
        let unequal=observation_risk(&[0,100,301],&[100,90,80]);
        assert_eq!(unequal["available"],true);
        assert!((unequal["signed_return_p05"].as_f64().unwrap()+1.0/9.0).abs()<1e-12);
        assert_eq!(unequal["tail_sample_count"],1);
        assert_eq!(observation_risk(&[0,0],&[100,90])["signed_return_p05"],-0.1);
        assert_eq!(observation_risk(&[0,100,200],&[100,0,10])["reason"],"non_positive_return_denominator");
        assert_eq!(observation_risk(&[0],&[100])["reason"],"fewer_than_two_valuations");
        assert_eq!(observation_risk(&[0,100],&[100,100])["signed_return_p05"],0.0);
    }
}

// Keep the longest observed durations with bounded working storage. Equal
// durations retain earlier native segments; aggregates never use this sample.
fn retain_recovery(
    segments: &mut Vec<(i128, RecoverySegment)>,
    duration: i128,
    segment: RecoverySegment,
) {
    if segments.len() < MAX_RECOVERY_SEGMENTS {
        segments.push((duration, segment));
    } else if let Some((index, (shortest, _))) = segments
        .iter()
        .enumerate()
        .min_by_key(|(index, (length, _))| (*length, std::cmp::Reverse(*index)))
    {
        if duration > *shortest {
            segments[index] = (duration, segment);
        }
    }
}

fn periods(rows: &[ValuationRow], values: &[i64], key_length: usize) -> Vec<PeriodReturn> {
    let mut output = Vec::<PeriodReturn>::new();
    let mut baseline = values[0];
    // The anchor is a denominator, not a scored session: its native label is
    // the day before the first scored session and may belong to another month.
    for (index, row) in rows.iter().enumerate().skip(1) {
        let key = &row.session_label[..key_length];
        if output.last().is_none_or(|last| last.period != key) {
            if index > 1 {
                baseline = values[index - 1];
            }
            output.push(PeriodReturn {
                period: key.into(),
                coverage: "observed",
                partial: true,
                first_session_label: row.session_label.clone(),
                last_session_label: row.session_label.clone(),
                observation_count: 0,
                baseline_equity_atoms: baseline.to_string(),
                ending_equity_atoms: String::new(),
                simple_return: None,
                reason: None,
            });
        }
        let period = output.last_mut().unwrap();
        period.last_session_label = row.session_label.clone();
        period.observation_count += 1;
        period.ending_equity_atoms = values[index].to_string();
        period.simple_return = simple_return(values[index], baseline);
        period.reason = (baseline <= 0).then_some("non_positive_period_baseline");
    }
    output
}

pub fn project_perpetual_equity_report(input: EquityReportInput) -> Result<EquityReport, String> {
    let hash = input
        .source_hash
        .strip_prefix("sha256:")
        .unwrap_or(&input.source_hash);
    if input.run_id.is_empty()
        || input.run_id.len() > 256
        || !input
            .run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
        || input.candidate_id.is_empty()
        || input.candidate_id.len() > 65_536
        || input.candidate_id.chars().any(char::is_control)
        || hash.len() != 64
        || !hash.bytes().all(|b| b.is_ascii_hexdigit())
        || input.money_scale > 18
        || input.currency.is_empty()
        || input.currency.len() > 16
        || !input
            .currency
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return Err("invalid equity report identity, source hash, currency or money scale".into());
    }
    let mut report = EquityReport {
        observation_risk: serde_json::json!({"available":false,"reason":"valuations_not_generated","sample_count":0,"signed_return_p05":null,"worst_05_mean_return":null}),
        exposure: serde_json::json!({"available":false,"value":null,"reason":"verified_position_intervals_and_formal_score_window_not_in_report_input","definition":"clipped_union_held_duration_over_scored_observation_duration.v1","unit":"fraction","missing_sources":["complete_verified_position_intervals","formal_scored_start_end"]}),
        schema_version: "perpetual_equity_report.v1", run_id: input.run_id, candidate_id: input.candidate_id,
        source_hash: input.source_hash, scope: "candidate", currency: input.currency, money_scale: input.money_scale,
        available: false, reason: None, capability_status: "unavailable",
        valuation_row_count: input.valuations.as_ref().map_or(0, Vec::len), statistics: None,
        months: vec![], years: vec![], maximum_drawdown_segment: None, recovery_segments: vec![], recovery_segments_omitted_count: 0, display_points: vec![],
        definitions: BTreeMap::from([
            ("ordering", "native row order; equal observation timestamps retained"),
            ("anchor", "unique first opening_equity_anchor; denominator and initial peak only, excluded from session groups"),
            ("drawdown", "equity / running positive peak - 1; signed fraction; all saved rows used"),
            ("maximum_drawdown", "minimum signed drawdown over all rows with positive running peak"),
            ("maximum_drawdown_segment", "complete peak-to-recovery (or observed end) underwater episode containing the deepest negative drawdown across all native rows; ties retain the earlier episode; null when no negative drawdown occurred"),
            ("average_drawdown", "arithmetic mean of the deepest signed drawdown in each observed underwater episode, including open episodes; zero if none; all native rows, not display points"),
            ("recovery_factor", "observed full-range simple return divided by absolute maximum negative drawdown; not annualized Calmar"),
            ("recovered_duration_percentiles", "all recovered peak-to-recovery nanosecond durations, excluding open segments; sorted nearest-rank ceil(p*N), p=0.75/0.90; never the retained display sample"),
            ("period_return", "last observed equity / previous observed period end - 1; first period uses opening anchor"),
            ("coverage", "all month/year rows are observed and partial; no calendar completeness or annualization inferred"),
            ("recovery", "underwater begins below positive peak; recovered at or above that peak; duration from peak to recovery or observed end; unrecovered segment open"),
            ("recovery_display", "at most 20 longest observed segments; equal durations prefer earlier native segments; displayed in native order; aggregate counts and longest duration use all segments; omitted count explicit"),
            ("display", "at most 2000 native-index samples retaining first, last and deepest drawdown; never used to calculate statistics"),
        ]),
    };
    let Some(rows) = input.valuations else {
        report.reason = Some("not_generated");
        return Ok(report);
    };
    if rows.is_empty() {
        report.reason = Some("no_valuations");
        return Ok(report);
    }
    if rows.len() > MAX_VALUATIONS {
        report.reason = Some("valuation_budget_exceeded");
        return Ok(report);
    }
    if !rows[0].opening_equity_anchor || rows.iter().skip(1).any(|r| r.opening_equity_anchor) {
        return Err("unique opening equity anchor must be the first native row".into());
    }
    let mut values = Vec::with_capacity(rows.len());
    let mut times = Vec::with_capacity(rows.len());
    let mut prior_date = None;
    for row in &rows {
        let time = integer(&row.observation_time_ns)?;
        if times.last().is_some_and(|prior| *prior > time) {
            return Err("valuation timestamps must be nondecreasing in native row order".into());
        }
        let date = NaiveDate::parse_from_str(&row.session_label, "%Y-%m-%d")
            .map_err(|_| "invalid native session_label")?;
        if row.session_label.len() != 10
            || date.to_string() != row.session_label
            || prior_date.is_some_and(|prior| prior > date)
        {
            return Err("native session labels must be canonical ordered YYYY-MM-DD dates".into());
        }
        prior_date = Some(date);
        times.push(time);
        values.push(integer(&row.equity_atoms)?);
    }
    report.exposure = position_exposure(input.score_window.as_ref(), input.position_intervals.as_ref(), &times, &report.source_hash)?;
    report.observation_risk = observation_risk(&times, &values);
    let mut peak = values[0];
    let mut peak_index = 0;
    // (peak_row, first_underwater_row, episode_trough_row, episode_trough_drawdown)
    let mut underwater: Option<(usize, usize, usize, f64)> = None;
    let mut deepest = None;
    let mut minimum = None::<f64>;
    let mut max_dd_segment: Option<MaximumDrawdownSegment> = None;
    let mut all_points = Vec::with_capacity(rows.len());
    let mut longest = 0i128;
    let mut recovered = 0;
    let mut segment_count = 0;
    let mut retained_segments = Vec::with_capacity(MAX_RECOVERY_SEGMENTS);
    let mut recovered_durations = Vec::<i128>::new();
    let mut episode_min = None::<f64>;
    let mut episode_depth_sum = 0.0;
    let mut episode_count = 0usize;
    for (index, row) in rows.iter().enumerate() {
        let value = values[index];
        if peak > 0 && value >= peak {
            if let Some((peak_row, first_underwater, ep_trough_row, ep_trough_dd)) =
                underwater.take()
            {
                let duration = i128::from(times[index]) - i128::from(times[peak_row]);
                longest = longest.max(duration);
                recovered += 1;
                recovered_durations.push(duration);
                segment_count += 1;
                if max_dd_segment
                    .as_ref()
                    .is_none_or(|prior| ep_trough_dd < prior.drawdown)
                {
                    max_dd_segment = Some(MaximumDrawdownSegment {
                        peak_row_index: peak_row,
                        first_underwater_row_index: first_underwater,
                        trough_row_index: ep_trough_row,
                        recovery_row_index: Some(index),
                        peak_time_ns: rows[peak_row].observation_time_ns.clone(),
                        trough_time_ns: rows[ep_trough_row].observation_time_ns.clone(),
                        recovery_time_ns: Some(row.observation_time_ns.clone()),
                        observed_until_time_ns: row.observation_time_ns.clone(),
                        duration_ns: duration.to_string(),
                        drawdown: ep_trough_dd,
                        status: "recovered",
                    });
                }
                retain_recovery(
                    &mut retained_segments,
                    duration,
                    RecoverySegment {
                        peak_row_index: peak_row,
                        first_underwater_row_index: first_underwater,
                        recovery_row_index: Some(index),
                        peak_time_ns: rows[peak_row].observation_time_ns.clone(),
                        recovery_time_ns: Some(row.observation_time_ns.clone()),
                        observed_until_time_ns: row.observation_time_ns.clone(),
                        duration_ns: duration.to_string(),
                        status: "recovered",
                    },
                );
            }
        } else if peak > 0 {
            let dd = simple_return(value, peak).unwrap_or(0.0);
            match &mut underwater {
                None => {
                    underwater = Some((peak_index, index, index, dd));
                }
                Some((_, _, ep_trough_row, ep_trough_dd)) => {
                    if dd < *ep_trough_dd {
                        *ep_trough_row = index;
                        *ep_trough_dd = dd;
                    }
                }
            }
        }
        if value >= peak {
            peak = value;
            peak_index = index;
        }
        let drawdown = simple_return(value, peak);
        if let Some(dd) = drawdown {
            if dd < 0.0 {
                episode_min = Some(episode_min.map_or(dd, |prior| prior.min(dd)));
            } else if let Some(depth) = episode_min.take() {
                episode_depth_sum += depth;
                episode_count += 1;
            }
            if minimum.is_none_or(|prior| dd < prior) {
                minimum = Some(dd);
                deepest = Some(index);
            }
        }
        all_points.push(EquityPoint {
            row_index: index,
            observation_time_ns: row.observation_time_ns.clone(),
            session_label: row.session_label.clone(),
            opening_equity_anchor: row.opening_equity_anchor,
            equity_atoms: row.equity_atoms.clone(),
            running_peak_atoms: peak.to_string(),
            drawdown,
            drawdown_reason: (peak <= 0).then_some("non_positive_running_peak"),
        });
    }
    if let Some((peak_row, first_underwater, ep_trough_row, ep_trough_dd)) = underwater {
        let last = rows.len() - 1;
        let duration = i128::from(times[last]) - i128::from(times[peak_row]);
        longest = longest.max(duration);
        segment_count += 1;
        if max_dd_segment
            .as_ref()
            .is_none_or(|prior| ep_trough_dd < prior.drawdown)
        {
            max_dd_segment = Some(MaximumDrawdownSegment {
                peak_row_index: peak_row,
                first_underwater_row_index: first_underwater,
                trough_row_index: ep_trough_row,
                recovery_row_index: None,
                peak_time_ns: rows[peak_row].observation_time_ns.clone(),
                trough_time_ns: rows[ep_trough_row].observation_time_ns.clone(),
                recovery_time_ns: None,
                observed_until_time_ns: rows[last].observation_time_ns.clone(),
                duration_ns: duration.to_string(),
                drawdown: ep_trough_dd,
                status: "open",
            });
        }
        retain_recovery(
            &mut retained_segments,
            duration,
            RecoverySegment {
                peak_row_index: peak_row,
                first_underwater_row_index: first_underwater,
                recovery_row_index: None,
                peak_time_ns: rows[peak_row].observation_time_ns.clone(),
                recovery_time_ns: None,
                observed_until_time_ns: rows[last].observation_time_ns.clone(),
                duration_ns: duration.to_string(),
                status: "open",
            },
        );
    }
    if let Some(depth) = episode_min {
        episode_depth_sum += depth;
        episode_count += 1;
    }
    recovered_durations.sort_unstable();
    let duration_percentile = |numerator: usize, denominator: usize| {
        (!recovered_durations.is_empty()).then(|| {
            recovered_durations[(numerator * recovered_durations.len()).div_ceil(denominator) - 1].to_string()
        })
    };
    let last = rows.len() - 1;
    let total_simple_return = simple_return(values[last], values[0]);
    let recovery_factor = total_simple_return.zip(minimum.filter(|dd| *dd < 0.0))
        .map(|(total, drawdown)| total / drawdown.abs());
    report.statistics = Some(EquityStatistics {
        opening_equity_atoms: rows[0].equity_atoms.clone(),
        terminal_equity_atoms: rows[last].equity_atoms.clone(),
        start_time_ns: rows[0].observation_time_ns.clone(),
        end_time_ns: rows[last].observation_time_ns.clone(),
        total_simple_return: simple_return(values[last], values[0]),
        total_return_reason: (values[0] <= 0).then_some("non_positive_opening_equity"),
        maximum_drawdown: minimum,
        maximum_drawdown_reason: minimum.is_none().then_some("no_positive_running_peak"),
        average_drawdown: minimum.map(|_| if episode_count == 0 { 0.0 } else { episode_depth_sum / episode_count as f64 }),
        average_drawdown_reason: minimum.is_none().then_some("no_positive_running_peak"),
        recovery_factor,
        recovery_factor_reason: if values[0] <= 0 { Some("non_positive_opening_equity") }
            else if recovery_factor.is_none() { Some("no_negative_drawdown") } else { None },
        recovered_duration_p75_ns: duration_percentile(3, 4),
        recovered_duration_p90_ns: duration_percentile(9, 10),
        recovery_percentile_reason: recovered_durations.is_empty().then_some("no_recovered_segments"),
        deepest_drawdown_row_index: deepest,
        recovery_segment_count: segment_count,
        recovered_segment_count: recovered,
        longest_observed_duration_ns: longest.to_string(),
    });
    retained_segments.sort_by_key(|(_, segment)| segment.peak_row_index);
    report.maximum_drawdown_segment = max_dd_segment;
    report.recovery_segments = retained_segments
        .into_iter()
        .map(|(_, segment)| segment)
        .collect();
    report.recovery_segments_omitted_count = segment_count - report.recovery_segments.len();
    report.months = periods(&rows, &values, 7);
    report.years = periods(&rows, &values, 4);
    let mut selected = BTreeSet::from([0, last]);
    if let Some(index) = deepest {
        selected.insert(index);
    }
    if rows.len() <= MAX_DISPLAY_POINTS {
        selected.extend(0..rows.len());
    } else {
        for slot in 0..(MAX_DISPLAY_POINTS - 3) {
            selected.insert(slot * last / (MAX_DISPLAY_POINTS - 4));
        }
    }
    report.display_points = all_points
        .into_iter()
        .filter(|point| selected.contains(&point.row_index))
        .collect();
    report.available = true;
    report.capability_status = if rows.len() == 1 {
        "anchor_only"
    } else {
        "available"
    };
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture(rows: &[(&str, &str, bool, &str)]) -> EquityReportInput {
        EquityReportInput {
            score_window: None,
            position_intervals: None,
            run_id: "saved-run".into(),
            candidate_id: "通用候選".repeat(100),
            source_hash: "ab".repeat(32),
            currency: "USDT".into(),
            money_scale: 8,
            valuations: Some(
                rows.iter()
                    .map(|(time, date, anchor, equity)| ValuationRow {
                        observation_time_ns: (*time).into(),
                        session_label: (*date).into(),
                        opening_equity_anchor: *anchor,
                        equity_atoms: (*equity).into(),
                    })
                    .collect(),
            ),
        }
    }

    #[test]
    fn formulas_period_boundaries_equal_times_and_recovery() {
        let report = project_perpetual_equity_report(fixture(&[
            ("0", "2025-12-31", true, "10000"),
            ("1", "2026-01-01", false, "12000"),
            ("1", "2026-01-31", false, "6000"),
            ("2", "2026-02-01", false, "12000"),
            ("3", "2026-12-31", false, "9000"),
            ("4", "2027-01-01", false, "18000"),
            ("5", "2027-01-02", false, "9000"),
        ]))
        .unwrap();
        let stats = report.statistics.unwrap();
        assert_eq!(stats.maximum_drawdown, Some(-0.5));
        assert_eq!(stats.deepest_drawdown_row_index, Some(2));
        assert_eq!(stats.total_simple_return, Some(-0.1));
        assert!((stats.average_drawdown.unwrap() - (-1.25 / 3.0)).abs() < 1e-12);
        assert_eq!(stats.recovery_factor, Some(-0.2));
        assert_eq!(stats.recovered_duration_p75_ns.as_deref(), Some("2"));
        assert_eq!(stats.recovered_duration_p90_ns.as_deref(), Some("2"));
        assert!(stats.recovery_percentile_reason.is_none());
        assert_eq!(stats.recovery_segment_count, 3);
        assert_eq!(stats.recovered_segment_count, 2);
        assert_eq!(stats.longest_observed_duration_ns, "2");
        assert_eq!(report.recovery_segments[0].duration_ns, "1");
        assert_eq!(report.recovery_segments[2].status, "open");
        assert!(report.recovery_segments[2].recovery_time_ns.is_none());
        assert_eq!(report.months[0].period, "2026-01");
        assert_eq!(report.months[0].simple_return, Some(-0.4));
        assert_eq!(report.months[1].baseline_equity_atoms, "6000");
        assert_eq!(report.months[1].simple_return, Some(1.0));
        assert_eq!(report.years[0].period, "2026");
        assert_eq!(report.years[0].simple_return, Some(-0.1));
        assert_eq!(report.years[1].simple_return, Some(0.0));
        assert!(report
            .months
            .iter()
            .chain(report.years.iter())
            .all(|p| p.partial && p.coverage == "observed"));
        assert_eq!(report.display_points.len(), 7);
        assert_eq!(
            report.display_points[1].observation_time_ns,
            report.display_points[2].observation_time_ns
        );
    }

    #[test]
    fn bounded_display_preserves_full_series_extreme_and_exact_atoms() {
        let mut input = fixture(&[("0", "2026-01-01", true, "9007199254740993")]);
        let rows = input.valuations.as_mut().unwrap();
        for index in 1..5001 {
            rows.push(ValuationRow {
                observation_time_ns: index.to_string(),
                session_label: "2026-01-02".into(),
                opening_equity_anchor: false,
                equity_atoms: if index == 2345 {
                    "1".into()
                } else {
                    "9007199254740993".into()
                },
            });
        }
        let report = project_perpetual_equity_report(input).unwrap();
        assert!(report.display_points.len() <= MAX_DISPLAY_POINTS);
        assert_eq!(report.display_points.first().unwrap().row_index, 0);
        assert_eq!(report.display_points.last().unwrap().row_index, 5000);
        assert!(report
            .display_points
            .iter()
            .any(|p| p.row_index == 2345 && p.equity_atoms == "1"));
        assert_eq!(
            report.statistics.as_ref().unwrap().opening_equity_atoms,
            "9007199254740993"
        );
        assert_eq!(
            report
                .statistics
                .as_ref()
                .unwrap()
                .deepest_drawdown_row_index,
            Some(2345)
        );
        assert_eq!(report.months[0].observation_count, 5000);
    }

    #[test]
    fn recovery_output_is_bounded_but_counts_all_segments() {
        let mut input = fixture(&[("0", "2026-01-01", true, "100")]);
        let rows = input.valuations.as_mut().unwrap();
        let mut time = 0;
        for segment in 0..30 {
            rows.push(ValuationRow {
                observation_time_ns: (time + 1).to_string(),
                session_label: "2026-01-02".into(),
                opening_equity_anchor: false,
                equity_atoms: "50".into(),
            });
            time += segment + 2;
            rows.push(ValuationRow {
                observation_time_ns: time.to_string(),
                session_label: "2026-01-02".into(),
                opening_equity_anchor: false,
                equity_atoms: "100".into(),
            });
        }
        rows.push(ValuationRow {
            observation_time_ns: (time + 100).to_string(),
            session_label: "2026-01-02".into(),
            opening_equity_anchor: false,
            equity_atoms: "50".into(),
        });
        let report = project_perpetual_equity_report(input).unwrap();
        let stats = report.statistics.unwrap();
        assert_eq!(stats.recovery_segment_count, 31);
        assert_eq!(stats.recovered_segment_count, 30);
        assert_eq!(stats.longest_observed_duration_ns, "100");
        assert_eq!(stats.average_drawdown, Some(-0.5));
        // All 30 recovered durations are 2..=31: nearest ranks 23 and 27.
        // Using the retained longest 20 segments (including open=100) differs.
        assert_eq!(stats.recovered_duration_p75_ns.as_deref(), Some("24"));
        assert_eq!(stats.recovered_duration_p90_ns.as_deref(), Some("28"));
        assert_eq!(report.recovery_segments.len(), 20);
        assert_eq!(report.recovery_segments_omitted_count, 11);
        assert!(report
            .recovery_segments
            .iter()
            .all(|s| s.duration_ns.parse::<i128>().unwrap() >= 13));
        assert_eq!(report.recovery_segments.last().unwrap().status, "open");
        assert!(report
            .recovery_segments
            .last()
            .unwrap()
            .recovery_time_ns
            .is_none());
        assert_eq!(report.display_points.len(), 62);
    }

    #[test]
    fn risk_without_drawdowns_is_zero_or_explicitly_unavailable() {
        let report = project_perpetual_equity_report(fixture(&[
            ("0", "2026-01-01", true, "100"),
            ("1", "2026-01-02", false, "120"),
        ])).unwrap();
        let stats = report.statistics.unwrap();
        assert_eq!(stats.average_drawdown, Some(0.0));
        assert_eq!(stats.recovery_factor, None);
        assert_eq!(stats.recovery_factor_reason, Some("no_negative_drawdown"));
        assert_eq!(stats.recovered_duration_p75_ns, None);
        assert_eq!(stats.recovery_percentile_reason, Some("no_recovered_segments"));
        assert!(report.maximum_drawdown_segment.is_none());
    }

    #[test]
    fn maximum_drawdown_segment_selects_deeper_later_episode_over_longer_earlier_episode() {
        // Episode 1 (rows 1..=3): -10% shallow, long duration 1000ns (t=10 -> t=1010)
        // Episode 2 (rows 3..=6): -25% deeper, short duration 20ns (t=1010 -> t=1030)
        let report = project_perpetual_equity_report(fixture(&[
            ("0", "2020-01-01", true, "1000"),
            ("10", "2020-01-02", false, "1000"),
            ("500", "2021-01-02", false, "900"),
            ("1010", "2022-01-02", false, "1000"),
            ("1015", "2022-01-03", false, "850"),
            ("1020", "2022-01-04", false, "750"),
            ("1030", "2022-01-05", false, "1000"),
        ]))
        .unwrap();
        let stats = report.statistics.as_ref().unwrap();
        assert_eq!(stats.maximum_drawdown, Some(-0.25));
        assert_eq!(stats.deepest_drawdown_row_index, Some(5));
        assert_eq!(stats.longest_observed_duration_ns, "1000");
        let seg = report
            .maximum_drawdown_segment
            .as_ref()
            .expect("maximum_drawdown_segment present");
        assert_eq!(seg.peak_row_index, 3);
        assert_eq!(seg.first_underwater_row_index, 4);
        assert_eq!(seg.trough_row_index, 5);
        assert_eq!(seg.recovery_row_index, Some(6));
        assert_eq!(seg.peak_time_ns, "1010");
        assert_eq!(seg.trough_time_ns, "1020");
        assert_eq!(seg.recovery_time_ns.as_deref(), Some("1030"));
        assert_eq!(seg.observed_until_time_ns, "1030");
        assert_eq!(seg.duration_ns, "20");
        assert_eq!(seg.drawdown, -0.25);
        assert_eq!(seg.status, "recovered");
    }

    #[test]
    fn maximum_drawdown_segment_survives_when_evicted_from_top_20_longest_segments_and_handles_open() {
        // 25 long shallow episodes (-10%, duration 100ns each) + 1 short deeper episode (-40%, duration 2ns).
        // The short deeper episode is NOT in the 20 longest recovery_segments, yet maximum_drawdown_segment retains it.
        let mut input = fixture(&[("0", "2020-01-01", true, "100")]);
        let rows = input.valuations.as_mut().unwrap();
        let mut time: i64 = 0;
        for _ in 0..25 {
            rows.push(ValuationRow {
                observation_time_ns: (time + 50).to_string(),
                session_label: "2020-01-02".into(),
                opening_equity_anchor: false,
                equity_atoms: "90".into(),
            });
            time += 100;
            rows.push(ValuationRow {
                observation_time_ns: time.to_string(),
                session_label: "2020-01-02".into(),
                opening_equity_anchor: false,
                equity_atoms: "100".into(),
            });
        }
        let deep_peak_row = rows.len() - 1;
        let deep_peak_time = time;
        rows.push(ValuationRow {
            observation_time_ns: (time + 1).to_string(),
            session_label: "2020-01-03".into(),
            opening_equity_anchor: false,
            equity_atoms: "60".into(),
        });
        rows.push(ValuationRow {
            observation_time_ns: (time + 2).to_string(),
            session_label: "2020-01-03".into(),
            opening_equity_anchor: false,
            equity_atoms: "100".into(),
        });
        let report = project_perpetual_equity_report(input.clone()).unwrap();
        assert_eq!(report.recovery_segments.len(), 20);
        assert!(report
            .recovery_segments
            .iter()
            .all(|s| s.peak_row_index != deep_peak_row));
        let seg = report.maximum_drawdown_segment.as_ref().unwrap();
        assert_eq!(seg.peak_row_index, deep_peak_row);
        assert_eq!(seg.trough_row_index, deep_peak_row + 1);
        assert_eq!(seg.recovery_row_index, Some(deep_peak_row + 2));
        assert_eq!(seg.peak_time_ns, deep_peak_time.to_string());
        assert_eq!(seg.duration_ns, "2");
        assert_eq!(seg.drawdown, -0.4);
        assert_eq!(seg.status, "recovered");

        // Now add an even deeper unrecovered (open) episode at the end (-50%).
        let open_rows = input.valuations.as_mut().unwrap();
        let open_peak_row = open_rows.len() - 1;
        open_rows.push(ValuationRow {
            observation_time_ns: (time + 3).to_string(),
            session_label: "2020-01-04".into(),
            opening_equity_anchor: false,
            equity_atoms: "50".into(),
        });
        open_rows.push(ValuationRow {
            observation_time_ns: (time + 10).to_string(),
            session_label: "2020-01-05".into(),
            opening_equity_anchor: false,
            equity_atoms: "75".into(),
        });
        let open_report = project_perpetual_equity_report(input).unwrap();
        let open_seg = open_report.maximum_drawdown_segment.as_ref().unwrap();
        assert_eq!(open_seg.peak_row_index, open_peak_row);
        assert_eq!(open_seg.trough_row_index, open_peak_row + 1);
        assert_eq!(open_seg.recovery_row_index, None);
        assert_eq!(open_seg.recovery_time_ns, None);
        assert_eq!(open_seg.observed_until_time_ns, (time + 10).to_string());
        assert_eq!(open_seg.duration_ns, "8");
        assert_eq!(open_seg.drawdown, -0.5);
        assert_eq!(open_seg.status, "open");
    }

    #[test]
    fn unavailable_nonpositive_invalid_and_operation_wire() {
        use crate::engine_service::{handle_engine_service_request, EngineServiceStatus};
        let empty = fixture(&[]);
        assert_eq!(
            project_perpetual_equity_report(empty.clone())
                .unwrap()
                .reason,
            Some("no_valuations")
        );
        let mut missing = empty.clone();
        missing.valuations = None;
        assert_eq!(
            project_perpetual_equity_report(missing).unwrap().reason,
            Some("not_generated")
        );
        let mut budget = empty;
        budget.valuations = Some(vec![
            ValuationRow {
                observation_time_ns: "0".into(),
                session_label: "2026-01-01".into(),
                opening_equity_anchor: false,
                equity_atoms: "1".into()
            };
            MAX_VALUATIONS + 1
        ]);
        assert_eq!(
            project_perpetual_equity_report(budget).unwrap().reason,
            Some("valuation_budget_exceeded")
        );
        let input = fixture(&[
            ("0", "2026-01-01", true, "0"),
            ("1", "2026-01-02", false, "-1"),
            ("2", "2026-02-01", false, "-2"),
        ]);
        let result = project_perpetual_equity_report(input.clone()).unwrap();
        assert_eq!(
            result.statistics.unwrap().total_return_reason,
            Some("non_positive_opening_equity")
        );
        assert!(result.display_points.iter().all(|p| p.drawdown.is_none()));
        assert!(result.months.iter().all(|p| p.simple_return.is_none()));
        let mut invalid = input.clone();
        invalid.valuations.as_mut().unwrap()[1].opening_equity_anchor = true;
        assert!(project_perpetual_equity_report(invalid).is_err());
        let mut invalid = input.clone();
        invalid.valuations.as_mut().unwrap()[2].observation_time_ns = "-1".into();
        assert!(project_perpetual_equity_report(invalid).is_err());
        let wire = serde_json::json!({"protocol_version":"engine_service.v1","request_id":"equity-fixture","command":"execute","operation":"perpetual_equity_report","payload":input});
        let response = handle_engine_service_request(serde_json::from_value(wire).unwrap());
        assert_eq!(response.status, EngineServiceStatus::Ok);
        assert_eq!(
            response.result.unwrap()["schema_version"],
            "perpetual_equity_report.v1"
        );
        let response = handle_engine_service_request(serde_json::from_value(serde_json::json!({"protocol_version":"engine_service.v1","request_id":"caps","command":"capabilities"})).unwrap());
        assert!(response.result.unwrap()["operations"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("perpetual_equity_report")));
    }
}

#[cfg(test)]
mod exposure_interval_tests {
    use super::*;
    #[test]
    fn exposure_union_clips_overlap_open_positions_and_attests_zero() {
        let window=ScoreWindow {start_time_ns:"10".into(),end_time_ns:"110".into()};
        let interval=|symbol:&str,id:&str,start:&str,end:Option<&str>|PositionInterval {
            instrument:symbol.into(),cycle_id:id.into(),entry_time_ns:start.into(),exit_time_ns:end.map(String::from),completed:end.is_some()};
        let mut evidence=PositionIntervalsInput {source_hash:Some("a".repeat(64)),unavailable_reason:None,
            intervals:Some(vec![interval("A","1","0",Some("30")),interval("B","1","20",Some("60")),
                interval("SHORT","2","80",None),interval("A","3","120",Some("130"))])};
        let result=position_exposure(Some(&window),Some(&evidence),&[10,110],&"b".repeat(64)).unwrap();
        assert_eq!(result["held_duration_ns"],"80");assert_eq!(result["scored_duration_ns"],"100");assert_eq!(result["value"],0.8);
        evidence.intervals=Some(vec![]);
        assert_eq!(position_exposure(Some(&window),Some(&evidence),&[10,110],"source").unwrap()["value"],0.0);
        assert_eq!(position_exposure(Some(&window),None,&[10,110],"source").unwrap()["available"],false);
        evidence.intervals=Some(vec![interval("A","1","40",Some("30"))]);
        assert!(position_exposure(Some(&window),Some(&evidence),&[10,110],"source").is_err());
        evidence.intervals=Some(vec![interval("A","1","bad",None)]);
        assert!(position_exposure(Some(&window),Some(&evidence),&[10,110],"source").is_err());
        assert!(position_exposure(Some(&window),None,&[11,110],"source").is_err());
    }
}

#[cfg(test)]
mod restored_statistics_distribution_tests {
    use super::*;
    #[test]
    fn restored_statistics_account_distribution_preserves_p05() {
        let r=observation_risk(&[0,1,2,3,4], &[100,90,90,99,99]);
        assert_eq!(r["sample_count"],4);
        assert!((r["signed_return_p05"].as_f64().unwrap()+0.1).abs()<1e-12);
        assert_eq!(r["signed_return_p01"],r["signed_return_p05"]);
        assert_eq!(r["worst_01_mean_return"],r["worst_05_mean_return"]);
        assert!(r["skewness"].as_f64().unwrap().abs()<1e-12);
        assert!((r["excess_kurtosis"].as_f64().unwrap()+1.0).abs()<1e-12);
        let zero=observation_risk(&[0,1,2], &[100,100,100]);
        assert_eq!(zero["signed_return_p01"],0.0);
        assert!(zero["skewness"].is_null());
        assert_eq!(zero["moments_reason"],"zero_return_volatility");
        assert_eq!(observation_risk(&[0,1], &[100,90])["moments_reason"],"insufficient_return_observations");
    }
}
