//! Pure, dimensionless reporting projection. No IO or tradable account replay.
use crate::perpetual_equity_report::ValuationRow;
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_SOURCE_ROWS: usize = 200_000;
pub const MAX_DISPLAY_POINTS: usize = 2_000;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceRow {
    pub event_time_ns: String,
    pub available_time_ns: String,
    pub source_session_label: String,
    pub value: f64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarketPriceReferenceInput {
    pub run_id: String,
    pub candidate_id: String,
    pub valuation_source_hash: String,
    pub reference_source_hash: String,
    pub feature_id: String,
    pub provider: String,
    pub symbol: String,
    pub max_age_ns: String,
    pub valuations: Vec<ValuationRow>,
    pub references: Vec<ReferenceRow>,
}

#[derive(Debug, Serialize)]
pub struct ReferencePoint {
    pub row_index: usize,
    pub observation_time_ns: String,
    pub session_label: String,
    pub reference_row_index: Option<usize>,
    pub market_index: Option<f64>,
    pub strategy_index: Option<f64>,
    pub missing_reason: Option<&'static str>,
    /// Full-source missing rows strictly between the previous display point
    /// and this point. A renderer must break the line when this is nonzero.
    pub missing_rows_before: usize,
}

#[derive(Debug, Serialize)]
pub struct MarketPriceReferenceReport {
    pub schema_version: &'static str,
    pub run_id: String,
    pub candidate_id: String,
    pub valuation_source_hash: String,
    pub reference_source_hash: String,
    pub feature_id: String,
    pub provider: String,
    pub symbol: String,
    pub max_age_ns: String,
    pub available: bool,
    pub reason: Option<&'static str>,
    pub tradable: bool,
    pub base: u32,
    pub valuation_row_count: usize,
    pub reference_row_count: usize,
    pub common_count: usize,
    pub missing_count: usize,
    pub missing_reasons: BTreeMap<&'static str, usize>,
    pub first_common_time_ns: Option<String>,
    pub last_common_time_ns: Option<String>,
    pub display_points: Vec<ReferencePoint>,
    pub definitions: BTreeMap<&'static str, &'static str>,
}

fn decimal(value: &str) -> Result<i64, String> {
    if value.is_empty() || value.len() > 20 || value.starts_with('+') {
        return Err("expected bounded exact i64 decimal".into());
    }
    value
        .parse()
        .map_err(|_| "expected exact i64 decimal".into())
}

fn text(value: &str) -> bool {
    !value.is_empty() && value.len() <= 65_536 && !value.chars().any(char::is_control)
}

fn hash(value: &str) -> bool {
    let value = value.strip_prefix("sha256:").unwrap_or(value);
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn date(value: &str) -> bool {
    value.len() == 10
        && NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .is_ok_and(|d| d.format("%Y-%m-%d").to_string() == value)
}

pub fn project_market_price_reference(
    input: MarketPriceReferenceInput,
) -> Result<MarketPriceReferenceReport, String> {
    let mut report = MarketPriceReferenceReport {
        schema_version: "market_price_reference.v1",
        run_id: input.run_id.clone(), candidate_id: input.candidate_id.clone(),
        valuation_source_hash: input.valuation_source_hash.clone(),
        reference_source_hash: input.reference_source_hash.clone(),
        feature_id: input.feature_id.clone(), provider: input.provider.clone(), symbol: input.symbol.clone(),
        max_age_ns: input.max_age_ns.clone(), available: false, reason: None,
        tradable: false, base: 100, valuation_row_count: input.valuations.len(),
        reference_row_count: input.references.len(), common_count: 0, missing_count: 0,
        missing_reasons: BTreeMap::new(), first_common_time_ns: None, last_common_time_ns: None,
        display_points: Vec::new(), definitions: BTreeMap::from([
            ("kind", "Non-tradable, dimensionless market price reference; not buy-and-hold account equity or excess return."),
            ("costs", "No benchmark fee, funding, slippage, margin or liquidation is modeled."),
            ("alignment", "Latest available reference in the same official session; event <= available <= observation and age <= max_age_ns. No future lookup or stale carry."),
            ("base", "First common non-anchor observation: market=100*price/first_price, strategy=100*equity/first_equity; display comparison only, not ledger performance."),
            ("gaps", "Null points are missing. Break both lines if missing_rows_before > 0; counts use all source rows, not samples."),
        ]),
    };
    if [
        &input.run_id,
        &input.candidate_id,
        &input.valuation_source_hash,
        &input.reference_source_hash,
        &input.feature_id,
        &input.provider,
        &input.symbol,
    ]
    .iter()
    .any(|v| v.is_empty())
    {
        report.reason = Some("source_identity_missing");
        return Ok(report);
    }
    if !text(&input.candidate_id)
        || !text(&input.feature_id)
        || !text(&input.provider)
        || !text(&input.symbol)
        || input.run_id.len() > 128
        || !input
            .run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        || !hash(&input.valuation_source_hash)
        || !hash(&input.reference_source_hash)
    {
        return Err("invalid market reference identity or source hashes".into());
    }
    let max_age = decimal(&input.max_age_ns)?;
    if max_age < 0 {
        return Err("max_age_ns must be nonnegative".into());
    }
    if input.valuations.len() > MAX_SOURCE_ROWS || input.references.len() > MAX_SOURCE_ROWS {
        report.reason = Some("source_row_budget_exceeded");
        return Ok(report);
    }
    if input.valuations.is_empty() || input.references.is_empty() {
        report.reason = Some("source_rows_missing");
        return Ok(report);
    }
    let mut references = Vec::with_capacity(input.references.len());
    let mut previous = None;
    for row in &input.references {
        let event = decimal(&row.event_time_ns)?;
        let available = decimal(&row.available_time_ns)?;
        if event > available
            || previous.is_some_and(|p| p >= (available, event))
            || !date(&row.source_session_label)
            || !row.value.is_finite()
            || row.value <= 0.0
        {
            return Err("reference must have ordered unique availability/event keys, valid sessions, event <= availability and positive finite prices".into());
        }
        references.push((available, event));
        previous = Some((available, event));
    }
    let mut equity = Vec::with_capacity(input.valuations.len());
    let mut matched = Vec::with_capacity(input.valuations.len());
    let mut reasons = Vec::with_capacity(input.valuations.len());
    let mut prefix = vec![0usize];
    let mut latest = BTreeMap::<&str, usize>::new();
    let mut cursor = 0;
    let mut previous_time = None;
    for (index, row) in input.valuations.iter().enumerate() {
        let time = decimal(&row.observation_time_ns)?;
        equity.push(decimal(&row.equity_atoms)?);
        if previous_time.is_some_and(|p| p > time)
            || !date(&row.session_label)
            || (row.opening_equity_anchor && index != 0)
        {
            return Err("valuation order, anchor or session is invalid".into());
        }
        previous_time = Some(time);
        while cursor < references.len() && references[cursor].0 <= time {
            latest.insert(&input.references[cursor].source_session_label, cursor);
            cursor += 1;
        }
        let candidate = latest.get(row.session_label.as_str()).copied();
        let (selected, reason) = if row.opening_equity_anchor {
            (None, Some("opening_anchor_not_comparison_point"))
        } else if let Some(j) = candidate {
            if i128::from(time) - i128::from(references[j].0) > i128::from(max_age) {
                (None, Some("reference_stale"))
            } else {
                (Some(j), None)
            }
        } else {
            (None, Some("no_reference_available_in_session"))
        };
        if let Some(reason) = reason {
            *report.missing_reasons.entry(reason).or_default() += 1;
        }
        prefix.push(prefix.last().unwrap() + usize::from(selected.is_none()));
        matched.push(selected);
        reasons.push(reason);
    }
    report.missing_count = *prefix.last().unwrap();
    report.common_count = matched.len() - report.missing_count;
    let Some(first) = matched.iter().position(Option::is_some) else {
        report.reason = Some("no_common_valid_point");
        return Ok(report);
    };
    let last = matched.iter().rposition(Option::is_some).unwrap();
    report.first_common_time_ns = Some(input.valuations[first].observation_time_ns.clone());
    report.last_common_time_ns = Some(input.valuations[last].observation_time_ns.clone());
    if equity[first] <= 0 {
        report.reason = Some("nonpositive_first_common_equity");
        return Ok(report);
    }
    let base_price = input.references[matched[first].unwrap()].value;
    // Validate ratios on all matched rows before sampling, so a hidden source
    // overflow cannot be accepted merely because its row was not displayed.
    for j in matched.iter().flatten() {
        if !(input.references[*j].value / base_price * 100.0).is_finite() {
            return Err("nonfinite normalized market index".into());
        }
    }
    let n = matched.len();
    let mut keep = BTreeSet::from([0, n - 1, first, last]);
    if n <= MAX_DISPLAY_POINTS {
        keep.extend(0..n);
    } else {
        let slots = MAX_DISPLAY_POINTS - keep.len();
        for i in 1..=slots {
            keep.insert(i * (n - 1) / (slots + 1));
        }
    }
    let mut previous_display = None;
    for index in keep {
        let selected = matched[index];
        report.display_points.push(ReferencePoint {
            row_index: index,
            observation_time_ns: input.valuations[index].observation_time_ns.clone(),
            session_label: input.valuations[index].session_label.clone(),
            reference_row_index: selected,
            market_index: selected.map(|j| input.references[j].value / base_price * 100.0),
            strategy_index: selected.map(|_| equity[index] as f64 / equity[first] as f64 * 100.0),
            missing_reason: reasons[index],
            missing_rows_before: previous_display
                .map_or(0, |p: usize| prefix[index] - prefix[p + 1]),
        });
        previous_display = Some(index);
    }
    report.available = true;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn input() -> MarketPriceReferenceInput {
        MarketPriceReferenceInput {
            run_id: "fixture".into(),
            candidate_id: "非SMA:矩陣:α".into(),
            valuation_source_hash: "a".repeat(64),
            reference_source_hash: "b".repeat(64),
            feature_id: "independent_config_feature".into(),
            provider: "provider".into(),
            symbol: "symbol".into(),
            max_age_ns: "10".into(),
            valuations: (0..3)
                .map(|i| ValuationRow {
                    observation_time_ns: (i * 10).to_string(),
                    session_label: "2026-01-01".into(),
                    opening_equity_anchor: i == 0,
                    equity_atoms: (100 + i * 10).to_string(),
                })
                .collect(),
            references: vec![reference(10, 2.0), reference(20, 3.0)],
        }
    }
    fn reference(time: i64, value: f64) -> ReferenceRow {
        ReferenceRow {
            event_time_ns: time.to_string(),
            available_time_ns: time.to_string(),
            source_session_label: "2026-01-01".into(),
            value,
        }
    }
    #[test]
    fn anchor_and_full_source_ratios() {
        let r = project_market_price_reference(input()).unwrap();
        assert!(r.available);
        assert!(!r.tradable);
        assert_eq!((r.common_count, r.missing_count), (2, 1));
        assert_eq!(r.display_points[0].market_index, None);
        assert_eq!(r.display_points[1].market_index, Some(100.0));
        assert_eq!(r.display_points[2].market_index, Some(150.0));
        assert_eq!(r.display_points[1].strategy_index, Some(100.0));
        assert_eq!(
            r.display_points[2].strategy_index,
            Some(120.0 / 110.0 * 100.0)
        );
        assert_eq!(r.first_common_time_ns.as_deref(), Some("10"));
    }
    #[test]
    fn future_stale_and_other_sessions_are_missing() {
        let mut i = input();
        i.references = vec![reference(11, 2.0)];
        i.max_age_ns = "0".into();
        let r = project_market_price_reference(i).unwrap();
        assert!(!r.available);
        assert_eq!(r.reason, Some("no_common_valid_point"));
        assert_eq!(r.missing_reasons["reference_stale"], 1);
        let mut i = input();
        i.references[0].source_session_label = "2025-12-31".into();
        let r = project_market_price_reference(i).unwrap();
        assert_eq!(r.common_count, 1);
        assert_eq!(r.first_common_time_ns.as_deref(), Some("20"));
    }
    #[test]
    fn identity_price_and_baseline_fail_closed() {
        let mut i = input();
        i.reference_source_hash = "wrong".into();
        assert!(project_market_price_reference(i).is_err());
        for price in [0.0, -1.0, f64::NAN] {
            let mut i = input();
            i.references[0].value = price;
            assert!(project_market_price_reference(i).is_err());
        }
        let mut i = input();
        i.feature_id.clear();
        assert_eq!(
            project_market_price_reference(i).unwrap().reason,
            Some("source_identity_missing")
        );
        let mut i = input();
        i.valuations[1].equity_atoms = "0".into();
        let r = project_market_price_reference(i).unwrap();
        assert!(!r.available);
        assert!(r.display_points.is_empty());
    }
    #[test]
    fn bounded_sample_retains_endpoints_and_hidden_gap_signal() {
        let mut i = input();
        i.max_age_ns = "0".into();
        i.valuations = (0..5000)
            .map(|n| ValuationRow {
                observation_time_ns: n.to_string(),
                session_label: "2026-01-01".into(),
                equity_atoms: "100".into(),
                opening_equity_anchor: n == 0,
            })
            .collect();
        i.references = (1..5000)
            .filter(|n| *n != 2345)
            .map(|n| reference(n, 2.0))
            .collect();
        let r = project_market_price_reference(i).unwrap();
        assert_eq!((r.common_count, r.missing_count), (4998, 2));
        assert!(r.display_points.len() <= 2000);
        assert!(r.display_points.iter().any(|p| p.row_index == 1));
        assert_eq!(r.display_points.last().unwrap().row_index, 4999);
        assert!(r
            .display_points
            .iter()
            .any(|p| p.missing_rows_before > 0 || p.row_index == 2345 && p.market_index.is_none()));
    }
    #[test]
    fn operation_input_wire_is_strict_and_serializable() {
        let wire = serde_json::to_value(input()).unwrap();
        let parsed: MarketPriceReferenceInput = serde_json::from_value(wire.clone()).unwrap();
        let output = serde_json::to_value(project_market_price_reference(parsed).unwrap()).unwrap();
        assert_eq!(output["schema_version"], "market_price_reference.v1");
        let mut invalid = wire;
        invalid["path"] = serde_json::json!("not accepted");
        assert!(serde_json::from_value::<MarketPriceReferenceInput>(invalid).is_err());
    }
}
