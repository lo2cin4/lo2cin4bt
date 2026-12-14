use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::cash_execution_matcher::ExactWeight;
use serde_json::Value;

#[derive(Default, Debug, Copy, Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CountRounding {
    #[default]
    Floor,
    Round,
    Ceil,
}

#[derive(Default, Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RankSizing {
    pub long_pct: Option<serde_json::Number>,
    pub short_pct: Option<serde_json::Number>,
    #[serde(default)]
    pub rounding: CountRounding,
    pub max_positions: Option<usize>,
    #[serde(skip)]
    pub(crate) symbol_priority: Vec<usize>,
}

impl RankSizing {
    pub fn from_contract(selection: &Value, method: &str, cap: Option<usize>) -> Result<Self, RankSelectionError> {
        let has = |key: &str| selection.get(key).is_some();
        if !["top_pct", "long_top_pct", "short_bottom_pct", "rounding"].iter().any(|key| has(key)) {
            return Ok(Self::default());
        }
        let signed = crate::cross_sectional::signed(selection, method);
        let long = if signed { "long_top_pct" } else { "top_pct" };
        if (!signed && method != "equal_weight" && !crate::cross_sectional::new_method(method)) || has(if signed { "top_pct" } else { "long_top_pct" })
            || (!signed && has("short_bottom_pct")) || (!has(long) && !has("short_bottom_pct"))
            || (has(long) && (has("top_n") || has("long_top_n")))
            || (has("short_bottom_pct") && has("short_bottom_n")) {
            return Err(RankSelectionError::InvalidSizing);
        }
        let number = |key: &str| selection.get(key).map(|v|
            v.as_number().cloned().ok_or(RankSelectionError::InvalidSizing)).transpose();
        let result = Self {
            long_pct: number(long)?, short_pct: number("short_bottom_pct")?,
            rounding: match selection.get("rounding") {
                None => CountRounding::Floor,
                Some(value) => serde_json::from_value(value.clone()).map_err(|_| RankSelectionError::InvalidSizing)?,
            },
            max_positions: cap,
            symbol_priority: Vec::new(),
        };
        result.ratios()?;
        Ok(result)
    }

    fn ratios(&self) -> Result<[Option<ExactWeight>; 2], RankSelectionError> {
        let parse = |number: &Option<serde_json::Number>| number.as_ref().map(|n| {
            ExactWeight::from_json(&Value::Number(n.clone())).ok()
                .filter(|w| w.numerator > 0 && w.numerator <= w.denominator)
                .ok_or(RankSelectionError::InvalidSizing)
        }).transpose();
        let ratios = [parse(&self.long_pct)?, parse(&self.short_pct)?];
        if let [Some(a), Some(b)] = &ratios {
            if i128::from(a.numerator) * i128::from(b.denominator)
                > i128::from(b.denominator - b.numerator) * i128::from(a.denominator) {
                return Err(RankSelectionError::InvalidSizing);
            }
        }
        Ok(ratios)
    }

    fn count(&self, ratio: Option<&ExactWeight>, fixed: usize, eligible: usize) -> usize {
        let Some(ratio) = ratio else { return fixed.min(eligible) };
        let product = eligible as u128 * ratio.numerator as u128;
        let denominator = ratio.denominator as u128;
        let remainder = product % denominator;
        let increment = match self.rounding {
            CountRounding::Floor => false,
            CountRounding::Round => remainder * 2 >= denominator,
            CountRounding::Ceil => remainder != 0,
        };
        (product / denominator) as usize + usize::from(increment)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct RankSelectionInput {
    pub rows: usize,
    pub cols: usize,
    pub eligible: Vec<bool>,
    pub score: Vec<f64>,
    #[serde(default)]
    pub ascending: bool,
    #[serde(default)]
    pub sizing: crate::selection::RankSizing,
    pub top_n: usize,
    #[serde(default)]
    pub short_bottom_n: usize,
    #[serde(default = "default_long_gross_exposure")]
    pub long_gross_exposure: f64,
    #[serde(default)]
    pub short_gross_exposure: f64,
    #[serde(default = "default_position_limit")]
    pub position_limit: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RankSelectionSummary {
    pub rows: usize,
    pub cols: usize,
    pub target_weights: Vec<f64>,
    pub selected_indices: Vec<Vec<usize>>,
    pub ranked_indices: Vec<Vec<usize>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub decision_evidence: Vec<Value>,
}

#[derive(Debug, Error)]
pub enum RankSelectionError {
    #[error("rank selection rows and cols must be positive")]
    InvalidShape,
    #[error("invalid percentage selection sizing, rounding, or position cap")]
    InvalidSizing,
    #[error("eligible and score arrays must match rows * cols")]
    InvalidArrayLength,
    #[error("position_limit must be finite and non-negative")]
    InvalidPositionLimit,
    #[error("long and short gross exposure must be finite and non-negative")]
    InvalidGrossExposure,
}

fn default_position_limit() -> f64 {
    1.0
}

fn default_long_gross_exposure() -> f64 {
    1.0
}

pub fn run_rank_selection(
    input: RankSelectionInput,
) -> Result<RankSelectionSummary, RankSelectionError> {
    validate_rank_selection_input(&input)?;
    let mut target_weights = vec![0.0; input.rows * input.cols];
    let mut selected_indices = Vec::with_capacity(input.rows);
    let mut ranked_indices = Vec::with_capacity(input.rows);
    let ratios = input.sizing.ratios()?;

    for row in 0..input.rows {
        let start = row * input.cols;
        let mut valid_indices = Vec::new();
        for col in 0..input.cols {
            let idx = start + col;
            let score = input.score[idx];
            if input.eligible[idx] && score.is_finite() {
                valid_indices.push(col);
            }
        }
        valid_indices.sort_by(|left, right| {
            let left_score = input.score[start + *left];
            let right_score = input.score[start + *right];
            left_score
                .partial_cmp(&right_score)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| {
                    let priority = &input.sizing.symbol_priority;
                    if priority.is_empty() { return left.cmp(right); }
                    // Explicit symbol priority stays lexical at the top of
                    // either ranking. Reversing the tail preserves disjointness.
                    let order = priority[*left].cmp(&priority[*right]);
                    if input.ascending { order } else { order.reverse() }
                })
        });
        if !input.ascending {
            valid_indices.reverse();
        }
        let eligible = valid_indices.len();
        let top_n = input.sizing.count(ratios[0].as_ref(), input.top_n, eligible);
        let short_n = input.sizing.count(ratios[1].as_ref(), input.short_bottom_n, eligible);
        let (top_n, short_n) = if ratios.iter().any(Option::is_some) {
            proportional_counts(top_n, short_n, input.sizing.max_positions.unwrap_or(eligible).min(eligible))
        } else {
            let short_n = short_n.min(eligible - top_n);
            if input.sizing.max_positions.is_some_and(|cap| top_n + short_n > cap) {
                return Err(RankSelectionError::InvalidSizing);
            }
            (top_n, short_n)
        };
        let long_selected = valid_indices
            .iter()
            .copied()
            .take(top_n)
            .collect::<Vec<_>>();
        let short_selected = valid_indices
            .iter()
            .rev()
            .copied()
            .filter(|col| !long_selected.contains(col))
            .take(short_n)
            .collect::<Vec<_>>();
        if !long_selected.is_empty() {
            let per_asset_weight =
                (input.long_gross_exposure / long_selected.len() as f64).min(input.position_limit);
            for col in &long_selected {
                target_weights[start + *col] = per_asset_weight;
            }
        }
        if !short_selected.is_empty() {
            let per_asset_weight = (input.short_gross_exposure / short_selected.len() as f64)
                .min(input.position_limit);
            for col in &short_selected {
                target_weights[start + *col] = -per_asset_weight;
            }
        }
        let selected = long_selected
            .into_iter()
            .chain(short_selected)
            .collect::<Vec<_>>();
        selected_indices.push(selected);
        ranked_indices.push(valid_indices);
    }

    Ok(RankSelectionSummary {
        rows: input.rows,
        cols: input.cols,
        target_weights,
        selected_indices,
        ranked_indices,
        decision_evidence: Vec::new(),
    })
}

/// Allocate a leftover slot to the larger fractional remainder. On an equal
/// remainder leave it empty, so exchanging the long and short sides is symmetric.
pub(crate) fn proportional_counts(long: usize, short: usize, cap: usize) -> (usize, usize) {
    let total = long as u128 + short as u128;
    if total <= cap as u128 { return (long, short); }
    let long_quota = long as u128 * cap as u128;
    let short_quota = short as u128 * cap as u128;
    let lr = long_quota % total;
    let sr = short_quota % total;
    ((long_quota / total) as usize + usize::from(lr > sr),
     (short_quota / total) as usize + usize::from(sr > lr))
}

fn validate_rank_selection_input(input: &RankSelectionInput) -> Result<(), RankSelectionError> {
    if input.rows == 0 || input.cols == 0 {
        return Err(RankSelectionError::InvalidShape);
    }
    if !input.sizing.symbol_priority.is_empty() && input.sizing.symbol_priority.len() != input.cols {
        return Err(RankSelectionError::InvalidSizing);
    }
    let expected_len = input.rows * input.cols;
    if input.eligible.len() != expected_len || input.score.len() != expected_len {
        return Err(RankSelectionError::InvalidArrayLength);
    }
    if !input.position_limit.is_finite() || input.position_limit < 0.0 {
        return Err(RankSelectionError::InvalidPositionLimit);
    }
    if !input.long_gross_exposure.is_finite()
        || input.long_gross_exposure < 0.0
        || !input.short_gross_exposure.is_finite()
        || input.short_gross_exposure < 0.0
    {
        return Err(RankSelectionError::InvalidGrossExposure);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rank_selection_matches_daily_rank_desc_tie_order() {
        let summary = run_rank_selection(RankSelectionInput {
            rows: 2,
            cols: 3,
            eligible: vec![true, true, true, true, false, true],
            score: vec![2.0, 3.0, 3.0, f64::NAN, 9.0, 1.0],
            ascending: false,
            sizing: Default::default(),
            top_n: 2,
            short_bottom_n: 0,
            long_gross_exposure: 1.0,
            short_gross_exposure: 0.0,
            position_limit: 0.4,
        })
        .expect("rank selection should run");

        assert_eq!(summary.ranked_indices[0], vec![2, 1, 0]);
        assert_eq!(summary.selected_indices[0], vec![2, 1]);
        assert_eq!(summary.target_weights[0..3], [0.0, 0.4, 0.4]);
        assert_eq!(summary.ranked_indices[1], vec![2]);
        assert_eq!(summary.selected_indices[1], vec![2]);
        assert_eq!(summary.target_weights[3..6], [0.0, 0.0, 0.4]);
    }

    #[test]
    fn rank_selection_supports_ascending_order() {
        let summary = run_rank_selection(RankSelectionInput {
            rows: 1,
            cols: 3,
            eligible: vec![true, true, true],
            score: vec![2.0, 3.0, 1.0],
            ascending: true,
            sizing: Default::default(),
            top_n: 2,
            short_bottom_n: 0,
            long_gross_exposure: 1.0,
            short_gross_exposure: 0.0,
            position_limit: 1.0,
        })
        .expect("rank selection should run");

        assert_eq!(summary.ranked_indices[0], vec![2, 0, 1]);
        assert_eq!(summary.selected_indices[0], vec![2, 0]);
        assert_eq!(summary.target_weights, vec![0.5, 0.0, 0.5]);
    }

    #[test]
    fn rank_selection_supports_disjoint_long_and_short_tails() {
        let summary = run_rank_selection(RankSelectionInput {
            rows: 1,
            cols: 6,
            eligible: vec![true; 6],
            score: vec![6.0, 5.0, 4.0, 3.0, 2.0, 1.0],
            ascending: false,
            sizing: Default::default(),
            top_n: 2,
            short_bottom_n: 2,
            long_gross_exposure: 0.5,
            short_gross_exposure: 0.5,
            position_limit: 0.25,
        })
        .expect("long-short rank selection should run");

        assert_eq!(summary.selected_indices[0], vec![0, 1, 5, 4]);
        assert_eq!(
            summary.target_weights,
            vec![0.25, 0.25, 0.0, 0.0, -0.25, -0.25]
        );
    }
}

#[cfg(test)]
mod wave1_selection {
    use super::*;

    #[test]
    fn percent_cap_is_proportional_and_equal_ties_leave_an_unused_slot() {
        for (eligible, cap, expected) in [(5, 5, 2), (10, 3, 1), (10, 4, 2)] {
            let input: RankSelectionInput = serde_json::from_value(serde_json::json!({
                "rows": 1, "cols": eligible, "eligible": vec![true; eligible],
                "score": (0..eligible).collect::<Vec<_>>(), "top_n": 0,
                "sizing": {"long_pct": 0.5, "short_pct": 0.5, "rounding": "ceil", "max_positions": cap},
                "long_gross_exposure": 0.5, "short_gross_exposure": 0.5
            })).unwrap();
            let weights = run_rank_selection(input).unwrap().target_weights;
            assert_eq!(weights.iter().filter(|w| **w > 0.0).count(), expected);
            assert_eq!(weights.iter().filter(|w| **w < 0.0).count(), expected);
        }
    }

    #[test]
    fn percentages_use_only_eligible_finite_scores_each_row() {
        let mut input: RankSelectionInput = serde_json::from_value(serde_json::json!({
            "rows": 3, "cols": 4, "eligible": [true,true,true,true, true,true,true,false, true,false,false,false],
            "score": [1,2,3,4, 1,2,3,4, 1,2,3,4], "top_n": 0,
            "sizing": {"long_pct": 0.5, "short_pct": 0.5, "rounding": "floor"},
            "long_gross_exposure": 0.5, "short_gross_exposure": 0.5
        })).unwrap();
        input.score[5] = f64::NAN;
        let result = run_rank_selection(input).unwrap();
        assert_eq!(result.target_weights, [-0.25,-0.25,0.25,0.25, -0.5,0.0,0.5,0.0, 0.0,0.0,0.0,0.0]);
    }
    #[test]
    fn percent_counts_round_exact_decimal_and_reserve_disjoint_tails() {
        for (rounding, n, expected) in [("floor", 100, 29), ("round", 5, 1), ("ceil", 5, 2)] {
            let policy = RankSizing::from_contract(&serde_json::json!({"top_pct": 0.29, "rounding": rounding}), "equal_weight", None).unwrap();
            let ratios = policy.ratios().unwrap();
            assert_eq!(policy.count(ratios[0].as_ref(), 0, n), expected);
        }
        for fields in [serde_json::json!({"long_top_pct": 0.6, "short_bottom_pct": 0.5}),
                       serde_json::json!({"long_top_pct": 0.5, "long_top_n": 1}),
                       serde_json::json!({"short_bottom_pct": 0.25, "short_bottom_n": 1})] {
            assert!(RankSizing::from_contract(&fields, "equal_weight_long_short", None).is_err());
        }
    }

}
