use super::{optimization, Allocation, Policy, Reference};
use crate::computed_fields::{returns::simple_return, StoredField};
use crate::daily_rank::DailyRankBatchCandidateInput as Candidate;
use crate::engine_request::EngineRequestV2;
use crate::selection::{
    proportional_counts, run_rank_selection, RankSelectionInput, RankSelectionSummary,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// Only a first *scored* open with a sealed, adjacent prior close may use this.
#[derive(Debug, Clone)]
pub(crate) struct OpeningDecision {
    pub session: String,
    pub weights: Vec<f64>,
    pub ranked: Vec<usize>,
    pub selected: Vec<usize>,
    pub audit: Value,
}

struct Snapshot<'a> {
    row: usize,
    symbols: &'a [String],
    fields: &'a BTreeMap<String, StoredField>,
    close: &'a [f64],
    score: &'a [f64],
}

impl Snapshot<'_> {
    fn value(&self, field: &str, row: usize, col: usize) -> f64 {
        self.fields[field].as_slice()[row * self.symbols.len() + col]
    }

    fn buckets(
        &self,
        reference: &Reference,
        ranked: &[usize],
        limit: usize,
        audit: &mut Value,
    ) -> (Vec<usize>, Vec<usize>) {
        let mut sample: Vec<_> = ranked
            .iter()
            .copied()
            .filter(|&i| {
                if let Some(names) = &reference.symbols {
                    names.contains(&self.symbols[i])
                } else {
                    self.value(reference.field.as_ref().unwrap(), self.row, i) == 1.0
                }
            })
            .map(|i| self.score[i])
            .collect();
        if sample.is_empty() {
            audit["exclusion"] = json!("empty_reference_subset");
            return (vec![], vec![]);
        }
        sample.sort_by(f64::total_cmp);
        // Linear empirical quantiles (type 7). Equality belongs to the lower
        // bucket. Repeated boundaries never split ties or create overlap.
        let cuts: Vec<_> = (1..reference.quantiles)
            .map(|q| {
                let numerator = q * (sample.len() - 1);
                let left = numerator / reference.quantiles;
                let f = (numerator % reference.quantiles) as f64 / reference.quantiles as f64;
                sample[left] * (1.0 - f) + sample[(left + 1).min(sample.len() - 1)] * f
            })
            .collect();
        let mut long = Vec::new();
        let mut short = Vec::new();
        for &i in ranked {
            let bucket = 1 + cuts.partition_point(|v| *v < self.score[i]);
            if bucket == reference.long_bucket {
                long.push(i)
            } else if Some(bucket) == reference.short_bucket {
                short.push(i)
            }
        }
        audit["reference_count"] = json!(sample.len());
        audit["breakpoints"] = json!(cuts);
        let (nl, ns) = proportional_counts(long.len(), short.len(), limit);
        short.reverse();
        long.truncate(nl);
        short.truncate(ns);
        (long, short)
    }

    fn volatility(
        &self,
        selected: &[usize],
        target: f64,
        lookback: usize,
        cap: f64,
        optimizer: Option<&super::Sharpe>,
        audit: &mut Value,
    ) -> Vec<f64> {
        let width = self.symbols.len();
        let mut columns = selected.to_vec();
        columns.sort_unstable();
        let mut panel = vec![Vec::new(); columns.len()];
        // Never bridge gaps or pair different dates. Only the contiguous
        // shared suffix ending at this completed close is admissible.
        for t in (self.row.saturating_sub(lookback) + 1..=self.row).rev() {
            if columns.iter().any(|i| {
                ![self.close[t * width + i], self.close[(t - 1) * width + i]]
                    .iter()
                    .all(|p| p.is_finite() && *p > 0.0)
            }) {
                break;
            }
            for (values, &i) in panel.iter_mut().zip(&columns) {
                values.push(simple_return(
                    self.close[t * width + i],
                    self.close[(t - 1) * width + i],
                ));
            }
        }
        let opt = optimizer.map(|o| {
            let rate = self.value(&o.rate, self.row, 0);
            let daily = (rate.is_finite()
                && (1..width).all(|i| self.value(&o.rate, self.row, i) == rate))
            .then_some(rate / o.annualization as f64);
            audit["daily_risk_free"] = json!(daily);
            optimization::Optimizer {
                daily_risk_free: daily,
                min_assets: o.min_assets,
                min_observations: o.min_observations,
            }
        });
        let result = optimization::size(&panel, target, cap, opt);
        audit["observations"] = json!(panel.first().map_or(0, Vec::len));
        audit["shrinkage"] = json!(result.shrinkage);
        audit["fallback_reason"] = json!(result.fallback);
        audit["cap_relaxed"] = json!(result.cap_relaxed);
        if result.cap_relaxed {
            let usable = result.weights.iter().filter(|w| **w > 0.0).count();
            audit["cap_exception"] = json!({"reason":"insufficient_capacity","assets":usable,"max_weight":cap,
                "target_exposure":target,"effective_max_weight":target/usable as f64});
        }
        let mut weights = vec![0.0; width];
        for (&col, w) in columns.iter().zip(result.weights) {
            weights[col] = w;
        }
        weights
    }

    fn decide(
        &self,
        c: &Candidate,
        policy: &Policy,
        eligible: &mut [bool],
        limit: usize,
    ) -> Result<(Vec<usize>, Vec<f64>, Value), String> {
        let width = self.symbols.len();
        let mut audit = json!({});
        let mut basis = vec![1.0; width];
        let second = policy
            .second
            .as_ref()
            .map(|leg| self.fields[&leg.rank_by].as_slice());
        for (i, ok) in eligible.iter_mut().enumerate() {
            *ok &= self.score[i].is_finite()
                && self.close[self.row * width + i].is_finite()
                && second.is_none_or(|v| v[self.row * width + i].is_finite());
            if let Allocation::MarketCap { fields, lag } = &policy.allocation {
                basis[i] = self
                    .row
                    .checked_sub(*lag)
                    .map_or(f64::NAN, |row| self.value(&fields[i], row, i));
                *ok &= basis[i].is_finite() && basis[i] > 0.0;
            }
        }
        let rank = |values: &[f64], ascending: bool, n: usize| {
            run_rank_selection(RankSelectionInput {
                rows: 1,
                cols: width,
                eligible: eligible.to_vec(),
                score: values.to_vec(),
                ascending,
                sizing: c.sizing.clone(),
                top_n: n,
                short_bottom_n: c.short_bottom_n,
                long_gross_exposure: c.long_gross_exposure,
                short_gross_exposure: c.short_gross_exposure,
                position_limit: c.position_limit,
            })
            .map_err(|e| e.to_string())
        };
        let mut primary = rank(self.score, c.ascending, c.top_n)?;
        let ranked = primary.ranked_indices.pop().unwrap();
        audit["eligible_count"] = json!(ranked.len());
        if let (Some(leg), Some(values)) = (&policy.second, second) {
            let start = self.row * width;
            let other = rank(
                &values[start..start + width],
                leg.rank_order == "asc",
                leg.top_n,
            )?;
            audit["primary_indices"] = json!(primary.selected_indices[0]);
            audit["secondary_indices"] = json!(other.selected_indices[0]);
            audit["secondary_share"] = json!(leg.share);
            let weights = primary
                .target_weights
                .iter()
                .zip(other.target_weights)
                .map(|(a, b)| a * (1.0 - leg.share) + b * leg.share)
                .collect();
            return Ok((ranked, weights, audit));
        }
        let (long, short) = if let Some(reference) = &policy.reference {
            self.buckets(reference, &ranked, limit, &mut audit)
        } else {
            primary.selected_indices[0]
                .iter()
                .copied()
                .partition(|&i| primary.target_weights[i] > 0.0)
        };
        match &policy.allocation {
            Allocation::Equal if policy.reference.is_none() => {
                return Ok((ranked, primary.target_weights, audit))
            }
            Allocation::Volatility {
                lookback,
                cap,
                optimizer,
            } => {
                let weights = self.volatility(
                    &long,
                    c.long_gross_exposure,
                    *lookback,
                    *cap,
                    optimizer.as_ref(),
                    &mut audit,
                );
                return Ok((ranked, weights, audit));
            }
            Allocation::MarketCap { lag, .. } => audit["lag_sessions"] = json!(lag),
            Allocation::Score => {
                for (value, score) in basis.iter_mut().zip(self.score) {
                    *value = score.max(0.0);
                }
            }
            Allocation::Equal => {}
        }
        let mut weights = vec![0.0; width];
        for (indices, gross) in [
            (&long, c.long_gross_exposure),
            (&short, -c.short_gross_exposure),
        ] {
            let scale = indices.iter().map(|&i| basis[i]).fold(0.0, f64::max);
            if scale == 0.0 {
                continue;
            }
            let total = indices.iter().map(|&i| basis[i] / scale).sum::<f64>();
            for &i in indices {
                weights[i] =
                    (gross * (basis[i] / scale) / total).clamp(-c.position_limit, c.position_limit);
            }
        }
        Ok((ranked, weights, audit))
    }
}

/// Materialize scheduled targets before the common history/evaluation slice.
/// The account driver still owns every fill and all inter-session drift.
pub(crate) fn prepare(
    request: &EngineRequestV2,
    c: &mut Candidate,
    fields: &BTreeMap<String, StoredField>,
    labels: &[String],
    close: &[f64],
    start: usize,
    rows: usize,
) -> Result<(), String> {
    let plan = &request.strategy.decision_plan;
    let policy = Policy::parse(request)?;
    let symbols = &request.data_requirements.symbols;
    let cols = symbols.len();
    let limit = request.simulation.risk["max_positions"]
        .as_u64()
        .map_or(cols, |n| n as usize);
    for (_, field) in super::roots(plan) {
        if fields
            .get(field)
            .is_none_or(|v| v.as_slice().len() != close.len())
        {
            return Err(format!("missing or unaligned decision field: {field}"));
        }
    }
    if c.rebalance.len() != labels.len()
        || close.len() != cols * labels.len()
        || start + rows > labels.len()
    {
        return Err("rank schedule and history lengths differ".into());
    }
    let trigger = &plan.rebalance["trigger"]["op"];
    // Quarter start denotes the execution session, as does a month-start
    // re-bucketing. The order must use the preceding completed close.
    let on_open = c.execute_next_open
        && (trigger == "calendar.quarter_start" || trigger == "calendar.month_start");
    if on_open {
        c.rebalance.rotate_left(1);
        if let Some(last) = c.rebalance.last_mut() {
            *last = false;
        }
    }
    let mut result = RankSelectionSummary {
        rows,
        cols,
        target_weights: vec![0.0; rows * cols],
        selected_indices: vec![vec![]; rows],
        ranked_indices: vec![vec![]; rows],
        decision_evidence: vec![Value::Null; rows],
    };
    let mut previous = None;
    let prior_close = on_open
        && start > 0
        && request
            .simulation
            .cash_quantity_capability
            .as_ref()
            .is_some_and(|cap| cap["schema_version"] == "cash_quantity_execution.v4");
    for row in start - usize::from(prior_close)..start + rows {
        if !c.rebalance[row] || (c.execute_next_open && row + 1 == start + rows) {
            continue;
        }
        let span = row * cols..(row + 1) * cols;
        let snapshot = Snapshot {
            row,
            symbols,
            fields,
            close,
            score: &c.score[span.clone()],
        };
        let mut eligible = c.eligible[span.clone()].to_vec();
        let (ranked, weights, mut audit) = snapshot.decide(c, &policy, &mut eligible, limit)?;
        c.eligible[span].copy_from_slice(&eligible);
        let membership: Vec<_> = weights
            .iter()
            .enumerate()
            .filter_map(|(i, w)| (*w != 0.0).then_some((i, *w < 0.0)))
            .collect();
        let unchanged = previous.as_ref() == Some(&membership);
        if unchanged && policy.force == Some(false) {
            c.rebalance[row] = false;
            continue;
        }
        audit["membership_unchanged"] = json!(unchanged);
        audit["forced_restore"] = json!(unchanged && policy.force == Some(true));
        audit["decision_session"] = json!(labels[row]);
        audit["allocation_method"] = plan.allocation["method"].clone();
        if let Allocation::MarketCap { lag, .. } = policy.allocation {
            audit["market_cap_session"] = json!(row.checked_sub(lag).map(|i| &labels[i]));
        }
        let selected = membership.iter().map(|(i, _)| *i).collect();
        previous = Some(membership);
        if row < start {
            c.opening = Some(OpeningDecision {
                session: labels[row].clone(),
                weights,
                ranked,
                selected,
                audit,
            });
            continue;
        }
        let r = row - start;
        result.selected_indices[r] = selected;
        result.ranked_indices[r] = ranked;
        result.target_weights[r * cols..(r + 1) * cols].copy_from_slice(&weights);
        result.decision_evidence[r] = audit;
    }
    c.prepared = Some(result);
    Ok(())
}
