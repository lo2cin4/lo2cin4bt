use super::{
    verify_future_perturbation_invariance, FactorError, FactorInputs, FactorRow, FactorSpec,
    FactorTemplate, InputFingerprints,
};
use crate::{
    computed_fields::{NumericHistory, StoredField},
    formula_indicator::SeriesFormula,
    pit_pipeline::{fracdiff_ffd, AlignedPoint, PitDataset, PitManifest},
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

impl FactorSpec {
    pub(super) fn compile(&self) -> Result<Option<SeriesFormula>, FactorError> {
        let invalid = |s: &str| s.is_empty() || s.trim() != s;
        if [&self.factor_id, &self.version, &self.clock, &self.unit]
            .iter()
            .any(|s| invalid(s))
            || self.inputs.is_empty()
            || self.inputs.iter().any(|(alias, key)| {
                invalid(alias)
                    || invalid(&key.series_id)
                    || key.entity_id.as_deref().is_some_and(invalid)
            })
        {
            return Err(FactorError::Invalid(
                "missing or padded factor identity or binding",
            ));
        }
        for (name, p) in &self.stationarity_params {
            let valid = self.inputs.contains_key(name)
                && (0.0..=1.0).contains(&p.d)
                && p.threshold > 0.0
                && p.threshold <= 1.0;
            if !valid {
                return Err(FactorError::Invalid("invalid frozen FFD parameters"));
            }
        }
        let mut formula = None;
        let names = match &self.expression_or_template {
            FactorTemplate::UsdNetLiquidity {
                walcl_scale,
                treasury_cash_scale,
                on_rrp_scale,
            } => {
                if [walcl_scale, treasury_cash_scale, on_rrp_scale]
                    .iter()
                    .any(|s| !s.is_finite() || **s <= 0.)
                {
                    return Err(FactorError::Invalid(
                        "unit scales must be finite and positive",
                    ));
                }
                BTreeSet::from(["walcl".into(), "treasury_cash".into(), "on_rrp".into()])
            }
            FactorTemplate::Spread { left, right } => BTreeSet::from([left.clone(), right.clone()]),
            FactorTemplate::Ratio {
                numerator,
                denominator,
            } => BTreeSet::from([numerator.clone(), denominator.clone()]),
            FactorTemplate::Formula { expression } => {
                let (compiled, names) =
                    SeriesFormula::compile(expression).map_err(FactorError::Formula)?;
                formula = Some(compiled);
                names
            }
        };
        if !names.iter().eq(self.inputs.keys()) {
            return Err(FactorError::Invalid("template and input aliases differ"));
        }
        Ok(formula)
    }
}

pub(super) struct Frame<'a> {
    spec: &'a FactorSpec,
    formula: Option<SeriesFormula>,
    source_sha256: &'a str,
    columns: BTreeMap<String, Vec<AlignedPoint>>,
}

impl<'a> Frame<'a> {
    pub(super) fn align(
        spec: &'a FactorSpec,
        source: &'a PitDataset,
        policy: &PitManifest,
        decisions: &[i64],
    ) -> Result<Self, FactorError> {
        let formula = spec.compile()?;
        let aligned = source.align(policy, decisions)?;
        let mut columns = BTreeMap::new();
        for (alias, key) in &spec.inputs {
            let points = aligned
                .get(key)
                .ok_or(FactorError::Invalid("unbound PIT series/entity"))?;
            columns.insert(alias.clone(), points.clone());
        }
        Ok(Self {
            spec,
            formula,
            source_sha256: source.source_sha256(),
            columns,
        })
    }

    // Fingerprint selected vintages, including missingness and signed zero.
    // A newer source file may add future releases but cannot change this prefix.
    pub(super) fn fingerprints(&self, len: usize) -> InputFingerprints {
        let mut hash = Sha256::new();
        for (alias, points) in &self.columns {
            hash.update((alias.len() as u64).to_be_bytes());
            hash.update(alias.as_bytes());
            for p in &points[..len] {
                hash.update(p.decision_ts.to_be_bytes());
                hash.update([u8::from(p.obs_date.is_some()), u8::from(p.value.is_some())]);
                if let Some(date) = p.obs_date {
                    hash.update(date.to_epoch_days().to_be_bytes());
                    hash.update(p.visible_ts.unwrap().to_be_bytes());
                    hash.update(p.selection_ts.unwrap().to_be_bytes());
                    hash.update(p.revision_seq.unwrap().to_be_bytes());
                }
                if let Some(x) = p.value {
                    hash.update(x.to_bits().to_be_bytes());
                }
            }
        }
        InputFingerprints {
            pit_data_sha256: self.source_sha256.into(),
            aligned_sha256: format!("{:x}", hash.finalize()),
        }
    }

    fn inputs(&self, start: usize) -> FactorInputs {
        self.columns
            .iter()
            .map(|(name, points)| {
                (
                    name.clone(),
                    points[start..].iter().map(|p| p.value).collect(),
                )
            })
            .collect()
    }

    fn evaluate(&self, raw: &FactorInputs) -> Result<Vec<Option<f64>>, FactorError> {
        let mut columns = BTreeMap::new();
        let len = raw.values().next().unwrap().len();
        let mut transformed = BTreeMap::new();
        for (name, p) in &self.spec.stationarity_params {
            transformed.insert(name, fracdiff_ffd(&raw[name], p.d, p.threshold)?);
        }
        for (name, series) in raw {
            columns.insert(name.as_str(), transformed.get(name).unwrap_or(series));
        }
        let binary = |left: &str, right: &str, op: fn(f64, f64) -> f64| {
            columns[left]
                .iter()
                .zip(columns[right])
                .map(|(&x, &y)| Some(op(x?, y?)).filter(|v| v.is_finite()))
                .collect()
        };
        Ok(match &self.spec.expression_or_template {
            FactorTemplate::UsdNetLiquidity {
                walcl_scale,
                treasury_cash_scale,
                on_rrp_scale,
            } => {
                let (walcl, cash, rrp) = (
                    columns["walcl"],
                    columns["treasury_cash"],
                    columns["on_rrp"],
                );
                (0..len)
                    .map(|i| {
                        Some(
                            walcl[i]? * walcl_scale
                                - cash[i]? * treasury_cash_scale
                                - rrp[i]? * on_rrp_scale,
                        )
                        .filter(|v| v.is_finite())
                    })
                    .collect()
            }
            FactorTemplate::Spread { left, right } => binary(left, right, |x, y| x - y),
            FactorTemplate::Ratio {
                numerator,
                denominator,
            } => binary(numerator, denominator, |x, y| x / y),
            FactorTemplate::Formula { .. } => {
                let mut fields = BTreeMap::new();
                for (name, column) in columns {
                    let values = NumericHistory::from_iter(
                        column.iter().map(|x| x.unwrap_or(f64::NAN)),
                        len,
                    )
                    .map_err(FactorError::Formula)?;
                    fields.insert(name.to_owned(), StoredField::new(values));
                }
                let values = self
                    .formula
                    .as_ref()
                    .unwrap()
                    .evaluate(&fields, len)
                    .map_err(|e| FactorError::Formula(e.to_string()))?;
                values.iter().map(|&v| v.is_finite().then_some(v)).collect()
            }
        })
    }

    fn has_history(&self) -> bool {
        self.formula.is_some() || !self.spec.stationarity_params.is_empty()
    }

    fn row(&self, i: usize, decision_ts: i64, value: Option<f64>) -> FactorRow {
        // All pointwise legs must be available on this same decision grid.
        // A window or conditional may depend on earlier vintages, so publish
        // such results conservatively at the decision itself.
        let visible_ts = value.and_then(|_| {
            if self.has_history() {
                Some(decision_ts)
            } else {
                self.columns
                    .values()
                    .filter_map(|p| p[i].selection_ts)
                    .max()
            }
        });
        FactorRow {
            decision_ts,
            visible_ts,
            value,
        }
    }

    pub(super) fn admit(
        &self,
        decisions: &[i64],
        prefix: &[FactorRow],
    ) -> Result<Vec<FactorRow>, FactorError> {
        if decisions.len() < 2 {
            return Err(FactorError::Invalid("need two decisions for admission"));
        }
        // Pointwise extensions need only the boundary row and tail. Replay
        // the exact seed for recursive DSL operators such as EMA and ATR.
        let start = if self.has_history() {
            0
        } else {
            prefix.len().saturating_sub(1)
        };
        let cutoff = if prefix.is_empty() {
            decisions.len() / 2 - 1
        } else {
            prefix.len() - 1
        };
        let values = verify_future_perturbation_invariance(
            &decisions[start..],
            &self.inputs(start),
            decisions[cutoff],
            |x| self.evaluate(x),
        )?;
        let mut rows = Vec::with_capacity(decisions.len() - prefix.len());
        for (i, value) in (start..).zip(values) {
            let row = self.row(i, decisions[i], value);
            if i >= prefix.len() {
                rows.push(row);
            } else if !prefix[i].identical(&row) {
                return Err(FactorError::HistoryMismatch);
            }
        }
        Ok(rows)
    }

    pub(super) fn replay(&self, decisions: &[i64]) -> Result<FactorRow, FactorError> {
        let i = decisions.len() - 1;
        let values = self.evaluate(&self.inputs(0))?;
        Ok(self.row(i, decisions[i], values[i]))
    }
}
