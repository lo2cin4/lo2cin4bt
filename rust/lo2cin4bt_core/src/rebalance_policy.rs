use crate::cash_execution_matcher::ExactWeight;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "Value")]
pub struct RebalancePolicy {
    fraction: ExactWeight,
    initial_full: bool,
}

impl Default for RebalancePolicy {
    fn default() -> Self {
        Self { fraction: ExactWeight { numerator: 1, denominator: 1 }, initial_full: true }
    }
}

impl TryFrom<Value> for RebalancePolicy {
    type Error = &'static str;
    fn try_from(value: Value) -> Result<Self, Self::Error> {
        Self::from_contract(&value)
    }
}

impl RebalancePolicy {
    pub fn from_contract(value: &Value) -> Result<Self, &'static str> {
        let mut result = Self::default();
        if let Some(raw) = value.get("adjustment_fraction") {
            let ratio = ExactWeight::from_json(raw)?;
            if ratio.numerator <= 0 || ratio.numerator > ratio.denominator {
                return Err("adjustment_fraction must be in (0, 1]");
            }
            result.fraction = ratio;
        }
        if let Some(initial) = value.get("initial_entry") {
            result.initial_full = match initial.as_str() {
                Some("full") => true,
                Some("partial") => false,
                _ => return Err("initial_entry must be full or partial"),
            };
        }
        Ok(result)
    }

    pub(crate) fn fraction(&self, entered: bool) -> Option<&ExactWeight> {
        (self.fraction.numerator != self.fraction.denominator && (entered || !self.initial_full))
            .then_some(&self.fraction)
    }

    pub(crate) fn blend(&self, held: &BTreeMap<String, f64>, targets: &mut BTreeMap<String, f64>) {
        if let Some(fraction) = self.fraction(held.values().any(|weight| *weight != 0.0)) {
            let alpha = fraction.numerator as f64 / fraction.denominator as f64;
            for asset in held.keys() {
                targets.entry(asset.clone()).or_insert(0.0);
            }
            for (asset, target) in targets.iter_mut() {
                let old = held.get(asset).copied().unwrap_or(0.0);
                *target = old + alpha * (*target - old);
            }
        }
    }
}
