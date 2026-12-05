//! Simple interest on the previous close's free, settled account balance.
//! Reference rates are annual fractions, sealed at nanounit precision.
use crate::cash_quantity::{round_half_even, ReducerError};
use crate::exchange_calendar::parse_strict_iso_date;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub rate_feature_id: String,
    pub day_count: DayCount,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DayCount {
    #[serde(rename = "ACT/360")]
    Act360,
    #[serde(rename = "ACT/365")]
    Act365,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Accrual {
    pub policy: Policy,
    pub period_start: String,
    pub period_end: String,
    #[serde(with = "exact_integer")]
    pub fixing_cutoff_ns: i64,
    pub source_row_id: String,
    #[serde(with = "exact_integer")]
    pub available_time_ns: i64,
    #[serde(with = "exact_integer")]
    pub rate_nano: i64,
    #[serde(with = "exact_integer")]
    pub principal_atoms: i64,
    #[serde(with = "exact_integer")]
    pub interest_atoms: i64,
}

impl Accrual {
    pub fn amount(&self, increment: i64) -> Result<i64, ReducerError> {
        let bad = ReducerError::InvalidValue("invalid_idle_cash_accrual");
        if self.available_time_ns >= self.fixing_cutoff_ns || self.source_row_id.is_empty()
            || self.policy.rate_feature_id.is_empty() || self.principal_atoms < 0 || increment <= 0 {
            return Err(bad);
        }
        let date = |s: &str| parse_strict_iso_date(s).map_err(|_| ReducerError::InvalidValue("invalid_accrual_date"));
        let days = (date(&self.period_end)? - date(&self.period_start)?).num_days();
        if days <= 0 { return Err(bad); }
        let basis = match self.policy.day_count { DayCount::Act360 => 360, DayCount::Act365 => 365 };
        let n = i128::from(self.principal_atoms).checked_mul(i128::from(self.rate_nano))
            .and_then(|x| x.checked_mul(i128::from(days))).ok_or(ReducerError::Overflow)?;
        round_half_even(n, basis * 1_000_000_000 * i128::from(increment))?
            .checked_mul(increment).ok_or(ReducerError::Overflow)
    }
}

pub(crate) struct Fixing {
    pub source_row_id: String,
    pub rate_nano: i64,
    pub available_ns: i64,
}

// JCS normalizes JSON numbers through binary64. Keep clocks and ledger atoms
// as canonical decimal strings on the wire, including beyond 2^53.
mod exact_integer {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
        let text = String::deserialize(deserializer)?;
        let value: i64 = text.parse().map_err(serde::de::Error::custom)?;
        if value.to_string() != text { return Err(serde::de::Error::custom("noncanonical decimal integer")); }
        Ok(value)
    }
}

/// Sort by actual publication and use only rows strictly before the fixing close.
pub(crate) fn sealed_curve(
    history: &crate::runtime_market_data_view::WindowReferenceHistory,
    feature: &str,
) -> Result<Vec<Fixing>, String> {
    let values = history.fields.get(feature).ok_or("idle cash rate values missing")?.as_slice();
    let mut curve = Vec::with_capacity(history.rows.len());
    for (index, id, observation, available) in history.rows.values() {
        if id.is_empty() || available < observation || curve.last().is_some_and(|f: &Fixing| f.available_ns >= *available) {
            return Err("ambiguous idle cash fixing identity or time".into());
        }
        let value = values.get(*index).ok_or("idle cash rate missing")?;
        let rate_nano = crate::perpetual_account_data::decimal_to_atoms(&value.to_string(), 9, false)?;
        curve.push(Fixing { source_row_id: id.clone(), rate_nano, available_ns: *available });
    }
    Ok(curve)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn weekend_settled_cash_and_strict_fixing_clock() {
        let mut a = Accrual {
            policy: Policy { rate_feature_id: "curve".into(), day_count: DayCount::Act360 },
            period_start: "2024-02-02".into(), period_end: "2024-02-05".into(),
            fixing_cutoff_ns: 20, source_row_id: "sealed-row".into(), available_time_ns: 19,
            rate_nano: 36_000_000, principal_atoms: 1_000_000, interest_atoms: 300,
        };
        assert_eq!(a.amount(1).unwrap(), 300);
        a.policy.day_count = DayCount::Act365;
        assert_eq!(a.amount(1).unwrap(), 296);
        a.principal_atoms = 0;
        assert_eq!(a.amount(1).unwrap(), 0);
        for late in [20, 21] { a.available_time_ns = late; assert!(a.amount(1).is_err()); }
    }
}
