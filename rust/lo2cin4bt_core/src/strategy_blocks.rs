//! Pure, bounded strategy logic; calls the canonical computed/condition engine.
use crate::computed_fields::{compute_fields, ComputedFieldSpec};
use crate::daily_rank::{evaluate_condition_at, ConditionTruth, DailyRankConditionInput};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Truth {
    True,
    False,
    Warmup,
}
#[derive(Debug, Serialize)]
pub struct Evaluation {
    pub condition: Truth,
    pub fields: BTreeMap<String, Vec<Option<f64>>>,
}
/// Single-series pure evaluation. Missing values stay distinct from false.
pub fn evaluate(
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &[String],
    specs: &[ComputedFieldSpec],
    condition: &Value,
) -> Result<Evaluation, String> {
    if close.is_empty()
        || close.len() > 4096
        || market_fields.len() > 16
        || specs.len() > 16
        || (!dates.is_empty() && dates.len() != close.len())
        || market_fields.values().any(|v| v.len() != close.len())
    {
        return Err("strategy block input bound exceeded".into());
    }
    let mut budget = 0;
    validate_condition(condition, 0, &mut budget)?;
    let rule: DailyRankConditionInput =
        serde_json::from_value(condition.clone()).map_err(|_| "invalid condition".to_string())?;
    let fields = compute_fields(close, market_fields, dates, close.len(), 1, specs)
        .map_err(|e| e.to_string())?;
    let truth =
        evaluate_condition_at(&rule, &fields, close.len() - 1, 1, 0).map_err(|e| e.to_string())?;
    Ok(Evaluation {
        condition: match truth {
            ConditionTruth::True => Truth::True,
            ConditionTruth::False => Truth::False,
            ConditionTruth::Unknown => Truth::Warmup,
        },
        fields: fields
            .into_iter()
            .map(|(name, values)| {
                (
                    name,
                    values.iter().map(|v| v.is_finite().then_some(*v)).collect(),
                )
            })
            .collect(),
    })
}
fn validate_condition(value: &Value, depth: usize, budget: &mut usize) -> Result<(), String> {
    *budget += 1;
    let object = value.as_object().ok_or("condition object required")?;
    if depth > 4
        || *budget > 24
        || object.keys().any(|k| {
            ![
                "field",
                "left",
                "op",
                "right_field",
                "right",
                "value",
                "all",
                "any",
                "not",
            ]
            .contains(&k.as_str())
        })
    {
        return Err("condition shape or bound invalid".into());
    }
    let groups = ["all", "any", "not"]
        .iter()
        .filter(|k| object.contains_key(**k))
        .count();
    if groups > 0 {
        if groups != 1 || object.len() != 1 {
            return Err("ambiguous condition forms".into());
        }
        if let Some(child) = object.get("not") {
            validate_condition(child, depth + 1, budget)?;
        } else {
            let children = object
                .values()
                .next()
                .unwrap()
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or("condition group required")?;
            for child in children {
                validate_condition(child, depth + 1, budget)?;
            }
        }
    } else if object.len() != 3
        || ["field", "left"]
            .iter()
            .filter(|k| object.contains_key(**k))
            .count()
            != 1
        || ["right_field", "right", "value"]
            .iter()
            .filter(|k| object.contains_key(**k))
            .count()
            != 1
        || !object.contains_key("op")
    {
        return Err("one comparison field/operator/operand required".into());
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shared_blocks_formula_cross_and_warmup() {
        let spec: ComputedFieldSpec = serde_json::from_value(
            serde_json::json!({"name":"ma","op":"indicator.sma","source":"close","period":2}),
        )
        .unwrap();
        let condition = serde_json::json!({"field":"close","op":"cross_up","right_field":"ma"});
        let out = evaluate(
            &[3.0, 2.0, 4.0],
            &std::collections::BTreeMap::new(),
            &[],
            std::slice::from_ref(&spec),
            &condition,
        )
        .unwrap();
        assert_eq!(out.condition, Truth::True);
        assert_eq!(out.fields["ma"], vec![None, Some(2.5), Some(3.0)]);
        let warm = evaluate(
            &[3.0],
            &std::collections::BTreeMap::new(),
            &[],
            &[],
            &condition,
        );
        assert!(warm.is_err());
        let not = serde_json::json!({"not":{"field":"ma","op":"gt","right":0}});
        let warm = evaluate(&[3.0], &BTreeMap::new(), &[], &[spec], &not).unwrap();
        assert_eq!(warm.condition, Truth::Warmup);
        let mut bad = condition.clone();
        bad["right"] = serde_json::json!(0);
        assert!(evaluate(&[3.0, 2.0, 4.0], &BTreeMap::new(), &[], &[], &bad).is_err());
    }
}
