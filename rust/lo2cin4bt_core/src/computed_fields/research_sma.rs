//! Bounded research facade over the existing computed-field registry operations.
use super::{compute_fields, ComputedFieldError, ComputedFieldSpec};
use std::collections::BTreeMap;
pub const MAX_ROWS: usize = 4096;
pub const MAX_PERIOD: usize = 256;
/// None means warmup. Output is a target weight, never an order or a fill.
pub fn target_weights(
    close: &[f64],
    period: usize,
) -> Result<Vec<Option<f64>>, ComputedFieldError> {
    if close.is_empty()
        || close.len() > MAX_ROWS
        || period == 0
        || period > MAX_PERIOD
        || close.iter().any(|x| !x.is_finite() || *x <= 0.0)
    {
        return Err(ComputedFieldError::InvalidParameter(
            "research SMA bounds/price".into(),
        ));
    }
    let sma = ComputedFieldSpec {
        name: "research_sma".into(),
        op: "indicator.sma".into(),
        source: Some("close".into()),
        period: Some(period),
        ..Default::default()
    };
    let target = ComputedFieldSpec {
        name: "research_target".into(),
        op: "transform.where".into(),
        source: Some("close".into()),
        right_source: Some("research_sma".into()),
        condition: Some("gt".into()),
        true_value: Some(1.0),
        false_value: Some(0.0),
        ..Default::default()
    };
    let values = compute_fields(close, &BTreeMap::new(), &[], close.len(), 1, &[sma, target])?;
    Ok(values["research_sma"]
        .iter()
        .zip(&values["research_target"])
        .map(|(sma, target)| sma.is_finite().then_some(*target))
        .collect())
}
