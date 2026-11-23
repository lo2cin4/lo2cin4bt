use super::{
    collect_history, field, scalar_or_field, ComputedFieldError, ComputedFieldSpec, NumericHistory,
    StoredField,
};
use std::collections::BTreeMap;

pub(crate) fn compute(
    op: &str,
    spec: &ComputedFieldSpec,
    fields: &BTreeMap<String, StoredField>,
    len: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let left = field(
        fields,
        spec.source
            .as_deref()
            .ok_or_else(|| ComputedFieldError::InvalidParameter(format!("{op} requires source")))?,
    )?;
    match op {
        "math.negate" => collect_history(left.iter().map(|value| -value), len),
        "math.abs" => collect_history(left.iter().map(|value| value.abs()), len),
        "math.clip" => {
            let lower = spec.lower.ok_or_else(|| {
                ComputedFieldError::InvalidParameter("math.clip requires lower".to_string())
            })?;
            let upper = spec.upper.ok_or_else(|| {
                ComputedFieldError::InvalidParameter("math.clip requires upper".to_string())
            })?;
            if !lower.is_finite() || !upper.is_finite() || lower > upper {
                return Err(ComputedFieldError::InvalidParameter(
                    "math.clip requires finite lower <= upper".to_string(),
                ));
            }
            collect_history(left.iter().map(|value| value.clamp(lower, upper)), len)
        }
        "math.add" | "math.subtract" | "math.multiply" | "math.divide" => {
            let right = scalar_or_field(fields, spec.right_source.as_deref(), spec.value, len)?;
            collect_history(
                left.iter().zip(right).map(|(left, right)| {
                    if !left.is_finite() || !right.is_finite() {
                        return f64::NAN;
                    }
                    match op {
                        "math.add" => left + right,
                        "math.subtract" => left - right,
                        "math.multiply" => left * right,
                        "math.divide" if right != 0.0 => left / right,
                        "math.divide" => f64::NAN,
                        _ => unreachable!(),
                    }
                }),
                len,
            )
        }
        _ => Err(ComputedFieldError::UnsupportedOperation(op.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::computed_fields::NumericHistory;

    #[test]
    fn math_clip_rejects_nan_and_infinite_bounds_without_panicking() {
        let fields = BTreeMap::from([(
            "close".to_string(),
            StoredField::new(NumericHistory::from_slice(&[1.0, 2.0, 3.0]).unwrap()),
        )]);
        for (lower, upper) in [
            (f64::NAN, 2.0),
            (0.0, f64::NAN),
            (f64::NEG_INFINITY, 2.0),
            (0.0, f64::INFINITY),
            (5.0, 1.0),
        ] {
            let spec = ComputedFieldSpec {
                name: "clipped".to_string(),
                op: "math.clip".to_string(),
                source: Some("close".to_string()),
                lower: Some(lower),
                upper: Some(upper),
                ..ComputedFieldSpec::default()
            };
            let err = compute("math.clip", &spec, &fields, 3).unwrap_err();
            assert!(
                matches!(err, ComputedFieldError::InvalidParameter(_)),
                "expected InvalidParameter for ({lower}, {upper}), got {err:?}"
            );
        }
    }
}
