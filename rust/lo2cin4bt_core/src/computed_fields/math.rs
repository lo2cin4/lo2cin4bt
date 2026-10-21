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
            if lower > upper {
                return Err(ComputedFieldError::InvalidParameter(
                    "math.clip requires lower <= upper".to_string(),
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
