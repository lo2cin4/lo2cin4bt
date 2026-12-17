use super::FactorError;
use std::collections::BTreeMap;

/// Raw values on a PIT-aligned decision grid, before any factor transforms.
pub type FactorInputs = BTreeMap<String, Vec<Option<f64>>>;

/// Return the exact baseline eligible for publication. Probe each leg
/// independently so equal shocks cannot cancel out in a spread. A null in
/// the suffix is perturbed too, to exercise future availability leakage.
pub fn verify_future_perturbation_invariance(
    decisions: &[i64],
    inputs: &FactorInputs,
    cutoff_ts: i64,
    evaluate: impl Fn(&FactorInputs) -> Result<Vec<Option<f64>>, FactorError>,
) -> Result<Vec<Option<f64>>, FactorError> {
    if decisions.windows(2).any(|w| w[0] >= w[1])
        || inputs.is_empty()
        || inputs
            .values()
            .any(|x| x.len() != decisions.len() || x.iter().flatten().any(|v| !v.is_finite()))
    {
        return Err(FactorError::Invalid("invalid perturbation grid or inputs"));
    }
    let split = decisions.partition_point(|&ts| ts <= cutoff_ts);
    if split == 0 || split == decisions.len() {
        return Err(FactorError::Invalid(
            "perturbation requires both past and future",
        ));
    }
    let run = |x: &FactorInputs| {
        let values = evaluate(x)?;
        if values.len() != decisions.len() {
            return Err(FactorError::Invalid("factor changed decision grid length"));
        }
        Ok(values)
    };
    let baseline = run(inputs)?;
    let mut probe = inputs.clone();
    for (name, original) in inputs {
        for (i, value) in probe.get_mut(name).unwrap()[split..].iter_mut().enumerate() {
            // Opposite sign and a distinct magnitude, even for +/-0 and MAX.
            let x = value.unwrap_or(0.0);
            let magnitude = if x.abs() >= 1.0 {
                x.abs() / (2.0 + i as f64)
            } else {
                1.0 + i as f64
            };
            *value = Some(magnitude.copysign(-x));
        }
        let changed = run(&probe)?;
        for i in 0..split {
            if baseline[i].map(f64::to_bits) != changed[i].map(f64::to_bits) {
                return Err(FactorError::LookAhead {
                    decision_ts: decisions[i],
                    cutoff_ts,
                });
            }
        }
        probe.get_mut(name).unwrap()[split..].copy_from_slice(&original[split..]);
    }
    Ok(baseline)
}
