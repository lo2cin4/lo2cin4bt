use super::{
    field, nan_history, quantile, ComputedFieldError, ComputedFieldSpec, NumericHistory,
    StoredField,
};
use crate::statistics::{rank_into, sample_moments, RankMethod};
use std::collections::BTreeMap;

pub(crate) fn compute(
    op: &str,
    spec: &ComputedFieldSpec,
    fields: &BTreeMap<String, StoredField>,
    rows: usize,
    cols: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let source = field(
        fields,
        spec.source
            .as_deref()
            .ok_or_else(|| ComputedFieldError::InvalidParameter(format!("{op} requires source")))?,
    )?;
    let mut output = nan_history(rows, cols)?;
    for row in 0..rows {
        let offset = row * cols;
        let mut valid = (0..cols)
            .filter(|col| source[offset + col].is_finite())
            .collect::<Vec<_>>();
        if valid.is_empty() {
            continue;
        }
        match op {
            "cross_section.rank" | "cross_section.percentile" => {
                let ascending = spec.ascending.ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(format!("{op} requires ascending"))
                })?;
                let method = spec
                    .method
                    .as_deref()
                    .ok_or_else(|| {
                        ComputedFieldError::InvalidParameter(format!("{op} requires method"))
                    })?
                    .to_lowercase();
                let method = match method.as_str() {
                    "average" => RankMethod::Average,
                    "dense" => RankMethod::Dense,
                    "ordinal" => RankMethod::Ordinal,
                    _ => {
                        return Err(ComputedFieldError::InvalidParameter(format!(
                            "{op} unsupported method={method}"
                        )))
                    }
                };
                let ranks = &mut output[offset..offset + cols];
                rank_into(
                    &source[offset..offset + cols],
                    &mut valid,
                    ascending,
                    method,
                    |x, y| x.total_cmp(&y).is_eq(),
                    ranks,
                );
                if op == "cross_section.percentile" {
                    for &col in &valid {
                        ranks[col] = if valid.len() == 1 {
                            0.5
                        } else {
                            (ranks[col] - 1.0) / (valid.len() - 1) as f64
                        };
                    }
                }
            }
            "cross_section.zscore" => {
                let (mean, stddev) = sample_moments(valid.iter().map(|col| source[offset + *col]));
                for col in valid {
                    output[offset + col] = if stddev > 0.0 {
                        (source[offset + col] - mean) / stddev
                    } else {
                        0.0
                    };
                }
            }
            "cross_section.winsorize" => {
                let lower = spec.lower.ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(
                        "cross_section.winsorize requires lower".to_string(),
                    )
                })?;
                let upper = spec.upper.ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(
                        "cross_section.winsorize requires upper".to_string(),
                    )
                })?;
                if !(0.0..=1.0).contains(&lower) || !(0.0..=1.0).contains(&upper) || lower > upper {
                    return Err(ComputedFieldError::InvalidParameter(
                        "cross_section.winsorize requires 0 <= lower <= upper <= 1".to_string(),
                    ));
                }
                let mut values = valid
                    .iter()
                    .map(|col| source[offset + *col])
                    .collect::<Vec<_>>();
                values.sort_by(f64::total_cmp);
                let low = quantile(&values, lower);
                let high = quantile(&values, upper);
                for col in valid {
                    output[offset + col] = source[offset + col].clamp(low, high);
                }
            }
            _ => return Err(ComputedFieldError::UnsupportedOperation(op.to_string())),
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_rows_preserve_rank_ties_and_singleton_conventions() {
        let prices = [
            0.,
            3.,
            -0.,
            3.,
            f64::NAN,
            1.,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
        ];
        let fields = BTreeMap::from([(
            "close".into(),
            StoredField::new(NumericHistory::from_slice(&prices).unwrap()),
        )]);
        let run = |op: &str, method: &str| {
            let spec = ComputedFieldSpec {
                source: Some("close".into()),
                ascending: Some(false),
                method: Some(method.into()),
                ..Default::default()
            };
            let out = compute(op, &spec, &fields, 2, 5).unwrap();
            assert!(out[4].is_nan() && out[6..].iter().all(|x| x.is_nan()));
            out
        };
        assert_eq!(
            &run("cross_section.rank", "average")[..4],
            &[3., 1.5, 4., 1.5]
        );
        assert_eq!(&run("cross_section.rank", "dense")[..4], &[2., 1., 3., 1.]);
        assert_eq!(
            &run("cross_section.rank", "ordinal")[..4],
            &[3., 1., 4., 2.]
        );
        let percentile = run("cross_section.percentile", "average");
        assert_eq!(percentile[1], 0.5 / 3.);
        assert_eq!(percentile[5], 0.5);
        let z = run("cross_section.zscore", "");
        assert_eq!(z[0], -1.5 / 3_f64.sqrt());
        assert_eq!(z[5], 0.);
        assert_eq!(
            crate::statistics::average_ranks(&prices[..4]),
            [1.5, 3.5, 1.5, 3.5]
        );
    }
}
