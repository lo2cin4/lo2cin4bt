use super::*;

pub(super) fn admit_signal<F: AsRef<[f64]>>(
    request: &EngineRequestV2,
    fields: &BTreeMap<String, F>,
    row: usize,
) -> Result<(), EngineRuntimeError> {
    admit_signal_at(request, fields, row, 1, 0)
}

pub(super) fn admit_signal_at<F: AsRef<[f64]>>(
    request: &EngineRequestV2,
    fields: &BTreeMap<String, F>,
    row: usize,
    cols: usize,
    col: usize,
) -> Result<(), EngineRuntimeError> {
    if !strict_prehistory(request) {
        return Ok(());
    }
    let signals = &request.strategy.decision_plan.signals;
    for key in ["entry", "exit"] {
        let Some(value) = signals.get(key) else {
            continue;
        };
        // Each window starts flat. Only the entry root is active then.
        if key == "exit" && signals["conflict_policy"] == "stateful" {
            continue;
        }
        let rule = condition_from_value(value);
        if let Some(field) = unknown_condition_field(&rule, fields, row, cols, col)
            .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?
        {
            return Err(not_ready(key, &field, row));
        }
    }
    Ok(())
}

pub(super) fn admit_position_decision<F: AsRef<[f64]>>(
    request: &EngineRequestV2,
    fields: &BTreeMap<String, F>,
    row: usize,
) -> Result<(), EngineRuntimeError> {
    if !strict_prehistory(request) {
        return Ok(());
    }
    let field = request
        .strategy
        .decision_plan
        .signals
        .get("position_decision")
        .and_then(|value| value.get("field"))
        .and_then(Value::as_str)
        .map(|value| value.trim().to_lowercase())
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation("position_decision.field is required".to_string())
        })?;
    let value = fields
        .get(&field)
        .and_then(|values| values.as_ref().get(row))
        .copied()
        .unwrap_or(f64::NAN);
    if !value.is_finite() {
        return Err(not_ready("position_decision", &field, row));
    }
    Ok(())
}

pub(super) fn admit_rank<F: AsRef<[f64]>>(
    request: &EngineRequestV2,
    fields: &BTreeMap<String, F>,
    rank_by: &str,
    eligible_rule: Option<&DailyRankConditionInput>,
    row: usize,
    cols: usize,
) -> Result<(), EngineRuntimeError> {
    if !strict_prehistory(request) {
        return Ok(());
    }
    let rank_by = rank_by.trim().to_lowercase();
    for col in 0..cols {
        if request.data_requirements.panel_pit.is_some() && fields.get("pit_active")
            .and_then(|v|v.as_ref().get(row * cols + col)) == Some(&0.0) {continue;}
        let score = fields
            .get(&rank_by)
            .and_then(|values| values.as_ref().get(row * cols + col))
            .copied()
            .unwrap_or(f64::NAN);
        if !score.is_finite() {
            return Err(not_ready("rank_by", &rank_by, row));
        }
        if let Some(rule) = eligible_rule {
            if let Some(field) = unknown_condition_field(rule, fields, row, cols, col)
                .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?
            {
                return Err(not_ready("eligible", &field, row));
            }
        }
    }
    Ok(())
}

fn strict_prehistory(request: &EngineRequestV2) -> bool {
    request
        .data_requirements
        .evaluation_policy
        .as_ref()
        .is_some_and(|policy| policy.start_mode == EvaluationStartModeV1::Prehistory)
}

fn not_ready(root: &str, field: &str, row: usize) -> EngineRuntimeError {
    EngineRuntimeError::UnsupportedProfile(format!(
        "prehistory_dependency_not_ready: root={root} field={field} decision_row={row}"
    ))
}

fn unknown_condition_field<F: AsRef<[f64]>>(
    rule: &DailyRankConditionInput,
    fields: &BTreeMap<String, F>,
    row: usize,
    cols: usize,
    col: usize,
) -> Result<Option<String>, crate::daily_rank::DailyRankAccountingError> {
    if crate::daily_rank::evaluate_condition_at(rule, fields, row, cols, col)?
        != crate::daily_rank::ConditionTruth::Unknown
    {
        return Ok(None);
    }
    unknown_operand_field(rule, fields, row, cols, col)
}

fn unknown_operand_field<F: AsRef<[f64]>>(
    rule: &DailyRankConditionInput,
    fields: &BTreeMap<String, F>,
    row: usize,
    cols: usize,
    col: usize,
) -> Result<Option<String>, crate::daily_rank::DailyRankAccountingError> {
    if !rule.all.is_empty() || !rule.any.is_empty() {
        let children = if !rule.all.is_empty() {
            &rule.all
        } else {
            &rule.any
        };
        for child in children {
            if crate::daily_rank::evaluate_condition_at(child, fields, row, cols, col)?
                == crate::daily_rank::ConditionTruth::Unknown
            {
                if let Some(field) = unknown_operand_field(child, fields, row, cols, col)? {
                    return Ok(Some(field));
                }
            }
        }
        return Ok(None);
    }
    if let Some(child) = rule.not.as_deref() {
        if crate::daily_rank::evaluate_condition_at(child, fields, row, cols, col)?
            == crate::daily_rank::ConditionTruth::Unknown
        {
            return unknown_operand_field(child, fields, row, cols, col);
        }
        return Ok(None);
    }

    let left = rule
        .left
        .as_deref()
        .or(rule.field.as_deref())
        .map(|name| name.trim().to_lowercase());
    let right = rule
        .right_field
        .as_deref()
        .map(|name| name.trim().to_lowercase());
    let Some(left) = left else {
        return Ok(None);
    };
    let index = |row: usize| row.checked_mul(cols).and_then(|base| base.checked_add(col));
    let mut operand_rows = vec![row];
    if row > 0
        && rule.op.as_deref().is_some_and(|op| {
            matches!(
                op.trim().to_lowercase().as_str(),
                "crosses_above" | "cross_up" | "crosses_below" | "cross_down"
            )
        })
    {
        operand_rows.push(row - 1);
    }
    for operand_row in operand_rows {
        let Some(index) = index(operand_row) else {
            continue;
        };
        if !field_is_finite(fields, &left, index) {
            return Ok(Some(left));
        }
        if let Some(right) = right.as_deref() {
            if !field_is_finite(fields, right, index) {
                return Ok(Some(right.to_string()));
            }
        }
    }
    Ok(None)
}

fn field_is_finite<F: AsRef<[f64]>>(
    fields: &BTreeMap<String, F>,
    field: &str,
    index: usize,
) -> bool {
    fields
        .get(field)
        .and_then(|values| values.as_ref().get(index))
        .is_some_and(|value| value.is_finite())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaf(left: &str, right_field: &str) -> DailyRankConditionInput {
        DailyRankConditionInput {
            left: Some(left.to_string()),
            op: Some("gt".to_string()),
            right_field: Some(right_field.to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn unknown_condition_diagnostic_names_missing_right_field() {
        let fields = BTreeMap::from([
            ("close".to_string(), vec![3.0]),
            ("sma3".to_string(), vec![f64::NAN]),
        ]);
        let field = unknown_condition_field(&leaf("close", "sma3"), &fields, 0, 1, 0)
            .expect("condition evaluation should succeed");

        assert_eq!(field.as_deref(), Some("sma3"));
    }

    #[test]
    fn unknown_condition_diagnostic_names_missing_left_field() {
        let fields = BTreeMap::from([
            ("close".to_string(), vec![f64::NAN]),
            ("sma3".to_string(), vec![2.0]),
        ]);
        let field = unknown_condition_field(&leaf("close", "sma3"), &fields, 0, 1, 0)
            .expect("condition evaluation should succeed");

        assert_eq!(field.as_deref(), Some("close"));
    }

    #[test]
    fn known_composite_condition_does_not_report_an_unknown_operand() {
        let fields = BTreeMap::from([
            ("close".to_string(), vec![1.0]),
            ("sma3".to_string(), vec![f64::NAN]),
            ("volume".to_string(), vec![1.0]),
        ]);
        let all = DailyRankConditionInput {
            all: vec![
                leaf("close", "sma3"),
                DailyRankConditionInput {
                    left: Some("volume".to_string()),
                    op: Some("gt".to_string()),
                    right: Some(10.0),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let any = DailyRankConditionInput {
            any: vec![
                leaf("close", "sma3"),
                DailyRankConditionInput {
                    left: Some("volume".to_string()),
                    op: Some("gt".to_string()),
                    right: Some(0.0),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        assert_eq!(
            unknown_condition_field(&all, &fields, 0, 1, 0)
                .expect("all condition evaluation should succeed"),
            None
        );
        assert_eq!(
            unknown_condition_field(&any, &fields, 0, 1, 0)
                .expect("any condition evaluation should succeed"),
            None
        );
    }
}
