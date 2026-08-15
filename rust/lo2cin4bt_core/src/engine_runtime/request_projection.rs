use super::*;

pub(super) fn required_action_weights(
    action: &Value,
) -> Result<BTreeMap<String, f64>, EngineRuntimeError> {
    action
        .get("weights")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation(
                "timeline action weights are required".to_string(),
            )
        })?
        .iter()
        .map(|(symbol, value)| {
            value
                .as_f64()
                .map(|weight| (symbol.clone(), weight))
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation(format!(
                        "timeline action weight for {symbol} must be numeric"
                    ))
                })
        })
        .collect()
}

pub(super) fn resolved_params(request: &EngineRequestV2) -> BTreeMap<String, String> {
    request
        .workflow
        .resolved_parameters
        .iter()
        .map(|(key, value)| {
            (
                key.clone(),
                value
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| value.to_string()),
            )
        })
        .collect()
}

pub(super) fn resolved_value<'a>(
    value: Option<&'a Value>,
    request: &'a EngineRequestV2,
) -> Result<&'a Value, EngineRuntimeError> {
    let value = value.ok_or_else(|| {
        EngineRuntimeError::UnsupportedProfile("required decision value is missing".to_string())
    })?;
    if let Some(reference) = value.get("param_ref").and_then(Value::as_str) {
        return request
            .workflow
            .resolved_parameters
            .get(reference)
            .ok_or_else(|| {
                EngineRuntimeError::UnsupportedProfile(format!(
                    "parameter {reference} is unresolved for this EngineRequest"
                ))
            });
    }
    Ok(value)
}

pub(super) fn resolved_i64(
    value: Option<&Value>,
    request: &EngineRequestV2,
) -> Result<i64, EngineRuntimeError> {
    resolved_value(value, request)?.as_i64().ok_or_else(|| {
        EngineRuntimeError::UnsupportedProfile("integer value is required".to_string())
    })
}

pub(super) fn resolved_f64(
    value: Option<&Value>,
    request: &EngineRequestV2,
) -> Result<f64, EngineRuntimeError> {
    resolved_value(value, request)?.as_f64().ok_or_else(|| {
        EngineRuntimeError::UnsupportedProfile("numeric value is required".to_string())
    })
}

pub(super) fn resolved_string(
    value: Option<&Value>,
    request: &EngineRequestV2,
) -> Result<String, EngineRuntimeError> {
    resolved_value(value, request)?
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| {
            EngineRuntimeError::UnsupportedProfile("string value is required".to_string())
        })
}
