use super::*;

pub(super) fn validate_sealed_execution_identity_request(
    request: &EngineRequestV2,
) -> Result<(), EngineRuntimeError> {
    let has_reference_domain = request
        .strategy
        .decision_plan
        .computed_fields
        .iter()
        .any(|field| {
            field
                .get("evaluation_domain")
                .and_then(|domain| domain.get("kind"))
                .and_then(Value::as_str)
                == Some("reference_stream")
        });
    if has_reference_domain
        && request.strategy.stream_binding.decision_stream_id
            != request.strategy.stream_binding.execution_stream_id
    {
        return Err(EngineRuntimeError::SealedExecutionIdentityMismatch(
            "reference-domain rows are sealed to the destination execution stream; a derived decision stream requires a separately sealed projection".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn attach_execution_identities(
    result: &mut Value,
    requests: &[EngineRequestV2],
    sealed_content_hash: &str,
    batch: bool,
) -> Result<(), EngineRuntimeError> {
    if !batch {
        let request = requests.first().ok_or_else(|| {
            EngineRuntimeError::Accounting(
                "single EngineRequest identity requires one request".to_string(),
            )
        })?;
        if requests.len() != 1 {
            return Err(EngineRuntimeError::Accounting(
                "single EngineRequest identity received multiple requests".to_string(),
            ));
        }
        return attach_single_execution_identity(result, request, sealed_content_hash);
    }

    match result.get("execution_mode").and_then(Value::as_str) {
        Some("grouped") => {
            let candidates = result
                .get_mut("result")
                .and_then(|summary| summary.get_mut("results"))
                .and_then(Value::as_array_mut)
                .ok_or_else(|| {
                    EngineRuntimeError::Accounting(
                        "grouped EngineRequest result is missing candidate results".to_string(),
                    )
                })?;
            attach_candidate_execution_identities(candidates, requests, sealed_content_hash)
        }
        Some("sequential") => {
            let wrappers = result
                .get_mut("results")
                .and_then(Value::as_array_mut)
                .ok_or_else(|| {
                    EngineRuntimeError::Accounting(
                        "sequential EngineRequest result is missing request results".to_string(),
                    )
                })?;
            if wrappers.len() != requests.len() {
                return Err(EngineRuntimeError::Accounting(
                    "sequential EngineRequest identity cardinality does not match requests"
                        .to_string(),
                ));
            }
            let by_candidate = requests
                .iter()
                .map(|request| (request.strategy.strategy_id.as_str(), request))
                .collect::<BTreeMap<_, _>>();
            for wrapper in wrappers {
                let strategy_id = wrapper
                    .get("strategy_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        EngineRuntimeError::Accounting(
                            "sequential EngineRequest strategy_id is missing".to_string(),
                        )
                    })?
                    .to_string();
                let request = by_candidate.get(strategy_id.as_str()).ok_or_else(|| {
                    EngineRuntimeError::Accounting(format!(
                        "sequential EngineRequest result has an unknown strategy_id: {strategy_id}"
                    ))
                })?;
                let execution_result = wrapper.get_mut("result").ok_or_else(|| {
                    EngineRuntimeError::Accounting(
                        "sequential EngineRequest execution result is missing".to_string(),
                    )
                })?;
                attach_single_execution_identity(execution_result, request, sealed_content_hash)?;
            }
            Ok(())
        }
        _ => Err(EngineRuntimeError::Accounting(
            "EngineRequest batch result has an unknown execution_mode".to_string(),
        )),
    }
}

pub(super) fn attach_single_execution_identity(
    result: &mut Value,
    request: &EngineRequestV2,
    sealed_content_hash: &str,
) -> Result<(), EngineRuntimeError> {
    if let Some(candidates) = result.get_mut("results").and_then(Value::as_array_mut) {
        return attach_candidate_execution_identities(
            candidates,
            std::slice::from_ref(request),
            sealed_content_hash,
        );
    }
    let identity = execution_identity_value(request, sealed_content_hash)?;
    result
        .as_object_mut()
        .ok_or_else(|| {
            EngineRuntimeError::Accounting(
                "single EngineRequest result must be an object".to_string(),
            )
        })?
        .insert("execution_identity".to_string(), identity);
    Ok(())
}

pub(super) fn attach_candidate_execution_identities(
    candidates: &mut [Value],
    requests: &[EngineRequestV2],
    sealed_content_hash: &str,
) -> Result<(), EngineRuntimeError> {
    if candidates.len() != requests.len() {
        return Err(EngineRuntimeError::Accounting(
            "EngineRequest execution identity cardinality does not match candidates".to_string(),
        ));
    }
    let by_candidate = requests
        .iter()
        .map(|request| (request.strategy.strategy_id.as_str(), request))
        .collect::<BTreeMap<_, _>>();
    for candidate in candidates {
        let candidate_id = candidate
            .get("candidate_id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                EngineRuntimeError::Accounting(
                    "EngineRequest result candidate_id is missing".to_string(),
                )
            })?;
        let request = by_candidate.get(candidate_id).ok_or_else(|| {
            EngineRuntimeError::Accounting(format!(
                "EngineRequest result has an unknown candidate_id: {candidate_id}"
            ))
        })?;
        let identity = execution_identity_value(request, sealed_content_hash)?;
        candidate
            .as_object_mut()
            .ok_or_else(|| {
                EngineRuntimeError::Accounting(
                    "EngineRequest candidate result must be an object".to_string(),
                )
            })?
            .insert("execution_identity".to_string(), identity);
    }
    Ok(())
}

pub(super) fn execution_identity_value(
    request: &EngineRequestV2,
    sealed_content_hash: &str,
) -> Result<Value, EngineRuntimeError> {
    let bar_time_value = serde_json::to_value(&request.data_requirements.bar_time)
        .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
    Ok(serde_json::json!({
        "candidate_id": request.strategy.strategy_id,
        "engine_request_hash": request.request_hash,
        "market_data_bundle_content_hash": sealed_content_hash,
        "bar_time_contract_hash": canonical_json_hash(&bar_time_value)?,
        "stream_graph_hash": canonical_json_hash(&serde_json::json!({
            "streams": request.data_requirements.bar_time.streams,
            "binding": request.strategy.stream_binding,
        }))?,
        "execution_stream_id": request.strategy.stream_binding.execution_stream_id,
        "decision_stream_id": request.strategy.stream_binding.decision_stream_id,
    }))
}
