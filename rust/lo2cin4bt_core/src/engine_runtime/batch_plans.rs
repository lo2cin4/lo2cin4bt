use super::*;

pub(super) fn include_full_batch_results(input: &RuntimeEngineRequestBatchExecutionInput) -> bool {
    input.result_materialization == ResultMaterializationV1::Full
        && input.artifact_output_dir.is_none()
}

pub(super) fn execute_runtime_engine_request_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    if input.engine_requests.is_empty() {
        return Err(EngineRuntimeError::InvalidRequest(
            "engine_requests must not be empty".to_string(),
        ));
    }
    let routes = input
        .engine_requests
        .iter()
        .map(classify_runtime_route)
        .collect::<Result<Vec<_>, _>>()?;
    let has_derived_binding = input.engine_requests.iter().any(|request| {
        request.strategy.stream_binding.decision_stream_id
            != request.strategy.stream_binding.execution_stream_id
    });
    if has_derived_binding
        && !routes
            .iter()
            .all(|route| *route == RuntimeRoute::SingleAssetSignal)
    {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "derived decision streams are active only for the single-asset next-open signal profile"
                .to_string(),
        ));
    }
    if routes.iter().all(|route| *route == RuntimeRoute::DailyRank) {
        return execute_daily_rank_request_batch(input);
    }
    if routes
        .iter()
        .all(|route| *route == RuntimeRoute::PositionDecisionSameSession)
    {
        return execute_position_decision_same_session_batch(input);
    }
    let can_share_materialized_bundle = source_domain_plan_count(&input) <= 1;
    if can_share_materialized_bundle
        && routes
            .iter()
            .all(|route| *route == RuntimeRoute::ResetTimer)
    {
        return execute_reset_timer_request_batch(input);
    }
    if can_share_materialized_bundle
        && routes
            .iter()
            .all(|route| *route == RuntimeRoute::CalendarSameSession)
    {
        return execute_calendar_same_session_request_batch(input);
    }
    if can_share_materialized_bundle
        && routes
            .iter()
            .all(|route| *route == RuntimeRoute::CalendarOverlay)
    {
        return execute_calendar_overlay_request_batch(input);
    }
    if can_share_materialized_bundle
        && routes
            .iter()
            .all(|route| *route == RuntimeRoute::SingleAssetSignal)
        && signal_requests_share_prepared_stream_contract(&input.engine_requests)?
    {
        return execute_signal_request_batch(input);
    }
    let batch_run_id = input
        .artifact_run_id
        .as_deref()
        .unwrap_or("engine_request_batch");
    let mut results = Vec::with_capacity(input.engine_requests.len());
    for (index, engine_request) in input.engine_requests.into_iter().enumerate() {
        let request_id = engine_request.request_id.clone();
        let strategy_id = engine_request.strategy.strategy_id.clone();
        let market_data_bundle = input
            .source_domain
            .as_ref()
            .map(|context| {
                context
                    .plan_keys
                    .get(index)
                    .and_then(|key| context.bundles.get(key))
                    .cloned()
                    .ok_or_else(|| {
                        EngineRuntimeError::InvalidBundle(format!(
                            "source-domain plan cache is missing candidate {index}"
                        ))
                    })
            })
            .transpose()?
            .unwrap_or_else(|| input.market_data_bundle.clone());
        let result = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
            engine_request,
            market_data_bundle,
            artifact_output_dir: input.artifact_output_dir.clone(),
            artifact_run_id: input
                .artifact_output_dir
                .as_ref()
                .map(|_| format!("{batch_run_id}_{index}")),
        })?;
        results.push(serde_json::json!({
            "request_id": request_id,
            "strategy_id": strategy_id,
            "result": result,
        }));
    }
    Ok(serde_json::json!({
        "request_count": results.len(),
        "execution_mode": "sequential",
        "results": results,
    }))
}

pub(super) fn source_domain_plan_count(input: &RuntimeEngineRequestBatchExecutionInput) -> usize {
    input
        .source_domain
        .as_ref()
        .map(|context| context.bundles.len())
        .unwrap_or(1)
}

pub(super) fn source_domain_candidate_bundles(
    input: &RuntimeEngineRequestBatchExecutionInput,
) -> Result<Vec<&RuntimeMarketDataBundle>, EngineRuntimeError> {
    let Some(context) = &input.source_domain else {
        return Ok(vec![&input.market_data_bundle; input.engine_requests.len()]);
    };
    if context.plan_keys.len() != input.engine_requests.len() {
        return Err(EngineRuntimeError::InvalidBundle(
            "source-domain plan cache cardinality does not match candidates".to_string(),
        ));
    }
    context
        .plan_keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            context.bundles.get(key).ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(format!(
                    "source-domain plan cache is missing candidate {index}"
                ))
            })
        })
        .collect()
}

pub(super) fn signal_requests_share_prepared_stream_contract(
    requests: &[EngineRequestV2],
) -> Result<bool, EngineRuntimeError> {
    let Some(first) = requests.first() else {
        return Ok(false);
    };
    let expected_data_requirements = serde_json::to_value(&first.data_requirements)
        .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
    let expected_binding = serde_json::to_value(&first.strategy.stream_binding)
        .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
    for request in &requests[1..] {
        let current_data_requirements = serde_json::to_value(&request.data_requirements)
            .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
        let current_binding = serde_json::to_value(&request.strategy.stream_binding)
            .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
        if current_data_requirements != expected_data_requirements
            || current_binding != expected_binding
        {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn validate_batch_bundle_and_requests(
    input: &RuntimeEngineRequestBatchExecutionInput,
) -> Result<(), EngineRuntimeError> {
    for request in &input.engine_requests {
        request.validate().map_err(runtime_request_error)?;
        if request.data_requirements.symbols != input.market_data_bundle.symbols {
            return Err(EngineRuntimeError::InvalidBundle(
                "bundle symbols do not match EngineRequest batch".to_string(),
            ));
        }
        let _prepared_runtime_streams =
            prepare_runtime_streams(request, &input.market_data_bundle)?;
    }
    Ok(())
}

pub(super) fn identical_timeline_config(
    requests: &[EngineRequestV2],
) -> Result<TimelineAccountingConfig, EngineRuntimeError> {
    let first = requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let config = timeline_accounting_config(first)?;
    let expected = serde_json::to_value(&config)
        .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
    for request in &requests[1..] {
        let current = serde_json::to_value(timeline_accounting_config(request)?)
            .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
        if current != expected {
            return Err(EngineRuntimeError::InvalidRequest(
                "grouped EngineRequest batch requires identical account, cost, risk and position policy settings"
                    .to_string(),
            ));
        }
    }
    Ok(config)
}
