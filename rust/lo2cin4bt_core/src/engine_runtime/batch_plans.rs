use super::*;
use std::sync::{Arc, Mutex};

type CashSourceMemo = Option<(String, Arc<CashBatchPreparedSource>)>;
static CASH_SOURCE_MEMO: Mutex<CashSourceMemo> = Mutex::new(None);

pub(super) fn include_full_batch_results(input: &RuntimeEngineRequestBatchExecutionInput) -> bool {
    input.result_materialization == ResultMaterializationV1::Full
        && input.artifact_output_dir.is_none()
}

#[cfg(test)]
pub(super) fn execute_runtime_engine_request_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let control = BatchExecutionControl::disabled(
        input.engine_requests.len(),
        input.market_data_bundle.row_count,
    );
    execute_runtime_engine_request_batch_with_control(input, &control)
}

pub(super) fn execute_runtime_engine_request_batch_with_control(
    input: RuntimeEngineRequestBatchExecutionInput,
    control: &BatchExecutionControl<'_>,
) -> Result<Value, EngineRuntimeError> {
    control.check_canceled()?;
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
    validate_managed_artifact_run_id(
        input.artifact_output_dir.as_deref(),
        input.artifact_run_id.as_deref(),
    )?;
    validate_summary_only_artifact_capability(
        input.result_materialization,
        input.artifact_output_dir.as_deref(),
        &routes,
    )?;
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
        return execute_daily_rank_request_batch(input, control);
    }
    if routes
        .iter()
        .all(|route| *route == RuntimeRoute::PositionDecisionSameSession)
    {
        return execute_position_decision_same_session_batch(input);
    }
    if routes
        .iter()
        .all(|route| *route == RuntimeRoute::PositionDecisionNextOpen)
    {
        return execute_position_decision_next_open_batch_with_control(input, control);
    }
    let can_share_materialized_bundle = source_domain_plan_count(&input) <= 1;
    if can_share_materialized_bundle
        && routes
            .iter()
            .all(|route| *route == RuntimeRoute::ResetTimer)
    {
        return execute_reset_timer_request_batch(input, control);
    }
    if can_share_materialized_bundle
        && routes
            .iter()
            .all(|route| *route == RuntimeRoute::CalendarSameSession)
    {
        return execute_calendar_same_session_request_batch(input, control);
    }
    if can_share_materialized_bundle
        && routes
            .iter()
            .all(|route| *route == RuntimeRoute::CalendarOverlay)
    {
        return execute_calendar_overlay_request_batch(input, control);
    }
    if can_share_materialized_bundle
        && routes
            .iter()
            .all(|route| *route == RuntimeRoute::SingleAssetSignal)
        && !input.engine_requests.iter().any(is_preopen_reference_signal_actions)
        && signal_requests_share_prepared_stream_contract(&input.engine_requests)?
    {
        return execute_signal_request_batch_with_control(input, control);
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

fn validate_managed_artifact_run_id(
    artifact_output_dir: Option<&str>,
    artifact_run_id: Option<&str>,
) -> Result<(), EngineRuntimeError> {
    let managed_artifacts = artifact_output_dir.is_some_and(|path| !path.trim().is_empty());
    if managed_artifacts && artifact_run_id.is_none_or(|run_id| run_id.trim().is_empty()) {
        return Err(EngineRuntimeError::InvalidRequest(
            "managed candidate artifacts require a canonical artifact_run_id".to_string(),
        ));
    }
    Ok(())
}

fn validate_summary_only_artifact_capability(
    materialization: ResultMaterializationV1,
    artifact_output_dir: Option<&str>,
    routes: &[RuntimeRoute],
) -> Result<(), EngineRuntimeError> {
    let managed_summary_only = materialization == ResultMaterializationV1::SummaryOnly
        && artifact_output_dir.is_some_and(|path| !path.trim().is_empty());
    if managed_summary_only
        && routes
            .iter()
            .any(|route| *route != RuntimeRoute::SingleAssetSignal)
    {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "candidate_detail_artifact.v1 is supported only for the single-asset signal route; use full materialization"
                .to_string(),
        ));
    }
    Ok(())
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
    let control = BatchExecutionControl::disabled(input.engine_requests.len(), input.market_data_bundle.row_count);
    validate_batch_bundle_and_requests_with_control(input, &control)
}

pub(super) fn validate_batch_bundle_and_requests_with_control(
    input: &RuntimeEngineRequestBatchExecutionInput,
    control: &BatchExecutionControl<'_>,
) -> Result<(), EngineRuntimeError> {
    // Preparation below always uses this invocation's same immutable bundle.
    // Data requirements and stream binding contain the complete stream graph.
    // Request-specific validity and sealed identity checks still run on every hit.
    let mut prepared_contracts = BTreeSet::new();
    for (index, request) in input.engine_requests.iter().enumerate() {
        control.check_canceled()?;
        let candidate_bundle = input
            .source_domain
            .as_ref()
            .and_then(|context| {
                context
                    .plan_keys
                    .get(index)
                    .and_then(|key| context.bundles.get(key))
            })
            .unwrap_or(&input.market_data_bundle);
        validate_runtime_request_for_bundle(request, candidate_bundle)?;
        if request.data_requirements.symbols != candidate_bundle.symbols {
            return Err(EngineRuntimeError::InvalidBundle(
                "bundle symbols do not match EngineRequest batch".to_string(),
            ));
        }
        validate_bundle_request_binding(request, candidate_bundle)?;
        let key = serde_json::to_string(&(
            &request.data_requirements,
            &request.strategy.stream_binding,
            &candidate_bundle.content_hash,
        )).map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
        if prepared_contracts.insert(key) {
            validate_runtime_streams(request, candidate_bundle)?;
        }
        (control.progress)(serde_json::json!({
            "request_id": control.request_id,
            "stage": "backtester",
            "phase": "stream_contract_validation",
            "candidate_validated": index + 1,
            "candidate_total": control.candidate_total,
            "prepared_contract_count": prepared_contracts.len(),
            "candidate_completed": 0,
            "rows_processed": 0,
            "elapsed_ms": control.started.elapsed().as_millis() as u64,
        }));
        control.check_canceled()?;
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

pub(super) fn validate_runtime_request_for_bundle(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
) -> Result<(), EngineRuntimeError> {
    if request.data_requirements.symbols != bundle.symbols {
        return Err(EngineRuntimeError::InvalidBundle("bundle symbols do not match EngineRequest".into()));
    }
    if crate::engine_request::v3_deferred_reference_dependency_fields(request).is_empty() {
        request.validate().map_err(runtime_request_error)
    } else {
        request
            .validate_v3_preparation()
            .map_err(runtime_request_error)?;
        bundle
            .verify_sealed_pre_session_proof(request)
            .map_err(EngineRuntimeError::SealedExecutionIdentityMismatch)
    }
}

/// Batch coordination only. Each account is executed by the existing single-request route.
pub(super) fn execute_cash_quantity_batch(
    input: EngineRequestBatchExecutionV3Input,
    request_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    let storage = input.candidate_artifact_run_ids.as_ref().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("cash_batch_storage_ids_required".into())
    })?;
    let mut candidates = BTreeSet::new();
    let mut paths = BTreeSet::new();
    let first = input.engine_requests.first().ok_or_else(|| EngineRuntimeError::InvalidRequest("cash batch requires requests".into()))?;
    for request in &input.engine_requests {
        // This is request-only admission. Each execution verifies the proof from its sealed bundle.
        request.validate_v3_preparation().map_err(runtime_request_error)?;
        let validation_window = matches!(request.workflow.workflow_id, crate::config::WorkflowId::WalkForwardAnalysis | crate::config::WorkflowId::RollingValidation)
            && matches!(request.workflow.run_scope, crate::engine_request::RunScopeId::ValidationTrainWindow | crate::engine_request::RunScopeId::ValidationTestWindow)
            && request.workflow.window.is_some()
            && input.result_materialization == ResultMaterializationV1::Full
            && request.simulation.cash_quantity_capability.as_ref().is_some_and(|c| matches!(c["schema_version"].as_str(), Some("cash_quantity_execution.v4" | "cash_quantity_execution.v5")) || (c["schema_version"] == "cash_quantity_execution.v3" && c["execution_timing"]["mode"] == "next_bar_open_proxy" && crate::runtime_route::is_single_asset_signal_request(request)))
            && request.workflow.workflow_id == first.workflow.workflow_id
            && request.workflow.run_scope == first.workflow.run_scope
            && request.workflow.window == first.workflow.window
            && serde_json::to_value(&request.data_requirements).ok() == serde_json::to_value(&first.data_requirements).ok()
            && serde_json::to_value(&request.strategy.stream_binding).ok() == serde_json::to_value(&first.strategy.stream_binding).ok()
            && request.simulation.cash_quantity_capability.as_ref().and_then(|c| c.get("stock_price_basis_policy")) == first.simulation.cash_quantity_capability.as_ref().and_then(|c| c.get("stock_price_basis_policy"));
        if (request.workflow.run_scope == crate::engine_request::RunScopeId::Single && first.workflow.run_scope != crate::engine_request::RunScopeId::Single)
            || (request.workflow.run_scope != crate::engine_request::RunScopeId::Single && !validation_window)
            || !candidates.insert(request.strategy.strategy_id.clone())
        {
            return Err(EngineRuntimeError::InvalidRequest(
                "cash batch requires unique resolved single or compatible validation-window finance requests".into(),
            ));
        }
        let path = storage.get(&request.strategy.strategy_id).ok_or_else(|| {
            EngineRuntimeError::InvalidRequest("cash batch storage identity missing".into())
        })?;
        if path.is_empty()
            || path.len() > 96
            || !path.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            || !paths.insert(path.clone())
        {
            return Err(EngineRuntimeError::InvalidRequest(
                "cash batch storage identity invalid or duplicate".into(),
            ));
        }
    }
    if storage.len() != candidates.len() {
        return Err(EngineRuntimeError::InvalidRequest(
            "cash batch storage identity exact-set differs".into(),
        ));
    }
    let total = input.engine_requests.len();
    let mut results = Vec::with_capacity(total);
    let reuse_source = input.market_data_bundle.execution_stream.account_inputs.is_none()
        && input.result_materialization == ResultMaterializationV1::Full
        && input.engine_requests.iter().all(|request|
            (request.workflow.run_scope == crate::engine_request::RunScopeId::Single
                || (request.workflow.workflow_id == crate::config::WorkflowId::WalkForwardAnalysis
                    && request.workflow.run_scope == crate::engine_request::RunScopeId::ValidationTrainWindow))
            && request.data_requirements.symbols.len() == 1
            && request.data_requirements == first.data_requirements
            && request.workflow.window == first.workflow.window
            && request.strategy.stream_binding == first.strategy.stream_binding
            && request.simulation.risk.get("requires_previous_source_session_proof")
                == first.simulation.risk.get("requires_previous_source_session_proof")
            && request.simulation.cash_quantity_capability.as_ref().is_some_and(|c| {
                let compatible = (c["schema_version"] == "cash_quantity_execution.v3"
                    && c["execution_timing"]["mode"] == "next_bar_open_proxy"
                    && crate::runtime_route::is_single_asset_signal_request(request))
                    || (c["schema_version"] == "cash_quantity_execution.v4"
                        && request.workflow.run_scope == crate::engine_request::RunScopeId::ValidationTrainWindow
                        && classify_runtime_route(request).is_ok_and(|route| route == RuntimeRoute::CalendarSameSession));
                compatible && Some(c) == first.simulation.cash_quantity_capability.as_ref()
            }));
    // Only small, concrete matrix requests may reuse data across transport calls.
    // The same source manifest and every underlying file are rehashed on each hit.
    let memo_key = if reuse_source
        && first.workflow.run_scope == crate::engine_request::RunScopeId::Single
        && input.market_data_bundle.tables.execution_rows.row_count <= 16_384 {
        Some(serde_json::to_string(&(
            &input.market_data_bundle_root, &input.market_data_bundle.seal.content_hash,
            &first.data_requirements, &first.strategy.stream_binding, &first.workflow.window,
            &first.simulation.cash_quantity_capability,
            first.simulation.risk.get("requires_previous_source_session_proof"),
        )).map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?)
    } else {
        None
    };
    let execute = |index: usize, canceled: &dyn Fn() -> bool, progress: &dyn Fn(Value), prepared: Option<&mut Option<Arc<CashBatchPreparedSource>>>| {
        let request = &input.engine_requests[index];
        progress(serde_json::json!({"request_id":request_id,"stage":"backtester","phase":"cash_candidate_started",
            "candidate_total":total,"candidate_id":request.strategy.strategy_id,"last_heartbeat_at":chrono::Utc::now().to_rfc3339()}));
        let candidate_progress = |mut event: Value| {
            event["request_id"] = serde_json::json!(request_id);
            event["candidate_index"] = serde_json::json!(index);
            event["candidate_total"] = serde_json::json!(total);
            if let Some(object) = event.as_object_mut() {
                object.remove("candidate_completed");
            }
            progress(event);
        };
        execute_engine_request_v3_with_batch_source(
            EngineRequestExecutionV3Input {
                engine_request: request.clone(),
                market_data_bundle: input.market_data_bundle.clone(),
                market_data_bundle_root: input.market_data_bundle_root.clone(),
                artifact_output_dir: input.artifact_output_dir.clone(),
                artifact_run_id: storage.get(&request.strategy.strategy_id).cloned(),
            },
            input.result_materialization, canceled, &candidate_progress, prepared,
        )
    };
    let mut accept = |index: usize, result| {
        results.push(result);
        progress(serde_json::json!({"request_id":request_id,"stage":"backtester","phase":"cash_candidate_completed",
            "candidate_completed":index+1,"candidate_total":total,"candidate_id":input.engine_requests[index].strategy.strategy_id,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339()}));
        Ok(())
    };
    let mut prepared = memo_key.as_ref().and_then(|key| {
        CASH_SOURCE_MEMO.lock().ok().and_then(|memo|
            memo.as_ref().filter(|(stored, _)| stored == key).map(|(_, source)| Arc::clone(source))
        )
    });
    let start = if reuse_source && prepared.is_none() {
        let result = execute(0, canceled, progress, Some(&mut prepared))?;
        accept(0, result)?;
        if let (Some(key), Some(source)) = (memo_key, prepared.as_ref()) {
            if let Ok(mut memo) = CASH_SOURCE_MEMO.lock() {
                *memo = Some((key, Arc::clone(source)));
            }
        }
        1
    } else {
        0
    };
    let workers = if reuse_source || first.workflow.run_scope == crate::engine_request::RunScopeId::ValidationTrainWindow {
        candidate_workers::width(total - start, input.market_data_bundle.tables.execution_rows.row_count as u64)
    } else {
        1
    };
    candidate_workers::ordered(start..total, workers, canceled, progress, &|index, canceled, progress| {
        let mut source = prepared.clone();
        execute(index, canceled, progress, source.is_some().then_some(&mut source))
    }, accept)?;
    Ok(
        serde_json::json!({"schema_version":"cash_engine_batch.v1","cash_results":results,"executed_count":total,"source_content_hash":input.market_data_bundle.seal.content_hash}),
    )
}

#[cfg(test)]
mod capability_tests {
    use super::{
        validate_managed_artifact_run_id, validate_summary_only_artifact_capability,
        ResultMaterializationV1, RuntimeRoute,
    };

    #[test]
    fn managed_artifacts_require_non_empty_canonical_run_id() {
        assert!(validate_managed_artifact_run_id(Some("C:/managed"), None).is_err());
        assert!(validate_managed_artifact_run_id(Some("C:/managed"), Some(" ")).is_err());
        assert!(validate_managed_artifact_run_id(Some("C:/managed"), Some("run-1")).is_ok());
        assert!(validate_managed_artifact_run_id(None, None).is_ok());
    }

    #[test]
    fn managed_summary_only_artifacts_are_fail_closed_for_unsupported_routes() {
        assert!(validate_summary_only_artifact_capability(
            ResultMaterializationV1::SummaryOnly,
            Some("C:/managed"),
            &[RuntimeRoute::SingleAssetSignal],
        )
        .is_ok());
        assert!(validate_summary_only_artifact_capability(
            ResultMaterializationV1::SummaryOnly,
            Some("C:/managed"),
            &[RuntimeRoute::ResetTimer],
        )
        .is_err());
    }
}
