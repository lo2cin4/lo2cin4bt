use super::*;

pub(super) fn execute(
    input: EngineRequestBatchExecutionV3Input,
    plans: Vec<CompiledRoutePlan>,
    request_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    let batch_started = Instant::now();
    if input.engine_requests.is_empty() {
        return Err(EngineRuntimeError::InvalidRequest(
            "engine_requests must not be empty".to_string(),
        ));
    }
    if input
        .engine_requests
        .iter()
        .any(|request| request.simulation.perpetual_execution_spec.is_some())
    {
        return perpetual_batch::execute(input, &plans, request_id, canceled, progress);
    }
    if plans.iter().all(|plan| plan.cash.is_some()) {
        return batch_plans::execute_cash_quantity_batch(input, &plans, request_id, canceled, progress);
    }
    if input.candidate_artifact_run_ids.is_some() {return Err(EngineRuntimeError::InvalidRequest("cash candidate storage IDs require a cash batch".into()));}
    ensure_cash_quantity_runtime_supported(&input.engine_requests)?;
    let expected_window = input.engine_requests[0].workflow.window.clone();
    let source_seed_window_batch = input.engine_requests.iter().all(|request| {
        request.data_requirements.evaluation_policy.is_some()
            && request
                .strategy
                .decision_plan
                .computed_fields
                .iter()
                .any(|field| field.get("evaluation_domain").is_some())
    });
    let compatible_score_windows = input.engine_requests.iter().all(|request| {
        request.data_requirements.evaluation_policy.is_some()
            && match (&expected_window, &request.workflow.window) {
                (Some(expected), Some(window)) => {
                    expected.start == window.start && expected.end == window.end
                }
                _ => false,
            }
    });
    let identity_requests = input.engine_requests.clone();
    let sealed_content_hash = input.market_data_bundle.seal.content_hash.clone();
    for (request, plan) in input.engine_requests.iter().zip(&plans) {
        request
            .validate_v3_with_plan(*plan)
            .map_err(runtime_request_error)?;
        let _seed_context = evaluation_seed_context(request)?;
        validate_sealed_execution_identity_request(request)?;
        if request.workflow.window != expected_window
            && !source_seed_window_batch
            && !compatible_score_windows
        {
            return Err(EngineRuntimeError::InvalidRequest(
                "EngineRequest batch requires one exact workflow.window".to_string(),
            ));
        }
        validate_v3_reference_identity_binding(request, &input.market_data_bundle)
            .map_err(EngineRuntimeError::SealedExecutionIdentityMismatch)?;
        if request.data_requirements.symbols != input.market_data_bundle.execution_stream.symbols {
            return Err(EngineRuntimeError::InvalidBundle(
                "bundle symbols do not match EngineRequest batch".to_string(),
            ));
        }
    }
    let first_request = &input.engine_requests[0];
    let mut operation_counts = RuntimeMarketDataOperationCounts::default();
    let bundle_replay_started = Instant::now();
    let source_progress = |table: &str, rows: usize| {
        progress(serde_json::json!({
            "request_id":request_id,"stage":"backtester","phase":"source_replay",
            "table_id":table,"rows_processed":rows,"candidate_completed":0,
            "candidate_total":input.engine_requests.len(),
            "elapsed_ms":batch_started.elapsed().as_millis() as u64,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339(),
        }))
    };
    let source_phase_progress = |operation: &str, state: &str| {
        progress(serde_json::json!({
            "request_id":request_id, "stage":"backtester", "phase":"source_preparation_work",
            "operation":operation, "state":state,
            "candidate_completed":0, "candidate_total":input.engine_requests.len(),
            "rows_processed":0, "elapsed_ms":batch_started.elapsed().as_millis() as u64,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339(),
        }))
    };
    let base_bundle = RuntimeMarketDataBundle::from_v3_base_with_control(
        first_request,
        &input.market_data_bundle,
        &input.market_data_bundle_root,
        &mut operation_counts,
        RuntimeReplayControl {
            canceled,
            progress: &source_progress,
            phase_progress: &source_phase_progress,
        },
    )
    .map_err(|error| {
        if canceled() {
            EngineRuntimeError::Canceled
        } else {
            EngineRuntimeError::SealedExecutionIdentityMismatch(error)
        }
    })?;
    progress(
        serde_json::json!({"request_id":request_id,"stage":"backtester",
            "phase":"source_preparation_complete","source_rows":base_bundle.row_count,
            "candidate_completed":0,"candidate_total":input.engine_requests.len(),
            "elapsed_ms":batch_started.elapsed().as_millis() as u64,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339(),
        }),
    );
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    let prepared_progress = |phase: &str, completed: usize| {
        progress(serde_json::json!({
            "request_id":request_id,"stage":"backtester","phase":phase,
            "candidate_prepared":completed,"candidate_completed":0,
            "candidate_total":input.engine_requests.len(),
            "elapsed_ms":batch_started.elapsed().as_millis() as u64,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339(),
        }))
    };
    let source_domain_started = Instant::now();
    for (index, request) in input.engine_requests.iter().enumerate() {
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        validate_bundle_request_binding(request, &base_bundle)?;
        prepared_progress("source_candidate_binding", index + 1);
    }
    let projection_required = input
        .engine_requests
        .iter()
        .map(projection_admission_required)
        .collect::<Vec<_>>();
    let any_projection_required = projection_required.iter().any(|required| *required);
    let all_projection_required = projection_required.iter().all(|required| *required);
    let all_explicit_evaluation_context = input.engine_requests.iter().all(|request| {
        request.data_requirements.evaluation_policy.is_some() && request.workflow.window.is_some()
    });
    if any_projection_required && !all_projection_required {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "batch projection admission requires every candidate to use the sealed as-of route"
                .to_string(),
        ));
    }
    let mut admissions = vec![None; input.engine_requests.len()];
    let mut effective_contexts = vec![None; input.engine_requests.len()];
    if input.engine_requests.len() > 1 && all_projection_required && all_explicit_evaluation_context
    {
        let reference_ids = input
            .market_data_bundle
            .reference_streams
            .iter()
            .map(|stream| stream.feature_id.clone())
            .collect::<BTreeSet<_>>();
        let mut facts_and_roles = Vec::with_capacity(input.engine_requests.len());
        let mut requested_labels_by_candidate = Vec::with_capacity(input.engine_requests.len());
        for request in &input.engine_requests {
            if canceled() {
                return Err(EngineRuntimeError::Canceled);
            }
            if request.data_requirements.evaluation_policy.is_none()
                || request.workflow.window.is_none()
            {
                return Err(EngineRuntimeError::ProjectionEffectiveWindowRequired(
                    "projection_effective_window_required: compatible batch requires explicit evaluation_policy and workflow.window"
                        .to_string(),
                ));
            }
            let facts = base_bundle
                .build_coverage_facts(&request.request_hash, &input.market_data_bundle)
                .map_err(EngineRuntimeError::UnsupportedProfile)?;
            let roles = analyze_strategy_input_roles(
                request,
                &reference_ids,
                &input.market_data_bundle.bundle_id,
                &input.market_data_bundle.seal.content_hash,
            )
            .map_err(EngineRuntimeError::UnsupportedProfile)?;
            let labels =
                requested_projection_labels_for_request(request, &facts.execution_decision_grid)
                    .map_err(EngineRuntimeError::UnsupportedProfile)?;
            if let Some(expected) = requested_labels_by_candidate.first() {
                if &labels != expected {
                    return Err(EngineRuntimeError::InvalidRequest(
                        "EngineRequest batch requires identical requested inclusive score labels"
                            .to_string(),
                    ));
                }
            }
            requested_labels_by_candidate.push(labels);
            facts_and_roles.push((facts, roles));
            prepared_progress("source_projection_facts", facts_and_roles.len());
        }
        let requested_labels = requested_labels_by_candidate
            .first()
            .cloned()
            .ok_or_else(|| {
                EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
            })?;
        let candidate_refs = facts_and_roles
            .iter()
            .map(|(facts, roles)| (facts, roles))
            .collect::<Vec<_>>();
        let common_plan =
            plan_projection_interval_batch_union_for_labels(&candidate_refs, requested_labels)
                .map_err(EngineRuntimeError::UnsupportedProfile)?;
        if common_plan.strict_coverage_status == "empty_required_overlap" {
            return Err(EngineRuntimeError::ProjectionEmptyRequiredOverlap(
                "batch projection has empty required overlap".to_string(),
            ));
        }
        if let Some(gap) = common_plan.internal_projection_gaps.first() {
            return Err(EngineRuntimeError::ProjectionRequiredInternalGap(format!(
                "projection_required_internal_gap: {}:{}:{}",
                gap.stream_id,
                gap.session_label,
                gap.reason.as_deref().unwrap_or("unspecified")
            )));
        }
        for (index, ((facts, roles), request)) in facts_and_roles
            .iter()
            .zip(input.engine_requests.iter())
            .enumerate()
        {
            if canceled() {
                return Err(EngineRuntimeError::Canceled);
            }
            let local_plan = plan_projection_interval_for_labels(
                facts,
                roles,
                requested_labels_by_candidate[index].clone(),
            )
            .map_err(EngineRuntimeError::UnsupportedProfile)?;
            if local_plan.strict_coverage_status == "empty_required_overlap" {
                return Err(EngineRuntimeError::ProjectionEmptyRequiredOverlap(format!(
                    "candidate {} has empty required overlap",
                    index
                )));
            }
            if let Some(gap) = local_plan.internal_projection_gaps.first() {
                return Err(EngineRuntimeError::ProjectionRequiredInternalGap(format!(
                    "projection_required_internal_gap: candidate {} {}:{}:{}",
                    index,
                    gap.stream_id,
                    gap.session_label,
                    gap.reason.as_deref().unwrap_or("unspecified")
                )));
            }
            admissions[index] = Some(admission_from_projection_plan(local_plan.clone()));
            effective_contexts[index] =
                derive_batch_effective_scoring_context(request, &local_plan, &common_plan)
                    .map_err(EngineRuntimeError::UnsupportedProfile)?;
            prepared_progress("source_projection_admission", index + 1);
        }
    } else {
        for (index, request) in input.engine_requests.iter().enumerate() {
            if canceled() {
                return Err(EngineRuntimeError::Canceled);
            }
            if projection_admission_required(request) {
                admissions[index] = Some(
                    derive_projection_admission(request, &base_bundle, &input.market_data_bundle)
                        .map_err(|error| match error {
                        ProjectionAdmissionError::EmptyRequiredOverlap(message) => {
                            EngineRuntimeError::ProjectionEmptyRequiredOverlap(message)
                        }
                        ProjectionAdmissionError::RequiredInternalGap(message) => {
                            EngineRuntimeError::ProjectionRequiredInternalGap(message)
                        }
                        ProjectionAdmissionError::EffectiveWindowRequired(message) => {
                            EngineRuntimeError::ProjectionEffectiveWindowRequired(message)
                        }
                        ProjectionAdmissionError::Unsupported(message) => {
                            EngineRuntimeError::UnsupportedProfile(message)
                        }
                    })?,
                );
            }
            prepared_progress("source_projection_admission", index + 1);
        }
    }
    let mut plan_keys = Vec::with_capacity(input.engine_requests.len());
    let mut bundles = BTreeMap::new();
    for (index, request) in input.engine_requests.iter().enumerate() {
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        let seed_context = evaluation_seed_context_for_effective_context(
            request,
            effective_contexts[index].as_ref(),
        )?;
        let plan_key = base_bundle
            .source_domain_plan_key_for_context(
                request,
                seed_context.as_ref(),
                effective_contexts[index].as_ref(),
            )
            .map_err(EngineRuntimeError::InvalidBundle)?;
        if !bundles.contains_key(&plan_key) {
            let mut candidate_base_bundle = base_bundle.clone();
            candidate_base_bundle.effective_scoring_context = effective_contexts[index].clone();
            let mut materialized = candidate_base_bundle
                .materialize_source_domain_fields_with_counts(
                    request,
                    seed_context.as_ref(),
                    &mut operation_counts,
                )
                .map_err(EngineRuntimeError::InvalidBundle)?;
            apply_planned_history_window(request, &mut materialized, plans[index])?;
            bundles.insert(plan_key.clone(), materialized);
        }
        let candidate_bundle = bundles.get_mut(&plan_key).ok_or_else(|| {
            EngineRuntimeError::InvalidBundle(format!(
                "source-domain plan cache is missing mutable proof candidate {index}"
            ))
        })?;
        candidate_bundle
            .issue_sealed_pre_session_proof(request)
            .map_err(EngineRuntimeError::InvalidBundle)?;
        plan_keys.push(plan_key);
        prepared_progress("source_candidate_materialization", index + 1);
    }
    // Every plan and sealed proof is complete. Keep projected execution data
    // and coverage mappings, but stop retaining raw reference preparation data.
    for bundle in bundles.values_mut() {
        bundle.release_reference_source_frames();
    }
    drop(base_bundle);
    let runtime_bundle = bundles
        .get(plan_keys.first().ok_or_else(|| {
            EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
        })?)
        .cloned()
        .ok_or_else(|| {
            EngineRuntimeError::InvalidBundle(
                "source-domain plan cache is missing the first candidate".to_string(),
            )
        })?;
    let source_domain_cache_evidence = serde_json::json!({
        "schema_version": "source_domain_plan_cache.v1",
        "bundle_replay_count": operation_counts.bundle_replay_count,
        "execution_table_read_count": operation_counts.execution_table_read_count,
        "session_table_read_count": operation_counts.session_table_read_count,
        "eligibility_table_read_count": operation_counts.eligibility_table_read_count,
        "reference_table_read_count": operation_counts.reference_table_read_count,
        "post_replay_file_open_count": operation_counts.post_replay_file_open_count,
        "unique_plan_count": bundles.len(),
        "materialization_count": operation_counts.source_domain_materialization_count,
        "feature_compute_count": operation_counts.source_domain_feature_compute_count,
        "candidate_plan_lookup_count": plan_keys.len(),
    });
    let candidate_total = input.engine_requests.len();
    let chunk_size = recommended_chunk_size(input.workload_plan.as_ref(), candidate_total)?;
    let row_count = runtime_bundle.row_count;
    let control = BatchExecutionControl {
        request_id,
        candidate_total,
        row_count,
        chunk_size,
        started: Instant::now(),
        canceled,
        progress,
        phase_timing_enabled: std::env::var_os("LO2CIN4BT_ENGINE_PHASE_TIMINGS").is_some(),
    };
    control.emit_phase_timing("bundle_replay", bundle_replay_started);
    control.emit_phase_timing("source_domain_materialization", source_domain_started);
    control.emit_phase_timing("request_validation_and_source_domain_setup", batch_started);
    let route_started = Instant::now();
    let distinct_seed_windows = source_seed_window_batch
        && identity_requests
            .windows(2)
            .any(|requests| requests[0].workflow.window != requests[1].workflow.window);
    let mut result = if distinct_seed_windows {
        let batch_run_id = input
            .artifact_run_id
            .as_deref()
            .unwrap_or("engine_request_batch");
        let mut results = Vec::with_capacity(identity_requests.len());
        for (index, engine_request) in identity_requests.iter().cloned().enumerate() {
            control.check_canceled()?;
            let request_id = engine_request.request_id.clone();
            let strategy_id = engine_request.strategy.strategy_id.clone();
            let market_data_bundle = bundles.get(&plan_keys[index]).cloned().ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(format!(
                    "source-domain plan cache is missing candidate {index}"
                ))
            })?;
            let candidate_result =
                execute_runtime_route(plans[index], RuntimeEngineRequestExecutionInput {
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
                "result": candidate_result,
            }));
        }
        serde_json::json!({
            "request_count": results.len(),
            "execution_mode": "sequential",
            "results": results,
        })
    } else {
        execute_runtime_engine_request_batch_with_control(
            RuntimeEngineRequestBatchExecutionInput {
                engine_requests: input.engine_requests,
                market_data_bundle: runtime_bundle,
                source_domain: Some(RuntimeSourceDomainBatchContext {
                    routes: plans,
                    plan_keys,
                    bundles,
                }),
                artifact_output_dir: input.artifact_output_dir,
                artifact_run_id: input.artifact_run_id,
                result_materialization: input.result_materialization,
            },
            &control,
        )?
    };
    control.emit_post_candidate_phase_timing(
        "candidate_route_and_audit_materialization",
        route_started.elapsed().as_millis(),
    );
    let phase_started = Instant::now();
    attach_execution_identities(&mut result, &identity_requests, &sealed_content_hash, true)?;
    attach_projection_admission_diagnostics(&mut result, &identity_requests, &admissions, true)
        .map_err(EngineRuntimeError::Accounting)?;
    attach_batch_effective_scoring_contexts(&mut result, &identity_requests, &effective_contexts)
        .map_err(EngineRuntimeError::Accounting)?;
    control.emit_post_candidate_phase_timing(
        "identity_attachment",
        phase_started.elapsed().as_millis(),
    );
    let phase_started = Instant::now();
    result
        .as_object_mut()
        .ok_or_else(|| {
            EngineRuntimeError::Accounting(
                "EngineRequest batch result must be an object".to_string(),
            )
        })?
        .insert(
            "source_domain_cache".to_string(),
            source_domain_cache_evidence,
        );
    control.emit_post_candidate_phase_timing(
        "batch_result_finalization",
        phase_started.elapsed().as_millis(),
    );
    Ok(result)
}

