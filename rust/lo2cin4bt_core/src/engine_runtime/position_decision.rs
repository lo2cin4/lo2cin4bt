use super::*;
use crate::computed_fields::{
    prepare_computed_fields_backed_with_calendars,
    DateView, NumericHistory, StoredField,
};
use crate::exchange_calendar::{
    canonical_calendars_cache_key, resolve_asset_calendars, ExchangeCalendar,
};
use crate::signal_timeline::{
    run_single_asset_next_open_position_decision_batch_with_control,
    run_single_asset_next_open_signal_batch_with_control,
    run_single_asset_next_open_signal_batch_with_control_and_observer_and_audit_sink,
    TrustedSignalTimeline,
};

/// Strategy-only preparation for the existing account matcher. These vectors
/// are not an execution result or a market-data seal; the owning runtime must
/// bind each decision to its validated source bar, window and next activation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionTargetSeries {
    pub candidate_id: String,
    pub targets: Vec<Option<crate::cash_execution_matcher::ExactWeight>>,
    pub hold_until_change: bool,
    /// First finite original decision value in the scoring window, including no-action zero.
    pub first_ready_index: Option<usize>,
}

pub(crate) fn exact_allocation_weight(
    value: &Value,
) -> Result<crate::cash_execution_matcher::ExactWeight, EngineRuntimeError> {
    let fail = || {
        EngineRuntimeError::InvalidAllocation(
            "allocation weight cannot be represented as an exact i64 ratio".into(),
        )
    };
    let raw = value.as_number().ok_or_else(fail)?.to_string();
    let (mantissa, exponent) = match raw.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().map_err(|_| fail())?),
        None => (raw.as_str(), 0),
    };
    let fraction = mantissa.split_once('.').map_or(0, |(_, f)| f.len() as i32);
    let scale = fraction.checked_sub(exponent).ok_or_else(fail)?;
    let mut numerator = mantissa
        .replace('.', "")
        .parse::<i128>()
        .map_err(|_| fail())?;
    let mut denominator = 1_i128;
    let power = 10_i128.checked_pow(scale.unsigned_abs()).ok_or_else(fail)?;
    if scale >= 0 {
        denominator = power;
    } else {
        numerator = numerator.checked_mul(power).ok_or_else(fail)?;
    }
    let (mut a, mut b) = (numerator.checked_abs().ok_or_else(fail)?, denominator);
    while b != 0 {
        (a, b) = (b, a % b);
    }
    Ok(crate::cash_execution_matcher::ExactWeight {
        numerator: i64::try_from(numerator / a).map_err(|_| fail())?,
        denominator: i64::try_from(denominator / a).map_err(|_| fail())?,
    })
}

/// Reuse the existing computed-field graph and signed position-decision
/// evaluator. None means warmup/no-action; Some(0) is an explicit flat target.
/// Configuration weights are converted from canonical JSON numbers, never
/// from a newly rounded financial float. No account calculation occurs here.
pub fn prepare_position_target_series(
    request: &EngineRequestV2,
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    first_decision_row: usize,
) -> Result<PositionTargetSeries, EngineRuntimeError> {
    prepare_position_target_series_with_dates(request, close, market_fields, &DateView::Slice(&[]), first_decision_row)
}

pub(super) fn prepare_position_target_series_with_dates(
    request: &EngineRequestV2,
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &DateView<'_>,
    first_decision_row: usize,
) -> Result<PositionTargetSeries, EngineRuntimeError> {
    request.validate().map_err(runtime_request_error)?;
    validate_position_decision_next_open_actions(request)?;
    if request.data_requirements.symbols.len() != 1 || first_decision_row > close.len() {
        return Err(EngineRuntimeError::InvalidRequest(
            "position targets require one asset and an in-range decision start".into(),
        ));
    }
    let (candidate, first_ready_index) = position_decision_same_session_candidate_with_readiness(
        request,
        close,
        market_fields,
        dates,
        first_decision_row,
    )?;
    let allocation = &request.strategy.decision_plan.allocation;
    let mut configured = Vec::new();
    for name in ["long_weight", "flat_weight", "short_weight"] {
        if let Some(value) = allocation.get(name) {
            let exact = exact_allocation_weight(value)?;
            configured.push((
                value.as_f64().ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation(
                        "allocation weight must be numeric".into(),
                    )
                })?,
                exact,
            ));
        }
    }
    let targets = candidate
        .position_weight_series
        .iter()
        .map(|weight| {
            if weight.is_nan() {
                return Ok(None);
            }
            configured
                .iter()
                .find(|(configured, _)| configured == weight)
                .map(|(_, exact)| Some(exact.clone()))
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation(
                        "position target is not a configured allocation weight".into(),
                    )
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PositionTargetSeries {
        candidate_id: candidate.candidate_id,
        targets,
        hold_until_change: candidate.hold_same_direction,
        first_ready_index,
    })
}

pub(super) fn materialize_and_validate_candidate_audit(
    request: &EngineRequestV2,
    prepared: &PreparedRuntimeStreams,
    decision_candidate: &SingleAssetSignalCandidateInput,
    timeline: &TrustedSignalTimeline,
    existing_validation: &crate::ResultValidationReport,
    execution_bars: &[SourceBar],
    asset: &str,
) -> Result<(Value, crate::ResultValidationReport), EngineRuntimeError> {
    timeline.with_sources(|view| {
        materialize_and_validate_candidate_audit_sources(
            request,
            prepared,
            decision_candidate,
            view.events,
            view.rebalance_audit,
            view.rebalance_trades,
            existing_validation,
            execution_bars,
            asset,
            &|| false,
        )
    })
}

pub(super) fn materialize_and_validate_candidate_audit_sources(
    request: &EngineRequestV2,
    prepared: &PreparedRuntimeStreams,
    decision_candidate: &SingleAssetSignalCandidateInput,
    events: &dyn crate::timeline::event_sources::TimelineEventSource,
    rebalance: &dyn crate::result_validator::ResultRowSource,
    trades: &dyn crate::result_validator::ResultRowSource,
    existing_validation: &crate::ResultValidationReport,
    execution_bars: &[SourceBar],
    asset: &str,
    canceled: &dyn Fn() -> bool,
) -> Result<(Value, crate::ResultValidationReport), EngineRuntimeError> {
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    if existing_validation.status != "valid" || !existing_validation.errors.is_empty() {
        return Err(EngineRuntimeError::Accounting(
            "cannot attach a passed bar-time check to a failed result validation".to_string(),
        ));
    }
    if existing_validation
        .checks
        .iter()
        .any(|check| check.check_id == "bar_time_no_look_ahead")
    {
        return Err(EngineRuntimeError::Accounting(
            "bar-time validation check must be attached exactly once".to_string(),
        ));
    }
    let expected_decisions = expected_bar_time_decisions(prepared, decision_candidate)?;
    let mut audit = build_bar_time_audit(request, prepared)?;
    let trusted_actions = attach_bar_time_action_evidence_from_source(
        &mut audit,
        decision_candidate,
        events,
        asset,
        canceled,
    )?;
    let audit_value = serde_json::to_value(&audit)
        .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    let expected_contract_hash = canonical_json_hash(&request.data_requirements.bar_time)?;
    let expected_graph_hash = canonical_json_hash(&serde_json::json!({
        "streams": request.data_requirements.bar_time.streams,
        "binding": request.strategy.stream_binding,
    }))?;
    let check = crate::result_validator::validate_bar_time_audit_sources(
        &audit_value,
        crate::result_validator::BarTimeSourceValidationContext {
            expected_bar_time_contract_id: &audit.bar_time_contract_id,
            expected_bar_time_contract_hash: &expected_contract_hash,
            expected_stream_graph_hash: &expected_graph_hash,
            expected_execution_stream_id: &prepared.execution_stream_id,
            expected_decision_stream_id: &prepared.decision_stream_id,
            execution_bars,
            expected_decisions: &expected_decisions,
            trusted_actions: &trusted_actions,
            rebalance_audit: rebalance,
            rebalance_trades: trades,
        },
        canceled,
    )
    .map_err(|error| {
        if canceled() {
            EngineRuntimeError::Canceled
        } else {
            EngineRuntimeError::Accounting(error.to_string())
        }
    })?;
    let mut canonical_validation = existing_validation.clone();
    canonical_validation.checks.push(check);
    Ok((audit_value, canonical_validation))
}

fn shared_candidate_descriptors(
    bundle: Option<&crate::signal_timeline::RustArtifactBundle>,
    requests: &[EngineRequestV2],
    results: &[crate::signal_timeline::SingleAssetSignalCompactResult],
) -> Result<Vec<Value>, EngineRuntimeError> {
    let bundle = bundle.ok_or_else(|| {
        EngineRuntimeError::Accounting(
            "summary-only signal batch did not publish shared result tables".to_string(),
        )
    })?;
    let locator_path = bundle.locator_path.as_deref().ok_or_else(|| {
        EngineRuntimeError::Accounting(
            "summary-only signal batch did not publish a locator manifest".to_string(),
        )
    })?;
    if requests.len() != results.len() || requests.len() != bundle.candidate_count {
        return Err(EngineRuntimeError::Accounting(
            "shared result locator candidate count is inconsistent".to_string(),
        ));
    }
    requests
        .iter()
        .zip(results)
        .enumerate()
        .map(|(candidate_index, (request, result))| {
            if request.strategy.strategy_id != result.candidate_id {
                return Err(EngineRuntimeError::Accounting(
                    "shared result locator candidate identity is inconsistent".to_string(),
                ));
            }
            Ok(serde_json::json!({
                "schema_version": "candidate_artifact_descriptor.v1",
                "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                "artifact_type": "backtest_candidate_detail",
                "storage_mode": "shared_columnar",
                "locator_schema": "candidate_detail_locator_manifest.v1",
                "reader": "shared_backtest_detail_reader.v1",
                "run_id": bundle.run_id,
                "candidate_index": candidate_index,
                "candidate_id": result.candidate_id,
                "request_id": request.request_id,
                "request_hash": request.request_hash,
                "locator_path": locator_path,
                "result_table_kernel": "rust_arrow_parquet_bundle.v1",
            }))
        })
        .collect()
}

pub(super) fn execute_signal_request_batch_with_control(
    input: RuntimeEngineRequestBatchExecutionInput,
    control: &BatchExecutionControl<'_>,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests(&input)?;
    let market_data_bundle_hash = input.market_data_bundle.content_hash.clone();
    if input.market_data_bundle.symbols.len() != 1 {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "cross signal execution requires one symbol".to_string(),
        ));
    }
    if !signal_requests_share_prepared_stream_contract(&input.engine_requests)? {
        return Err(EngineRuntimeError::InvalidRequest(
            "grouped signal requests require identical data requirements and stream binding"
                .to_string(),
        ));
    }
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let prepared = prepare_runtime_streams(first_request, &input.market_data_bundle)?;
    for request in &input.engine_requests {
        validate_prepared_profile_binding(request, &prepared)?;
        validate_next_open_signal_actions(request)?;
    }
    let asset = input.market_data_bundle.symbols[0].clone();
    let execution_bars = prepared
        .execution_bars_by_symbol
        .get(&asset)
        .ok_or_else(|| {
            EngineRuntimeError::MarketData("prepared execution stream is missing asset".to_string())
        })?;
    let decision_bars = prepared
        .decision_bars_by_symbol
        .get(&asset)
        .ok_or_else(|| {
            EngineRuntimeError::MarketData("prepared decision stream is missing asset".to_string())
        })?;
    let decision_close = decision_bars
        .iter()
        .map(|bar| bar.close)
        .collect::<Vec<_>>();
    let required_market_fields = required_market_field_names(std::iter::once(first_request));
    let mut decision_market_fields = BTreeMap::from([
        (
            "open".to_string(),
            decision_bars.iter().map(|bar| bar.open).collect(),
        ),
        (
            "high".to_string(),
            decision_bars.iter().map(|bar| bar.high).collect(),
        ),
        (
            "low".to_string(),
            decision_bars.iter().map(|bar| bar.low).collect(),
        ),
        (
            "volume".to_string(),
            decision_bars.iter().map(|bar| bar.volume).collect(),
        ),
    ]);
    if !required_market_fields.is_empty() {
        let close_frame = read_bundle_table(&input.market_data_bundle, "close")?;
        decision_market_fields.extend(feature_market_fields(
            &input.market_data_bundle,
            &close_frame,
            required_market_fields,
        )?);
    }
    let projection = signal_evaluation_projection(first_request, &prepared, &asset)?;
    let decision_start = projection.decision_start;
    let decision_dates = decision_bars.iter().map(|bar| bar.session_label.clone()).collect::<Vec<_>>();
    let mut decision_candidates = Vec::with_capacity(input.engine_requests.len());
    let mut execution_candidates = Vec::with_capacity(input.engine_requests.len());
    let mut computed_field_cache = BTreeMap::new();
    for (index, request) in input.engine_requests.iter().enumerate() {
        control.check_canceled()?;
        let asset_calendars = resolve_asset_calendars(&request.data_requirements)
            .map_err(EngineRuntimeError::InvalidRequest)?;
        let fields = cached_feature_fields_with_calendars(
            &decision_close,
            &decision_market_fields,
            &DateView::Slice(&decision_dates),
            &feature_specs(request)?,
            &mut computed_field_cache,
            Some(&asset_calendars),
        )?;
        super::dependency_readiness::admit_signal(request, &fields, decision_start)?;
        let mut decision_candidate = single_signal_candidate_with_fields(
            request,
            &fields,
            request.strategy.strategy_id.clone(),
            decision_close.len(),
        )?;
        mask_signal_candidate_to_workflow_window(request, decision_bars, &mut decision_candidate)?;
        execution_candidates.push(remap_signal_candidate_to_execution(
            decision_candidate.clone(),
            decision_bars,
            execution_bars.len(),
        )?);
        decision_candidates.push(decision_candidate);
        if (index + 1) % control.chunk_size.max(1) == 0 || index + 1 == input.engine_requests.len()
        {
            control.emit_signal_preparation_progress(index + 1);
        }
    }
    let SignalEvaluationProjection {
        prepared,
        execution_start,
        execution_rows,
        decision_start,
        decision_rows,
    } = projection;
    let decision_candidates = decision_candidates
        .into_iter()
        .map(|candidate| {
            slice_signal_candidate(candidate, decision_start, decision_rows, "decision")
        })
        .collect::<Result<Vec<_>, _>>()?;
    let execution_candidates = execution_candidates
        .into_iter()
        .map(|candidate| {
            slice_signal_candidate(candidate, execution_start, execution_rows, "execution")
        })
        .collect::<Result<Vec<_>, _>>()?;
    let execution_bars = prepared
        .execution_bars_by_symbol
        .get(&asset)
        .ok_or_else(|| {
            EngineRuntimeError::MarketData(
                "evaluation execution stream is missing asset".to_string(),
            )
        })?;
    let mut config = identical_timeline_config(&input.engine_requests)?;
    config.session_label_by_event_time = execution_bars
        .iter()
        .map(|bar| (bar.event_timestamp.clone(), bar.session_label.clone()))
        .collect();
    let on_candidate_completed = |completed: usize| {
        control.emit_candidate_progress(completed);
    };
    let summary_only_artifacts = input
        .artifact_output_dir
        .as_ref()
        .is_some_and(|path| !path.trim().is_empty());
    let requests_for_artifacts = input.engine_requests.clone();
    let decision_candidates_for_artifacts = decision_candidates.clone();
    let mut candidate_observer =
        |index: usize,
         candidate_id: &str,
         timeline: crate::signal_timeline::CandidateAuditView<'_>,
         result: &mut crate::signal_timeline::SingleAssetSignalCompactResult|
         -> Result<Option<Value>, crate::signal_timeline::SignalTimelineError> {
            let request = &requests_for_artifacts[index];
            let audit = materialize_and_validate_candidate_audit_sources(
                request,
                &prepared,
                &decision_candidates_for_artifacts[index],
                timeline.events,
                timeline.rebalance_audit,
                timeline.rebalance_trades,
                timeline.validation,
                execution_bars,
                &asset,
                control.canceled,
            )
            .map(|(audit, canonical_validation)| {
                *timeline.validation = canonical_validation.clone();
                result.result_validation = canonical_validation;
                audit
            })
            .map_err(|error| {
                crate::signal_timeline::SignalTimelineError::ArtifactExport(error.to_string())
            })?;
            let _ = candidate_id;
            Ok(Some(audit))
        };
    let mut summary = if summary_only_artifacts {
        run_single_asset_next_open_signal_batch_with_control_and_observer_and_audit_sink(
            SingleAssetSignalBatchInput {
                config,
                asset: asset.clone(),
                dates: execution_bars
                    .iter()
                    .map(|bar| bar.event_timestamp.clone())
                    .collect(),
                open: execution_bars.iter().map(|bar| bar.open).collect(),
                close: execution_bars.iter().map(|bar| bar.close).collect(),
                include_full_results: include_full_batch_results(&input),
                artifact_output_dir: input.artifact_output_dir,
                artifact_run_id: input.artifact_run_id,
                candidates: execution_candidates,
            },
            control.chunk_size,
            control.canceled,
            &on_candidate_completed,
            Some(&mut candidate_observer),
            None,
        )
    } else {
        run_single_asset_next_open_signal_batch_with_control(
            SingleAssetSignalBatchInput {
                config,
                asset: asset.clone(),
                dates: execution_bars
                    .iter()
                    .map(|bar| bar.event_timestamp.clone())
                    .collect(),
                open: execution_bars.iter().map(|bar| bar.open).collect(),
                close: execution_bars.iter().map(|bar| bar.close).collect(),
                include_full_results: include_full_batch_results(&input),
                artifact_output_dir: input.artifact_output_dir,
                artifact_run_id: input.artifact_run_id,
                candidates: execution_candidates,
            },
            control.chunk_size,
            control.canceled,
            &on_candidate_completed,
        )
    }
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    if summary.results.len() != input.engine_requests.len()
        || (!summary_only_artifacts
            && summary.trusted_timelines.len() != input.engine_requests.len())
    {
        return Err(EngineRuntimeError::Accounting(
            "grouped signal result cardinality does not match requests".to_string(),
        ));
    }
    let mut candidate_audits = Vec::with_capacity(input.engine_requests.len());
    let mut audit_and_validation_ms = 0u128;
    let mut result_shaping_ms = 0u128;
    if !summary_only_artifacts {
        for (index, request) in input.engine_requests.iter().enumerate() {
            let result = &mut summary.results[index];
            let phase_started = std::time::Instant::now();
            let existing_validation = result
                .timeline
                .as_ref()
                .map(|timeline| &timeline.result_validation)
                .unwrap_or(&result.result_validation);
            let (audit_value, canonical_validation) = materialize_and_validate_candidate_audit(
                request,
                &prepared,
                &decision_candidates[index],
                &summary.trusted_timelines[index],
                existing_validation,
                execution_bars,
                &asset,
            )?;
            if let Some(timeline) = result.timeline.as_mut() {
                timeline.result_validation = canonical_validation.clone();
            }
            result.result_validation = canonical_validation;
            let elapsed = phase_started.elapsed().as_millis();
            audit_and_validation_ms = audit_and_validation_ms.saturating_add(elapsed);
            let phase_started = std::time::Instant::now();
            candidate_audits.push(serde_json::json!({
                "candidate_id": result.candidate_id,
                "request_id": request.request_id,
                "audit": audit_value,
            }));
            result_shaping_ms =
                result_shaping_ms.saturating_add(phase_started.elapsed().as_millis());
        }
    }
    control.emit_post_candidate_phase_timing(
        "audit_materialization_and_validation",
        audit_and_validation_ms,
    );
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let request_count = request_ids.len();
    let candidate_artifact_index = if summary_only_artifacts {
        Value::Array(shared_candidate_descriptors(
            summary.artifact_bundle.as_ref(),
            &input.engine_requests,
            &summary.results,
        )?)
    } else {
        Value::Null
    };
    let mut summary_value = serde_json::to_value(&summary).map_err(|error| {
        EngineRuntimeError::Accounting(format!(
            "summary serialization failed before locator attachment: {error}"
        ))
    })?;
    if summary_only_artifacts {
        summary_value
            .as_object_mut()
            .ok_or_else(|| {
                EngineRuntimeError::Accounting(
                    "summary serialization did not produce an object".to_string(),
                )
            })?
            .insert(
                "candidate_artifact_index".to_string(),
                candidate_artifact_index.clone(),
            );
    }
    let phase_started = std::time::Instant::now();
    let mut result = serde_json::json!({
        "request_count": request_count,
        "execution_mode": "grouped",
        "shape": "signal_timeline",
        "request_ids": request_ids,
        "bar_time_audits": if summary_only_artifacts { Value::Null } else { Value::Array(candidate_audits) },
        "candidate_artifact_index": candidate_artifact_index,
        "derived_bar_cache": {
            "schema_version": "derived_bar_cache.v1",
            "enabled": prepared.aggregated,
            "build_count": 1,
            "candidate_count": request_count,
            "market_data_bundle_hash": market_data_bundle_hash,
            "stream_graph_hash": canonical_json_hash(&serde_json::json!({
                "streams": first_request.data_requirements.bar_time.streams,
                "binding": first_request.strategy.stream_binding,
            }))?,
        },
        "computed_field_cache": {
            "schema_version": "computed_field_cache.v1",
            "enabled": true,
            "unique_field_count": computed_field_cache.len(),
            "candidate_count": request_count,
        },
        "result": summary_value,
    });
    if let Some(object) = result.as_object_mut() {
        if summary_only_artifacts {
            object.remove("bar_time_audits");
        } else {
            object.remove("candidate_artifact_index");
        }
    }
    result_shaping_ms = result_shaping_ms.saturating_add(phase_started.elapsed().as_millis());
    control.emit_post_candidate_phase_timing("result_shaping", result_shaping_ms);
    Ok(result)
}

pub(super) fn execute_position_decision_same_session_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests(&input)?;
    if input.market_data_bundle.symbols.len() != 1 {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "same-session position decision execution requires one symbol".to_string(),
        ));
    }
    for request in &input.engine_requests {
        validate_position_decision_same_session_actions(request)?;
    }
    let flatten_at_close = input.engine_requests.first().and_then(|request| request.simulation.fill_model.get("actions")).and_then(Value::as_array).is_some_and(|actions| actions.len() == 2);
    if input.engine_requests.iter().any(|request| request.simulation.fill_model.get("actions").and_then(Value::as_array).is_none_or(|actions| (actions.len() == 2) != flatten_at_close)) {
        return Err(EngineRuntimeError::UnsupportedProfile("position decision batch requires one close policy".to_string()));
    }
    let candidate_bundles = source_domain_candidate_bundles(&input)?;
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let first_evaluation = evaluation_bundle(first_request, candidate_bundles[0])?;
    let close_frame = read_bundle_table(&first_evaluation, "close")?;
    let open_frame = read_bundle_table(&first_evaluation, "open")?;
    let dates = aligned_dates(&first_evaluation, &close_frame, &open_frame)?;
    let asset = first_evaluation.symbols[0].clone();
    let open = table_price_column(&open_frame, &asset)?;
    let close = table_price_column(&close_frame, &asset)?;
    let mut candidates = Vec::with_capacity(input.engine_requests.len());
    for (request, candidate_bundle) in input
        .engine_requests
        .iter()
        .zip(candidate_bundles.iter().copied())
    {
        let candidate_close_frame = read_bundle_table(candidate_bundle, "close")?;
        let candidate_dates = bundle_time_strings(candidate_bundle, &candidate_close_frame)?;
        let candidate_close = table_price_column(&candidate_close_frame, &asset)?;
        let required = required_market_field_names(std::iter::once(request));
        let market_fields =
            feature_market_fields(candidate_bundle, &candidate_close_frame, required)?;
        let (evaluation_start, evaluation_rows) =
            evaluation_row_range(request, candidate_bundle, &candidate_close_frame)?;
        let mut candidate = position_decision_same_session_candidate(
            request,
            &candidate_close,
            &market_fields,
            &DateView::Slice(&candidate_dates),
            evaluation_start,
        )?;
        slice_position_decision_candidate(&mut candidate, evaluation_start, evaluation_rows)?;
        if candidate_dates[evaluation_start..evaluation_start + evaluation_rows] != dates {
            return Err(EngineRuntimeError::InvalidBundle(
                "position decision candidate evaluation sessions do not match".to_string(),
            ));
        }
        if candidate_close[evaluation_start..evaluation_start + evaluation_rows] != close {
            return Err(EngineRuntimeError::InvalidBundle(
                "position decision candidates do not share one execution price stream".to_string(),
            ));
        }
        candidates.push(candidate);
    }
    let mut config = identical_timeline_config(&input.engine_requests)?;
    attach_timeline_session_labels(&mut config, &first_evaluation, &close_frame)?;
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let summary =
        crate::signal_timeline::run_single_asset_preopen_position_decision_batch(SingleAssetPositionDecisionBatchInput {
            config,
            asset,
            dates,
            open,
            close,
            include_full_results: include_full_batch_results(&input),
            artifact_output_dir: input.artifact_output_dir,
            artifact_run_id: input.artifact_run_id,
            candidates,
        }, flatten_at_close)
        .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    Ok(serde_json::json!({
        "request_count": request_ids.len(),
        "execution_mode": "grouped",
        "shape": "position_decision_same_session",
        "request_ids": request_ids,
        "result": summary,
    }))
}

pub(super) fn execute_position_decision_next_open_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let control = BatchExecutionControl::disabled(
        input.engine_requests.len(),
        input.market_data_bundle.row_count,
    );
    execute_position_decision_next_open_batch_with_control(input, &control)
}

pub(super) fn execute_position_decision_next_open_batch_with_control(
    input: RuntimeEngineRequestBatchExecutionInput,
    control: &BatchExecutionControl<'_>,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests(&input)?;
    if input.market_data_bundle.symbols.len() != 1 {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "next-open position decision execution requires one symbol".to_string(),
        ));
    }
    for request in &input.engine_requests {
        validate_position_decision_next_open_actions(request)?;
    }
    let candidate_bundles = source_domain_candidate_bundles(&input)?;
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let first_bundle = candidate_bundles[0];
    let first_prepared = prepare_runtime_streams(first_request, first_bundle)?;
    if first_prepared.aggregated {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "next-open position decision requires one-to-one decision and execution bars"
                .to_string(),
        ));
    }
    let asset = first_bundle.symbols[0].clone();
    let first_execution_bars = first_prepared
        .execution_bars_by_symbol
        .get(&asset)
        .ok_or_else(|| {
            EngineRuntimeError::MarketData("prepared execution stream is missing asset".to_string())
        })?;
    let first_close_frame = read_bundle_table(first_bundle, "close")?;
    let (first_evaluation_start, first_evaluation_rows) =
        evaluation_row_range(first_request, first_bundle, &first_close_frame)?;
    let evaluation = evaluation_bundle(first_request, first_bundle)?;
    let evaluation_close_frame = read_bundle_table(&evaluation, "close")?;
    let evaluation_open_frame = read_bundle_table(&evaluation, "open")?;
    let evaluation_dates =
        aligned_dates(&evaluation, &evaluation_close_frame, &evaluation_open_frame)?;
    let evaluation_open = table_price_column(&evaluation_open_frame, &asset)?;
    let evaluation_close = table_price_column(&evaluation_close_frame, &asset)?;
    let mut candidates = Vec::with_capacity(input.engine_requests.len());
    for (request, candidate_bundle) in input
        .engine_requests
        .iter()
        .zip(candidate_bundles.iter().copied())
    {
        control.check_canceled()?;
        if candidate_bundle.symbols.len() != 1 || candidate_bundle.symbols[0] != asset {
            return Err(EngineRuntimeError::UnsupportedProfile(
                "next-open position decision batch requires matching single-symbol candidate bundles"
                    .to_string(),
            ));
        }
        let prepared = prepare_runtime_streams(request, candidate_bundle)?;
        if prepared.aggregated {
            return Err(EngineRuntimeError::UnsupportedProfile(
                "next-open position decision requires one-to-one decision and execution bars"
                    .to_string(),
            ));
        }
        let decision_bars = prepared
            .decision_bars_by_symbol
            .get(&asset)
            .ok_or_else(|| {
                EngineRuntimeError::MarketData(
                    "prepared decision stream is missing asset".to_string(),
                )
            })?;
        let execution_bars = prepared
            .execution_bars_by_symbol
            .get(&asset)
            .ok_or_else(|| {
                EngineRuntimeError::MarketData(
                    "prepared execution stream is missing asset".to_string(),
                )
            })?;
        if decision_bars.len() != execution_bars.len()
            || decision_bars
                .iter()
                .zip(execution_bars)
                .any(|(decision, execution)| decision.event_timestamp != execution.event_timestamp)
        {
            return Err(EngineRuntimeError::UnsupportedProfile(
                "next-open position decision requires aligned decision and execution bars"
                    .to_string(),
            ));
        }
        let decision_open = decision_bars
            .iter()
            .map(|bar| bar.open)
            .collect::<Vec<_>>();
        let decision_close = decision_bars
            .iter()
            .map(|bar| bar.close)
            .collect::<Vec<_>>();
        let required_market_fields = required_market_field_names(std::iter::once(request));
        let mut decision_market_fields = BTreeMap::from([
            ("open".to_string(), decision_open.clone()),
            (
                "high".to_string(),
                decision_bars.iter().map(|bar| bar.high).collect(),
            ),
            (
                "low".to_string(),
                decision_bars.iter().map(|bar| bar.low).collect(),
            ),
            (
                "volume".to_string(),
                decision_bars.iter().map(|bar| bar.volume).collect(),
            ),
        ]);
        let candidate_close_frame = read_bundle_table(candidate_bundle, "close")?;
        if !required_market_fields.is_empty() {
            decision_market_fields.extend(feature_market_fields(
                candidate_bundle,
                &candidate_close_frame,
                required_market_fields,
            )?);
        }
        let candidate_dates = bundle_time_strings(candidate_bundle, &candidate_close_frame)?;
        let (evaluation_start, evaluation_rows) =
            evaluation_row_range(request, candidate_bundle, &candidate_close_frame)?;
        if candidate_dates[evaluation_start..evaluation_start + evaluation_rows] != evaluation_dates
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "next-open position decision candidate evaluation sessions do not match"
                    .to_string(),
            ));
        }
        if decision_open[evaluation_start..evaluation_start + evaluation_rows] != evaluation_open
            || decision_close[evaluation_start..evaluation_start + evaluation_rows]
                != evaluation_close
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "next-open position decision candidates do not share one execution price stream"
                    .to_string(),
            ));
        }
        let mut candidate = position_decision_same_session_candidate(
            request,
            &decision_close,
            &decision_market_fields,
            &DateView::Slice(&candidate_dates),
            evaluation_start,
        )?;
        slice_position_decision_candidate(&mut candidate, evaluation_start, evaluation_rows)?;
        candidates.push(candidate);
    }
    let mut config = identical_timeline_config(&input.engine_requests)?;
    let evaluation_execution_bars =
        &first_execution_bars[first_evaluation_start..first_evaluation_start + first_evaluation_rows];
    config.session_label_by_event_time = evaluation_execution_bars
        .iter()
        .map(|bar| (bar.event_timestamp.clone(), bar.session_label.clone()))
        .collect();
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let on_candidate_completed = |completed: usize| {
        control.emit_candidate_progress(completed);
    };
    let summary = run_single_asset_next_open_position_decision_batch_with_control(
        SingleAssetPositionDecisionBatchInput {
            config,
            asset,
            dates: evaluation_dates,
            open: evaluation_open,
            close: evaluation_close,
            include_full_results: include_full_batch_results(&input),
            artifact_output_dir: input.artifact_output_dir,
            artifact_run_id: input.artifact_run_id,
            candidates,
        },
        control.chunk_size,
        control.canceled,
        &on_candidate_completed,
    )
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    Ok(serde_json::json!({
        "request_count": request_ids.len(),
        "execution_mode": "grouped",
        "shape": "position_decision_next_open",
        "request_ids": request_ids,
        "result": summary,
    }))
}

pub(super) fn validate_position_decision_same_session_actions(
    request: &EngineRequestV2,
) -> Result<(), EngineRuntimeError> {
    let actions = request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "position decision same-session actions are required".to_string(),
            )
        })?;
    let valid = (actions.len() == 1 || actions.len() == 2)
        && actions[0].get("action").and_then(Value::as_str) == Some("apply_position_decision")
        && actions[0].get("offset_bars").and_then(Value::as_u64) == Some(0)
        && actions[0].get("price").and_then(Value::as_str) == Some("open")
        && (actions.len() == 1 || (actions[1].get("action").and_then(Value::as_str) == Some("flatten")
        && actions[1].get("offset_bars").and_then(Value::as_u64) == Some(0)
        && actions[1].get("price").and_then(Value::as_str) == Some("close")
        && actions[0].get("signal") == actions[1].get("signal")));
    if !valid {
        return Err(EngineRuntimeError::InvalidRequest(
            "same-session position execution requires one offset-0 open decision and same-signal close flatten"
                .to_string(),
        ));
    }
    Ok(())
}

pub(super) fn validate_position_decision_next_open_actions(
    request: &EngineRequestV2,
) -> Result<(), EngineRuntimeError> {
    let actions = request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "next-open position decision actions are required".to_string(),
            )
        })?;
    let valid = actions.len() == 1
        && actions[0].get("signal").and_then(Value::as_str) == Some("position_decision")
        && actions[0].get("action").and_then(Value::as_str) == Some("apply_position_decision")
        && actions[0].get("offset_bars").and_then(Value::as_u64) == Some(1)
        && actions[0].get("price").and_then(Value::as_str) == Some("open");
    if !valid {
        return Err(EngineRuntimeError::InvalidRequest(
            "next-open position execution requires one offset-1 open apply_position_decision action"
                .to_string(),
        ));
    }
    Ok(())
}

pub(super) fn slice_position_decision_candidate(
    candidate: &mut SingleAssetPositionDecisionCandidateInput,
    start: usize,
    length: usize,
) -> Result<(), EngineRuntimeError> {
    let end = start.checked_add(length).ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(
            "position decision evaluation range overflows candidate bounds".to_string(),
        )
    })?;
    if end > candidate.entry_signal.len() || end > candidate.position_weight_series.len() {
        return Err(EngineRuntimeError::InvalidRequest(
            "position decision candidate does not cover evaluation rows".to_string(),
        ));
    }
    candidate.entry_signal = candidate.entry_signal[start..end].to_vec();
    candidate.position_weight_series = candidate.position_weight_series[start..end].to_vec();
    Ok(())
}

pub(super) fn position_decision_same_session_candidate(
    request: &EngineRequestV2,
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &DateView<'_>,
    first_decision_row: usize,
) -> Result<SingleAssetPositionDecisionCandidateInput, EngineRuntimeError> {
    position_decision_same_session_candidate_with_readiness(request, close, market_fields, dates, first_decision_row)
        .map(|(candidate, _)| candidate)
}

fn position_decision_same_session_candidate_with_readiness(
    request: &EngineRequestV2,
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &DateView<'_>,
    first_decision_row: usize,
) -> Result<(SingleAssetPositionDecisionCandidateInput, Option<usize>), EngineRuntimeError> {
    let asset_calendars = resolve_asset_calendars(&request.data_requirements)
        .map_err(EngineRuntimeError::InvalidRequest)?;
    let prepared = prepare_computed_fields_backed_with_calendars(
        close,
        market_fields,
        dates,
        close.len(),
        1,
        &feature_specs(request)?,
        Some(&asset_calendars),
    )
    .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?;
    let fields = prepared.fields;
    super::dependency_readiness::admit_position_decision(request, &fields, first_decision_row)?;
    let decision_plan = &request.strategy.decision_plan;
    let signals = &decision_plan.signals;
    let position_decision = signals.get("position_decision").ok_or_else(|| {
        EngineRuntimeError::InvalidAllocation("position_decision is required".to_string())
    })?;
    let field_name = position_decision
        .get("field")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation("position_decision.field is required".to_string())
        })?
        .trim()
        .to_lowercase();
    let values = fields.get(&field_name).ok_or_else(|| {
        EngineRuntimeError::InvalidAllocation(format!(
            "position_decision field is not a computed or market field: {field_name}"
        ))
    })?;
    let long_weight = allocation_weight(decision_plan, "long_weight")?;
    let flat_weight = allocation_weight(decision_plan, "flat_weight")?;
    let short_weight = if position_decision.get("kind").and_then(Value::as_str) == Some("long_flat")
    {
        flat_weight
    } else {
        allocation_weight(decision_plan, "short_weight")?
    };
    let mut entry_signal = Vec::with_capacity(values.len());
    let mut position_weight_series = Vec::with_capacity(values.len());
    let zero_no_action = position_decision.get("zero").and_then(Value::as_str) == Some("no_action");
    let mut first_ready_index = None;
    for (index, value) in values.iter().enumerate() {
        if index >= first_decision_row && value.is_finite() && first_ready_index.is_none() {
            first_ready_index = Some(index);
        }
        if value.is_nan() || (*value == 0.0 && zero_no_action) {
            entry_signal.push(false);
            position_weight_series.push(f64::NAN);
        } else if !value.is_finite() {
            return Err(EngineRuntimeError::InvalidAllocation(
                "position_decision source field contains an infinite value".to_string(),
            ));
        } else {
            entry_signal.push(true);
            position_weight_series.push(if *value > 0.0 {
                long_weight
            } else if *value < 0.0 {
                short_weight
            } else {
                flat_weight
            });
        }
    }
    Ok((SingleAssetPositionDecisionCandidateInput {
        candidate_id: request.strategy.strategy_id.clone(),
        resolved_params: resolved_params(request),
        entry_signal,
        position_weight_series,
        hold_same_direction: signals
            .get("position_decision")
            .and_then(|value| value.get("same_target_policy"))
            .and_then(Value::as_str)
            == Some("hold_until_change"),
    }, first_ready_index))
}

pub(super) fn allocation_weight(
    decision_plan: &DecisionPlanV1,
    field: &str,
) -> Result<f64, EngineRuntimeError> {
    decision_plan
        .allocation
        .get(field)
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation(format!(
                "allocation.{field} must be finite for position_decision"
            ))
        })
}

pub(super) fn execute_single_asset_signal(
    input: RuntimeEngineRequestExecutionInput,
    prepared: &PreparedRuntimeStreams,
) -> Result<Value, EngineRuntimeError> {
    let request = &input.engine_request;
    let bundle = &input.market_data_bundle;
    if bundle.symbols.len() != 1 {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "cross signal execution requires one symbol".to_string(),
        ));
    }
    validate_next_open_signal_actions(request)?;
    let preopen_reference = is_preopen_reference_signal_actions(request);
    let asset = bundle.symbols[0].clone();
    let history_execution_bars =
        prepared
            .execution_bars_by_symbol
            .get(&asset)
            .ok_or_else(|| {
                EngineRuntimeError::MarketData(
                    "prepared execution stream is missing asset".to_string(),
                )
            })?;
    let history_decision_bars = prepared
        .decision_bars_by_symbol
        .get(&asset)
        .ok_or_else(|| {
            EngineRuntimeError::MarketData("prepared decision stream is missing asset".to_string())
        })?;
    let decision_close = history_decision_bars
        .iter()
        .map(|bar| bar.close)
        .collect::<Vec<_>>();
    let required_market_fields = required_market_field_names(std::iter::once(request));
    let mut decision_market_fields = BTreeMap::from([
        (
            "open".to_string(),
            history_decision_bars.iter().map(|bar| bar.open).collect(),
        ),
        (
            "high".to_string(),
            history_decision_bars.iter().map(|bar| bar.high).collect(),
        ),
        (
            "low".to_string(),
            history_decision_bars.iter().map(|bar| bar.low).collect(),
        ),
        (
            "volume".to_string(),
            history_decision_bars.iter().map(|bar| bar.volume).collect(),
        ),
    ]);
    if !required_market_fields.is_empty() {
        let close_frame = read_bundle_table(bundle, "close")?;
        decision_market_fields.extend(feature_market_fields(
            bundle,
            &close_frame,
            required_market_fields,
        )?);
    }
    let projection = signal_evaluation_projection(request, prepared, &asset)?;
    let decision_dates = history_decision_bars.iter().map(|bar| bar.session_label.clone()).collect::<Vec<_>>();
    let mut decision_candidate = single_signal_candidate(
        request,
        &decision_close,
        &decision_market_fields,
        &DateView::Slice(&decision_dates),
        request.strategy.strategy_id.clone(),
        projection.decision_start,
    )?;
    mask_signal_candidate_to_workflow_window(
        request,
        history_decision_bars,
        &mut decision_candidate,
    )?;
    let execution_candidate = if preopen_reference {
        if prepared.aggregated || history_decision_bars.len() != history_execution_bars.len()
            || history_decision_bars.iter().zip(history_execution_bars).any(|(d,e)| d.event_timestamp != e.event_timestamp || d.session_label != e.session_label) {
            return Err(EngineRuntimeError::UnsupportedProfile("preopen reference signals require one-to-one destination sessions".into()));
        }
        decision_candidate.clone()
    } else {
        remap_signal_candidate_to_execution(decision_candidate.clone(), history_decision_bars, history_execution_bars.len())?
    };
    let decision_candidate = slice_signal_candidate(
        decision_candidate,
        projection.decision_start,
        projection.decision_rows,
        "decision",
    )?;
    let candidate = slice_signal_candidate(
        execution_candidate,
        projection.execution_start,
        projection.execution_rows,
        "execution",
    )?;
    let prepared = &projection.prepared;
    let execution_bars = prepared
        .execution_bars_by_symbol
        .get(&asset)
        .ok_or_else(|| {
            EngineRuntimeError::MarketData(
                "evaluation execution stream is missing asset".to_string(),
            )
        })?;
    let mut config = timeline_accounting_config(request)?;
    config.session_label_by_event_time = execution_bars
        .iter()
        .map(|bar| (bar.event_timestamp.clone(), bar.session_label.clone()))
        .collect();
    let signal_input = SingleAssetSignalBatchInput {
        config,
        asset: asset.clone(),
        dates: execution_bars
            .iter()
            .map(|bar| bar.event_timestamp.clone())
            .collect(),
        open: execution_bars.iter().map(|bar| bar.open).collect(),
        close: execution_bars.iter().map(|bar| bar.close).collect(),
        include_full_results: true,
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        candidates: vec![candidate.clone()],
    };
    if preopen_reference {
        let audit_out = std::cell::RefCell::new(None);
        let mut observer = |_index: usize, _id: &str, view: crate::signal_timeline::CandidateAuditView<'_>, result: &mut crate::signal_timeline::SingleAssetSignalCompactResult| {
            let audit = preopen_reference_signal_audit(request, bundle, &candidate, view.events, execution_bars, &||false)
                .map_err(|error| crate::signal_timeline::SignalTimelineError::ArtifactExport(error.to_string()))?;
            if view.validation.status != "valid" || !view.validation.errors.is_empty() {
                return Err(crate::signal_timeline::SignalTimelineError::ArtifactExport("preopen accounting validation failed".into()));
            }
            view.validation.checks.push(crate::result_validator::ResultValidationCheck {
                check_id:"preopen_reference_action_audit".into(), status:crate::result_validator::ResultCheckStatus::Passed,
                message:"sealed source mappings and actual open actions reconcile".into(),
            });
            result.result_validation = view.validation.clone();
            if let Some(timeline) = result.timeline.as_mut() { timeline.result_validation = view.validation.clone(); }
            *audit_out.borrow_mut() = Some(audit.clone());
            Ok(Some(audit))
        };
        let summary = crate::signal_timeline::run_single_asset_signal_batch_with_decision_lag(
            signal_input, usize::MAX, &||false, &|_|{}, Some(&mut observer), None, 0,
        ).map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        let audit = audit_out.into_inner().ok_or_else(|| EngineRuntimeError::Accounting("preopen audit missing".into()))?;
        let mut result = serde_json::to_value(summary).map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        result.as_object_mut().ok_or_else(|| EngineRuntimeError::Accounting("preopen result is not an object".into()))?
            .insert("preopen_reference_action_audit".into(), audit);
        return Ok(result);
    }
    let mut summary = crate::run_single_asset_next_open_signal_batch(signal_input)
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    let mut bar_time_audit = build_bar_time_audit(request, prepared)?;
    let expected_decisions = expected_bar_time_decisions(prepared, &decision_candidate)?;
    for (result_index, result) in summary.results.iter_mut().enumerate() {
        if result.result_validation.status != "valid" || !result.result_validation.errors.is_empty()
        {
            return Err(EngineRuntimeError::Accounting(
                "cannot attach a passed bar-time check to a failed result validation".to_string(),
            ));
        }
        let timeline = summary.trusted_timelines.get(result_index).ok_or_else(|| {
            EngineRuntimeError::Accounting(
                "mandatory bar-time validation requires trusted timeline evidence".to_string(),
            )
        })?;
        let trusted_actions = attach_bar_time_action_evidence(
            &mut bar_time_audit,
            &decision_candidate,
            timeline,
            &asset,
        )?;
        let audit_value = serde_json::to_value(&bar_time_audit)
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        let expected_contract_hash = canonical_json_hash(&request.data_requirements.bar_time)?;
        let expected_graph_hash = canonical_json_hash(&serde_json::json!({
            "streams":request.data_requirements.bar_time.streams,"binding":request.strategy.stream_binding,
        }))?;
        let check = timeline
            .with_sources(|view| {
                crate::result_validator::validate_bar_time_audit_sources(
                    &audit_value,
                    crate::result_validator::BarTimeSourceValidationContext {
                        expected_bar_time_contract_id: &bar_time_audit.bar_time_contract_id,
                        expected_bar_time_contract_hash: &expected_contract_hash,
                        expected_stream_graph_hash: &expected_graph_hash,
                        expected_execution_stream_id: &prepared.execution_stream_id,
                        expected_decision_stream_id: &prepared.decision_stream_id,
                        execution_bars,
                        expected_decisions: &expected_decisions,
                        trusted_actions: &trusted_actions,
                        rebalance_audit: view.rebalance_audit,
                        rebalance_trades: view.rebalance_trades,
                    },
                    &|| false,
                )
            })
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
        result.result_validation.checks.push(check);
        // The audit was actually validated above. Both public result views must
        // expose that same canonical report, as the batch route already does.
        if let Some(timeline) = result.timeline.as_mut() {
            timeline.result_validation = result.result_validation.clone();
        }
    }
    let mut result = serde_json::to_value(summary)
        .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    let fields = result.as_object_mut().ok_or_else(|| {
        EngineRuntimeError::Accounting(
            "single-asset signal result must serialize as an object".to_string(),
        )
    })?;
    fields.insert(
        "bar_time_audit".to_string(),
        serde_json::to_value(bar_time_audit)
            .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?,
    );
    Ok(result)
}

pub(super) fn execute_position_decision_same_session(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let grouped =
        execute_position_decision_same_session_batch(RuntimeEngineRequestBatchExecutionInput {
            engine_requests: vec![input.engine_request],
            market_data_bundle: input.market_data_bundle,
            source_domain: None,
            artifact_output_dir: input.artifact_output_dir,
            artifact_run_id: input.artifact_run_id,
            result_materialization: ResultMaterializationV1::Full,
        })?;
    grouped.get("result").cloned().ok_or_else(|| {
        EngineRuntimeError::Accounting("position decision result is missing".to_string())
    })
}

pub(super) fn execute_position_decision_next_open(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let grouped =
        execute_position_decision_next_open_batch(RuntimeEngineRequestBatchExecutionInput {
            engine_requests: vec![input.engine_request],
            market_data_bundle: input.market_data_bundle,
            source_domain: None,
            artifact_output_dir: input.artifact_output_dir,
            artifact_run_id: input.artifact_run_id,
            result_materialization: ResultMaterializationV1::Full,
        })?;
    grouped.get("result").cloned().ok_or_else(|| {
        EngineRuntimeError::Accounting("next-open position decision result is missing".to_string())
    })
}

pub(super) fn single_signal_candidate(
    request: &EngineRequestV2,
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &DateView<'_>,
    candidate_id: String,
    first_decision_row: usize,
) -> Result<SingleAssetSignalCandidateInput, EngineRuntimeError> {
    validate_next_open_signal_actions(request)?;
    let specs = feature_specs(request)?;
    let asset_calendars = resolve_asset_calendars(&request.data_requirements)
        .map_err(EngineRuntimeError::InvalidRequest)?;
    let prepared = prepare_computed_fields_backed_with_calendars(
        close,
        market_fields,
        dates,
        close.len(),
        1,
        &specs,
        Some(&asset_calendars),
    )
    .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?;
    let fields = prepared.fields;
    super::dependency_readiness::admit_signal(request, &fields, first_decision_row)?;
    single_signal_candidate_with_fields(request, &fields, candidate_id, close.len())
}

fn computed_field_merkle_key(
    spec: &DailyRankFeatureSpec,
    field_keys: &BTreeMap<String, String>,
    calendar_key: &str,
) -> Result<String, EngineRuntimeError> {
    let mut upstream_keys = BTreeMap::new();
    for (slot, reference) in [
        ("source", &spec.source),
        ("right_source", &spec.right_source),
        ("high_source", &spec.high_source),
        ("low_source", &spec.low_source),
        ("close_source", &spec.close_source),
        ("true_source", &spec.true_source),
        ("false_source", &spec.false_source),
    ] {
        if let Some(name) = reference {
            let normalized = name.trim().to_lowercase();
            let resolved = field_keys
                .get(&normalized)
                .cloned()
                .unwrap_or_else(|| format!("unresolved:{normalized}"));
            upstream_keys.insert(slot, resolved);
        }
    }
    let payload = serde_json::to_vec(&(spec, &upstream_keys, calendar_key))
        .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?;
    let digest = Sha256::digest(&payload);
    Ok(format!("merkle:{digest:x}"))
}

#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn cached_feature_fields(
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    specs: &[DailyRankFeatureSpec],
    cache: &mut BTreeMap<String, StoredField>,
) -> Result<BTreeMap<String, StoredField>, EngineRuntimeError> {
    cached_feature_fields_with_calendars(close, market_fields, &DateView::Slice(&[]), specs, cache, None)
}

pub(super) fn cached_feature_fields_with_calendars(
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &DateView<'_>,
    specs: &[DailyRankFeatureSpec],
    cache: &mut BTreeMap<String, StoredField>,
    asset_calendars: Option<&[ExchangeCalendar]>,
) -> Result<BTreeMap<String, StoredField>, EngineRuntimeError> {
    let calendar_key = canonical_calendars_cache_key(asset_calendars);
    let mut available_fields = market_fields
        .iter()
        .map(|(name, values)| {
            NumericHistory::from_slice(values)
                .map(|values| (name.trim().to_lowercase(), StoredField::new(values)))
                .map_err(EngineRuntimeError::Resource)
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    available_fields.insert(
        "close".to_string(),
        StoredField::new(NumericHistory::from_slice(close).map_err(EngineRuntimeError::Resource)?),
    );
    let mut field_keys = available_fields
        .keys()
        .map(|name| (name.clone(), format!("raw:{name}")))
        .collect::<BTreeMap<_, _>>();
    for spec in specs {
        let field_name = spec.name.trim().to_lowercase();
        if field_name.is_empty() {
            return Err(EngineRuntimeError::UnsupportedProfile(
                "computed field name is required".to_string(),
            ));
        }
        if field_keys.contains_key(&field_name) {
            return Err(EngineRuntimeError::UnsupportedProfile(format!(
                "computed field name already exists: {field_name}"
            )));
        }
        let cache_key = computed_field_merkle_key(spec, &field_keys, &calendar_key)?;
        let values = if let Some(values) = cache.get(&cache_key) {
            values.clone()
        } else {
            let fields = prepare_computed_fields_backed_with_calendars(
                available_fields["close"].as_slice(),
                &available_fields,
                dates,
                close.len(),
                1,
                std::slice::from_ref(spec),
                asset_calendars,
            )
            .map_err(|error| match error {
                crate::computed_fields::ComputedFieldError::Resource(message) => {
                    EngineRuntimeError::Resource(message)
                }
                other => EngineRuntimeError::UnsupportedProfile(other.to_string()),
            })?
            .fields;
            let values = fields.get(&field_name).cloned().ok_or_else(|| {
                EngineRuntimeError::UnsupportedProfile(format!(
                    "computed field output is missing declared field {}",
                    field_name
                ))
            })?;
            cache.insert(cache_key.clone(), values.clone());
            values
        };
        field_keys.insert(field_name.clone(), cache_key);
        available_fields.insert(field_name, values);
    }
    Ok(available_fields)
}

fn single_signal_candidate_with_fields(
    request: &EngineRequestV2,
    fields: &BTreeMap<String, StoredField>,
    candidate_id: String,
    row_count: usize,
) -> Result<SingleAssetSignalCandidateInput, EngineRuntimeError> {
    let signals = &request.strategy.decision_plan.signals;
    let entry_rule = condition_from_value(signals.get("entry").ok_or_else(|| {
        EngineRuntimeError::UnsupportedProfile("entry signal is required".to_string())
    })?);
    let exit_rule = condition_from_value(signals.get("exit").ok_or_else(|| {
        EngineRuntimeError::UnsupportedProfile("exit signal is required".to_string())
    })?);
    let entry_signal = evaluate_condition(&entry_rule, fields, row_count, 1)
        .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?;
    let exit_signal = evaluate_condition(&exit_rule, fields, row_count, 1)
        .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?;
    let simultaneous_signal_policy = request
        .simulation
        .fill_model
        .get("position_policy")
        .and_then(|value| value.get("simultaneous_signal_policy"))
        .and_then(Value::as_str)
        .unwrap_or("reject");
    let (entry_signal, exit_signal) =
        resolve_simultaneous_signal_policy(entry_signal, exit_signal, simultaneous_signal_policy)?;
    let target_weight = signals
        .get("target_weight")
        .and_then(Value::as_f64)
        .or_else(|| {
            request
                .strategy
                .decision_plan
                .allocation
                .get("target_weight")
                .and_then(Value::as_f64)
        })
        .unwrap_or(1.0);
    Ok(SingleAssetSignalCandidateInput {
        candidate_id,
        resolved_params: resolved_params(request),
        entry_signal,
        exit_signal,
        target_weight,
    })
}

pub(super) fn resolve_simultaneous_signal_policy(
    mut entry_signal: Vec<bool>,
    mut exit_signal: Vec<bool>,
    policy: &str,
) -> Result<(Vec<bool>, Vec<bool>), EngineRuntimeError> {
    if entry_signal.len() != exit_signal.len() {
        return Err(EngineRuntimeError::InvalidRequest(
            "entry and exit signal series must have equal length".to_string(),
        ));
    }
    for (entry, exit) in entry_signal.iter_mut().zip(exit_signal.iter_mut()) {
        if !(*entry && *exit) {
            continue;
        }
        match policy {
            "reject" => {}
            "entry_priority" => *exit = false,
            "exit_priority" => *entry = false,
            other => {
                return Err(EngineRuntimeError::InvalidRequest(format!(
                    "unsupported simultaneous_signal_policy: {other}"
                )))
            }
        }
    }
    Ok((entry_signal, exit_signal))
}

pub(super) fn attach_bar_time_action_evidence(
    audit: &mut BarTimeAudit,
    decision_candidate: &SingleAssetSignalCandidateInput,
    timeline: &TrustedSignalTimeline,
    asset: &str,
) -> Result<Vec<BarTimeTrustedActionEvidence>, EngineRuntimeError> {
    timeline.with_sources(|view| {
        attach_bar_time_action_evidence_from_source(
            audit,
            decision_candidate,
            view.events,
            asset,
            &|| false,
        )
    })
}

pub(super) fn attach_bar_time_action_evidence_from_source(
    audit: &mut BarTimeAudit,
    decision_candidate: &SingleAssetSignalCandidateInput,
    events: &dyn crate::timeline::event_sources::TimelineEventSource,
    asset: &str,
    canceled: &dyn Fn() -> bool,
) -> Result<Vec<BarTimeTrustedActionEvidence>, EngineRuntimeError> {
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    let mut trusted_actions = Vec::new();
    events
        .visit_action_events(canceled, &mut |event| {
            for (action_index, action) in event.actions.iter().enumerate() {
                let action_id = format!("{}:{}:{action_index}", event.date, event.phase);
                let fill_ids = action
                    .orders
                    .iter()
                    .filter(|order| order.asset == asset && order.filled_delta.abs() > 1e-12)
                    .map(|order| order.order_id.clone())
                    .collect::<Vec<_>>();
                trusted_actions.push(BarTimeTrustedActionEvidence {
                    action_id,
                    action: action.action.clone(),
                    status: if fill_ids.is_empty() {
                        "no_op".to_string()
                    } else {
                        "filled".to_string()
                    },
                    reason: if fill_ids.is_empty() {
                        action
                            .skip_reason
                            .clone()
                            .or_else(|| Some("no_fill_generated".to_string()))
                    } else {
                        None
                    },
                    execution_bar_close_time: event.date.clone(),
                    asset: asset.to_string(),
                    fill_ids,
                });
            }
            Ok(())
        })
        .map_err(|error| {
            if matches!(error, crate::timeline::TimelineAccountingError::Canceled) {
                EngineRuntimeError::Canceled
            } else {
                EngineRuntimeError::Accounting(error.to_string())
            }
        })?;
    let mut action_lookup = BTreeMap::new();
    for (index, action) in trusted_actions.iter().enumerate() {
        let entry = action_lookup
            .entry((
                action.execution_bar_close_time.as_str(),
                action.action.as_str(),
            ))
            .or_insert((index, 0usize));
        entry.1 += 1;
    }
    for mapping in &mut audit.mappings {
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        let entry = *decision_candidate
            .entry_signal
            .get(mapping.decision_index)
            .ok_or_else(|| {
                EngineRuntimeError::InvalidRequest(
                    "bar-time audit decision index is missing from entry signals".to_string(),
                )
            })?;
        let exit = *decision_candidate
            .exit_signal
            .get(mapping.decision_index)
            .ok_or_else(|| {
                EngineRuntimeError::InvalidRequest(
                    "bar-time audit decision index is missing from exit signals".to_string(),
                )
            })?;
        if entry && exit {
            return Err(EngineRuntimeError::InvalidRequest(
                "simultaneous entry and exit signals cannot produce one canonical bar-time audit row"
                    .to_string(),
            ));
        }
        let expected_action = if entry {
            Some("enter")
        } else if exit {
            Some("exit")
        } else {
            None
        };
        let Some(expected_action) = expected_action else {
            continue;
        };
        let (index, count) = action_lookup
            .get(&(mapping.execution_bar_close_time.as_str(), expected_action))
            .copied()
            .unwrap_or((0, 0));
        if count != 1 {
            return Err(EngineRuntimeError::Accounting(format!(
                "decision {} signal must reconcile to exactly one filled action, found {}",
                mapping.decision_id, count
            )));
        }
        let trusted = &trusted_actions[index];
        if trusted.status == "filled" && trusted.fill_ids.len() != 1 {
            return Err(EngineRuntimeError::Accounting(format!(
                "decision {} action must reconcile to exactly one fill, found {}",
                mapping.decision_id,
                trusted.fill_ids.len()
            )));
        }
        if trusted.status == "no_op"
            && (!trusted.fill_ids.is_empty() || trusted.reason.as_deref().unwrap_or("").is_empty())
        {
            return Err(EngineRuntimeError::Accounting(format!(
                "decision {} no-op action evidence is incomplete",
                mapping.decision_id
            )));
        }
        mapping.signal_action = Some(expected_action.to_string());
        mapping.action_id = Some(trusted.action_id.clone());
        mapping.action_status = Some(trusted.status.clone());
        mapping.action_reason = trusted.reason.clone();
        mapping.eligible_fill_id = trusted.fill_ids.first().cloned();
        refresh_audit_mapping_lifecycle(mapping);
    }
    for terminal in &mut audit.terminal_decisions {
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        let entry = *decision_candidate
            .entry_signal
            .get(terminal.decision_index)
            .ok_or_else(|| {
                EngineRuntimeError::InvalidRequest(
                    "terminal audit decision index is missing from entry signals".to_string(),
                )
            })?;
        let exit = *decision_candidate
            .exit_signal
            .get(terminal.decision_index)
            .ok_or_else(|| {
                EngineRuntimeError::InvalidRequest(
                    "terminal audit decision index is missing from exit signals".to_string(),
                )
            })?;
        terminal.signal_action =
            match (entry, exit) {
                (true, false) => Some("enter".to_string()),
                (false, true) => Some("exit".to_string()),
                (false, false) => None,
                (true, true) => return Err(EngineRuntimeError::InvalidRequest(
                    "simultaneous entry and exit signals cannot produce terminal audit evidence"
                        .to_string(),
                )),
            };
        if terminal.signal_action.is_some() {
            terminal.status = "skipped".to_string();
            terminal.reason = Some("no_eligible_next_execution_bar".to_string());
        } else {
            terminal.status = "no_signal".to_string();
            terminal.reason = None;
        }
    }
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    Ok(trusted_actions)
}

fn preopen_reference_signal_audit(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
    candidate: &SingleAssetSignalCandidateInput,
    events: &dyn crate::timeline::event_sources::TimelineEventSource,
    execution_bars: &[crate::bar_aggregation::SourceBar],
    canceled: &dyn Fn() -> bool,
) -> Result<Value, EngineRuntimeError> {
    bundle.verify_sealed_pre_session_proof(request).map_err(EngineRuntimeError::SealedExecutionIdentityMismatch)?;
    if candidate.entry_signal.len() != execution_bars.len() || candidate.exit_signal.len() != execution_bars.len() {
        return Err(EngineRuntimeError::InvalidRequest("preopen decision and execution rows differ".into()));
    }
    let by_time = execution_bars.iter().enumerate().map(|(i, bar)| (bar.event_timestamp.as_str(), i)).collect::<BTreeMap<_, _>>();
    if by_time.len() != execution_bars.len() { return Err(EngineRuntimeError::InvalidBundle("preopen execution timestamps are not unique".into())); }
    let mut seen = BTreeSet::new();
    let mut receipts = Vec::new();
    events.visit_action_events(canceled, &mut |event| {
        if event.actions.is_empty() { return Ok(()); }
        let fail = |message: String| crate::timeline::TimelineAccountingError::InvalidCheckpointSource(message);
        let index = *by_time.get(event.date.as_str()).ok_or_else(|| fail("preopen action has no execution row".into()))?;
        let bar = &execution_bars[index];
        let expected = match (candidate.entry_signal[index], candidate.exit_signal[index]) {
            (true, false) => "enter", (false, true) => "exit",
            _ => return Err(fail("preopen action has no unique signal".into())),
        };
        if event.phase != "open" || event.actions.len() != 1 || event.actions[0].action != expected || !seen.insert(index) {
            return Err(fail(format!("preopen action mismatch: phase={}, actions={:?}, expected={expected}, row={index}", event.phase, event.actions.iter().map(|a|a.action.as_str()).collect::<Vec<_>>())));
        }
        let references = bundle.preopen_reference_action_evidence(request, &bar.session_label).map_err(fail)?;
        let expected_open = crate::bar_aggregation::parse_utc_nanos(&bar.bar_open_timestamp).map_err(|error| fail(error.to_string()))?;
        if references.is_empty() || references.iter().any(|item| item.get("destination_open_timestamp").and_then(Value::as_str)
            .and_then(|value| crate::bar_aggregation::parse_utc_nanos(value).ok()) != Some(expected_open)) {
            return Err(fail("preopen reference evidence does not match execution open".into()));
        }
        let fills = event.actions[0].orders.iter().filter(|order| order.filled_delta.abs() > 1e-12)
            .map(|order| order.order_id.clone()).collect::<Vec<_>>();
        receipts.push(serde_json::json!({"destination_session":bar.session_label,"execution_open":bar.bar_open_timestamp,"execution_event_timestamp":bar.event_timestamp,
            "action":expected,"fill_ids":fills,"reference_mappings":references}));
        Ok(())
    }).map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    let expected = candidate.entry_signal.iter().zip(&candidate.exit_signal).enumerate()
        .filter_map(|(i, (entry, exit))| (*entry || *exit).then_some(i)).collect::<BTreeSet<_>>();
    if seen != expected { return Err(EngineRuntimeError::Accounting("preopen signal and action sets differ".into())); }
    Ok(serde_json::json!({"schema_version":"preopen_reference_action_audit.v1",
        "contract_id":"lo2cin4bt.preopen_reference_action_audit.v1", "candidate_id":request.strategy.strategy_id,
        "request_hash":request.request_hash,"source_content_hash":bundle.content_hash,"actions":receipts}))
}

pub(super) fn is_preopen_reference_signal_actions(request: &EngineRequestV2) -> bool {
    let Some(actions) = request.simulation.fill_model.get("actions").and_then(Value::as_array) else { return false; };
    let Some(asset) = request.data_requirements.symbols.first() else { return false; };
    if request.data_requirements.symbols.len() != 1 || actions.len() != 2 { return false; }
    if request.strategy.decision_plan.allocation.get("target_weight").and_then(Value::as_f64).unwrap_or(1.0) != 1.0 { return false; }
    ["entry", "exit"].iter().all(|signal| {
        let matching = actions.iter().filter(|a| a.get("signal").and_then(Value::as_str) == Some(*signal)).collect::<Vec<_>>();
        if matching.len() != 1 { return false; }
        let action = matching[0];
        let weights = action.get("weights").and_then(Value::as_object);
        action.get("action").and_then(Value::as_str) == Some("set_target_weights")
            && action.get("offset_bars").and_then(Value::as_u64) == Some(0)
            && action.get("price").and_then(Value::as_str) == Some("open")
            && weights.is_some_and(|w| w.len() == 1 && w.get(asset).and_then(Value::as_f64) == Some(if *signal == "entry" {1.0} else {0.0}))
            && crate::engine_request::timeline_action_has_deferred_asof_reference_dependency(action, request)
    })
}

pub(super) fn validate_next_open_signal_actions(
    request: &EngineRequestV2,
) -> Result<(), EngineRuntimeError> {
    let actions = request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            EngineRuntimeError::UnsupportedProfile(
                "signal timeline actions are required".to_string(),
            )
        })?;
    let valid = actions.len() == 2
        && actions.iter().all(|action| {
            matches!(
                action.get("signal").and_then(Value::as_str),
                Some("entry" | "exit")
            ) && action.get("offset_bars").and_then(Value::as_u64) == Some(1)
                && action.get("price").and_then(Value::as_str) == Some("open")
        });
    if !valid && !is_preopen_reference_signal_actions(request) {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "cross signal runtime requires entry/exit actions at next-bar open".to_string(),
        ));
    }
    if request
        .simulation
        .risk
        .get("max_daily_loss")
        .is_some_and(|value| !value.is_null())
        || request
            .simulation
            .risk
            .get("max_drawdown")
            .is_some_and(|value| !value.is_null())
    {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "bar-time audit v1 does not support risk-generated signal timeline fills".to_string(),
        ));
    }
    Ok(())
}
