use super::*;

pub(super) fn execute_calendar_same_session_request_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests(&input)?;
    if input.market_data_bundle.symbols.len() != 1 {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "same-session calendar execution requires one symbol".to_string(),
        ));
    }
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let evaluation = evaluation_bundle(first_request, &input.market_data_bundle)?;
    let mut config = identical_timeline_config(&input.engine_requests)?;
    let close_frame = read_bundle_table(&evaluation, "close")?;
    attach_timeline_session_labels(&mut config, &evaluation, &close_frame)?;
    let open_frame = read_bundle_table(&evaluation, "open")?;
    let dates = aligned_dates(&evaluation, &close_frame, &open_frame)?;
    let asset = evaluation.symbols[0].clone();
    let candidates = input
        .engine_requests
        .iter()
        .map(|request| {
            calendar_same_session_candidate(request, request.strategy.strategy_id.clone())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let summary = run_single_asset_calendar_same_session_batch(CalendarSameSessionBatchInput {
        config,
        asset: asset.clone(),
        dates,
        open: table_price_column(&open_frame, &asset)?,
        close: table_price_column(&close_frame, &asset)?,
        include_full_results: include_full_batch_results(&input),
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        candidates,
    })
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    Ok(serde_json::json!({
        "request_count": request_ids.len(),
        "execution_mode": "grouped",
        "shape": "calendar_same_session",
        "request_ids": request_ids,
        "result": summary,
    }))
}

pub(super) fn execute_calendar_overlay_request_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests(&input)?;
    let mut config = identical_timeline_config(&input.engine_requests)?;
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let evaluation = evaluation_bundle(first_request, &input.market_data_bundle)?;
    let (baseline_weights, event_weights) = calendar_overlay_weights(first_request)?;
    let close_frame = read_bundle_table(&evaluation, "close")?;
    attach_timeline_session_labels(&mut config, &evaluation, &close_frame)?;
    let open_frame = read_bundle_table(&evaluation, "open")?;
    let dates = aligned_dates(&evaluation, &close_frame, &open_frame)?;
    let open = evaluation
        .symbols
        .iter()
        .map(|symbol| Ok((symbol.clone(), table_price_column(&open_frame, symbol)?)))
        .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()?;
    let close = evaluation
        .symbols
        .iter()
        .map(|symbol| Ok((symbol.clone(), table_price_column(&close_frame, symbol)?)))
        .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()?;
    let candidates = input
        .engine_requests
        .iter()
        .map(|request| {
            let weights = calendar_overlay_weights(request)?;
            if weights != (baseline_weights.clone(), event_weights.clone()) {
                return Err(EngineRuntimeError::InvalidRequest(
                    "grouped calendar-overlay requests require identical baseline and event weights"
                        .to_string(),
                ));
            }
            calendar_overlay_candidate(request, request.strategy.strategy_id.clone())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let summary = run_calendar_overlay_batch(CalendarOverlayBatchInput {
        config,
        assets: evaluation.symbols,
        dates,
        open,
        close,
        baseline_weights,
        event_weights,
        include_full_results: include_full_batch_results(&input),
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        candidates,
    })
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    Ok(serde_json::json!({
        "request_count": request_ids.len(),
        "execution_mode": "grouped",
        "shape": "calendar_overlay",
        "request_ids": request_ids,
        "result": summary,
    }))
}

pub(super) fn execute_reset_timer_request_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests(&input)?;
    let close_frame = read_bundle_table(&input.market_data_bundle, "close")?;
    let open_frame = read_bundle_table(&input.market_data_bundle, "open")?;
    let dates = aligned_dates(&input.market_data_bundle, &close_frame, &open_frame)?;
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let reset_spec = reset_timer_spec(first_request)?;
    let feature_values = if reset_spec.signal_field.is_empty() {
        None
    } else if input
        .market_data_bundle
        .tables
        .contains_key(&reset_spec.signal_field)
    {
        let feature_table_kind = input
            .market_data_bundle
            .tables
            .get(&reset_spec.signal_field)
            .map(|table| table.kind)
            .ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(format!(
                    "feature table declaration is missing: {}",
                    reset_spec.signal_field
                ))
            })?;
        let feature_frame = read_bundle_table(&input.market_data_bundle, &reset_spec.signal_field)?;
        let feature_dates = bundle_time_strings(&input.market_data_bundle, &feature_frame)?;
        if feature_dates != dates {
            return Err(EngineRuntimeError::MarketData(
                "reset-timer feature timestamps are not aligned with price tables".to_string(),
            ));
        }
        Some(match feature_table_kind {
            RuntimeMarketDataTableKind::ReferenceBase
            | RuntimeMarketDataTableKind::ReferenceDerived => table_reference_numeric_column(
                &feature_frame,
                &reset_spec.signal_field,
                feature_table_kind,
            )?,
            RuntimeMarketDataTableKind::Ordinary => table_feature_column(
                &feature_frame,
                &reset_spec.signal_field,
                &input.market_data_bundle.symbols,
            )?,
        })
    } else {
        // Computed fields are a Rust-owned part of the decision plan.  When a
        // reset-timer signal names a field that is not materialized as a bundle
        // table, calculate it from the canonical close series instead of
        // requiring Python to precompute or silently inventing a fallback.
        let first_request = input.engine_requests.first().ok_or_else(|| {
            EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
        })?;
        let close_values = input
            .market_data_bundle
            .symbols
            .first()
            .map(|symbol| {
                let close_frame = read_bundle_table(&input.market_data_bundle, "close")?;
                table_price_column(&close_frame, symbol)
            })
            .transpose()?
            .ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(
                    "reset-timer computed field requires a non-empty symbol universe".to_string(),
                )
            })?;
        let computed = compute_feature_fields_with_market_fields(
            &close_values,
            &BTreeMap::new(),
            dates.len(),
            1,
            &feature_specs(first_request)?,
        )
        .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?;
        Some(
            computed
                .get(&reset_spec.signal_field)
                .cloned()
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidBundle(format!(
                        "computed field {} was not produced by the Rust feature runtime",
                        reset_spec.signal_field
                    ))
                })?,
        )
    };
    let mut candidates = input
        .engine_requests
        .iter()
        .map(|request| {
            let spec = reset_timer_spec(request)?;
            if spec.baseline_weights != reset_spec.baseline_weights
                || spec.event_weights != reset_spec.event_weights
                || spec.restore_weights != reset_spec.restore_weights
                || spec.entry_offset_bars != reset_spec.entry_offset_bars
                || spec.entry_phase != reset_spec.entry_phase
                || spec.restore_phase != reset_spec.restore_phase
                || spec.signal_field != reset_spec.signal_field
            {
                return Err(EngineRuntimeError::InvalidRequest(
                    "grouped reset-timer requests require identical action weights and phases"
                        .to_string(),
                ));
            }
            reset_timer_candidate(
                request,
                feature_values.as_deref(),
                &dates,
                request.strategy.strategy_id.clone(),
                spec.hold_bars,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Signals, including computed-field and month-end-offset signals, are
    // produced on the declared history interval.  Timer/accounting state must
    // nevertheless be born at evaluation start, so only the evaluation slice
    // of each already-produced signal is supplied to the timeline kernel.
    let (evaluation_start, evaluation_rows) =
        evaluation_row_range(first_request, &input.market_data_bundle, &close_frame)?;
    for candidate in &mut candidates {
        let evaluation_end = evaluation_start + evaluation_rows;
        if evaluation_end > candidate.entry_signal.len() {
            return Err(EngineRuntimeError::InvalidRequest(
                "reset-timer signal does not cover evaluation rows".to_string(),
            ));
        }
        candidate.entry_signal = candidate.entry_signal[evaluation_start..evaluation_end].to_vec();
    }
    let evaluation = evaluation_bundle(first_request, &input.market_data_bundle)?;
    let evaluation_close_frame = read_bundle_table(&evaluation, "close")?;
    let evaluation_open_frame = read_bundle_table(&evaluation, "open")?;
    let evaluation_dates =
        aligned_dates(&evaluation, &evaluation_close_frame, &evaluation_open_frame)?;
    let open = evaluation
        .symbols
        .iter()
        .map(|symbol| {
            Ok((
                symbol.clone(),
                table_price_column(&evaluation_open_frame, symbol)?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()?;
    let close = evaluation
        .symbols
        .iter()
        .map(|symbol| {
            Ok((
                symbol.clone(),
                table_price_column(&evaluation_close_frame, symbol)?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()?;
    let mut config = identical_timeline_config(&input.engine_requests)?;
    attach_timeline_session_labels(&mut config, &evaluation, &evaluation_close_frame)?;
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let summary = crate::run_reset_timer_batch(ResetTimerBatchInput {
        config,
        assets: evaluation.symbols,
        dates: evaluation_dates,
        open,
        close,
        baseline_weights: reset_spec.baseline_weights,
        event_weights: reset_spec.event_weights,
        restore_weights: reset_spec.restore_weights,
        entry_offset_bars: reset_spec.entry_offset_bars,
        entry_phase: reset_spec.entry_phase,
        restore_phase: reset_spec.restore_phase,
        include_full_results: include_full_batch_results(&input),
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        candidates,
    })
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    Ok(serde_json::json!({
        "request_count": request_ids.len(),
        "execution_mode": "grouped",
        "shape": "reset_timer",
        "request_ids": request_ids,
        "result": summary,
    }))
}

pub(super) fn execute_reset_timer(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let grouped = execute_reset_timer_request_batch(RuntimeEngineRequestBatchExecutionInput {
        engine_requests: vec![input.engine_request],
        market_data_bundle: input.market_data_bundle,
        source_domain: None,
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        result_materialization: ResultMaterializationV1::Full,
    })?;
    grouped
        .get("result")
        .cloned()
        .ok_or_else(|| EngineRuntimeError::Accounting("reset-timer result is missing".to_string()))
}

pub(super) fn reset_timer_spec(
    request: &EngineRequestV2,
) -> Result<ResetTimerSpec, EngineRuntimeError> {
    let entry = request
        .strategy
        .decision_plan
        .signals
        .get("entry")
        .ok_or_else(|| {
            EngineRuntimeError::UnsupportedProfile(
                "reset-timer entry signal is required".to_string(),
            )
        })?;
    let signal_field = entry
        .get("field")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_default();
    if signal_field.is_empty()
        && entry.get("op").and_then(Value::as_str) != Some("calendar.session_offset_from_month_end")
    {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "reset-timer entry signal requires a feature field or supported calendar signal"
                .to_string(),
        ));
    }
    let actions = request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            EngineRuntimeError::UnsupportedProfile("reset-timer actions are required".to_string())
        })?;
    let baseline = actions
        .iter()
        .find(|action| action.get("signal").and_then(Value::as_str) == Some("rebalance"))
        .ok_or_else(|| {
            EngineRuntimeError::UnsupportedProfile(
                "reset-timer baseline action is required".to_string(),
            )
        })?;
    let entry_actions = actions
        .iter()
        .filter(|action| action.get("signal").and_then(Value::as_str) == Some("entry"))
        .collect::<Vec<_>>();
    if entry_actions.len() != 2 {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "reset-timer requires one event action and one restore action".to_string(),
        ));
    }
    let event = entry_actions[0];
    let restore = entry_actions[1];
    Ok(ResetTimerSpec {
        signal_field,
        baseline_weights: required_action_weights(baseline)?,
        event_weights: required_action_weights(event)?,
        restore_weights: required_action_weights(restore)?,
        entry_offset_bars: resolved_i64(event.get("offset_bars"), request)? as usize,
        entry_phase: event
            .get("price")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                EngineRuntimeError::UnsupportedProfile(
                    "reset-timer event action requires price".to_string(),
                )
            })?
            .to_string(),
        restore_phase: restore
            .get("price")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                EngineRuntimeError::UnsupportedProfile(
                    "reset-timer restore action requires price".to_string(),
                )
            })?
            .to_string(),
        hold_bars: resolved_i64(restore.get("offset_bars"), request)? as usize,
    })
}

pub(super) fn reset_timer_candidate(
    request: &EngineRequestV2,
    feature_values: Option<&[f64]>,
    dates: &[String],
    candidate_id: String,
    hold_bars: usize,
) -> Result<ResetTimerCandidateInput, EngineRuntimeError> {
    let entry = request
        .strategy
        .decision_plan
        .signals
        .get("entry")
        .ok_or_else(|| {
            EngineRuntimeError::UnsupportedProfile(
                "reset-timer entry signal is required".to_string(),
            )
        })?;
    let entry_signal = if let Some(feature_values) = feature_values {
        let field = entry
            .get("field")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| {
                EngineRuntimeError::UnsupportedProfile(
                    "reset-timer entry signal requires field".to_string(),
                )
            })?
            .to_lowercase();
        let mut rule = condition_from_value(entry);
        rule.value = Some(resolved_f64(
            entry.get("value").or_else(|| entry.get("right")),
            request,
        )?);
        let fields = BTreeMap::from([(field, feature_values.to_vec())]);
        evaluate_condition(&rule, &fields, feature_values.len(), 1)
            .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?
    } else {
        calendar_session_offset_signal(entry, request, dates)?
    };
    Ok(ResetTimerCandidateInput {
        candidate_id,
        resolved_params: resolved_params(request),
        entry_signal,
        hold_bars,
    })
}

pub(super) fn calendar_session_offset_signal(
    entry: &Value,
    request: &EngineRequestV2,
    dates: &[String],
) -> Result<Vec<bool>, EngineRuntimeError> {
    if entry.get("op").and_then(Value::as_str) != Some("calendar.session_offset_from_month_end") {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "unsupported reset-timer calendar signal".to_string(),
        ));
    }
    let offset = resolved_i64(
        entry.get("offset_sessions").or_else(|| entry.get("offset")),
        request,
    )?;
    if offset > 0 {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "calendar session offset must be zero or negative".to_string(),
        ));
    }
    let mut signal = vec![false; dates.len()];
    let mut start = 0usize;
    while start < dates.len() {
        let month = dates[start].get(..7).unwrap_or(dates[start].as_str());
        let mut end = start + 1;
        while end < dates.len() && dates[end].get(..7).unwrap_or(dates[end].as_str()) == month {
            end += 1;
        }
        let target = end as i64 - 1 + offset;
        if target >= start as i64 && target < end as i64 {
            signal[target as usize] = true;
        }
        start = end;
    }
    Ok(signal)
}

pub(super) fn execute_calendar_same_session(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let request = &input.engine_request;
    let evaluation = evaluation_bundle(request, &input.market_data_bundle)?;
    let bundle = &evaluation;
    if bundle.symbols.len() != 1 {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "same-session calendar execution requires one symbol".to_string(),
        ));
    }
    let close_frame = read_bundle_table(bundle, "close")?;
    let open_frame = read_bundle_table(bundle, "open")?;
    let dates = aligned_dates(bundle, &close_frame, &open_frame)?;
    let asset = bundle.symbols[0].clone();
    let candidate = calendar_same_session_candidate(request, request.strategy.strategy_id.clone())?;
    let mut config = timeline_accounting_config(request)?;
    attach_timeline_session_labels(&mut config, bundle, &close_frame)?;
    let summary = run_single_asset_calendar_same_session_batch(CalendarSameSessionBatchInput {
        config,
        asset: asset.clone(),
        dates,
        open: table_price_column(&open_frame, &asset)?,
        close: table_price_column(&close_frame, &asset)?,
        include_full_results: input.artifact_output_dir.is_none(),
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        candidates: vec![candidate],
    })
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    serde_json::to_value(summary).map_err(|error| EngineRuntimeError::Accounting(error.to_string()))
}

pub(super) fn execute_calendar_overlay(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let request = &input.engine_request;
    let evaluation = evaluation_bundle(request, &input.market_data_bundle)?;
    let bundle = &evaluation;
    let mut config = timeline_accounting_config(request)?;
    let (baseline_weights, event_weights) = calendar_overlay_weights(request)?;
    let close_frame = read_bundle_table(bundle, "close")?;
    attach_timeline_session_labels(&mut config, bundle, &close_frame)?;
    let open_frame = read_bundle_table(bundle, "open")?;
    let dates = aligned_dates(bundle, &close_frame, &open_frame)?;
    let open = bundle
        .symbols
        .iter()
        .map(|symbol| Ok((symbol.clone(), table_price_column(&open_frame, symbol)?)))
        .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()?;
    let close = bundle
        .symbols
        .iter()
        .map(|symbol| Ok((symbol.clone(), table_price_column(&close_frame, symbol)?)))
        .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()?;
    let candidate = calendar_overlay_candidate(request, request.strategy.strategy_id.clone())?;
    let summary = run_calendar_overlay_batch(CalendarOverlayBatchInput {
        config,
        assets: bundle.symbols.clone(),
        dates,
        open,
        close,
        baseline_weights,
        event_weights,
        include_full_results: input.artifact_output_dir.is_none(),
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        candidates: vec![candidate],
    })
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    serde_json::to_value(summary).map_err(|error| EngineRuntimeError::Accounting(error.to_string()))
}

pub(super) fn calendar_same_session_candidate(
    request: &EngineRequestV2,
    candidate_id: String,
) -> Result<CalendarSameSessionCandidateInput, EngineRuntimeError> {
    let entry = calendar_entry(&request.strategy.decision_plan).ok_or_else(|| {
        EngineRuntimeError::UnsupportedProfile("calendar entry signal is required".to_string())
    })?;
    Ok(CalendarSameSessionCandidateInput {
        candidate_id,
        resolved_params: resolved_params(request),
        ordinal: resolved_i64(entry.get("ordinal"), request)? as i32,
        weekday: resolved_string(entry.get("weekday"), request)?,
        months: entry
            .get("months")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_u64)
                    .map(|value| value as u32)
                    .collect()
            })
            .ok_or_else(|| {
                EngineRuntimeError::UnsupportedProfile(
                    "calendar entry requires explicit months".to_string(),
                )
            })?,
        target_weight: request
            .strategy
            .decision_plan
            .signals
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
            .ok_or_else(|| {
                EngineRuntimeError::InvalidAllocation(
                    "calendar signal target_weight is required".to_string(),
                )
            })?,
    })
}

pub(super) fn calendar_overlay_candidate(
    request: &EngineRequestV2,
    candidate_id: String,
) -> Result<CalendarSameSessionCandidateInput, EngineRuntimeError> {
    let entry = calendar_entry(&request.strategy.decision_plan).ok_or_else(|| {
        EngineRuntimeError::UnsupportedProfile("calendar entry signal is required".to_string())
    })?;
    Ok(CalendarSameSessionCandidateInput {
        candidate_id,
        resolved_params: resolved_params(request),
        ordinal: resolved_i64(entry.get("ordinal"), request)? as i32,
        weekday: resolved_string(entry.get("weekday"), request)?,
        months: entry
            .get("months")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_u64)
                    .map(|value| value as u32)
                    .collect()
            })
            .ok_or_else(|| {
                EngineRuntimeError::UnsupportedProfile(
                    "calendar entry requires explicit months".to_string(),
                )
            })?,
        target_weight: 1.0,
    })
}

pub(super) fn calendar_entry(decision: &DecisionPlanV1) -> Option<&Value> {
    decision.signals.get("entry").filter(|entry| {
        entry
            .get("op")
            .and_then(Value::as_str)
            .is_some_and(|op| op.starts_with("calendar."))
    })
}

pub(super) fn calendar_overlay_weights(
    request: &EngineRequestV2,
) -> Result<(AssetWeights, AssetWeights), EngineRuntimeError> {
    let fill_model = &request.simulation.fill_model;
    let actions = fill_model
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            EngineRuntimeError::UnsupportedProfile("timeline actions are required".to_string())
        })?;
    let baseline_weights = fill_model
        .get("baseline_weights")
        .and_then(Value::as_object)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation(
                "calendar overlay requires explicit baseline_weights".to_string(),
            )
        })?
        .iter()
        .map(|(symbol, value)| {
            value
                .as_f64()
                .map(|weight| (symbol.clone(), weight))
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation(format!(
                        "calendar overlay baseline weight for {symbol} must be numeric"
                    ))
                })
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    let event_weights = action_weights(actions, "entry").ok_or_else(|| {
        EngineRuntimeError::InvalidAllocation("entry target weights are required".to_string())
    })?;
    Ok((baseline_weights, event_weights))
}

pub(super) fn action_weights(actions: &[Value], signal: &str) -> Option<BTreeMap<String, f64>> {
    let action = actions
        .iter()
        .find(|action| action.get("signal").and_then(Value::as_str) == Some(signal))?;
    if action.get("action").and_then(Value::as_str) == Some("flatten") {
        return Some(BTreeMap::new());
    }
    action
        .get("weights")
        .and_then(Value::as_object)
        .map(|weights| {
            weights
                .iter()
                .filter_map(|(symbol, value)| Some((symbol.clone(), value.as_f64()?)))
                .collect()
        })
}
