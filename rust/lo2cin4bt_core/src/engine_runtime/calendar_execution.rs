use super::*;

/// Calendar facts are independent of that session's not-yet-published prices.
pub(super) fn calendar_same_session_signal(request: &EngineRequestV2, labels: &[String]) -> Result<Vec<bool>, EngineRuntimeError> {
    use chrono::Datelike;
    let candidate = calendar_same_session_candidate(request, request.strategy.strategy_id.clone())?;
    let weekday = crate::signal_timeline::parse_weekday(&candidate.weekday)
        .ok_or_else(|| EngineRuntimeError::InvalidAllocation("invalid calendar weekday".into()))?;
    labels.iter().map(|label| {
        let date = chrono::NaiveDate::parse_from_str(label, "%Y-%m-%d")
            .map_err(|e| EngineRuntimeError::InvalidBundle(e.to_string()))?;
        Ok(candidate.months.contains(&date.month()) && crate::signal_timeline::is_nth_weekday_of_month(
            (date.year(), date.month(), date.day()), candidate.ordinal, weekday))
    }).collect()
}

pub(super) fn execute_calendar_same_session_request_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
    control: &BatchExecutionControl<'_>,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests_with_control(&input, control)?;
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
    let session_started = Instant::now();
    attach_timeline_session_labels(&mut config, &evaluation, &close_frame)?;
    control.emit_phase_timing("financial_session_labels", session_started);
    let open_frame = read_bundle_table(&evaluation, "open")?;
    let dates_started = Instant::now();
    let dates = aligned_dates(&evaluation, &close_frame, &open_frame)?;
    control.emit_phase_timing("financial_dates", dates_started);
    let asset = evaluation.symbols[0].clone();
    let candidates = input
        .engine_requests
        .iter()
        .enumerate()
        .map(|(index, request)| {
            control.check_canceled()?;
            let candidate =
                calendar_same_session_candidate(request, request.strategy.strategy_id.clone())?;
            control.emit_signal_preparation_progress(index + 1);
            control.check_canceled()?;
            Ok(candidate)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let summary =
        crate::signal_timeline::run_single_asset_calendar_same_session_batch_with_control(
            CalendarSameSessionBatchInput {
                config,
                asset: asset.clone(),
                dates,
                open: table_price_column(&open_frame, &asset)?,
                close: table_price_column(&close_frame, &asset)?,
                include_full_results: include_full_batch_results(&input),
                artifact_output_dir: input.artifact_output_dir,
                artifact_run_id: input.artifact_run_id,
                candidates,
            },
            control.canceled,
            &|operation, items| {
                (control.progress)(serde_json::json!({
                    "request_id": control.request_id, "stage":"backtester",
                    "phase":"grouped_timeline_work", "operation":operation,
                    "processed_items":items, "candidate_total":control.candidate_total,
                    "elapsed_ms":control.started.elapsed().as_millis() as u64,
                }))
            },
            &|count| control.emit_candidate_progress(count),
        )
        .map_err(|error| match error {
            crate::signal_timeline::SignalTimelineError::Canceled
            | crate::signal_timeline::SignalTimelineError::Accounting(
                crate::timeline::TimelineAccountingError::Canceled,
            ) => EngineRuntimeError::Canceled,
            other => EngineRuntimeError::Accounting(other.to_string()),
        })?;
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
    control: &BatchExecutionControl<'_>,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests_with_control(&input, control)?;
    if input.engine_requests.iter().any(|r|
        r.simulation.account.balance_mode == crate::engine_request::BalanceMode::PortfolioWeightsV1)
    {
        let ids = input.engine_requests.iter().map(|r| &r.request_id).collect::<Vec<_>>();
        let result = execute_schedules(&input.engine_requests, &input.market_data_bundle,
            input.artifact_output_dir.as_deref(), input.artifact_run_id.as_deref(), control)?;
        return Ok(serde_json::json!({"request_count":ids.len(),"execution_mode":"grouped",
            "shape":"calendar_overlay","request_ids":ids,"result":result}));
    }
    let mut config = identical_timeline_config(&input.engine_requests)?;
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let evaluation = evaluation_bundle(first_request, &input.market_data_bundle)?;
    let (baseline_weights, event_weights) = calendar_overlay_weights(first_request)?;
    let close_frame = read_bundle_table(&evaluation, "close")?;
    let session_started = Instant::now();
    attach_timeline_session_labels(&mut config, &evaluation, &close_frame)?;
    control.emit_phase_timing("financial_session_labels", session_started);
    let open_frame = read_bundle_table(&evaluation, "open")?;
    let dates_started = Instant::now();
    let dates = aligned_dates(&evaluation, &close_frame, &open_frame)?;
    control.emit_phase_timing("financial_dates", dates_started);
    let prices_started = Instant::now();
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
    control.emit_phase_timing("financial_prices", prices_started);
    let candidates = input
        .engine_requests
        .iter()
        .enumerate()
        .map(|(index, request)| {
            control.check_canceled()?;
            let weights = calendar_overlay_weights(request)?;
            if weights != (baseline_weights.clone(), event_weights.clone()) {
                return Err(EngineRuntimeError::InvalidRequest(
                    "grouped calendar-overlay requests require identical baseline and event weights"
                        .to_string(),
                ));
            }
            let candidate =
                calendar_overlay_candidate(request, request.strategy.strategy_id.clone())?;
            control.emit_signal_preparation_progress(index + 1);
            control.check_canceled()?;
            Ok(candidate)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let summary = crate::signal_timeline::run_calendar_overlay_batch_with_control(
        CalendarOverlayBatchInput {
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
        },
        control.canceled,
        &|operation, items| {
            (control.progress)(serde_json::json!({
                "request_id": control.request_id, "stage":"backtester",
                "phase":"grouped_timeline_work", "operation":operation,
                "processed_items":items, "candidate_total":control.candidate_total,
                "elapsed_ms":control.started.elapsed().as_millis() as u64,
            }))
        },
        &|count| control.emit_candidate_progress(count),
    )
    .map_err(|error| match error {
        crate::signal_timeline::SignalTimelineError::Canceled
        | crate::signal_timeline::SignalTimelineError::Accounting(
            crate::timeline::TimelineAccountingError::Canceled,
        ) => EngineRuntimeError::Canceled,
        other => EngineRuntimeError::Accounting(other.to_string()),
    })?;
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
    control: &BatchExecutionControl<'_>,
) -> Result<Value, EngineRuntimeError> {
    validate_batch_bundle_and_requests_with_control(&input, control)?;
    let close_frame = read_bundle_table(&input.market_data_bundle, "close")?;
    let open_frame = read_bundle_table(&input.market_data_bundle, "open")?;
    let dates_started = Instant::now();
    let dates = aligned_time_values(&input.market_data_bundle, &close_frame, &open_frame)?;
    control.emit_phase_timing("financial_dates", dates_started);
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let reset_spec = reset_timer_spec(first_request)?;
    let features_started = Instant::now();
    enum ResetTimerFeatureSource {
        Calendar,
        Shared(Vec<f64>),
        PerCandidate {
            unique_series: Vec<Vec<f64>>,
            candidate_indices: Vec<usize>,
        },
    }
    impl ResetTimerFeatureSource {
        fn for_candidate(&self, index: usize) -> Option<&[f64]> {
            match self {
                Self::Calendar => None,
                Self::Shared(values) => Some(values.as_slice()),
                Self::PerCandidate {
                    unique_series,
                    candidate_indices,
                } => Some(unique_series[candidate_indices[index]].as_slice()),
            }
        }
    }
    let feature_source = if reset_spec.signal_field.is_empty() {
        ResetTimerFeatureSource::Calendar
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
        let feature_dates = validated_time_values(
            &feature_frame,
            &input.market_data_bundle.time_column,
            input.market_data_bundle.execution_stream.row_key_kind,
        )?;
        if !feature_dates.iter().eq(dates.iter()) {
            return Err(EngineRuntimeError::MarketData(
                "reset-timer feature timestamps are not aligned with price tables".to_string(),
            ));
        }
        ResetTimerFeatureSource::Shared(match feature_table_kind {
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
        // Computed fields are a Rust-owned part of the decision plan. When a
        // reset-timer signal names a field that is not materialized as a bundle
        // table, compute and cache per candidate feature_specs (sharing work
        // via canonical Merkle DAG keys for identical specs/subgraphs).
        let close_values = input
            .market_data_bundle
            .symbols
            .first()
            .map(|symbol| table_price_column(&close_frame, symbol))
            .transpose()?
            .ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(
                    "reset-timer computed field requires a non-empty symbol universe".to_string(),
                )
            })?;
        let required_market_fields = required_market_field_names(input.engine_requests.iter());
        let market_fields = if required_market_fields.is_empty() {
            BTreeMap::new()
        } else {
            feature_market_fields(&input.market_data_bundle, &close_frame, required_market_fields)?
        };
        let signal_field_key = reset_spec.signal_field.trim().to_lowercase();
        let mut computed_field_cache = BTreeMap::new();
        let mut unique_series: Vec<Vec<f64>> = Vec::new();
        let mut series_index_by_specs: BTreeMap<String, usize> = BTreeMap::new();
        let mut candidate_indices = Vec::with_capacity(input.engine_requests.len());
        for request in &input.engine_requests {
            control.check_canceled()?;
            let specs = feature_specs(request)?;
            let asset_calendars =
                crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)
                    .map_err(EngineRuntimeError::InvalidRequest)?;
            let calendar_key =
                crate::exchange_calendar::canonical_calendars_cache_key(Some(&asset_calendars));
            let specs_key = format!(
                "{}|{}",
                calendar_key,
                serde_json::to_string(&specs)
                    .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?
            );
            let series_index = if let Some(&existing) = series_index_by_specs.get(&specs_key) {
                existing
            } else {
                let computed = cached_feature_fields_with_calendars(
                    &close_values,
                    &market_fields,
                    &crate::computed_fields::DateView::Chunked(dates),
                    &specs,
                    &mut computed_field_cache,
                    Some(&asset_calendars),
                )?;
                let values = computed
                    .get(&signal_field_key)
                    .map(|values| values.as_slice().to_vec())
                    .ok_or_else(|| {
                        EngineRuntimeError::InvalidBundle(format!(
                            "computed field {} was not produced by the Rust feature runtime",
                            reset_spec.signal_field
                        ))
                    })?;
                let index = unique_series.len();
                unique_series.push(values);
                series_index_by_specs.insert(specs_key, index);
                index
            };
            candidate_indices.push(series_index);
        }
        ResetTimerFeatureSource::PerCandidate {
            unique_series,
            candidate_indices,
        }
    };
    control.emit_phase_timing("financial_features", features_started);
    // Timer/accounting state is born at evaluation start, so strict
    // prehistory admission must inspect the prepared signal field at that
    // same causal row before the signal is sliced to the evaluation window.
    let (evaluation_start, evaluation_rows) =
        evaluation_row_range(first_request, &input.market_data_bundle, &close_frame)?;
    // Validate every small request before creating the output writer, while
    // retaining no candidate signal arrays. Common feature views are reused
    // per unique signal series instead of copied once per request.
    let readiness_started = Instant::now();
    let hold_bars_by_candidate = {
        let signal_key = reset_spec.signal_field.trim().to_lowercase();
        let shared_readiness_fields = match &feature_source {
            ResetTimerFeatureSource::Shared(values) => {
                Some(BTreeMap::from([(signal_key.clone(), values.clone())]))
            }
            _ => None,
        };
        let per_series_readiness_fields = match &feature_source {
            ResetTimerFeatureSource::PerCandidate { unique_series, .. } => unique_series
                .iter()
                .map(|values| BTreeMap::from([(signal_key.clone(), values.clone())]))
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        input
            .engine_requests
            .iter()
            .enumerate()
            .map(|(index, request)| {
                control.check_canceled()?;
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
                match &feature_source {
                    ResetTimerFeatureSource::Calendar => {}
                    ResetTimerFeatureSource::Shared(_) => {
                        if let Some(fields) = shared_readiness_fields.as_ref() {
                            dependency_readiness::admit_signal(request, fields, evaluation_start)?;
                        }
                    }
                    ResetTimerFeatureSource::PerCandidate {
                        candidate_indices, ..
                    } => {
                        let fields = &per_series_readiness_fields[candidate_indices[index]];
                        dependency_readiness::admit_signal(request, fields, evaluation_start)?;
                    }
                }
                Ok(spec.hold_bars)
            })
            .collect::<Result<Vec<_>, EngineRuntimeError>>()?
    };
    control.emit_phase_timing("financial_readiness", readiness_started);
    // Produce history-based signals just before this candidate executes. Keep
    // exactly the existing evaluation slice and cold/prehistory semantics.
    let candidates = input
        .engine_requests
        .iter()
        .enumerate()
        .map(|(index, request)| {
            let prepare = || -> Result<ResetTimerCandidateInput, EngineRuntimeError> {
                control.check_canceled()?;
                let mut candidate = reset_timer_candidate(
                    request,
                    feature_source.for_candidate(index),
                    dates,
                    request.strategy.strategy_id.clone(),
                    hold_bars_by_candidate[index],
                )?;
                let evaluation_end = evaluation_start
                    .checked_add(evaluation_rows)
                    .filter(|end| *end <= candidate.entry_signal.len())
                    .ok_or_else(|| {
                        EngineRuntimeError::InvalidRequest(
                            "reset-timer signal does not cover evaluation rows".to_string(),
                        )
                    })?;
                candidate.entry_signal.truncate(evaluation_end);
                candidate.entry_signal.drain(..evaluation_start);
                control.emit_signal_preparation_progress(index + 1);
                control.check_canceled()?;
                Ok(candidate)
            };
            prepare().map_err(|error| match error {
                EngineRuntimeError::Canceled => {
                    crate::signal_timeline::SignalTimelineError::Canceled
                }
                other => {
                    crate::signal_timeline::SignalTimelineError::ArtifactExport(other.to_string())
                }
            })
        });
    let evaluation = evaluation_bundle(first_request, &input.market_data_bundle)?;
    let evaluation_close_frame = read_bundle_table(&evaluation, "close")?;
    let evaluation_open_frame = read_bundle_table(&evaluation, "open")?;
    let evaluation_dates_started = Instant::now();
    let evaluation_dates =
        aligned_dates(&evaluation, &evaluation_close_frame, &evaluation_open_frame)?;
    control.emit_phase_timing("financial_evaluation_dates", evaluation_dates_started);
    let prices_started = Instant::now();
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
    control.emit_phase_timing("financial_prices", prices_started);
    let session_started = Instant::now();
    attach_timeline_session_labels(&mut config, &evaluation, &evaluation_close_frame)?;
    control.emit_phase_timing("financial_session_labels", session_started);
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let summary = crate::signal_timeline::run_reset_timer_batch_with_candidates(
        ResetTimerBatchInput {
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
            artifact_output_dir: input.artifact_output_dir.clone(),
            artifact_run_id: input.artifact_run_id.clone(),
            candidates: Vec::new(),
        },
        input.engine_requests.len(),
        candidates,
        control.canceled,
        &|operation, items| {
            (control.progress)(serde_json::json!({
                "request_id": control.request_id, "stage":"backtester",
                "phase":"grouped_timeline_work", "operation":operation,
                "processed_items":items, "candidate_total":control.candidate_total,
                "elapsed_ms":control.started.elapsed().as_millis() as u64,
            }))
        },
        &|count| control.emit_candidate_progress(count),
    )
    .map_err(|error| match error {
        crate::signal_timeline::SignalTimelineError::Canceled
        | crate::signal_timeline::SignalTimelineError::Accounting(
            crate::timeline::TimelineAccountingError::Canceled,
        ) => EngineRuntimeError::Canceled,
        other => EngineRuntimeError::Accounting(other.to_string()),
    })?;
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
    let control = BatchExecutionControl::disabled(1, input.market_data_bundle.row_count);
    let grouped = execute_reset_timer_request_batch(
        RuntimeEngineRequestBatchExecutionInput {
            engine_requests: vec![input.engine_request],
            market_data_bundle: input.market_data_bundle,
            source_domain: None,
            artifact_output_dir: input.artifact_output_dir,
            artifact_run_id: input.artifact_run_id,
            result_materialization: ResultMaterializationV1::Full,
        },
        &control,
    )?;
    grouped
        .get("result")
        .cloned()
        .ok_or_else(|| EngineRuntimeError::Accounting("reset-timer result is missing".to_string()))
}

pub(super) fn reset_timer_spec(request: &EngineRequestV2) -> Result<ResetTimerSpec, EngineRuntimeError> {
    reset_timer_contract(request, false)
}

pub(super) fn reset_timer_contract(request: &EngineRequestV2, inspect_domain: bool) -> Result<ResetTimerSpec, EngineRuntimeError> {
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
        hold_bars: timer_hold_bars(&restore["offset_bars"], request, inspect_domain)?,
    })
}

// A declaration must prove a positive integer hold for every candidate. At
// execution the caller always requires the concrete, resolved candidate value.
fn timer_hold_bars(offset: &Value, request: &EngineRequestV2, inspect_domain: bool) -> Result<usize, EngineRuntimeError> {
    let invalid = || EngineRuntimeError::UnsupportedProfile("hold duration must be a positive integer".into());
    let positive = |v: &Value| v.as_u64().and_then(|n| usize::try_from(n).ok()).filter(|n| *n > 0).ok_or_else(invalid);
    if inspect_domain {
        if let Some(name) = offset.get("param_ref").and_then(Value::as_str) {
            if !request.workflow.resolved_parameters.contains_key(name) {
                let domain = request.workflow.parameter_domains.get(name).ok_or_else(invalid)?;
                return match domain["type"].as_str() {
                    Some("set") => domain["values"].as_array().ok_or_else(invalid)?.iter()
                        .try_fold(None, |minimum, item| positive(item).map(|n| Some(minimum.map_or(n, |m: usize| m.min(n)))))?
                        .ok_or_else(invalid),
                    Some("range") => {
                        let start = positive(&domain["start"])?;
                        if positive(&domain["end"])? < start || positive(&domain["step"])? == 0 { return Err(invalid()); }
                        Ok(start)
                    }
                    _ => Err(invalid()),
                };
            }
        }
    }
    positive(super::request_projection::resolved_value(Some(offset),request)?)
}

pub(super) trait CalendarDateValues {
    fn len(&self) -> usize;
    fn times(&self) -> Box<dyn Iterator<Item = Option<&str>> + '_>;
}

impl CalendarDateValues for [String] {
    fn len(&self) -> usize {
        <[String]>::len(self)
    }
    fn times(&self) -> Box<dyn Iterator<Item = Option<&str>> + '_> {
        Box::new(self.iter().map(|time| Some(time.as_str())))
    }
}
impl CalendarDateValues for Vec<String> {
    fn len(&self) -> usize {
        Vec::len(self)
    }
    fn times(&self) -> Box<dyn Iterator<Item = Option<&str>> + '_> {
        Box::new(self.iter().map(|time| Some(time.as_str())))
    }
}
impl CalendarDateValues for StringColumn {
    fn len(&self) -> usize {
        StringColumn::len(self)
    }
    fn times(&self) -> Box<dyn Iterator<Item = Option<&str>> + '_> {
        Box::new(self.iter())
    }
}

pub(super) fn reset_timer_candidate<D: CalendarDateValues + ?Sized>(
    request: &EngineRequestV2,
    feature_values: Option<&[f64]>,
    dates: &D,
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

pub(super) fn calendar_session_offset_signal<D: CalendarDateValues + ?Sized>(
    entry: &Value,
    request: &EngineRequestV2,
    dates: &D,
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
    let mut month = None;
    let mut end = 0usize;
    let mark_range = |start: usize, end: usize, signal: &mut [bool]| {
        let target = end as i64 - 1 + offset;
        if target >= start as i64 && target < end as i64 {
            signal[target as usize] = true;
        }
    };
    // Sequential iteration works across Arrow chunks without a random chunk
    // lookup per bar. The consecutive-month partition and offsets are unchanged.
    for (index, time) in dates.times().enumerate() {
        let time = time.ok_or_else(|| {
            EngineRuntimeError::MarketData("calendar signal time contains null".into())
        })?;
        let current = time.get(..7).unwrap_or(time);
        if month.is_some_and(|previous| previous != current) {
            mark_range(start, index, &mut signal);
            start = index;
        }
        month = Some(current);
        end = index + 1;
    }
    if month.is_some() {
        mark_range(start, end, &mut signal);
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

fn execute_schedules(
    requests: &[EngineRequestV2],
    history: &RuntimeMarketDataBundle,
    directory: Option<&str>,
    run_id: Option<&str>,
    control: &BatchExecutionControl<'_>,
) -> Result<Value, EngineRuntimeError> {
    use super::cash_runtime_v230::portfolio::cash_sources::event_window;
    use crate::signal_timeline::{ScheduledBatch, ScheduledCandidate, SignalTimelineError};
    use crate::unified_target_intent::ExecutionPhase as Phase;
    let mut config = identical_timeline_config(requests)?;
    let first = &requests[0];
    let matrix = first.workflow.workflow_id == crate::config::WorkflowId::ParameterMatrix;
    let years = crate::timeline::weight_replay::period(&first.outputs.requested["weight_receipts"])
        .map_err(EngineRuntimeError::InvalidRequest)?;
    let bundle = evaluation_bundle(first, history)?;
    let close_frame = read_bundle_table(&bundle, "close")?;
    attach_timeline_session_labels(&mut config, &bundle, &close_frame)?;
    let open_frame = read_bundle_table(&bundle, "open")?;
    let dates = aligned_dates(&bundle, &close_frame, &open_frame)?;
    let labels = official_session_labels(&bundle, &close_frame, &dates)?;
    let prices = |frame: &crate::arrow_table::ArrowTable| {
        bundle
            .symbols
            .iter()
            .map(|symbol| Ok((symbol.clone(), table_price_column(frame, symbol)?)))
            .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()
    };
    let (open, close) = (prices(&open_frame)?, prices(&close_frame)?);
    let error = |err| match err {
        SignalTimelineError::Canceled
        | SignalTimelineError::Accounting(crate::timeline::TimelineAccountingError::Canceled) => {
            EngineRuntimeError::Canceled
        }
        other => EngineRuntimeError::Accounting(other.to_string()),
    };
    let mut batch = ScheduledBatch::new(
        config,
        requests.len(),
        matrix,
        years,
        directory,
        run_id.unwrap_or(&first.strategy.strategy_id),
    )
    .map_err(error)?;
    let progress = |operation: &str, items: usize| {
        (control.progress)(serde_json::json!({
            "request_id":control.request_id, "stage":"backtester", "phase":"grouped_timeline_work",
            "operation":operation, "processed_items":items, "candidate_total":requests.len(),
            "elapsed_ms":control.started.elapsed().as_millis() as u64,
        }));
    };
    for (index, request) in requests.iter().enumerate() {
        control.check_canceled()?;
        if request.simulation.account.balance_mode != first.simulation.account.balance_mode
            || request.workflow.workflow_id != first.workflow.workflow_id
            || request.workflow.window != first.workflow.window
            || request.data_requirements != first.data_requirements
            || request.outputs.requested["weight_receipts"]
                != first.outputs.requested["weight_receipts"]
            || request.strategy.decision_plan.allocation["method"]
                != first.strategy.decision_plan.allocation["method"]
        {
            return Err(EngineRuntimeError::InvalidRequest(
                "Incompatible scheduled batch".into(),
            ));
        }
        let bound = super::weight_schedule::bind(request, false)
            .map_err(EngineRuntimeError::InvalidRequest)?;
        let request = bound.as_ref();
        let (assets, actions, anchor, audit) =
            match request.strategy.decision_plan.allocation["method"].as_str() {
                Some("periodic_weights" | "fixed_expiry_breakout") => {
                    let plan = super::daily_schedules::compile(request, &bundle, &labels, &close)?;
                    (plan.assets, plan.actions, Some(plan.anchor), plan.audit)
                }
                Some("inverse_volatility") => {
                    let plan = super::monthly_allocation::compile(request, history, &labels)?;
                    (
                        bundle.symbols.clone(),
                        plan.actions,
                        Some(plan.anchor),
                        plan.audit,
                    )
                }
                _ => {
                    let mut audit = Vec::new();
                    let targets = event_window::compile(request, history, &labels, &mut audit)?;
                    if request.simulation.account.balance_mode
                        == crate::engine_request::BalanceMode::PortfolioWeightsV1
                    {
                        for decision in &mut audit {
                            for key in ["target_weights", "exit_target_weights"] {
                                if let Some(weights) =
                                    decision.get_mut(key).and_then(Value::as_object_mut)
                                {
                                    weights
                                        .retain(|_, v| v.as_f64().is_none_or(|w| w.abs() > 1e-12));
                                }
                            }
                        }
                    }
                    let mut actions = Vec::with_capacity(targets.len());
                    for intents in targets {
                        let mut row = [Vec::new(), Vec::new()];
                        for intent in intents {
                            let weights = intent
                                .weights
                                .into_iter()
                                .map(|(symbol, value)| {
                                    value
                                        .as_f64()
                                        .map(|number| (symbol, number))
                                        .ok_or_else(|| {
                                            EngineRuntimeError::InvalidAllocation(
                                                "invalid scheduled weight".into(),
                                            )
                                        })
                                })
                                .collect::<Result<_, _>>()?;
                            row[usize::from(intent.phase == Phase::Close)].push(
                                crate::timeline::TimelineActionInput {
                                    action: "set_target_weights".into(),
                                    target_weights: weights,
                                    reason: Some(intent.schedule.selection.to_string()),
                                },
                            );
                        }
                        actions.push(row);
                    }
                    (
                        bundle.symbols.clone(),
                        actions,
                        event_window::opening_anchor(request, &labels)?,
                        audit,
                    )
                }
            };
        batch
            .append(
                ScheduledCandidate {
                    assets,
                    actions,
                    anchor,
                    audit,
                    id: request.strategy.strategy_id.clone(),
                    parameters: resolved_params(request),
                },
                &dates,
                &open,
                &close,
                control.canceled,
                &progress,
            )
            .map_err(error)?;
        control.emit_candidate_progress(index + 1);
    }
    let mut response = batch.finish(control.canceled, &progress).map_err(error)?;
    if !matrix
        && first
            .strategy
            .decision_plan
            .rebalance
            .get("event_window")
            .is_some()
    {
        response["event_window_snapshots"] = response["allocation_decisions"].take();
        response
            .as_object_mut()
            .unwrap()
            .remove("allocation_decisions");
    }
    Ok(response)
}

pub(super) fn execute_calendar_overlay(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let request = &input.engine_request;
    if request.simulation.account.balance_mode == crate::engine_request::BalanceMode::PortfolioWeightsV1
        || request.strategy.decision_plan.rebalance.get("event_window").is_some()
    {
        return execute_schedules(std::slice::from_ref(request), &input.market_data_bundle,
            input.artifact_output_dir.as_deref(), input.artifact_run_id.as_deref(),
            &BatchExecutionControl::disabled(1, 0));
    }
    let evaluation = evaluation_bundle(request, &input.market_data_bundle)?;
    let bundle = &evaluation;
    let mut config = timeline_accounting_config(request)?;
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
    let (baseline_weights, event_weights) = calendar_overlay_weights(request)?;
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
