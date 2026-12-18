use super::*;
use serde_json::json;

pub(super) fn canonical_workflow_window(
    request: &EngineRequestV2,
) -> Result<Option<CanonicalWorkflowWindow>, EngineRuntimeError> {
    let Some(window) = request.workflow.window.as_ref() else {
        if request.data_requirements.evaluation_policy.is_some() {
            return Err(EngineRuntimeError::InvalidRequest(
                "evaluation_policy_requires_workflow_window".to_string(),
            ));
        }
        return Ok(None);
    };
    validate_workflow_window(window)
        .map_err(|error| EngineRuntimeError::InvalidRequest(error.message.to_string()))?;
    Ok(Some(CanonicalWorkflowWindow {
        history_start: window.history_start.clone(),
        start: window.start.clone(),
        end: window.end.clone(),
    }))
}

pub(crate) struct WorkflowWindowError {
    pub(crate) field_path: &'static str,
    pub(crate) message: &'static str,
}

pub(crate) fn validate_workflow_window(
    window: &crate::engine_request::WorkflowWindowV1,
) -> Result<(), WorkflowWindowError> {
    let parse = |value: &str, field_path| {
        NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .ok()
            .filter(|date| date.format("%Y-%m-%d").to_string() == value)
            .ok_or(WorkflowWindowError {
                field_path,
                message: "workflow.window requires canonical YYYY-MM-DD session labels",
            })
    };
    let history_start = parse(&window.history_start, "workflow.window.history_start")?;
    let start = parse(&window.start, "workflow.window.start")?;
    let end = parse(&window.end, "workflow.window.end")?;
    if history_start > start || start > end {
        return Err(WorkflowWindowError {
            field_path: if history_start > start {
                "workflow.window.start"
            } else {
                "workflow.window.end"
            },
            message: "workflow.window requires history_start <= start <= end",
        });
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EvaluationSeedContext {
    pub(crate) mode: EvaluationStartModeV1,
    pub(crate) history_start: String,
    pub(crate) scoring_start: String,
    pub(crate) scoring_end: String,
    pub(crate) computation_start: String,
}

pub(crate) fn evaluation_seed_context(
    request: &EngineRequestV2,
) -> Result<Option<EvaluationSeedContext>, EngineRuntimeError> {
    let Some(policy) = request.data_requirements.evaluation_policy.as_ref() else {
        return Ok(None);
    };
    let window = canonical_workflow_window(request)?.ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("evaluation_policy_requires_workflow_window".to_string())
    })?;
    let computation_start = match policy.start_mode {
        EvaluationStartModeV1::ColdStart => window.start.clone(),
        EvaluationStartModeV1::Prehistory => window.history_start.clone(),
    };
    Ok(Some(EvaluationSeedContext {
        mode: policy.start_mode,
        history_start: window.history_start,
        scoring_start: window.start,
        scoring_end: window.end,
        computation_start,
    }))
}

pub(super) fn evaluation_seed_context_for_effective_context(
    request: &EngineRequestV2,
    effective_context: Option<&EffectiveScoringContextV1>,
) -> Result<Option<EvaluationSeedContext>, EngineRuntimeError> {
    let mut seed_context = evaluation_seed_context(request)?;
    let Some(effective_context) = effective_context else {
        return Ok(seed_context);
    };
    let seed_context = seed_context.as_mut().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(
            "effective scoring context requires an evaluation seed policy".to_string(),
        )
    })?;
    seed_context.scoring_start = effective_context.effective_score_start.clone();
    seed_context.scoring_end = effective_context.effective_score_end.clone();
    seed_context.computation_start = effective_context.computation_start.clone();
    Ok(Some(seed_context.clone()))
}

/// Presentation metadata only: request policy is not external as-of admission.
/// Never use observed bars, orders or fills to invent an evaluation policy.
pub(super) fn perpetual_display_timing(
    request: &EngineRequestV2,
    effective_context: Option<&EffectiveScoringContextV1>,
) -> Result<Value, EngineRuntimeError> {
    let Some(seed) = evaluation_seed_context_for_effective_context(request, effective_context)? else {
        return Ok(serde_json::json!({}));
    };
    if let Some(context) = effective_context {
        let mut timing = serde_json::to_value(context)
            .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
        timing["timing_source"] = Value::String("external_asof_admission".into());
        timing["timing_scope"] = Value::String("admitted_effective_score_window".into());
        return Ok(timing);
    }
    Ok(serde_json::json!({
        "requested_start": seed.scoring_start,
        "requested_end": seed.scoring_end,
        "effective_score_start": seed.scoring_start,
        "effective_score_end": seed.scoring_end,
        "history_start": seed.history_start,
        "mode": seed.mode,
        "computation_start": seed.computation_start,
        "timing_source": "validated_evaluation_policy",
        "timing_scope": "requested_session_window",
        "request_hash": request.request_hash,
    }))
}

pub(super) fn slice_runtime_bundle_to_session_range(
    bundle: &mut RuntimeMarketDataBundle,
    start: &str,
    end: &str,
) -> Result<(), EngineRuntimeError> {
    let original_row_count = bundle.row_count;
    let timeline_name = bundle.execution_stream.timeline_table.clone();
    let timeline = read_bundle_table(bundle, &timeline_name)?;
    let session_labels = table_string_values(
        &timeline,
        &bundle
            .execution_stream
            .timestamp_semantics
            .session_label_column,
    )?;
    let mut first = None;
    let mut last = None;
    let mut selected_count = 0;
    for (index, label) in session_labels.iter().enumerate() {
        // table_string_values has already rejected nulls across the full column.
        let label = label.expect("session labels were validated");
        if label >= start && label <= end {
            first.get_or_insert(index);
            last = Some(index);
            selected_count += 1;
        }
    }
    let first = first.ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(format!(
            "workflow.window {start}..={end} does not intersect sealed execution sessions"
        ))
    })?;
    let last = last.unwrap_or(first);
    let length = last - first + 1;
    if selected_count != length {
        return Err(EngineRuntimeError::InvalidBundle(
            "workflow.window execution sessions are not one contiguous sealed range".to_string(),
        ));
    }

    let execution_keys = validated_time_values(
        &timeline,
        &bundle.time_column,
        bundle.execution_stream.row_key_kind,
    )?;
    let aligned_table_names = bundle
        .tables
        .iter()
        .filter(|(_, table)| table.row_count == original_row_count)
        .map(|(name, _)| name.clone())
        .collect::<Vec<_>>();
    let aligned_frames = aligned_table_names
        .iter()
        .map(|name| Ok((name.clone(), read_bundle_table(bundle, name)?)))
        .collect::<Result<Vec<_>, EngineRuntimeError>>()?;
    for (name, frame) in aligned_frames {
        let frame_keys = validated_time_values(
            &frame,
            &bundle.time_column,
            bundle.execution_stream.row_key_kind,
        )?;
        if frame_keys.len() != execution_keys.len()
            || !frame_keys.iter().eq(execution_keys.iter())
        {
            return Err(EngineRuntimeError::InvalidBundle(format!(
                "workflow.window requires execution-aligned table {name}"
            )));
        }
        let sliced = frame.slice(first, length);
        let table = bundle
            .tables
            .get_mut(&name)
            .ok_or_else(|| EngineRuntimeError::InvalidBundle(format!("{name} table is missing")))?;
        table.row_count = length;
        table.frame = Some(sliced);
    }
    bundle.slice_execution_coverage_facts(first, length)
        .map_err(EngineRuntimeError::InvalidBundle)?;
    bundle.row_count = length;
    bundle.session_windows.retain(|window| {
        window.session_label.as_str() >= start && window.session_label.as_str() <= end
    });
    Ok(())
}

pub(super) fn delayed_static_cash_hold(request: &EngineRequestV2, route: RuntimeRoute)->bool {
    let plan=&request.strategy.decision_plan;
    route == RuntimeRoute::FixedAllocation
        && plan.rebalance==json!({"trigger":{"op":"calendar.first_session"}})
        && plan.computed_fields.is_empty() && plan.signals==json!({}) && plan.selection==json!({})
        && ["open", "close"].into_iter().any(|price| {
            request.simulation.fill_model["actions"] == json!([
                {"signal":"rebalance","action":"set_target_weights","offset_bars":1,"price":price}
            ])
        })
}

#[derive(Debug, Clone)]
pub(super) struct OutsideWindowNextBar {
    pub symbol: String,
    pub decision: SourceBar,
    pub next: SourceBar,
}

impl OutsideWindowNextBar {
    pub(super) fn matches(&self, symbol: &str, decision: &PreparedDecisionBar) -> bool {
        self.symbol == symbol && (self.decision.stream_id == decision.stream_id
            || !decision.aggregation_lineage.is_empty() && self.decision.session_label == decision.session_label)
            && self.decision.external_execution_sequence == decision.source_execution_sequence
            && self.decision.event_timestamp == decision.event_timestamp
            && self.decision.available_timestamp == decision.available_timestamp
    }

    pub(super) fn metadata(&self, action: &str) -> Value {
        json!({"signal_action":action,"status":"skipped","reason":"next_execution_outside_window",
            "symbol":self.symbol,"stream_id":self.decision.stream_id,
            "decision_session":self.decision.session_label,"decision_event_timestamp":self.decision.event_timestamp,
            "decision_sequence":self.decision.external_execution_sequence,
            "next_session":self.next.session_label,"next_open_timestamp":self.next.bar_open_timestamp,
            "next_sequence":self.next.external_execution_sequence})
    }
}

fn classify_outside_window_next(
    symbol: &str, end: &str, decision: SourceBar, next: Option<SourceBar>,
) -> Result<Option<OutsideWindowNextBar>, EngineRuntimeError> {
    let Some(next) = next else { return Ok(None) };
    if decision.session_label != end || next.session_label.as_str() <= end { return Ok(None); }
    let index = ExecutionBarIndex::new(&[decision.clone(), next.clone()])
        .map_err(|e| EngineRuntimeError::MarketData(e.to_string()))?;
    if index.next_eligible(&decision.available_timestamp, decision.external_execution_sequence).ok() != Some(1) {
        return Ok(None);
    }
    Ok(Some(OutsideWindowNextBar { symbol: symbol.to_string(), decision, next }))
}

// Derive only from the retained, already validated source timeline, before it is
// sliced. An absent or ambiguous successor remains None and is never exempted.
pub(super) fn outside_window_next_bar(
    request: &EngineRequestV2, plan: CompiledRoutePlan, bundle: &RuntimeMarketDataBundle,
) -> Result<Option<OutsideWindowNextBar>, EngineRuntimeError> {
    let Some(window) = canonical_workflow_window(request)? else { return Ok(None) };
    if plan.cash != Some(CashSchema::NextOpen)
        || request.data_requirements.symbols.len() != 1
        || request.strategy.stream_binding.decision_stream_id != bundle.execution_stream.stream_id
            && !request.data_requirements.bar_time.streams.iter().any(|s|
                s.stream_id == request.strategy.stream_binding.decision_stream_id && s.bar_spec.unit == ContractBarUnitV1::Week)
    { return Ok(None); }
    let end = bundle.effective_scoring_context.as_ref()
        .map(|c| c.effective_score_end.as_str()).unwrap_or(&window.end);
    let execution = &bundle.execution_stream;
    let timeline = read_bundle_table(bundle, &execution.timeline_table)?;
    let labels = table_string_values(&timeline, &execution.timestamp_semantics.session_label_column)?;
    let opens = table_timestamp_values(&timeline, &execution.timestamp_semantics.bar_open_time_column)?;
    let closes = table_timestamp_values(&timeline, &execution.timestamp_semantics.bar_close_time_column)?;
    let available = table_timestamp_values(&timeline, &execution.timestamp_semantics.available_time_column)?;
    let sequences = table_u64_column(&timeline, &execution.timestamp_semantics.external_execution_sequence_column)?;
    let Some(index) = (0..labels.len()).rev().find(|&index| labels.get(index) == Some(end)) else { return Ok(None) };
    let next_index = index + 1;
    if next_index >= timeline.height() || labels.get(next_index).is_none_or(|s| s <= end) { return Ok(None); }
    let symbol = &request.data_requirements.symbols[0];
    let read_price = |name: &str, i: usize| -> Result<f64, EngineRuntimeError> {
        let frame = read_bundle_table(bundle, name)?;
        let column = frame.column(symbol).map_err(|e| EngineRuntimeError::MarketData(e.to_string()))?;
        let value = column.f64().map_err(|e| EngineRuntimeError::MarketData(e.to_string()))?.get(i)
            .ok_or_else(|| EngineRuntimeError::InvalidBundle("boundary price missing".into()))?;
        if !value.is_finite() { return Err(EngineRuntimeError::InvalidBundle("boundary price invalid".into())); }
        Ok(value)
    };
    let bar = |i: usize| -> Result<SourceBar, EngineRuntimeError> { Ok(SourceBar {
        stream_id: execution.stream_id.clone(), external_execution_sequence: sequences[i],
        bar_open_timestamp: opens.get(i).unwrap().to_string(), event_timestamp: closes.get(i).unwrap().to_string(),
        available_timestamp: available.get(i).unwrap().to_string(), session_label: labels.get(i).unwrap().to_string(),
        open: read_price(&execution.ohlcv_tables.open,i)?, high: read_price(&execution.ohlcv_tables.high,i)?,
        low: read_price(&execution.ohlcv_tables.low,i)?, close: read_price(&execution.ohlcv_tables.close,i)?,
        volume: read_price(&execution.ohlcv_tables.volume,i)?,
    }) };
    classify_outside_window_next(symbol, end, bar(index)?, Some(bar(next_index)?))
}

#[cfg(test)]
pub(super) fn apply_workflow_history_window(
    request: &EngineRequestV2,
    bundle: &mut RuntimeMarketDataBundle,
) -> Result<(), EngineRuntimeError> {
    apply_planned_history_window(request, bundle, compile_route(request)?)
}

pub(super) fn apply_planned_history_window(
    request: &EngineRequestV2,
    bundle: &mut RuntimeMarketDataBundle,
    plan: CompiledRoutePlan,
) -> Result<(), EngineRuntimeError> {
    let Some(window) = canonical_workflow_window(request)? else {
        return Ok(());
    };
    let mut computation_start = bundle
        .effective_scoring_context
        .as_ref()
        .map(|context| context.computation_start.clone())
        .or_else(|| {
            evaluation_seed_context(request)
                .ok()
                .flatten()
                .map(|context| context.computation_start)
        })
        .unwrap_or(window.history_start);
    let end = bundle
        .effective_scoring_context
        .as_ref()
        .map(|context| context.effective_score_end.clone())
        .unwrap_or(window.end);
    if let Some(reference_policy) = request
        .simulation
        .cash_quantity_capability
        .as_ref()
        .and_then(|cap| cap["execution_timing"]["reference_policy"].as_str())
        .filter(|policy| matches!(*policy, "previous_completed_close" | "decision_completed_close"))
    {
        let prior = bundle
            .session_windows
            .iter()
            .filter(|session| session.session_label < window.start)
            .map(|session| session.session_label.clone())
            .max();
        if let Some(prior) = prior {
            computation_start = computation_start.min(prior);
        } else if !delayed_static_cash_hold(request, plan.route)
            && !(request.data_requirements.start_policy.as_deref() == Some("common_available")
                && (reference_policy == "decision_completed_close"
                    // The tranche driver checks the actual first-open orders
                    // and permits bootstrap only when there are none.
                    || request.simulation.execution.is_some()
                    || (plan.cash == Some(CashSchema::Scheduled)
                        && (plan.route == RuntimeRoute::ResetTimer
                            || (plan.route == RuntimeRoute::DailyRank
                                && super::rank_signal_execution::daily_rank_executes_next_open(request))))))
        {
            return Err(EngineRuntimeError::InvalidBundle(
                "previous completed source session missing".into(),
            ));
        }
    }
    slice_runtime_bundle_to_session_range(bundle, &computation_start, &end)
}

pub(super) fn evaluation_bundle(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
) -> Result<RuntimeMarketDataBundle, EngineRuntimeError> {
    let mut evaluation = bundle.clone();
    if let Some(window) = canonical_workflow_window(request)? {
        let (start, end) = evaluation
            .effective_scoring_context
            .as_ref()
            .map(|context| {
                (
                    context.effective_score_start.clone(),
                    context.effective_score_end.clone(),
                )
            })
            .unwrap_or((window.start, window.end));
        slice_runtime_bundle_to_session_range(&mut evaluation, &start, &end)?;
    }
    Ok(evaluation)
}

pub(super) fn slice_flat_rows<T: Clone>(
    values: &[T],
    rows: usize,
    columns: usize,
    start: usize,
    length: usize,
    name: &str,
) -> Result<Vec<T>, EngineRuntimeError> {
    if values.len() != rows * columns || start + length > rows {
        return Err(EngineRuntimeError::InvalidBundle(format!(
            "{name} values do not match the declared history row shape"
        )));
    }
    let first = start * columns;
    let last = (start + length) * columns;
    Ok(values[first..last].to_vec())
}

pub(super) fn evaluation_row_range(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
    frame: &ArrowTable,
) -> Result<(usize, usize), EngineRuntimeError> {
    let Some(_window) = canonical_workflow_window(request)? else {
        return Ok((0, frame.height()));
    };
    let event_times = validated_time_values(
        frame, &bundle.time_column, bundle.execution_stream.row_key_kind,
    )?;
    let labels_by_event_time = bundle_session_label_map(bundle, frame)?;
    let (window_start, window_end) =
        if let Some(context) = bundle.effective_scoring_context.as_ref() {
            (
                context.effective_score_start.clone(),
                context.effective_score_end.clone(),
            )
        } else {
            let window = canonical_workflow_window(request)?
                .expect("canonical workflow window was validated above");
            (window.start, window.end)
        };
    let mut first = None;
    let mut last = None;
    let mut selected_count = 0;
    for (index, event_time) in event_times.iter().enumerate() {
        let event_time = event_time.expect("event times were validated");
        if labels_by_event_time.get(event_time).is_some_and(|label| {
            label >= window_start.as_str() && label <= window_end.as_str()
        }) {
            first.get_or_insert(index);
            last = Some(index);
            selected_count += 1;
        }
    }
    let first = first.ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(format!(
            "workflow.window {}..={} does not intersect sealed execution sessions",
            window_start, window_end
        ))
    })?;
    let last = last.unwrap_or(first);
    let length = last - first + 1;
    if selected_count != length {
        return Err(EngineRuntimeError::InvalidBundle(
            "workflow.window evaluation sessions are not one contiguous sealed range".to_string(),
        ));
    }
    Ok((first, length))
}

pub(super) fn mask_signal_candidate_to_workflow_window(
    request: &EngineRequestV2,
    decision_bars: &[PreparedDecisionBar],
    candidate: &mut SingleAssetSignalCandidateInput,
) -> Result<(), EngineRuntimeError> {
    let Some(window) = request.workflow.window.as_ref() else {
        return Ok(());
    };
    if window.start.len() != 10
        || window.end.len() != 10
        || window.start > window.end
        || candidate.entry_signal.len() != decision_bars.len()
        || candidate.exit_signal.len() != decision_bars.len()
    {
        return Err(EngineRuntimeError::InvalidRequest(
            "validation workflow window requires ordered canonical session labels".to_string(),
        ));
    }
    for (index, bar) in decision_bars.iter().enumerate() {
        let in_window = bar.session_label.as_str() >= window.start.as_str()
            && bar.session_label.as_str() <= window.end.as_str();
        if !in_window {
            candidate.entry_signal[index] = false;
            candidate.exit_signal[index] = false;
        }
    }
    Ok(())
}

pub(super) fn signal_evaluation_projection(
    request: &EngineRequestV2,
    history: &PreparedRuntimeStreams,
    asset: &str,
) -> Result<SignalEvaluationProjection, EngineRuntimeError> {
    let Some(window) = canonical_workflow_window(request)? else {
        let execution_rows = history
            .execution_bars_by_symbol
            .get(asset)
            .map(Vec::len)
            .unwrap_or_default();
        let decision_rows = history
            .decision_bars_by_symbol
            .get(asset)
            .map(Vec::len)
            .unwrap_or_default();
        return Ok(SignalEvaluationProjection {
            prepared: history.clone(),
            execution_start: 0,
            execution_rows,
            decision_start: 0,
            decision_rows,
        });
    };
    let history_execution = history.execution_bars_by_symbol.get(asset).ok_or_else(|| {
        EngineRuntimeError::MarketData("prepared execution stream is missing asset".to_string())
    })?;
    let history_decisions = history.decision_bars_by_symbol.get(asset).ok_or_else(|| {
        EngineRuntimeError::MarketData("prepared decision stream is missing asset".to_string())
    })?;
    let (execution_start, execution_rows) = contiguous_session_range(
        history_execution
            .iter()
            .map(|bar| bar.session_label.as_str()),
        &window.start,
        &window.end,
        "execution",
    )?;
    let (decision_start, decision_rows) = contiguous_session_range(
        history_decisions
            .iter()
            .map(|bar| bar.session_label.as_str()),
        &window.start,
        &window.end,
        "decision",
    )?;
    let execution_end = execution_start + execution_rows;
    let mut execution_bars_by_symbol = BTreeMap::new();
    let mut decision_bars_by_symbol = BTreeMap::new();
    for (symbol, bars) in &history.execution_bars_by_symbol {
        if bars.len() < execution_end
            || bars[execution_start..execution_end].iter().any(|bar| {
                bar.session_label.as_str() < window.start.as_str()
                    || bar.session_label.as_str() > window.end.as_str()
            })
        {
            return Err(EngineRuntimeError::MarketData(format!(
                "evaluation execution range is not aligned for {symbol}"
            )));
        }
        execution_bars_by_symbol.insert(
            symbol.clone(),
            bars[execution_start..execution_end].to_vec(),
        );
    }
    let decision_end = decision_start + decision_rows;
    for (symbol, bars) in &history.decision_bars_by_symbol {
        if bars.len() < decision_end {
            return Err(EngineRuntimeError::MarketData(format!(
                "evaluation decision range is not aligned for {symbol}"
            )));
        }
        let mut projected = bars[decision_start..decision_end].to_vec();
        for decision in &mut projected {
            decision.next_execution_index = decision.next_execution_index.and_then(|index| {
                (index >= execution_start && index < execution_end)
                    .then_some(index - execution_start)
            });
        }
        decision_bars_by_symbol.insert(symbol.clone(), projected);
    }
    let prepared = PreparedRuntimeStreams {
        execution_stream_id: history.execution_stream_id.clone(),
        decision_stream_id: history.decision_stream_id.clone(),
        execution_bars_by_symbol,
        decision_bars_by_symbol,
        aggregated: history.aggregated,
    };
    prepared.validate()?;
    Ok(SignalEvaluationProjection {
        prepared,
        execution_start,
        execution_rows,
        decision_start,
        decision_rows,
    })
}

pub(super) fn contiguous_session_range<'a>(
    labels: impl Iterator<Item = &'a str>,
    start: &str,
    end: &str,
    stream: &str,
) -> Result<(usize, usize), EngineRuntimeError> {
    let selected = labels
        .enumerate()
        .filter_map(|(index, label)| (label >= start && label <= end).then_some(index))
        .collect::<Vec<_>>();
    let first = selected.first().copied().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(format!(
            "workflow.window {start}..={end} does not intersect prepared {stream} sessions"
        ))
    })?;
    let last = selected.last().copied().unwrap_or(first);
    let length = last - first + 1;
    if selected.len() != length {
        return Err(EngineRuntimeError::MarketData(format!(
            "workflow.window {stream} sessions are not one contiguous sealed range"
        )));
    }
    Ok((first, length))
}

pub(super) fn slice_signal_candidate(
    mut candidate: SingleAssetSignalCandidateInput,
    start: usize,
    length: usize,
    stream: &str,
) -> Result<SingleAssetSignalCandidateInput, EngineRuntimeError> {
    let end = start + length;
    if end > candidate.entry_signal.len() || end > candidate.exit_signal.len() {
        return Err(EngineRuntimeError::InvalidRequest(format!(
            "{stream} signal candidate does not cover evaluation rows"
        )));
    }
    candidate.entry_signal = candidate.entry_signal[start..end].to_vec();
    candidate.exit_signal = candidate.exit_signal[start..end].to_vec();
    Ok(candidate)
}

pub(super) fn remap_signal_candidate_to_execution(
    mut candidate: SingleAssetSignalCandidateInput,
    decision_bars: &[PreparedDecisionBar],
    execution_count: usize,
) -> Result<SingleAssetSignalCandidateInput, EngineRuntimeError> {
    if candidate.entry_signal.len() != decision_bars.len()
        || candidate.exit_signal.len() != decision_bars.len()
    {
        return Err(EngineRuntimeError::InvalidRequest(
            "decision signals do not match prepared decision bars".to_string(),
        ));
    }
    let mut entry_signal = vec![false; execution_count];
    let mut exit_signal = vec![false; execution_count];
    for (decision_index, decision) in decision_bars.iter().enumerate() {
        let Some(execution_index) = decision.next_execution_index else {
            continue;
        };
        if execution_index == 0 || execution_index >= execution_count {
            return Err(EngineRuntimeError::MarketData(
                "strict next execution index cannot be represented by next-open kernel".to_string(),
            ));
        }
        let kernel_signal_index = execution_index - 1;
        entry_signal[kernel_signal_index] |= candidate.entry_signal[decision_index];
        exit_signal[kernel_signal_index] |= candidate.exit_signal[decision_index];
    }
    candidate.entry_signal = entry_signal;
    candidate.exit_signal = exit_signal;
    Ok(candidate)
}

#[cfg(test)]
mod tests {
    use super::{canonical_workflow_window, evaluation_seed_context, perpetual_display_timing, delayed_static_cash_hold, classify_outside_window_next};
    use crate::bar_aggregation::SourceBar;
    use crate::engine_request::{EngineRequestV2, EvaluationStartModeV1};
    use serde_json::{json, Value};

    const REQUEST_FIXTURE: &str = include_str!(
        "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
    );

    #[test]
    fn boundary_proof_requires_real_eligible_successor_outside_window() {
        let bar = |session: &str, open: &str, close: &str, sequence: u64| SourceBar {
            stream_id: "execution_daily".into(), session_label: session.into(),
            bar_open_timestamp: open.into(), event_timestamp: close.into(),
            available_timestamp: close.into(), external_execution_sequence: sequence,
            open: 100.0, high: 101.0, low: 99.0, close: 100.0, volume: 10.0,
        };
        let end = bar("2022-09-09", "2022-09-09T13:30:00Z", "2022-09-09T20:00:00Z", 10);
        let next = bar("2022-09-12", "2022-09-12T13:30:00Z", "2022-09-12T20:00:00Z", 11);
        let proof = classify_outside_window_next("QQQ", "2022-09-09", end.clone(), Some(next)).unwrap().unwrap();
        assert_eq!(proof.metadata("enter")["reason"], "next_execution_outside_window");
        assert_eq!(proof.metadata("exit")["next_session"], "2022-09-12");
        assert!(classify_outside_window_next("QQQ", "2022-09-09", end.clone(), None).unwrap().is_none());
        assert!(classify_outside_window_next("QQQ", "2022-09-12", end.clone(), Some(end)).unwrap().is_none());
    }

    fn request_with_policy(mode: &str) -> EngineRequestV2 {
        let fixture: Value = serde_json::from_str(REQUEST_FIXTURE).expect("request fixture");
        let mut value = fixture["requests"][0].clone();
        value["data_requirements"]["evaluation_policy"] = json!({
            "contract_version": "evaluation-policy.v1",
            "start_mode": mode
        });
        value["workflow"]["window"] = json!({
            "history_start": "2010-01-01",
            "start": "2010-01-04",
            "end": "2010-01-08"
        });
        serde_json::from_value(value).expect("typed evaluation request")
    }

    #[test]
    fn evaluation_seed_context_keeps_cold_and_prehistory_boundaries_distinct() {
        let cold = evaluation_seed_context(&request_with_policy("cold_start"))
            .expect("cold context")
            .expect("explicit context");
        assert_eq!(cold.mode, EvaluationStartModeV1::ColdStart);
        assert_eq!(cold.history_start, "2010-01-01");
        assert_eq!(cold.scoring_start, "2010-01-04");
        assert_eq!(cold.scoring_end, "2010-01-08");
        assert_eq!(cold.computation_start, "2010-01-04");

        let prehistory = evaluation_seed_context(&request_with_policy("prehistory"))
            .expect("prehistory context")
            .expect("explicit context");
        assert_eq!(prehistory.mode, EvaluationStartModeV1::Prehistory);
        assert_eq!(prehistory.computation_start, "2010-01-01");
        assert_ne!(cold.computation_start, prehistory.computation_start);
    }

    #[test]
    fn perpetual_timing_keeps_policy_provenance_and_null_legacy_route() {
        for mode in ["cold_start", "prehistory"] {
            let request = request_with_policy(mode);
            let timing = perpetual_display_timing(&request, None).unwrap();
            assert_eq!(timing["requested_start"], "2010-01-04");
            assert_eq!(timing["requested_end"], "2010-01-08");
            assert_eq!(timing["effective_score_start"], "2010-01-04");
            assert_eq!(timing["effective_score_end"], "2010-01-08");
            assert_eq!(timing["history_start"], "2010-01-01");
            assert_eq!(timing["mode"], mode);
            assert_eq!(timing["computation_start"], if mode == "cold_start" { "2010-01-04" } else { "2010-01-01" });
            assert_eq!(timing["timing_source"], "validated_evaluation_policy");
            assert_eq!(timing["timing_scope"], "requested_session_window");
        }
        let mut legacy = request_with_policy("cold_start");
        legacy.data_requirements.evaluation_policy = None;
        assert_eq!(perpetual_display_timing(&legacy, None).unwrap(), json!({}));
        legacy.workflow.window = None;
        assert_eq!(perpetual_display_timing(&legacy, None).unwrap(), json!({}));
    }

    #[test]
    fn perpetual_timing_preserves_external_admission_as_authority() {
        let request = request_with_policy("prehistory");
        let context: super::EffectiveScoringContextV1 = serde_json::from_value(json!({
            "schema_version":"effective_scoring_context.v1", "request_hash":request.request_hash,
            "bundle_id":"sealed-fixture", "bundle_content_hash":"a".repeat(64),
            "coverage_facts_hash":"b".repeat(64), "roles_identity_hash":"c".repeat(64),
            "planner_identity_hash":"d".repeat(64), "requested_start":"2010-01-04", "requested_end":"2010-01-08",
            "effective_score_start":"2010-01-05", "effective_score_end":"2010-01-07",
            "history_start":"2010-01-01", "mode":"prehistory", "computation_start":"2010-01-02",
            "removed_leading":[], "removed_trailing":[]
        })).unwrap();
        let timing = perpetual_display_timing(&request, Some(&context)).unwrap();
        let mut original = timing.clone();
        original.as_object_mut().unwrap().remove("timing_source");
        original.as_object_mut().unwrap().remove("timing_scope");
        assert_eq!(original, serde_json::to_value(context).unwrap());
        assert_eq!(timing["effective_score_start"], "2010-01-05");
        assert_eq!(timing["timing_source"], "external_asof_admission");
    }

    #[test]
    fn cold_static_delayed_close_only_admits_the_exact_bootstrap_shape() {
        let value:Value=serde_json::from_str(REQUEST_FIXTURE).unwrap();
        let mut request:EngineRequestV2=serde_json::from_value(value["requests"][0].clone()).unwrap();
        request.strategy.strategy_profile_id=serde_json::from_value(json!("allocation_portfolio")).unwrap();
        request.strategy.decision_plan.computed_fields=vec![];
        request.strategy.decision_plan.signals=json!({});request.strategy.decision_plan.selection=json!({});
        request.strategy.decision_plan.allocation=json!({"method":"fixed_weights","weights":{"SPY":1}});
        request.strategy.decision_plan.rebalance=json!({"trigger":{"op":"calendar.first_session"}});
        request.simulation.fill_model=json!({"actions":[{"signal":"rebalance","action":"set_target_weights","offset_bars":1,"price":"close"}]});
        assert!(delayed_static_cash_hold(&request, super::RuntimeRoute::FixedAllocation));
        request.simulation.fill_model["actions"][0]["offset_bars"]=json!(0);assert!(!delayed_static_cash_hold(&request, super::RuntimeRoute::FixedAllocation));
        request.simulation.fill_model["actions"][0]["offset_bars"]=json!(1);request.strategy.decision_plan.signals=json!({"entry":{}});assert!(!delayed_static_cash_hold(&request, super::RuntimeRoute::FixedAllocation));
    }
    #[test]
    fn explicit_policy_without_window_fails_closed_at_context_admission() {
        let mut value: Value = serde_json::from_str(REQUEST_FIXTURE).expect("request fixture");
        value["requests"][0]["data_requirements"]["evaluation_policy"] = json!({
            "contract_version": "evaluation-policy.v1",
            "start_mode": "cold_start"
        });
        value["requests"][0]["workflow"]["window"] = Value::Null;
        let request: EngineRequestV2 =
            serde_json::from_value(value["requests"][0].clone()).expect("typed request");
        let error = canonical_workflow_window(&request).expect_err("missing window is rejected");
        assert!(error
            .to_string()
            .contains("evaluation_policy_requires_workflow_window"));
    }
}
