use super::*;

pub(super) fn canonical_workflow_window(
    request: &EngineRequestV2,
) -> Result<Option<CanonicalWorkflowWindow>, EngineRuntimeError> {
    let Some(window) = request.workflow.window.as_ref() else {
        return Ok(None);
    };
    let parse = |value: &str| {
        NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .ok()
            .filter(|date| date.format("%Y-%m-%d").to_string() == value)
            .ok_or_else(|| {
                EngineRuntimeError::InvalidRequest(
                    "workflow.window requires canonical YYYY-MM-DD session labels".to_string(),
                )
            })
    };
    let history_start = parse(&window.history_start)?;
    let start = parse(&window.start)?;
    let end = parse(&window.end)?;
    if history_start > start || start > end {
        return Err(EngineRuntimeError::InvalidRequest(
            "workflow.window requires history_start <= start <= end".to_string(),
        ));
    }
    Ok(Some(CanonicalWorkflowWindow {
        history_start: window.history_start.clone(),
        start: window.start.clone(),
        end: window.end.clone(),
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
    let session_labels = table_string_column(
        &timeline,
        &bundle
            .execution_stream
            .timestamp_semantics
            .session_label_column,
    )?;
    let selected = session_labels
        .iter()
        .enumerate()
        .filter_map(|(index, label)| {
            (label.as_str() >= start && label.as_str() <= end).then_some(index)
        })
        .collect::<Vec<_>>();
    let first = selected.first().copied().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(format!(
            "workflow.window {start}..={end} does not intersect sealed execution sessions"
        ))
    })?;
    let last = selected.last().copied().unwrap_or(first);
    let length = last - first + 1;
    if selected.len() != length {
        return Err(EngineRuntimeError::InvalidBundle(
            "workflow.window execution sessions are not one contiguous sealed range".to_string(),
        ));
    }

    let execution_keys = time_strings(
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
        let frame_keys = time_strings(
            &frame,
            &bundle.time_column,
            bundle.execution_stream.row_key_kind,
        )?;
        if frame_keys != execution_keys {
            return Err(EngineRuntimeError::InvalidBundle(format!(
                "workflow.window requires execution-aligned table {name}"
            )));
        }
        let sliced = frame.slice(first as i64, length);
        let table = bundle
            .tables
            .get_mut(&name)
            .ok_or_else(|| EngineRuntimeError::InvalidBundle(format!("{name} table is missing")))?;
        table.row_count = length;
        table.frame = Some(sliced);
    }
    bundle.row_count = length;
    bundle.session_windows.retain(|window| {
        window.session_label.as_str() >= start && window.session_label.as_str() <= end
    });
    Ok(())
}

pub(super) fn apply_workflow_history_window(
    request: &EngineRequestV2,
    bundle: &mut RuntimeMarketDataBundle,
) -> Result<(), EngineRuntimeError> {
    let Some(window) = canonical_workflow_window(request)? else {
        return Ok(());
    };
    slice_runtime_bundle_to_session_range(bundle, &window.history_start, &window.end)
}

pub(super) fn evaluation_bundle(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
) -> Result<RuntimeMarketDataBundle, EngineRuntimeError> {
    let mut evaluation = bundle.clone();
    if let Some(window) = canonical_workflow_window(request)? {
        slice_runtime_bundle_to_session_range(&mut evaluation, &window.start, &window.end)?;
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
    frame: &DataFrame,
) -> Result<(usize, usize), EngineRuntimeError> {
    let Some(window) = canonical_workflow_window(request)? else {
        return Ok((0, frame.height()));
    };
    let event_times = bundle_time_strings(bundle, frame)?;
    let labels_by_event_time = bundle_session_label_map(bundle, frame)?;
    let selected = event_times
        .iter()
        .enumerate()
        .filter_map(|(index, event_time)| {
            labels_by_event_time.get(event_time).and_then(|label| {
                (label.as_str() >= window.start.as_str() && label.as_str() <= window.end.as_str())
                    .then_some(index)
            })
        })
        .collect::<Vec<_>>();
    let first = selected.first().copied().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(format!(
            "workflow.window {}..={} does not intersect sealed execution sessions",
            window.start, window.end
        ))
    })?;
    let last = selected.last().copied().unwrap_or(first);
    let length = last - first + 1;
    if selected.len() != length {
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
