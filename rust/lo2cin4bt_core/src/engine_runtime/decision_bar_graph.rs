use super::*;

fn ohlcv_less_than(actual: f64, minimum: f64) -> bool {
    if !actual.is_finite() || !minimum.is_finite() {
        return true;
    }
    let scale = actual.abs().max(minimum.abs());
    let spacing = if scale == 0.0 {
        f64::from_bits(1)
    } else {
        f64::from_bits(scale.to_bits() + 1) - scale
    };
    minimum - actual > 8.0 * spacing
}

pub(super) fn validate_timeline_row_keys(
    row_key_kind: MarketDataIndexKind,
    timestamp_convention: BarTimestampConventionV1,
    row_keys: &StringColumn,
    open_timestamps: &StringColumn,
    close_timestamps: &StringColumn,
    session_labels: &StringColumn,
) -> Result<(), EngineRuntimeError> {
    match row_key_kind {
        MarketDataIndexKind::SessionLabel => {
            if !row_keys.iter().eq(session_labels.iter()) {
                return Err(EngineRuntimeError::MarketData(
                    "session_label row keys do not match execution_timeline labels".to_string(),
                ));
            }
        }
        MarketDataIndexKind::EventTimestamp => {
            let authoritative = match timestamp_convention {
                BarTimestampConventionV1::BarOpen => open_timestamps,
                BarTimestampConventionV1::BarClose => close_timestamps,
            };
            for (row_key, timestamp) in row_keys.iter().flatten().zip(authoritative.iter().flatten()) {
                let row_key_nanos = parse_utc_nanos(row_key)
                    .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
                let timestamp_nanos = parse_utc_nanos(timestamp)
                    .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
                if row_key_nanos != timestamp_nanos {
                    return Err(EngineRuntimeError::MarketData(
                        "event_timestamp row keys do not match timestamp_convention".to_string(),
                    ));
                }
            }
        }
    }
    Ok(())
}

pub(super) fn validate_decoded_source_bars<'a>(
    bundle: &RuntimeMarketDataBundle,
    bars: impl Iterator<Item = SourceBarView<'a>>,
) -> Result<(), EngineRuntimeError> {
    let windows = bundle
        .session_windows
        .iter()
        .map(|window| {
            let open = parse_utc_nanos(&window.open_timestamp)
                .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
            let close = parse_utc_nanos(&window.close_timestamp)
                .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
            Ok((window.session_label.as_str(), (open, close)))
        })
        .collect::<Result<BTreeMap<_, _>, EngineRuntimeError>>()?;
    let mut seen_sessions = Vec::new();
    let mut previous_sequence = None;
    let mut previous_close = None;
    for bar in bars {
        let (session_open, session_close) =
            windows.get(bar.session_label).ok_or_else(|| {
                EngineRuntimeError::MarketData(format!(
                    "execution bar references unknown session {}",
                    bar.session_label
                ))
            })?;
        let open = parse_utc_nanos(bar.bar_open_timestamp)
            .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
        let close = parse_utc_nanos(bar.event_timestamp)
            .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
        let available = parse_utc_nanos(bar.available_timestamp)
            .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
        if open >= close
            || close > available
            || open < *session_open
            || close > *session_close
            || previous_close.is_some_and(|prior| open < prior)
            || previous_sequence.is_some_and(|prior| bar.external_execution_sequence <= prior)
        {
            return Err(EngineRuntimeError::MarketData(format!(
                "execution bar timeline is invalid at {}",
                bar.event_timestamp
            )));
        }
        if ![bar.open, bar.high, bar.low, bar.close, bar.volume]
            .iter()
            .all(|value| value.is_finite())
            || bar.open <= 0.0
            || bar.high <= 0.0
            || bar.low <= 0.0
            || bar.close <= 0.0
            || bar.volume < 0.0
            || ohlcv_less_than(bar.high, bar.open.max(bar.close))
            || ohlcv_less_than(bar.open.min(bar.close), bar.low)
            || ohlcv_less_than(bar.high, bar.low)
        {
            return Err(EngineRuntimeError::MarketData(format!(
                "execution bar OHLCV is invalid at {}",
                bar.event_timestamp
            )));
        }
        if seen_sessions.last().copied() != Some(bar.session_label) {
            seen_sessions.push(bar.session_label);
        }
        previous_sequence = Some(bar.external_execution_sequence);
        previous_close = Some(close);
    }
    let expected_sessions = bundle
        .session_windows
        .iter()
        .map(|window| window.session_label.as_str())
        .collect::<Vec<_>>();
    if seen_sessions != expected_sessions {
        return Err(EngineRuntimeError::MarketData(
            "session_windows must exactly cover execution_timeline sessions".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn runtime_bar_spec(
    spec: &ContractBarSpecV1,
) -> Result<RuntimeBarSpec, EngineRuntimeError> {
    let unit = match spec.unit {
        ContractBarUnitV1::Minute => RuntimeBarUnit::Minute,
        ContractBarUnitV1::Hour => RuntimeBarUnit::Hour,
        ContractBarUnitV1::Day => RuntimeBarUnit::Day,
        ContractBarUnitV1::Week => RuntimeBarUnit::Week,
        ContractBarUnitV1::Month => RuntimeBarUnit::Month,
    };
    let alignment = match spec.alignment {
        ContractBarAlignmentV1::SessionOpen => RuntimeBarAlignment::SessionOpen,
        ContractBarAlignmentV1::CalendarPeriodStart => RuntimeBarAlignment::CalendarPeriodStart,
    };
    Ok(RuntimeBarSpec {
        step: spec.step,
        unit,
        alignment,
    })
}

pub(super) fn runtime_partial_policy(policy: PartialBarPolicyV1) -> RuntimePartialBarPolicy {
    match policy {
        PartialBarPolicyV1::Omit => RuntimePartialBarPolicy::Omit,
        PartialBarPolicyV1::Emit => RuntimePartialBarPolicy::Emit,
    }
}

pub(super) fn prepare_decision_graph(
    request: &EngineRequestV2,
    decision_stream_id: &str,
    execution_bars: &[SourceBar],
    sessions: &[SessionWindow],
) -> Result<Vec<PreparedDecisionBar>, EngineRuntimeError> {
    let execution_stream_id = &request.strategy.stream_binding.execution_stream_id;
    let mut cache = BTreeMap::from([(
        execution_stream_id.clone(),
        execution_bars
            .iter()
            .cloned()
            .map(|bar| PreparedGraphBar {
                bar,
                aggregation_lineage: Vec::new(),
            })
            .collect::<Vec<_>>(),
    )]);
    let mut visiting = BTreeSet::new();
    materialize_graph_stream(
        request,
        decision_stream_id,
        sessions,
        &mut cache,
        &mut visiting,
    )?;
    let decisions = cache.get(decision_stream_id).ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("decision graph did not materialize".to_string())
    })?;
    let execution_index = ExecutionBarIndex::new(execution_bars)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    decisions
        .iter()
        .map(|decision| {
            let next_execution_index = match execution_index.next_eligible(
                &decision.bar.available_timestamp,
                graph_last_execution_sequence(decision),
            ) {
                Ok(index) => Some(index),
                Err(BarAggregationError::NoEligibleExecutionBar { .. }) => None,
                Err(error) => return Err(EngineRuntimeError::MarketData(error.to_string())),
            };
            Ok(PreparedDecisionBar {
                stream_id: decision.bar.stream_id.clone(),
                bar_open_timestamp: decision.bar.bar_open_timestamp.clone(),
                event_timestamp: decision.bar.event_timestamp.clone(),
                available_timestamp: decision.bar.available_timestamp.clone(),
                session_label: decision.bar.session_label.clone(),
                open: decision.bar.open,
                high: decision.bar.high,
                low: decision.bar.low,
                close: decision.bar.close,
                volume: decision.bar.volume,
                source_count: graph_external_source_count(decision),
                source_first_execution_sequence: graph_first_execution_sequence(decision),
                source_execution_sequence: graph_last_execution_sequence(decision),
                aggregation_lineage: decision.aggregation_lineage.clone(),
                next_execution_index,
            })
        })
        .collect()
}

pub(super) fn materialize_graph_stream(
    request: &EngineRequestV2,
    stream_id: &str,
    sessions: &[SessionWindow],
    cache: &mut BTreeMap<String, Vec<PreparedGraphBar>>,
    visiting: &mut BTreeSet<String>,
) -> Result<(), EngineRuntimeError> {
    if cache.contains_key(stream_id) {
        return Ok(());
    }
    if !visiting.insert(stream_id.to_string()) {
        return Err(EngineRuntimeError::InvalidRequest(format!(
            "bar-time graph contains a cycle at {stream_id}"
        )));
    }
    let stream = request
        .data_requirements
        .bar_time
        .streams
        .iter()
        .find(|stream| stream.stream_id == stream_id)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(format!("bar-time stream {stream_id} is missing"))
        })?;
    let BarStreamSourceV1::Derived {
        parent_stream_id,
        partial_first_bar_policy,
        partial_final_bar_policy,
        ..
    } = &stream.source
    else {
        return Err(EngineRuntimeError::InvalidRequest(format!(
            "non-execution stream {stream_id} must be derived"
        )));
    };
    materialize_graph_stream(request, parent_stream_id, sessions, cache, visiting)?;
    let parent_stream = request
        .data_requirements
        .bar_time
        .streams
        .iter()
        .find(|candidate| candidate.stream_id == *parent_stream_id)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(format!(
                "parent stream {parent_stream_id} is missing"
            ))
        })?;
    let parent_bars = cache.get(parent_stream_id).cloned().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest(format!(
            "parent stream {parent_stream_id} did not materialize"
        ))
    })?;
    let aggregation = AggregationRequest {
        source_stream_id: parent_stream_id.clone(),
        target_stream_id: stream.stream_id.clone(),
        parent_spec: runtime_bar_spec(&parent_stream.bar_spec)?,
        target_spec: runtime_bar_spec(&stream.bar_spec)?,
        sessions: sessions.to_vec(),
        partial_first_bar_policy: runtime_partial_policy(*partial_first_bar_policy),
        partial_final_bar_policy: match partial_final_bar_policy {
            FinalPartialBarPolicyV1::Omit => RuntimePartialBarPolicy::Omit,
            FinalPartialBarPolicyV1::Emit => RuntimePartialBarPolicy::Emit,
        },
        source_bars: parent_bars
            .iter()
            .map(|prepared| prepared.bar.clone())
            .collect(),
    };
    let derived = if stream.bar_spec.unit == ContractBarUnitV1::Week
        && stream.bar_spec.step == 1 && parent_stream.bar_spec.unit == ContractBarUnitV1::Day
        && parent_stream.bar_spec.step == 1
    {
        let id = crate::static_exchange_calendars::StaticCalendarId::parse_strict(
            &request.data_requirements.bar_time.session_model.calendar_id,
        ).map_err(|e| EngineRuntimeError::InvalidRequest(e.to_string()))?;
        crate::bar_aggregation::aggregate_with_calendar(aggregation, Some(id))
    } else {
        aggregate_time_bars(aggregation)
    }
    .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    let prepared = derived
        .iter()
        .map(|bar| prepare_graph_bar(bar, &parent_bars))
        .collect::<Result<Vec<_>, _>>()?;
    cache.insert(stream.stream_id.clone(), prepared);
    visiting.remove(stream_id);
    Ok(())
}

pub(super) fn prepare_graph_bar(
    derived: &DerivedBar,
    parent_bars: &[PreparedGraphBar],
) -> Result<PreparedGraphBar, EngineRuntimeError> {
    let first = parent_bars
        .iter()
        .position(|bar| bar.bar.event_timestamp == derived.lineage.source_first_timestamp)
        .ok_or_else(|| {
            EngineRuntimeError::MarketData(
                "derived lineage first parent timestamp is missing".to_string(),
            )
        })?;
    let last = parent_bars
        .iter()
        .rposition(|bar| bar.bar.event_timestamp == derived.lineage.source_last_timestamp)
        .ok_or_else(|| {
            EngineRuntimeError::MarketData(
                "derived lineage last parent timestamp is missing".to_string(),
            )
        })?;
    if first > last || last - first + 1 != derived.lineage.source_count {
        return Err(EngineRuntimeError::MarketData(
            "derived lineage parent count does not reconcile".to_string(),
        ));
    }
    let parents = &parent_bars[first..=last];
    let mut lineage = merge_parent_lineage(parents)?;
    let external_source_bar_count = parents
        .iter()
        .map(graph_external_source_count)
        .sum::<usize>();
    let source_first = graph_first_execution_sequence(&parents[0]);
    let source_last = graph_last_execution_sequence(&parents[parents.len() - 1]);
    lineage.push(BarTimeAggregationLineage {
        stream_id: derived.stream_id.clone(),
        parent_stream_id: derived.lineage.parent_stream_id.clone(),
        parent_bar_count: parents.len(),
        external_source_bar_count,
        source_first_external_execution_sequence: source_first,
        source_last_external_execution_sequence: source_last,
        partial: derived.lineage.partial,
    });
    Ok(PreparedGraphBar {
        bar: SourceBar {
            stream_id: derived.stream_id.clone(),
            external_execution_sequence: source_last,
            bar_open_timestamp: derived.bar_open_timestamp.clone(),
            event_timestamp: derived.event_timestamp.clone(),
            available_timestamp: derived.available_timestamp.clone(),
            session_label: derived.session_label.clone(),
            open: derived.open,
            high: derived.high,
            low: derived.low,
            close: derived.close,
            volume: derived.volume,
        },
        aggregation_lineage: lineage,
    })
}

pub(super) fn merge_parent_lineage(
    parents: &[PreparedGraphBar],
) -> Result<Vec<BarTimeAggregationLineage>, EngineRuntimeError> {
    let depth = parents
        .first()
        .map(|parent| parent.aggregation_lineage.len())
        .unwrap_or(0);
    if parents
        .iter()
        .any(|parent| parent.aggregation_lineage.len() != depth)
    {
        return Err(EngineRuntimeError::MarketData(
            "parent aggregation lineage depths do not match".to_string(),
        ));
    }
    let mut result = Vec::with_capacity(depth);
    for index in 0..depth {
        let first = &parents[0].aggregation_lineage[index];
        if parents.iter().any(|parent| {
            let hop = &parent.aggregation_lineage[index];
            hop.stream_id != first.stream_id || hop.parent_stream_id != first.parent_stream_id
        }) {
            return Err(EngineRuntimeError::MarketData(
                "parent aggregation lineage graph does not match".to_string(),
            ));
        }
        result.push(BarTimeAggregationLineage {
            stream_id: first.stream_id.clone(),
            parent_stream_id: first.parent_stream_id.clone(),
            parent_bar_count: parents
                .iter()
                .map(|parent| parent.aggregation_lineage[index].parent_bar_count)
                .sum(),
            external_source_bar_count: parents
                .iter()
                .map(|parent| parent.aggregation_lineage[index].external_source_bar_count)
                .sum(),
            source_first_external_execution_sequence: parents[0].aggregation_lineage[index]
                .source_first_external_execution_sequence,
            source_last_external_execution_sequence: parents[parents.len() - 1].aggregation_lineage
                [index]
                .source_last_external_execution_sequence,
            partial: parents
                .iter()
                .any(|parent| parent.aggregation_lineage[index].partial),
        });
    }
    Ok(result)
}

pub(super) fn graph_external_source_count(bar: &PreparedGraphBar) -> usize {
    bar.aggregation_lineage
        .last()
        .map(|lineage| lineage.external_source_bar_count)
        .unwrap_or(1)
}

pub(super) fn graph_first_execution_sequence(bar: &PreparedGraphBar) -> u64 {
    bar.aggregation_lineage
        .last()
        .map(|lineage| lineage.source_first_external_execution_sequence)
        .unwrap_or(bar.bar.external_execution_sequence)
}

pub(super) fn graph_last_execution_sequence(bar: &PreparedGraphBar) -> u64 {
    bar.aggregation_lineage
        .last()
        .map(|lineage| lineage.source_last_external_execution_sequence)
        .unwrap_or(bar.bar.external_execution_sequence)
}

pub(super) fn aligned_time_values<'frame>(
    bundle: &RuntimeMarketDataBundle,
    close: &'frame ArrowTable,
    open: &ArrowTable,
) -> Result<&'frame StringColumn, EngineRuntimeError> {
    let close_dates = validated_time_values(close, &bundle.time_column,
        bundle.execution_stream.row_key_kind)?;
    let open_dates = validated_time_values(open, &bundle.time_column,
        bundle.execution_stream.row_key_kind)?;
    if !close_dates.iter().eq(open_dates.iter()) {
        return Err(EngineRuntimeError::MarketData(
            "open and close table timestamps are not aligned".to_string(),
        ));
    }
    Ok(close_dates)
}

pub(super) fn aligned_dates(
    bundle: &RuntimeMarketDataBundle,
    close: &ArrowTable,
    open: &ArrowTable,
) -> Result<Vec<String>, EngineRuntimeError> {
    aligned_time_values(bundle, close, open)?;
    // Legacy owned input consumers still receive their exact date Vec, once.
    bundle_time_strings(bundle, close)
}
