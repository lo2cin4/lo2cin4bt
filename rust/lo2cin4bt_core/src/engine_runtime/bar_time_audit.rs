use super::*;

pub(super) fn build_bar_time_audit(
    request: &EngineRequestV2,
    prepared: &PreparedRuntimeStreams,
) -> Result<BarTimeAudit, EngineRuntimeError> {
    let mut mappings = Vec::new();
    let mut terminal_decisions = Vec::new();
    let mut terminal_decision_count = 0;
    for (symbol, decisions) in &prepared.decision_bars_by_symbol {
        let execution_bars = prepared
            .execution_bars_by_symbol
            .get(symbol)
            .ok_or_else(|| {
                EngineRuntimeError::MarketData(format!(
                    "bar-time audit execution stream is missing symbol {symbol}"
                ))
            })?;
        for (decision_index, decision) in decisions.iter().enumerate() {
            let Some(execution_index) = decision.next_execution_index else {
                terminal_decision_count += 1;
                terminal_decisions.push(BarTimeTerminalDecisionAudit {
                    symbol: symbol.clone(),
                    decision_index,
                    decision_id: format!(
                        "{symbol}:{}:{decision_index}",
                        prepared.decision_stream_id
                    ),
                    decision_stream_id: decision.stream_id.clone(),
                    decision_bar_open_time: decision.bar_open_timestamp.clone(),
                    decision_event_time: decision.event_timestamp.clone(),
                    decision_available_time: decision.available_timestamp.clone(),
                    source_count: decision.source_count,
                    source_first_external_execution_sequence: decision
                        .source_first_execution_sequence,
                    decision_source_sequence: decision.source_execution_sequence,
                    aggregation_lineage: decision.aggregation_lineage.clone(),
                    signal_action: None,
                    status: "no_signal".to_string(),
                    reason: None,
                    action_id: None,
                    eligible_fill_id: None,
                    execution_index: None,
                });
                continue;
            };
            let execution = execution_bars.get(execution_index).ok_or_else(|| {
                EngineRuntimeError::MarketData(format!(
                    "bar-time audit execution index is out of bounds for {symbol}"
                ))
            })?;
            mappings.push(BarTimeAuditMapping {
                symbol: symbol.clone(),
                decision_index,
                decision_id: format!("{symbol}:{}:{decision_index}", prepared.decision_stream_id),
                decision_stream_id: decision.stream_id.clone(),
                decision_bar_open_time: decision.bar_open_timestamp.clone(),
                decision_event_time: decision.event_timestamp.clone(),
                decision_available_time: decision.available_timestamp.clone(),
                source_count: decision.source_count,
                source_first_external_execution_sequence: decision.source_first_execution_sequence,
                decision_source_sequence: decision.source_execution_sequence,
                execution_stream_id: execution.stream_id.clone(),
                execution_index,
                execution_bar_open_time: execution.bar_open_timestamp.clone(),
                execution_bar_close_time: execution.event_timestamp.clone(),
                execution_available_time: execution.available_timestamp.clone(),
                external_execution_sequence: execution.external_execution_sequence,
                execution_open_price: execution.open,
                lifecycle_stage: "eligible_execution",
                ordering_key: canonical_ordering_key(
                    &execution.bar_open_timestamp,
                    &execution.bar_open_timestamp,
                    execution.external_execution_sequence,
                    4,
                    "eligible_execution",
                    &execution.stream_id,
                    decision.source_execution_sequence,
                ),
                lifecycle: bar_time_lifecycle_rows(decision, execution, None),
                signal_action: None,
                action_id: None,
                action_status: None,
                action_reason: None,
                eligible_fill_id: None,
                aggregation_lineage: decision.aggregation_lineage.clone(),
            });
        }
    }
    let execution_bars = prepared
        .execution_bars_by_symbol
        .values()
        .next()
        .ok_or_else(|| EngineRuntimeError::MarketData("execution stream is empty".to_string()))?;
    let decision_bars = prepared
        .decision_bars_by_symbol
        .values()
        .next()
        .ok_or_else(|| EngineRuntimeError::MarketData("decision stream is empty".to_string()))?;
    let first_execution = execution_bars
        .first()
        .ok_or_else(|| EngineRuntimeError::MarketData("execution stream is empty".to_string()))?;
    let last_execution = execution_bars
        .last()
        .ok_or_else(|| EngineRuntimeError::MarketData("execution stream is empty".to_string()))?;
    let first_decision = decision_bars
        .first()
        .ok_or_else(|| EngineRuntimeError::MarketData("decision stream is empty".to_string()))?;
    let last_decision = decision_bars
        .last()
        .ok_or_else(|| EngineRuntimeError::MarketData("decision stream is empty".to_string()))?;
    let (empty_bar_policy, partial_first_bar_policy, partial_final_bar_policy) =
        decision_policy_labels(request)?;
    Ok(BarTimeAudit {
        schema_version: "bar_time_audit.v1",
        contract_id: "lo2cin4bt.bar_time_audit.v1",
        bar_time_contract_id: request.data_requirements.bar_time.contract_id.clone(),
        bar_time_contract_hash: canonical_json_hash(&request.data_requirements.bar_time)?,
        stream_graph_hash: canonical_json_hash(&serde_json::json!({
            "streams": request.data_requirements.bar_time.streams,
            "binding": request.strategy.stream_binding,
        }))?,
        ordering_contract:
            "available_time,event_time,external_execution_sequence,lifecycle_stage,stream_id,source_sequence",
        execution_stream_id: prepared.execution_stream_id.clone(),
        decision_stream_id: prepared.decision_stream_id.clone(),
        aggregated: prepared.aggregated,
        external_source_bar_count: execution_bars.len(),
        derived_decision_bar_count: if prepared.aggregated {
            decision_bars.len()
        } else {
            0
        },
        first_external_available_time: first_execution.available_timestamp.clone(),
        last_external_available_time: last_execution.available_timestamp.clone(),
        first_decision_available_time: first_decision.available_timestamp.clone(),
        last_decision_available_time: last_decision.available_timestamp.clone(),
        empty_bar_policy,
        partial_first_bar_policy,
        partial_final_bar_policy,
        mapping_count: mappings.len(),
        terminal_decision_count,
        mappings,
        terminal_decisions,
    })
}

pub(super) fn expected_bar_time_decisions(
    prepared: &PreparedRuntimeStreams,
    candidate: &SingleAssetSignalCandidateInput,
) -> Result<Vec<BarTimeExpectedDecisionEvidence>, EngineRuntimeError> {
    let decisions = prepared
        .decision_bars_by_symbol
        .iter()
        .flat_map(|(symbol, decisions)| {
            decisions
                .iter()
                .enumerate()
                .map(
                    move |(decision_index, decision)| BarTimeExpectedDecisionEvidence {
                        symbol: symbol.clone(),
                        decision_index,
                        decision_id: format!(
                            "{symbol}:{}:{decision_index}",
                            prepared.decision_stream_id
                        ),
                        decision_bar_open_time: decision.bar_open_timestamp.clone(),
                        decision_event_time: decision.event_timestamp.clone(),
                        decision_available_time: decision.available_timestamp.clone(),
                        source_count: decision.source_count,
                        source_first_external_execution_sequence: decision
                            .source_first_execution_sequence,
                        decision_source_sequence: decision.source_execution_sequence,
                        next_execution_index: decision.next_execution_index,
                        aggregation_lineage: decision
                            .aggregation_lineage
                            .iter()
                            .map(|lineage| BarTimeExpectedAggregationLineage {
                                stream_id: lineage.stream_id.clone(),
                                parent_stream_id: lineage.parent_stream_id.clone(),
                                parent_bar_count: lineage.parent_bar_count,
                                external_source_bar_count: lineage.external_source_bar_count,
                                source_first_external_execution_sequence: lineage
                                    .source_first_external_execution_sequence,
                                source_last_external_execution_sequence: lineage
                                    .source_last_external_execution_sequence,
                                partial: lineage.partial,
                            })
                            .collect(),
                        expected_signal_action: match (
                            candidate.entry_signal[decision_index],
                            candidate.exit_signal[decision_index],
                        ) {
                            (true, false) => Some("enter".to_string()),
                            (false, true) => Some("exit".to_string()),
                            (false, false) => None,
                            (true, true) => Some("invalid_simultaneous".to_string()),
                        },
                    },
                )
        })
        .collect::<Vec<_>>();
    if decisions
        .iter()
        .any(|decision| decision.expected_signal_action.as_deref() == Some("invalid_simultaneous"))
    {
        return Err(EngineRuntimeError::InvalidRequest(
            "simultaneous entry and exit signals cannot produce canonical bar-time evidence"
                .to_string(),
        ));
    }
    Ok(decisions)
}

pub(super) fn validate_prepared_profile_binding(
    request: &EngineRequestV2,
    prepared: &PreparedRuntimeStreams,
) -> Result<(), EngineRuntimeError> {
    if prepared.aggregated && !is_single_asset_signal_request(request) {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "derived decision streams are active only for the single-asset next-open signal profile"
                .to_string(),
        ));
    }
    Ok(())
}

pub(super) fn canonical_json_hash<T: Serialize>(value: &T) -> Result<String, EngineRuntimeError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(super) fn canonical_ordering_key(
    available_time: &str,
    event_time: &str,
    external_execution_sequence: u64,
    lifecycle_rank: u8,
    lifecycle_stage: &str,
    stream_id: &str,
    source_sequence: u64,
) -> String {
    format!(
        "{available_time}|{event_time}|{external_execution_sequence:020}|{lifecycle_rank:02}:{lifecycle_stage}|{stream_id}|{source_sequence:020}"
    )
}

pub(super) fn bar_time_lifecycle_rows(
    decision: &PreparedDecisionBar,
    execution: &SourceBar,
    action_status: Option<&str>,
) -> Vec<BarTimeLifecycleAuditRow> {
    let mut specs = vec![
        (
            "decision_event",
            0,
            decision.event_timestamp.as_str(),
            decision.event_timestamp.as_str(),
            decision.source_execution_sequence,
            decision.stream_id.as_str(),
            decision.source_execution_sequence,
        ),
        (
            "decision_available",
            1,
            decision.available_timestamp.as_str(),
            decision.event_timestamp.as_str(),
            decision.source_execution_sequence,
            decision.stream_id.as_str(),
            decision.source_execution_sequence,
        ),
        (
            "eligible_execution",
            4,
            execution.bar_open_timestamp.as_str(),
            execution.bar_open_timestamp.as_str(),
            execution.external_execution_sequence,
            execution.stream_id.as_str(),
            decision.source_execution_sequence,
        ),
        (
            "execution_close",
            6,
            execution.available_timestamp.as_str(),
            execution.event_timestamp.as_str(),
            execution.external_execution_sequence,
            execution.stream_id.as_str(),
            decision.source_execution_sequence,
        ),
    ];
    if action_status.is_some() {
        specs.push((
            "signal",
            2,
            decision.available_timestamp.as_str(),
            decision.event_timestamp.as_str(),
            decision.source_execution_sequence,
            decision.stream_id.as_str(),
            decision.source_execution_sequence,
        ));
        specs.push((
            "order",
            3,
            decision.available_timestamp.as_str(),
            decision.event_timestamp.as_str(),
            decision.source_execution_sequence,
            decision.stream_id.as_str(),
            decision.source_execution_sequence,
        ));
    }
    if action_status == Some("filled") {
        specs.push((
            "eligible_fill",
            5,
            execution.bar_open_timestamp.as_str(),
            execution.bar_open_timestamp.as_str(),
            execution.external_execution_sequence,
            execution.stream_id.as_str(),
            decision.source_execution_sequence,
        ));
    }
    specs.sort_by_key(|spec| spec.1);
    specs
        .into_iter()
        .map(
            |(
                lifecycle_stage,
                lifecycle_rank,
                available_time,
                event_time,
                external_execution_sequence,
                stream_id,
                source_sequence,
            )| BarTimeLifecycleAuditRow {
                lifecycle_stage,
                lifecycle_rank,
                available_time: available_time.to_string(),
                event_time: event_time.to_string(),
                external_execution_sequence,
                stream_id: stream_id.to_string(),
                source_sequence,
                ordering_key: canonical_ordering_key(
                    available_time,
                    event_time,
                    external_execution_sequence,
                    lifecycle_rank,
                    lifecycle_stage,
                    stream_id,
                    source_sequence,
                ),
            },
        )
        .collect()
}

pub(super) fn refresh_audit_mapping_lifecycle(mapping: &mut BarTimeAuditMapping) {
    let mut rows = vec![
        audit_lifecycle_row(
            "decision_event",
            0,
            &mapping.decision_event_time,
            &mapping.decision_event_time,
            mapping.decision_source_sequence,
            &mapping.decision_stream_id,
            mapping.decision_source_sequence,
        ),
        audit_lifecycle_row(
            "decision_available",
            1,
            &mapping.decision_available_time,
            &mapping.decision_event_time,
            mapping.decision_source_sequence,
            &mapping.decision_stream_id,
            mapping.decision_source_sequence,
        ),
        audit_lifecycle_row(
            "eligible_execution",
            4,
            &mapping.execution_bar_open_time,
            &mapping.execution_bar_open_time,
            mapping.external_execution_sequence,
            &mapping.execution_stream_id,
            mapping.decision_source_sequence,
        ),
        audit_lifecycle_row(
            "execution_close",
            6,
            &mapping.execution_available_time,
            &mapping.execution_bar_close_time,
            mapping.external_execution_sequence,
            &mapping.execution_stream_id,
            mapping.decision_source_sequence,
        ),
    ];
    if mapping.action_status.is_some() {
        rows.push(audit_lifecycle_row(
            "signal",
            2,
            &mapping.decision_available_time,
            &mapping.decision_event_time,
            mapping.decision_source_sequence,
            &mapping.decision_stream_id,
            mapping.decision_source_sequence,
        ));
        rows.push(audit_lifecycle_row(
            "order",
            3,
            &mapping.decision_available_time,
            &mapping.decision_event_time,
            mapping.decision_source_sequence,
            &mapping.decision_stream_id,
            mapping.decision_source_sequence,
        ));
    }
    if mapping.action_status.as_deref() == Some("filled") {
        rows.push(audit_lifecycle_row(
            "eligible_fill",
            5,
            &mapping.execution_bar_open_time,
            &mapping.execution_bar_open_time,
            mapping.external_execution_sequence,
            &mapping.execution_stream_id,
            mapping.decision_source_sequence,
        ));
    }
    rows.sort_by_key(|row| row.lifecycle_rank);
    mapping.lifecycle = rows;
}

pub(super) fn audit_lifecycle_row(
    lifecycle_stage: &'static str,
    lifecycle_rank: u8,
    available_time: &str,
    event_time: &str,
    external_execution_sequence: u64,
    stream_id: &str,
    source_sequence: u64,
) -> BarTimeLifecycleAuditRow {
    BarTimeLifecycleAuditRow {
        lifecycle_stage,
        lifecycle_rank,
        available_time: available_time.to_string(),
        event_time: event_time.to_string(),
        external_execution_sequence,
        stream_id: stream_id.to_string(),
        source_sequence,
        ordering_key: canonical_ordering_key(
            available_time,
            event_time,
            external_execution_sequence,
            lifecycle_rank,
            lifecycle_stage,
            stream_id,
            source_sequence,
        ),
    }
}

pub(super) fn decision_policy_labels(
    request: &EngineRequestV2,
) -> Result<(String, String, String), EngineRuntimeError> {
    let decision = request
        .data_requirements
        .bar_time
        .streams
        .iter()
        .find(|stream| stream.stream_id == request.strategy.stream_binding.decision_stream_id)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest("decision stream is missing".to_string())
        })?;
    match &decision.source {
        BarStreamSourceV1::External { .. } => Ok((
            "not_applicable".to_string(),
            "not_applicable".to_string(),
            "not_applicable".to_string(),
        )),
        BarStreamSourceV1::Derived {
            empty_bar_policy,
            partial_first_bar_policy,
            partial_final_bar_policy,
            ..
        } => Ok((
            match empty_bar_policy {
                EmptyBarPolicyV1::Omit => "omit".to_string(),
            },
            match partial_first_bar_policy {
                PartialBarPolicyV1::Omit => "omit".to_string(),
                PartialBarPolicyV1::Emit => "emit".to_string(),
            },
            match partial_final_bar_policy {
                FinalPartialBarPolicyV1::Omit => "omit".to_string(),
                FinalPartialBarPolicyV1::Emit => "emit".to_string(),
            },
        )),
    }
}

pub(super) fn validate_bundle_request_binding(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
) -> Result<(), EngineRuntimeError> {
    let binding = &request.strategy.stream_binding;
    let execution = request
        .data_requirements
        .bar_time
        .streams
        .iter()
        .find(|stream| stream.stream_id == binding.execution_stream_id)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "execution stream binding is missing from bar_time".to_string(),
            )
        })?;
    let BarStreamSourceV1::External { provider_id } = &execution.source else {
        return Err(EngineRuntimeError::InvalidRequest(
            "execution stream binding must be external".to_string(),
        ));
    };
    if bundle.execution_stream.stream_id != execution.stream_id
        || bundle.execution_stream.source.provider_id != *provider_id
        || bundle.execution_stream.bar_spec != execution.bar_spec
        || bundle.execution_stream.session_scope
            != request
                .data_requirements
                .bar_time
                .session_model
                .session_scope
        || bundle.calendar != request.data_requirements.bar_time.session_model.calendar_id
        || bundle.timezone != request.data_requirements.bar_time.session_model.timezone
    {
        return Err(EngineRuntimeError::SealedExecutionIdentityMismatch(
            "MarketDataBundle execution stream does not exactly match EngineRequest".to_string(),
        ));
    }
    let request_semantics = &execution.timestamp_semantics;
    let bundle_semantics = &bundle.execution_stream.timestamp_semantics;
    if bundle_semantics.timestamp_convention != request_semantics.timestamp_convention
        || bundle_semantics.interval_boundary != request_semantics.interval_boundary
        || bundle_semantics.bar_open_time_column != request_semantics.bar_open_time_column
        || bundle_semantics.bar_close_time_column != request_semantics.bar_close_time_column
        || bundle_semantics.available_time_column != request_semantics.available_time_column
        || bundle_semantics.session_label_column != request_semantics.session_label_column
        || bundle_semantics.availability_policy != request_semantics.availability_policy
    {
        return Err(EngineRuntimeError::SealedExecutionIdentityMismatch(
            "MarketDataBundle timestamp semantics do not exactly match EngineRequest".to_string(),
        ));
    }
    let expected_adjustment = match request.data_requirements.bar_time.price_model.price_basis {
        BarPriceBasisV1::Raw => "raw",
        BarPriceBasisV1::SplitAdjusted => "split_adjusted",
        BarPriceBasisV1::SplitDividendAdjusted => "split_dividend_adjusted",
    };
    if bundle.lineage.adjustment_policy != expected_adjustment {
        return Err(EngineRuntimeError::SealedExecutionIdentityMismatch(
            "MarketDataBundle adjustment_policy does not match EngineRequest price_basis"
                .to_string(),
        ));
    }
    Ok(())
}

pub(super) fn prepare_runtime_streams(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
) -> Result<PreparedRuntimeStreams, EngineRuntimeError> {
    prepare_runtime_streams_from_frames(request, bundle, &runtime_stream_frames(bundle)?)
}

pub(super) fn validate_runtime_streams(
    request: &EngineRequestV2, bundle: &RuntimeMarketDataBundle,
) -> Result<(), EngineRuntimeError> {
    validate_runtime_streams_from_frames(request, bundle, &runtime_stream_frames(bundle)?)?;
    Ok(())
}

fn runtime_stream_frames(
    bundle: &RuntimeMarketDataBundle,
) -> Result<BTreeMap<String, ArrowTable>, EngineRuntimeError> {
    let mut frames = BTreeMap::new();
    for name in [
        bundle.execution_stream.ohlcv_tables.open.as_str(),
        bundle.execution_stream.ohlcv_tables.high.as_str(),
        bundle.execution_stream.ohlcv_tables.low.as_str(),
        bundle.execution_stream.ohlcv_tables.close.as_str(),
        bundle.execution_stream.ohlcv_tables.volume.as_str(),
        bundle.execution_stream.timeline_table.as_str(),
    ] {
        frames.insert(name.to_string(), read_bundle_table(bundle, name)?);
    }
    Ok(frames)
}

pub(super) fn prepare_runtime_streams_from_frames(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
    frames: &BTreeMap<String, ArrowTable>,
) -> Result<PreparedRuntimeStreams, EngineRuntimeError> {
    Ok(prepare_runtime_streams_with_retention(request, bundle, frames, true)?.0
        .expect("retained preparation returns validated streams"))
}

// None is validation-only completion; it can never escape as an invalid prepared object.
pub(super) fn prepare_runtime_streams_with_retention(
    request: &EngineRequestV2, bundle: &RuntimeMarketDataBundle,
    frames: &BTreeMap<String, ArrowTable>, retain_decisions: bool,
) -> Result<(Option<PreparedRuntimeStreams>, usize, usize), EngineRuntimeError> {
    validate_bundle_request_binding(request, bundle)?;
    let execution = &bundle.execution_stream;
    let timeline = frames.get(&execution.timeline_table).ok_or_else(|| {
        EngineRuntimeError::InvalidBundle("execution_timeline frame is missing".to_string())
    })?;
    let row_keys = validated_time_values(timeline, &bundle.time_column, execution.row_key_kind)?;
    let sequence = table_u64_column(
        timeline,
        &execution
            .timestamp_semantics
            .external_execution_sequence_column,
    )?;
    let open_timestamps = table_timestamp_values(
        timeline,
        &execution.timestamp_semantics.bar_open_time_column,
    )?;
    let close_timestamps = table_timestamp_values(
        timeline,
        &execution.timestamp_semantics.bar_close_time_column,
    )?;
    let available_timestamps = table_timestamp_values(
        timeline,
        &execution.timestamp_semantics.available_time_column,
    )?;
    let session_labels = table_string_values(
        timeline,
        &execution.timestamp_semantics.session_label_column,
    )?;
    let height = timeline.height();
    if [
        row_keys.len(),
        sequence.len(),
        open_timestamps.len(),
        close_timestamps.len(),
        available_timestamps.len(),
        session_labels.len(),
    ]
    .iter()
    .any(|length| *length != height)
    {
        return Err(EngineRuntimeError::MarketData(
            "execution_timeline columns have inconsistent lengths".to_string(),
        ));
    }
    validate_available_clock_rows(
        timeline,
        close_timestamps.len(), close_timestamps.iter().flatten(),
        &execution.timestamp_semantics.available_time_column,
    )?;
    validate_timeline_row_keys(
        execution.row_key_kind,
        execution.timestamp_semantics.timestamp_convention,
        row_keys,
        open_timestamps,
        close_timestamps,
        session_labels,
    )?;

    let mut source_columns_by_symbol = BTreeMap::new();
    for symbol in &bundle.symbols {
        let open = validated_price_column(
            required_frame(frames, &execution.ohlcv_tables.open)?,
            symbol,
        )?;
        let high = validated_price_column(
            required_frame(frames, &execution.ohlcv_tables.high)?,
            symbol,
        )?;
        let low = validated_price_column(required_frame(frames, &execution.ohlcv_tables.low)?, symbol)?;
        let close = validated_price_column(
            required_frame(frames, &execution.ohlcv_tables.close)?,
            symbol,
        )?;
        let volume = table_numeric_values(
            required_frame(frames, &execution.ohlcv_tables.volume)?,
            symbol,
        )?;
        for name in [
            &execution.ohlcv_tables.open,
            &execution.ohlcv_tables.high,
            &execution.ohlcv_tables.low,
            &execution.ohlcv_tables.close,
            &execution.ohlcv_tables.volume,
        ] {
            let keys = validated_time_values(required_frame(frames, name)?,
                &bundle.time_column, execution.row_key_kind)?;
            if !keys.iter().eq(row_keys.iter()) {
                return Err(EngineRuntimeError::MarketData(format!(
                    "{name} row keys do not match execution_timeline"
                )));
            }
        }
        let columns = ColumnarSourceBars { stream_id: &execution.stream_id, sequence: &sequence,
            open_timestamps, close_timestamps, available_timestamps, session_labels,
            open, high, low, close, volume };
        validate_decoded_source_bars(bundle, columns.rows())?;
        source_columns_by_symbol.insert(symbol.clone(), columns);
    }

    let mut execution_bars_by_symbol = BTreeMap::new();
    let mut root_owned_source_rows = 0;
    let decision_id = &request.strategy.stream_binding.decision_stream_id;
    let mut decision_bars_by_symbol = BTreeMap::new();
    let mut retained_decisions_peak = 0;
    let aggregated = decision_id != &execution.stream_id;
    if execution.stream_id.trim().is_empty() || decision_id.trim().is_empty() {
        return Err(EngineRuntimeError::InvalidRequest(
            "prepared runtime stream IDs must not be empty".to_string()));
    }
    if source_columns_by_symbol.is_empty() {
        return Err(EngineRuntimeError::MarketData(
            "prepared runtime streams must cover the same non-empty symbol set".to_string()));
    }
    if !aggregated {
        for (symbol, columns) in source_columns_by_symbol {
            let execution_index = ExecutionBarIndex::from_rows(sequence.len(), columns.rows())
                .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
            let decisions = columns.rows()
                    .map(|bar| {
                        let next_execution_index = match execution_index.next_eligible(
                            bar.available_timestamp,
                            bar.external_execution_sequence,
                        ) {
                            Ok(index) => Some(index),
                            Err(BarAggregationError::NoEligibleExecutionBar { .. }) => None,
                            Err(error) => {
                                return Err(EngineRuntimeError::MarketData(error.to_string()))
                            }
                        };
                        Ok(direct_prepared_decision(bar, next_execution_index))
                    });
            let mut retained = Vec::new();
            let mut count = 0;
            for decision in decisions {
                let decision = decision?;
                if !retain_decisions {
                    validate_prepared_decision_with_sequences(&symbol,
                        |index| sequence.get(index).copied(), decision_id, &decision)?;
                }
                count += 1;
                if retain_decisions {
                    retained.push(decision);
                }
            }
            if sequence.is_empty() || count == 0 {
                return Err(EngineRuntimeError::MarketData(format!(
                    "prepared runtime stream for {symbol} must not be empty")));
            }
            retained_decisions_peak = retained_decisions_peak.max(retained.len());
            if retain_decisions {
                let bars = columns.rows().map(SourceBarView::to_owned).collect::<Vec<_>>();
                root_owned_source_rows += bars.len();
                execution_bars_by_symbol.insert(symbol.clone(), bars);
                decision_bars_by_symbol.insert(symbol, retained);
            }
        }
    } else {
        let sessions = bundle
            .session_windows
            .iter()
            .map(|window| SessionWindow {
                session_label: window.session_label.clone(),
                open_timestamp: window.open_timestamp.clone(),
                close_timestamp: window.close_timestamp.clone(),
            })
            .collect::<Vec<_>>();
        for (symbol, columns) in source_columns_by_symbol {
            // The current graph consumer still requires owned root bars. Only
            // this consumer materializes them; the shared source checks above do not.
            let execution_bars = columns.rows().map(SourceBarView::to_owned).collect::<Vec<_>>();
            drop(columns);
            root_owned_source_rows = root_owned_source_rows.max(execution_bars.len());
            let prepared = prepare_decision_graph(request, decision_id, &execution_bars, &sessions)?;
            if execution_bars.is_empty() || prepared.is_empty() {
                return Err(EngineRuntimeError::MarketData(format!(
                    "prepared runtime stream for {symbol} must not be empty")));
            }
            if !retain_decisions {
                for decision in &prepared {
                    validate_prepared_decision(&symbol, &execution_bars, decision_id, decision)?;
                }
            }
            retained_decisions_peak = retained_decisions_peak.max(prepared.len());
            if retain_decisions {
                execution_bars_by_symbol.insert(symbol.clone(), execution_bars);
                decision_bars_by_symbol.insert(symbol, prepared);
            }
        }
    }

    if !retain_decisions {
        return Ok((None, retained_decisions_peak, root_owned_source_rows));
    }
    let prepared = PreparedRuntimeStreams {
        execution_stream_id: execution.stream_id.clone(),
        decision_stream_id: decision_id.clone(),
        execution_bars_by_symbol,
        decision_bars_by_symbol,
        aggregated,
    };
    prepared.validate()?;
    Ok((Some(prepared), retained_decisions_peak, root_owned_source_rows))
}

// Returns the largest retained decision collection while validating the stream graph.
pub(super) fn validate_runtime_streams_from_frames(
    request: &EngineRequestV2, bundle: &RuntimeMarketDataBundle,
    frames: &BTreeMap<String, ArrowTable>,
) -> Result<usize, EngineRuntimeError> {
    Ok(prepare_runtime_streams_with_retention(request, bundle, frames, false)?.1)
}
