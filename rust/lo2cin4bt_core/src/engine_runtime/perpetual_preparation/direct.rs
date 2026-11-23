//! Same-stream typed timelines retain numeric source columns, never owned bars.
use super::*;

pub(super) fn prepare(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle: RuntimeMarketDataBundle,
    inputs: AccountInputTimeline,
    config: Config,
    open_eligibility: PerpetualOpenEligibility,
    control: Option<crate::runtime_market_data_view::RuntimeReplayControl<'_>>,
) -> Result<PreparedPerpetualPeriod, EngineRuntimeError> {
    if request.strategy.stream_binding.decision_stream_id != bundle.execution_stream.stream_id {
        return Err(invalid("direct timeline requires identical decision/execution streams"));
    }
    // The original decoder checks every OHLCV, clock, sequence and source row.
    // Validation-only retention discards each temporary decision immediately.
    validate_runtime_streams(request, &bundle)?;
    if let Some(control) = control {(control.phase_progress)("perpetual_runtime_streams", "completed");}
    let stream = &bundle.execution_stream;
    let timeline = read_bundle_table(&bundle, &stream.timeline_table)?;
    let labels = table_string_values(&timeline, &stream.timestamp_semantics.session_label_column)?;
    let opens = table_timestamp_values(&timeline, &stream.timestamp_semantics.bar_open_time_column)?;
    let available = table_timestamp_values(&timeline, &stream.timestamp_semantics.available_time_column)?;
    let sequence = table_u64_column(&timeline, &stream.timestamp_semantics.external_execution_sequence_column)?;
    let asset = &config.identity.instrument;
    let close_frame = read_bundle_table(&bundle, &stream.ohlcv_tables.close)?;
    let closes = table_price_column(&close_frame, asset)?;
    let mut fields = BTreeMap::new();
    for (name, role) in [
        ("open", &stream.ohlcv_tables.open), ("high", &stream.ohlcv_tables.high),
        ("low", &stream.ohlcv_tables.low), ("volume", &stream.ohlcv_tables.volume),
    ] {
        fields.insert(name.to_string(), table_numeric_column(&read_bundle_table(&bundle, role)?, asset)?);
    }
    let computed = request.strategy.decision_plan.computed_fields.iter()
        .filter_map(|field|field.get("name").and_then(Value::as_str))
        .map(|name|name.trim().to_lowercase()).collect::<BTreeSet<_>>();
    let required = required_market_field_names(std::iter::once(request)).into_iter()
        .filter(|name|!fields.contains_key(name) && !computed.contains(name)).collect::<BTreeSet<_>>();
    if !required.is_empty() {fields.extend(feature_market_fields(&bundle, &close_frame, required)?);}
    let window = canonical_workflow_window(request)?;
    let (first, _) = match &window {
        Some(window) => contiguous_session_range(labels.iter().flatten(), &window.start, &window.end, "direct execution")?,
        None => (0, timeline.height()),
    };
    if window.as_ref().is_some_and(|window|labels.get(timeline.height()-1) != Some(window.end.as_str())) {
        return Err(invalid("account attachment must end at the scoring window, not future history"));
    }
    let sparse = super::super::perpetual_timeline::prepare_sparse_targets(
        request, &closes, &fields, &crate::computed_fields::DateView::Chunked(labels), first,
    )?;
    let rows = compact_rows(opens, available, &sequence, &fields["open"], &closes, &fields["volume"], &config)?;
    let mut display_timing = super::super::workflow_window::perpetual_display_timing(request, bundle.effective_scoring_context.as_ref())?;
    set_display_readiness(&mut display_timing, None, "direct_timeline_readiness_not_retained");
    // Labels borrow only the retained timeline; numeric fields and the wider
    // source bundle are no longer needed while minute valuation cuts are built.
    drop(fields);
    drop(closes);
    drop(sequence);
    drop(close_frame);
    drop(bundle);
    finish(request,manifest,inputs,&config,open_eligibility,&rows,labels.iter().flatten(),&sparse,first,display_timing)
}

pub(super) fn finish<'a>(request:&EngineRequestV2,manifest:&MarketDataBundleV3,inputs:AccountInputTimeline,
    config:&Config,open_eligibility:PerpetualOpenEligibility,rows:&[BoundBar],labels:impl Iterator<Item=&'a str>,
    sparse:&[super::super::perpetual_timeline::SparseTarget],first:usize,display_timing:Value,
) -> Result<PreparedPerpetualPeriod,EngineRuntimeError> {
    let start_ns = rows.get(first).ok_or_else(||invalid("empty scoring execution window"))?.open_ns;
    let terminal_ns = rows.last().ok_or_else(||invalid("empty execution window"))?.available_ns;
    let inputs = inputs.into_window(start_ns, terminal_ns).map_err(|error|invalid(&error))?;
    let expiry_targets = bind_expiry_targets(sparse, rows, config, request)?;
    let frames = bind_sparse_frames(sparse, rows, config, request, &manifest.seal.content_hash,
        &manifest.tables.execution_rows.logical_rows_hash, start_ns, terminal_ns)?;
    let window=canonical_workflow_window(request)?;
    let valuation_cuts = labels.enumerate().filter_map(|(index,label)| {
        let in_window=window.as_ref().is_none_or(|window|label>=window.start.as_str() && label<=window.end.as_str());
        let available_ns=rows[index].available_ns;
        (in_window && available_ns>start_ns && available_ns<=terminal_ns).then(||PerpetualValuationCut {
            session_label:label.to_string(),
            source_row_id:format!("{}::execution::{}",manifest.tables.execution_rows.logical_rows_hash,rows[index].sequence),
            available_ns,
        })
    }).collect();
    Ok(PreparedPerpetualPeriod {request_hash:request.request_hash.clone(),sealed_bundle_hash:manifest.seal.content_hash.clone(),
        inputs,frames,terminal_ns,hold_until_change:true,terminal_decisions:0,delayed_open_decisions:0,
        open_eligibility,valuation_cuts,display_timing,typed_timeline:true,expiry_targets})
}

pub(super) fn compact_rows(
    opens:&StringChunked,available:&StringChunked,sequence:&[u64],
    open:&[f64],close:&[f64],volume:&[f64],config:&Config,
) -> Result<Vec<BoundBar>,EngineRuntimeError> {
    let count=sequence.len();
    if [opens.len(),available.len(),open.len(),close.len(),volume.len()].iter().any(|length|*length!=count) {
        return Err(invalid("direct timeline column lengths differ"));
    }
    (0..count).map(|index|Ok(BoundBar {
        open_ns:parse_utc_nanos(opens.get(index).ok_or_else(||invalid("missing opening clock"))?).map_err(|error|invalid(&error.to_string()))?,
        available_ns:parse_utc_nanos(available.get(index).ok_or_else(||invalid("missing available clock"))?).map_err(|error|invalid(&error.to_string()))?,
        sequence:sequence[index],open:source_atoms(open[index],config.scales.price_scale,true)?,
        close:source_atoms(close[index],config.scales.price_scale,true)?,
        capacity:source_atoms(volume[index],config.scales.quantity_scale,false)?,
    })).collect()
}
