//! Scheduled raw-bar order intents, executed by the existing cash matcher.
use super::*;

// Map validated prior-source timestamps into source-ordinal-derived execution
// phases. The caller first validates prior identity and availability.
fn scheduled_prior_key(timestamp: i64, phase_sequence: u64) -> EventKey {
    EventKey { effective_time: timestamp, sequence: phase_sequence }
}

#[expect(clippy::too_many_arguments, reason = "The scheduled account uses the same explicit source, output and cancellation contract")]
pub(super) fn execute(
    request: &EngineRequestV2, manifest: &MarketDataBundleV3, rows: &[CashEvidenceRow],
    bars: &[super::super::SourceBar], output: Option<&str>, run_id: Option<&str>,
    materialization: ResultMaterializationV1,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, EngineRuntimeError> {
    let fail = |message: String| EngineRuntimeError::InvalidBundle(message);
    let accounting_error = |error| EngineRuntimeError::Accounting(format!("scheduled cash: {error:?}"));
    let actions = request.simulation.fill_model.get("actions").and_then(Value::as_array)
        .ok_or_else(|| fail("scheduled cash requires explicit actions".into()))?;
    // Admission is by actions and pure operation, never by a strategy identity.
    if actions.len() != 2 || actions[0]["action"] != "enter" || actions[0]["price"] != "open"
        || actions[0]["offset_bars"] != 0 || actions[1]["action"] != "exit"
        || actions[1]["price"] != "close" || actions[1]["offset_bars"] != 0
        || actions[0]["signal"] != actions[1]["signal"] {
        return unsupported("scheduled cash currently admits same-session enter/open and exit/close actions");
    }
    if materialization != ResultMaterializationV1::Full { return unsupported("scheduled cash Summary awaits shared matrix integration"); }
    let capability = request.simulation.cash_quantity_capability.as_ref().unwrap();
    let scales = capability_scales(capability)?;
    let cost = capability_cost(capability)?;
    let initial_cash = request.simulation.account.starting_balance_atoms.as_ref()
        .ok_or_else(|| fail("scheduled cash starting balance atoms missing".into()))?
        .parse::<i64>().map_err(|e| fail(format!("{e:?}")))?;
    let identity = ReducerIdentity { execution_id: request.request_id.clone(), candidate_id: request.strategy.strategy_id.clone(),
        account_id: request.request_id.clone(), strategy_id: request.strategy.strategy_id.clone(),
        base_currency: capability["base_currency"].as_str().unwrap_or_default().into(), instrument: request.data_requirements.symbols[0].clone() };
    let run_id = run_id.filter(|s| !s.is_empty()).unwrap_or(&request.request_id);
    let run_root = Path::new(output.ok_or_else(|| fail("scheduled cash output missing".into()))?)
        .join("cash-runtime-v230").join(safe_component(run_id));
    std::fs::create_dir_all(run_root.parent().unwrap()).map_err(|e| fail(format!("{e:?}")))?;
    std::fs::create_dir(&run_root).map_err(|e| fail(format!("scheduled output must be new: {e}")))?;
    let (journal, sink) = PrivateCashJournal::open(request, materialization)?;
    let context = matcher_context(&identity, initial_cash, &scales, &cost);
    let mut matcher = ExecutionMatcher::new_with_cost_and_sink(ReducerConfig { scales:scales.clone(), initial_cash, identity: identity.clone() }, cost.clone(), sink)
        .map_err(accounting_error)?;
    let labels = bars.iter().map(|bar| bar.session_label.clone()).collect::<Vec<_>>();
    if labels.iter().collect::<std::collections::BTreeSet<_>>().len() != labels.len() {
        return unsupported("scheduled same-session cash requires one declared execution bar per session");
    }
    let entries = super::super::calendar_execution::calendar_same_session_signal(request, &labels)?;
    let window = request.workflow.window.as_ref().ok_or_else(|| fail("scheduled cash bounded window missing".into()))?;
    let mut valuation_snapshots = Vec::new();
    let mut valuation_rows = Vec::new();
    let mut lineage = Vec::new();
    let mut first_row = None;
    let by_source = rows.iter().map(|r| (r.source_row_id.as_str(), r)).collect::<BTreeMap<_, _>>();
    let by_bar = rows.iter().map(|r| ((r.stream_id.as_str(), r.session_label.as_str(), r.sequence), r)).collect::<BTreeMap<_, _>>();
    if by_source.len() != rows.len() || by_bar.len() != rows.len() { return Err(fail("duplicate scheduled evidence identity".into())); }
    for (index, bar) in bars.iter().enumerate() {
        if canceled() { return Err(EngineRuntimeError::Canceled); }
        if bar.session_label < window.start || bar.session_label > window.end { continue; }
        let row = *by_bar.get(&(bar.stream_id.as_str(), bar.session_label.as_str(), bar.external_execution_sequence))
            .ok_or_else(|| fail("scheduled bar requires one sealed evidence row".into()))?;
        if !cash_row_matches_source_bar(row, bar) { return Err(fail("scheduled bar source differs".into())); }
        // The globally validated first self-referencing zero-capacity row is a
        // bootstrap sentinel, not evidence of liquidity at this session's open.
        // Keep its valuation below, but submit no order until prior capacity exists.
        let bootstrap_without_capacity = index == 0
            && rows.first().is_some_and(|first| first.source_row_id == row.source_row_id)
            && row.capacity == 0
            && row.capacity_source_row_id == row.source_row_id
            && row.capacity_completed_ns == row.event_ns;
        if entries[index] && bootstrap_without_capacity
            && capability["execution_timing"]["reference_policy"] == "previous_completed_close"
            && exact_target_weight(request)? != 0
        {
            return Err(fail(crate::stock_margin::MISSING_OPEN_REFERENCE.into()));
        }
        if entries[index] && !bootstrap_without_capacity {
            let open_ns = parse_utc_nanos(&bar.bar_open_timestamp).map_err(|e| fail(format!("{e:?}")))?;
            let close_ns = parse_utc_nanos(&bar.event_timestamp).map_err(|e| fail(format!("{e:?}")))?;
            let capacity = *by_source.get(row.capacity_source_row_id.as_str())
                .ok_or_else(|| fail("scheduled prior capacity is missing".into()))?;
            // Keep all scheduled phases in the sealed source ordinal domain.
            // A WFA slice starts at a nonzero source ordinal; its local index
            // cannot be compared with prior valuation journal sequences.
            let phase_sequence = row.sequence.checked_mul(64)
                .and_then(|base| base.checked_add(32).map(|_| base))
                .ok_or_else(|| fail("scheduled sequence overflow".into()))?;
            let open_key = EventKey { effective_time: open_ns, sequence: phase_sequence + 16 };
            validate_v3_destination_evidence(row, capacity, bar, open_key.clone(), CashSchema::Scheduled, capability).map_err(fail)?;
            // Pure calendar facts permit scheduling before open. Reference and
            // capacity still come only from already published earlier bars.
            let submit_ns = open_ns;
            let reference_row = capacity;
            if reference_row.available_ns > submit_ns || reference_row.sequence >= row.sequence
                || reference_row.event_ns > open_ns { return Err(fail("scheduled prior reference is unavailable at open submission".into())); }
            let reference_bar = bars.get(index.saturating_sub(1)).ok_or_else(|| fail("scheduled reference bar missing".into()))?;
            if !cash_row_matches_source_bar(reference_row, reference_bar)
                || !cash_row_close_matches_bar(reference_row, row.price_scale, reference_bar.close) {
                return Err(fail("scheduled reference close does not bind prior sealed bar".into()));
            }
            let reference = ReferenceQuote { price: reference_row.close_price,
                available_at: scheduled_prior_key(reference_row.available_ns, phase_sequence), identity: identity.clone() };
            let submitted_at = EventKey { effective_time: submit_ns, sequence: phase_sequence + 8 };
            let order_id = format!("{}::scheduled-open::{}", request.request_id, row.source_row_id);
            let target = exact_target_weight(request)?;
            // Preserve ignore-new-entry while holding: a partial close cannot
            // turn the next calendar event into another increase of exposure.
            let intent = if matcher.snapshot().map_err(accounting_error)?.reducer.position.quantity > 0 {
                None
            } else {
                let binding = IntentBinding::new(&identity, &scales, DecisionClock::PreScheduled,
                    ExecutionAt::Open(open_ns), false);
                let plan = UnifiedTargetIntent { phase: ExecutionPhase::Open, schedule: (),
                    weights: ExactWeight { numerator: target, denominator: 1 } };
                let order = plan.compile_order(&binding, order_id, submitted_at, open_key.clone(), reference.clone())
                    .map_err(|reason| fail(reason.into()))?;
                match matcher.size_target_weight(order).map_err(accounting_error)? {
                    TargetSizingOutcome::Order { intent, .. } => Some(intent),
                    TargetSizingOutcome::NotSubmitted { .. } => None,
                }
            };
            if let Some(intent) = intent {
                matcher.admit(intent).map_err(accounting_error)?;
                let event_id = format!("{}::match-open::{}", request.request_id, row.source_row_id);
                let event = MatchingEvent { event_id: event_id.clone(), key: open_key.clone(), raw_price: row.open_price,
                    capacity: Some(PriorCompletedCapacity { quantity: row.capacity, completed_at: scheduled_prior_key(row.capacity_completed_ns, phase_sequence), source_id: capacity.source_row_id.clone(), identity: identity.clone() }), identity: identity.clone() };
                let outcome = matcher.activate_scheduled_bar_proxy(event).map_err(accounting_error)?;
                append_lineage(&mut lineage, &outcome, &event_id, row);
                if !outcome.fills.is_empty() { first_row.get_or_insert(row); }
            }
            let held = matcher.snapshot().map_err(accounting_error)?.reducer.position.quantity;
            if held > 0 {
                // The close order is pre-scheduled after the open fill; its
                // quantity is the actual holding, never the future close price.
                let order_id = format!("{}::scheduled-close::{}", request.request_id, row.source_row_id);
                let close_key = EventKey { effective_time: close_ns, sequence: phase_sequence + 32 };
                if close_ns <= open_ns || row.available_ns > close_ns { return Err(fail("scheduled close price is unavailable at declared close".into())); }
                let binding = IntentBinding::new(&identity, &scales, DecisionClock::PreScheduled,
                    ExecutionAt::Close(close_ns), false);
                let plan = UnifiedTargetIntent { phase: ExecutionPhase::Close, schedule: (), weights: held };
                let quantity = plan.compile_quantity(&binding).map_err(|reason| fail(reason.into()))?;
                matcher.admit(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,  event_id: format!("{order_id}::submit"), order_id, side: Side::Sell, quantity,
                    submitted_at: EventKey { effective_time: open_ns, sequence: phase_sequence + 24 }, activation: close_key.clone(),
                    reference, time_in_force: TimeInForce::IocMarket }).map_err(accounting_error)?;
                let event_id = format!("{}::match-close::{}", request.request_id, row.source_row_id);
                let outcome = matcher.activate_scheduled_bar_proxy(MatchingEvent { event_id: event_id.clone(), key: close_key, raw_price: row.close_price,
                    capacity: Some(PriorCompletedCapacity { quantity: row.capacity, completed_at: scheduled_prior_key(row.capacity_completed_ns, phase_sequence), source_id: capacity.source_row_id.clone(), identity: identity.clone() }), identity: identity.clone() }).map_err(accounting_error)?;
                append_lineage(&mut lineage, &outcome, &event_id, row);
            }
        }
        if let Some(reason) = apply_v3_valuation_mark(&mut matcher, &request.request_id, row, &mut valuation_snapshots, &mut valuation_rows)? {
            return Err(fail(format!("scheduled valuation unavailable: {reason}")));
        }
    }
    let snapshot = matcher.snapshot().map_err(accounting_error)?;
    let reader = journal.reader(&matcher)?;
    drop(matcher);
    let (count, digest, retained) = reader.with_source(|source| publish_financial_artifact(
        &run_root, source, &context, run_id, &identity, manifest, request, materialization,
    ))?;
    let RetainedCashArtifact::Full(artifact) = retained else { unreachable!() };
    let projection = reader.with_source(|journal| {
        let source = journal.open().map_err(|e| fail(format!("{e:?}")))?;
        crate::cash_financial_artifact_writer::write_cash_execution_projection(&source, &artifact.published_root,
            run_id, &identity.candidate_id, &manifest.seal.content_hash, &digest, Some(&artifact.artifact_file_sha256), false)
            .map_err(|e| fail(format!("{e:?}")))
    })?;
    let series = write_cash_valuation_series(&run_root, run_id, &identity.candidate_id, &request.request_id, &request.request_hash,
        &manifest.bundle_id, &manifest.seal.content_hash, "sealed_raw_bar_close_r1", true, valuation_rows.len() as u64, &valuation_rows)
        .map_err(|e| fail(format!("{e:?}")))?;
    // This v1 route still requires a fill; only the shared-portfolio v2 path
    // currently publishes the complete no-trade account contract.
    if lineage.is_empty() { return Err(fail("scheduled cash zero-fill result is unsupported".into())); }
    let fill_lineage = write_cash_fill_lineage(&artifact.published_root, run_id, &identity.candidate_id, &manifest.seal.content_hash,
        &artifact.artifact_file_sha256, &lineage).map_err(|e| fail(format!("{e:?}")))?;
    let sources = bars.iter().map(|bar| {
        let row = by_bar[&(bar.stream_id.as_str(), bar.session_label.as_str(), bar.external_execution_sequence)];
        (row.source_row_id.clone(), bar.clone())
    }).collect::<BTreeMap<_, _>>();
    let validation = reader.with_source(|source| crate::result_validator::validate_cash_account_projection(
        ReducerConfig { scales:scales.clone(), initial_cash, identity:identity.clone() }, &context, &cost, source,
        &sources, &valuation_rows, &lineage, &snapshot.reducer, &manifest.seal.content_hash, &request.request_hash, &digest,
        capability["raw_price_source"]["source_identity"].as_str().unwrap_or_default(), &BTreeMap::new(),false,None,None,Some(request),None,None)
        .map_err(|e| fail(format!("{e:?}"))))?;
    let performance = write_performance(request, manifest, &identity, &scales, initial_cash, &sources, &valuation_rows,
        &run_root, &validation, &series.artifact_file_sha256, &lineage,None,None,None)?;
    let initial = first_row.or_else(|| rows.first()).ok_or_else(|| fail("no cash source rows".into()))?;
    let status = if first_row.is_some() { "filled" } else { "no_trade" };
    Ok(json!({"cash_performance":performance,"cash_native_validation":validation,"cash_runtime":{"status":status,"reason":if first_row.is_none(){Some("no_entry_signal")}else{None},
        "model":{"key":"cash_quantity.v230"},"execution_timing":{"mode":"scheduled_bar_proxy"},"financial_event_count":count,"financial_digest":digest,"execution_projection":projection},
        "cash_ledger_result":{"schema_version":"cash_ledger_result.v1","result_type":"cash_ledger_only","candidate_id":identity.candidate_id,
            "request_id":request.request_id,"request_hash":request.request_hash,"source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,
            "status":status,"currency":identity.base_currency,"starting_cash_atoms":initial_cash.to_string(),"cash_atoms":snapshot.reducer.cash.to_string(),
            "position_quantity_atoms":snapshot.reducer.position.quantity.to_string(),"position_basis_atoms":snapshot.reducer.position.gross_basis.to_string(),
            "realized_pnl_atoms":snapshot.reducer.position.realized.to_string(),"execution_source_row_id":initial.source_row_id,"destination_row_id":initial.source_row_id,
            "prior_capacity_source_row_id":initial.capacity_source_row_id,"prior_capacity_source_identity":initial.capacity_source_identity,"performance_claims":false,
            "trade_summary":projection["trade_summary"],"artifacts":{"financial_events":{"schema_version":artifact.schema_version,"path":artifact.artifact_path,
                "manifest_path":artifact.published_root.join("cash_financial_events.v1.manifest.json"),"sha256":artifact.artifact_file_sha256,"row_count":artifact.row_count},
                "fill_lineage":{"schema_version":fill_lineage.schema_version,"path":fill_lineage.path,"manifest_path":fill_lineage.manifest_path,"sha256":fill_lineage.artifact_file_sha256,
                    "manifest_sha256":fill_lineage.manifest_sha256,"row_count":fill_lineage.row_count,"financial_artifact_sha256":fill_lineage.financial_artifact_sha256},
                "execution_projection":projection["artifact"]}},
        "cash_valuation_result":{"schema_version":"cash_valuation_result.v1","result_type":"cash_valuation","candidate_id":identity.candidate_id,
            "request_id":request.request_id,"request_hash":request.request_hash,"source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,"currency":identity.base_currency,
            "valuation_model_id":"sealed_raw_bar_close_r1","nav_status":"available","series_complete":true,"expected_mark_count":valuation_rows.len().to_string(),"observed_mark_count":valuation_rows.len().to_string(),
            "window_start":window.start,"window_end":window.end,"final_nav_atoms":valuation_rows.last().map(|r|r.nav_atoms.clone()),"terminal_position_open":snapshot.reducer.position.quantity>0,
            "terminal_liquidation":false,"performance_claims":false,"total_return_status":"unavailable","unavailable_reason":null,
            "artifacts":{"valuation_series":{"schema_version":series.schema_version,"path":series.path,"manifest_path":series.manifest_path,"sha256":series.artifact_file_sha256,
                "manifest_sha256":series.manifest_sha256,"row_count":series.row_count.to_string()}}}}))
}

fn append_lineage(rows: &mut Vec<CashFillLineageRow>, outcome: &crate::cash_execution_matcher::ActivationOutcome, event_id: &str, source: &CashEvidenceRow) {
    for (i, fill) in outcome.fills.iter().enumerate() {
        rows.push(CashFillLineageRow { target_timing: None, fill_id: format!("{event_id}::fill::{}::{i}", fill.order_id), execution_source_row_id: source.source_row_id.clone(),
            destination_row_id: source.source_row_id.clone(), prior_capacity_source_row_id: source.capacity_source_row_id.clone(), prior_capacity_source_identity: source.capacity_source_identity.clone() });
    }
}

#[expect(clippy::too_many_arguments, reason = "Keep pricing evidence, source identity and eligibility cutoffs explicit at this boundary")]
pub(super) fn write_performance(request: &EngineRequestV2, manifest: &MarketDataBundleV3, identity: &ReducerIdentity,
    scales: &ScaleSpec, opening_cash: i64, sources: &BTreeMap<String, super::super::SourceBar>,
    rows: &[CashValuationSeriesRow], root: &Path, validation: &crate::result_validator::ResultValidationReport,
    nav_sha256: &str, lineage: &[crate::cash_financial_artifact_writer::CashFillLineageRow], source_event_count: Option<usize>, portfolio_metadata: Option<&Value>, benchmark_bundle_root: Option<&str>,
) -> Result<Value, EngineRuntimeError> {
    use arrow_array::{ArrayRef, Float64Array};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    let fail = |e: String| EngineRuntimeError::Accounting(e);
    let denominator = 10f64.powi(scales.money_scale as i32);
    let first = rows.first().ok_or_else(|| fail("cash metrics require NAV rows".into()))?;
    let first_source = &sources[&first.source_row_id];
    let mut equity = vec![opening_cash as f64 / denominator];
    let mut labels = vec![first_source.session_label.clone()];
    let mut times = vec![first_source.bar_open_timestamp.clone()];
    let opening_reference_session = portfolio_metadata.and_then(|metadata| metadata["opening_reference_session"].as_str()).or_else(|| portfolio_metadata.and_then(|metadata| metadata["rebalance_audit"].as_array())
        .and_then(|audit| audit.iter().find_map(|row| row["reference_session"].as_str())));
    if let Some(reference) = opening_reference_session {
        // Initial cash reference only; preserve actual opening timestamp and all financial NAV rows.
        labels[0] = reference.to_string();
    }
    for row in rows {
        equity.push(row.nav_atoms.parse::<i64>().map_err(|e|fail(e.to_string()))? as f64 / denominator);
        labels.push(sources[&row.source_row_id].session_label.clone());
        times.push(sources[&row.source_row_id].available_timestamp.clone());
    }
    let is_validation = matches!(request.workflow.workflow_id,
        crate::config::WorkflowId::WalkForwardAnalysis | crate::config::WorkflowId::RollingValidation)
        && matches!(request.workflow.run_scope,
            crate::engine_request::RunScopeId::ValidationTrainWindow | crate::engine_request::RunScopeId::ValidationTestWindow);
    let viability = if is_validation {
        let mut positions = vec![false];
        for row in rows {
            positions.push(cash_wfa_has_holdings(row.positions.as_ref(), &row.position_quantity_atoms)?);
        }
        let fill_sessions = lineage.iter().map(|fill| {
            sources.get(&fill.execution_source_row_id).map(|bar| bar.session_label.clone())
                .ok_or_else(|| fail("cash WFA fill source row missing".into()))
        }).collect::<Result<Vec<_>, _>>()?;
        Some(cash_wfa_viability(&labels, &equity, &positions, &fill_sessions)?)
    } else { None };
    let config = &request.outputs.metricstracker;
    let time_unit = config.get("time_unit").and_then(Value::as_u64).unwrap_or(365) as usize;
    let risk_free_rate = config.get("risk_free_rate").and_then(Value::as_f64).unwrap_or(0.04);
    let benchmark_symbol = request.data_requirements.benchmark["symbol"].as_str().unwrap_or_default();
    let benchmark_equity = if let Some(bundle_root) = benchmark_bundle_root.filter(|_| !benchmark_symbol.is_empty()) {
        let stream = manifest.reference_streams.iter().find(|stream| {
            stream.feature_id.starts_with("benchmark_") && match &stream.source {
                crate::market_data_kernel::ReferenceSource::ProviderBars { symbol, provider_id } => symbol == benchmark_symbol
                    && request.data_requirements.benchmark["provider"].as_str().is_none_or(|provider| provider == provider_id),
                _ => false,
            }
        }).ok_or_else(|| fail("configured benchmark sealed reference missing".into()))?;
        let table = manifest.tables.reference_rows.get(&stream.feature_id)
            .ok_or_else(|| fail("configured benchmark sealed table missing".into()))?;
        let benchmark_path = Path::new(bundle_root).join(&table.path);
        let benchmark = crate::metrics_parquet::read_benchmark_parquet(benchmark_path.to_str().ok_or_else(||fail("benchmark path encoding".into()))?, benchmark_symbol)
            .map_err(|error|fail(error.to_string()))?;
        let source = ArrowTable::new(labels.len(),vec![ArrowColumn::from_values("Session_label", labels.clone())]).map_err(|error|fail(error.to_string()))?;
        let contract = crate::metrics_parquet::MetricsTimeContract {
            schema_version:"metrics_time_contract.v1".into(),event_time:"Time".into(),session_label:"Session_label".into(),available_at:"Time".into(),
            timezone:manifest.execution_stream.timezone.clone(),calendar:manifest.execution_stream.calendar_id.clone(),grain:"session".into(),join_key:"session_label".into(),
            projection:"daily_session_close".into(),periods_per_year:time_unit,
        };
        Some(crate::metrics_parquet::build_external_bah_equity(&source,&benchmark,benchmark_symbol,&equity,&[0],&[equity.len()],&contract)
            .map_err(|error|fail(error.to_string()))?)
    } else { None };
    let metrics = crate::metrics::run_metrics_batch(crate::metrics::MetricsBatchInput {
        time_unit, risk_free_rate, backtest_ids:vec![identity.candidate_id.clone()], equity:equity.clone(),
        bah_equity:benchmark_equity.clone().unwrap_or_else(||equity.clone()),session_labels:labels.clone(),close:vec![],trade_actions:vec![],trade_returns:vec![],position_size:vec![],
        group_start:vec![0],group_end:vec![equity.len()],
    }).map_err(|e|fail(e.to_string()))?;
    let mut metric = serde_json::to_value(&metrics.metrics[0]).map_err(|e|fail(e.to_string()))?;
    if benchmark_equity.is_none() { metric.as_object_mut().unwrap().retain(|key,_| !key.starts_with("BAH_") && !matches!(key.as_str(),"Information_ratio"|"Alpha"|"Beta"|"Excess_return")); }
    metric["Annualization"] = serde_json::to_value(&metrics.annualization).map_err(|e|fail(e.to_string()))?;
    metric["Benchmark_available"] = json!(benchmark_equity.is_some());
    metric["Fill_count"] = json!(lineage.len());
    metric["Native_result_hash"] = json!(validation.result_hash);
    metric["Native_result_path"] = json!(root.join("cash_performance.v1.json"));
    metric["Metrics_kernel"] = json!("rust_cash_nav_performance.v1");
    let mut curve_fields=vec![Field::new("Time",DataType::Utf8,false),Field::new("Session_label",DataType::Utf8,false),
        Field::new("Backtest_id",DataType::Utf8,false),Field::new("Equity_value",DataType::Float64,false)];
    let mut curve_arrays=vec![Arc::new(StringArray::from(times)) as ArrayRef,Arc::new(StringArray::from(labels)) as ArrayRef,
        Arc::new(StringArray::from(vec![identity.candidate_id.as_str();equity.len()])) as ArrayRef,Arc::new(Float64Array::from(equity)) as ArrayRef];
    if let Some(benchmark)=&benchmark_equity {curve_fields.push(Field::new("BAH_Equity",DataType::Float64,false));curve_arrays.push(Arc::new(Float64Array::from(benchmark.clone())) as ArrayRef);}
    let schema=Arc::new(Schema::new(curve_fields));
    let batch=RecordBatch::try_new(schema.clone(),curve_arrays).map_err(|error|fail(error.to_string()))?;
    let path = root.join("cash_equity_curve.v1.parquet");
    let file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path).map_err(|e|fail(e.to_string()))?;
    let mut writer = parquet::arrow::ArrowWriter::try_new(file,schema,None).map_err(|e|fail(e.to_string()))?;
    writer.write(&batch).map_err(|e|fail(e.to_string()))?;
    writer.close().map_err(|e|fail(e.to_string()))?;
    use sha2::Digest;
    let hash = format!("{:x}",sha2::Sha256::digest(std::fs::read(&path).map_err(|e|fail(e.to_string()))?));
    let mut result = json!({"schema_version":"cash_performance.v1","result_type":"cash_spot","candidate_id":identity.candidate_id,
        "request_hash":request.request_hash,"source_bundle_id":manifest.bundle_id,"source_content_hash":manifest.seal.content_hash,
        "result_hash":validation.result_hash,"currency":identity.base_currency,"money_scale":scales.money_scale,"opening_cash_atoms":opening_cash.to_string(),
        "nav_source_sha256":nav_sha256,"projection_policy":"opening_cash_then_exact_raw_close_nav.v1","benchmark_status":if benchmark_equity.is_some() {"native_sealed_reference_materialized"} else {"unsupported_not_materialized"},
        "time_unit":time_unit,"risk_free_rate":risk_free_rate,"metrics":metric,"equity_curve":{"path":path,"sha256":hash,"row_count":batch.num_rows()}});
    if benchmark_equity.is_some() {result["benchmark"] = request.data_requirements.benchmark.clone();result["benchmark_projection"] = json!("existing_native_sealed_reference_session_origin.v1");}
    if let Some(reference) = opening_reference_session {
        result["opening_reference"] = json!({"kind":"initial_cash_reference","session_label":reference,"timestamp":first_source.bar_open_timestamp,"financial_valuation":false,"trade":false});
    }
    if let Some(policy)=&request.simulation.account.dividend_settlement_policy { result["dividend_settlement_policy"]=policy.clone(); }
    let policy=crate::cash_quantity_contract::parse_corporate_action_policy(request.simulation.cash_quantity_capability.as_ref().unwrap_or(&Value::Null)).map_err(|e|fail(e.to_string()))?;
    let enabled=policy.dividends==crate::cash_quantity_contract::DividendMode::SourceRequired;
    let basis=request.simulation.cash_quantity_capability.as_ref().and_then(|cap|cap.get("stock_price_basis_policy"));
    result["decision_price_basis"]=basis.map(|p|p["decision_basis"].clone()).unwrap_or(json!("raw"));
    result["execution_price_basis"]=json!("raw_tradable");
    if let Some(viability) = viability { result["wfa_viability"] = viability; }
    result["dividends"]=json!({"mode":if enabled{"source_required"}else{"not_modeled"},"coverage":if enabled{"sealed_source_required"}else{"not_requested"},"source_event_count":source_event_count});
    result["splits"]=json!({"mode":if policy.splits==crate::cash_quantity_contract::SplitMode::SourceRequired{"source_required"}else{"verified_none"},"coverage":if basis.is_some(){"sealed_source_required"}else{"not_applicable"}});
    result["settlement_policy"]=request.simulation.account.dividend_settlement_policy.clone().unwrap_or(Value::Null);
    result["settlement_provenance"]=json!(request.simulation.account.dividend_settlement_provenance.as_deref().unwrap_or("explicit"));
    result["corporate_action_knowledge"]=json!("assumed_at_effective_open");
    result["dividend_withholding_tax"]=json!("not_modeled");
    result["corporate_actions"]=json!({"mode":if enabled{"source_required"}else{"not_modeled"},"status":if enabled && source_event_count==Some(0){"verified_zero"}else if enabled{"modeled"}else{"not_modeled"},"event_coverage":if enabled{"sealed_source_required"}else{"not_requested"},"source_event_count":source_event_count,"dividend_withholding_tax":"not_modeled","corporate_action_knowledge":"assumed_at_effective_open","dividends":result["dividends"],"splits":result["splits"],"settlement_policy":result["settlement_policy"],"settlement_provenance":result["settlement_provenance"]});
    if let Some(metadata) = portfolio_metadata {
        for (key, value) in metadata.as_object().ok_or_else(||fail("portfolio metadata must be an object".into()))? { result[key] = value.clone(); }
    }
    std::fs::write(root.join("cash_performance.v1.json"),serde_json::to_vec_pretty(&crate::native_paths::cash_performance(&result)).map_err(|e|fail(e.to_string()))?).map_err(|e|fail(e.to_string()))?;
    Ok(result)
}

fn cash_wfa_has_holdings(positions: Option<&Value>, single_quantity: &str) -> Result<bool, EngineRuntimeError> {
    let invalid = || EngineRuntimeError::Accounting("cash WFA invalid position quantity".into());
    if let Some(value) = positions {
        let map = value.as_object().ok_or_else(invalid)?;
        if map.is_empty() { return Err(invalid()); }
        let mut any = false;
        for position in map.values() {
            let raw = position.get("quantity_atoms").and_then(Value::as_str).ok_or_else(invalid)?;
            any |= raw.parse::<i128>().map_err(|_| invalid())? != 0;
        }
        Ok(any)
    } else {
        Ok(single_quantity.parse::<i128>().map_err(|_| invalid())? != 0)
    }
}

fn cash_wfa_viability(labels: &[String], equity: &[f64], holdings: &[bool], fill_sessions: &[String]) -> Result<Value, EngineRuntimeError> {
    let invalid = || EngineRuntimeError::Accounting("cash WFA viability source invalid".into());
    if labels.len() != equity.len() || labels.len() != holdings.len() || labels.len() < 2 || labels.iter().any(|label| label.is_empty()) {
        return Err(invalid());
    }
    let indices = crate::metrics::session_close_indices(labels, 0, labels.len());
    let scored: Vec<usize> = indices.iter().copied().filter(|index| *index > 0).collect();
    if scored.is_empty() { return Err(invalid()); }
    let score_labels: std::collections::BTreeSet<&str> = scored.iter().map(|index| labels[*index].as_str()).collect();
    let filled: std::collections::BTreeSet<&str> = fill_sessions.iter().map(String::as_str).filter(|session| score_labels.contains(session)).collect();
    let exposed = scored.iter().filter(|index| holdings[**index] || filled.contains(labels[**index].as_str())).count();
    let nav: Vec<f64> = indices.iter().map(|index| equity[*index]).collect();
    let returns = crate::metrics::nav_performance(&nav, nav.len().saturating_sub(1) as f64, 1.0, 0.0)
        .map_err(|_| invalid())?.returns;
    if returns.iter().any(|value| !value.is_finite()) { return Err(invalid()); }
    Ok(json!({"schema_version":"cash_wfa_viability.v1",
        "active_executed_session_count":filled.len(), "exposed_session_count":exposed,
        "scored_session_count":scored.len(), "exposure_ratio":exposed as f64 / scored.len() as f64,
        "nonzero_return_days":returns.iter().filter(|value| value.abs() > 1e-12).count(),
        "activity_semantics":"distinct_scored_sessions_with_executed_fills",
        "exposure_semantics":"session_close_position_or_executed_fill",
        "returns_semantics":"native_session_close_returns_excluding_first_anchor"}))
}

#[cfg(test)]
mod cash_wfa_viability_tests {
    use super::*;
    #[test]
    fn scheduled_prior_key_orders_same_clock_before_submit_and_keeps_future_late() {
        let base = 1966_u64 * 64;
        let submit = EventKey { effective_time: 100, sequence: base + 8 };
        let activation = EventKey { effective_time: 100, sequence: base + 16 };
        assert!(scheduled_prior_key(100, base) < submit);
        assert!(scheduled_prior_key(100, base) < activation);
        assert!(scheduled_prior_key(101, base) > submit);
        // One IOC activation emits at most a fill and cancel request/ack;
        // the prior close and its subsequent mark precede the next open.
        assert!(base + 32 + 4 < (1967_u64 * 64) + 8);
    }
    #[test]
    fn cash_wfa_viability_session_projection_and_fail_closed() {
        let labels = ["2024-01-01","2024-01-02","2024-01-02","2024-01-03","2024-01-04"].map(String::from);
        let equity = [100.0,100.0,110.0,110.0,99.0];
        let holdings = [false,false,true,true,false];
        let fills = ["2024-01-02","2024-01-02","2024-01-04"].map(String::from);
        let v = cash_wfa_viability(&labels,&equity,&holdings,&fills).unwrap();
        assert_eq!(v["active_executed_session_count"],2);
        // January 4 closes flat but had an actual execution in that session.
        assert_eq!(v["exposed_session_count"],3);
        assert_eq!(v["scored_session_count"],3);
        assert_eq!(v["nonzero_return_days"],2);
        assert!(cash_wfa_has_holdings(Some(&json!({"long":{"quantity_atoms":"10"},"short":{"quantity_atoms":"-10"}})),"0").unwrap());
        assert!(!cash_wfa_has_holdings(None,"0").unwrap());
        assert!(cash_wfa_has_holdings(Some(&json!({"bad":{}})),"0").is_err());
        assert!(cash_wfa_viability(&labels,&equity,&holdings[..4],&fills).is_err());
    }
}
