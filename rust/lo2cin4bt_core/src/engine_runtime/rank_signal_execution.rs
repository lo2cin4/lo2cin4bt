use super::*;

#[cfg(test)]
#[path = "../cross_sectional/golden.rs"]
mod golden;

pub(super) fn execute_daily_rank_request_batch(
    input: RuntimeEngineRequestBatchExecutionInput,
    control: &BatchExecutionControl<'_>,
) -> Result<Value, EngineRuntimeError> {
    use crate::daily_rank::{
        run_daily_rank_accounting_batch_with_control, DailyRankAccountingError,
    };

    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let expected_config = serde_json::to_value(accounting_config(first_request)?)
        .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
    for (index, request) in input.engine_requests.iter().enumerate() {
        control.check_canceled()?;
        validate_planned_request_for_bundle(request, &input.market_data_bundle, input.route_plan(index)?)?;
        if request.data_requirements.symbols != input.market_data_bundle.symbols {
            return Err(EngineRuntimeError::InvalidBundle(
                "bundle symbols do not match EngineRequest batch".to_string(),
            ));
        }
        let config = serde_json::to_value(accounting_config(request)?)
            .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
        if config != expected_config {
            return Err(EngineRuntimeError::InvalidRequest(
                "grouped EngineRequest batch requires identical account, cost and risk settings"
                    .to_string(),
            ));
        }
        validate_daily_rank_trigger(request)?;
    }
    let candidate_bundles = source_domain_candidate_bundles(&input)?;
    let evaluation = daily_rank_evaluation_data(&input.engine_requests, &candidate_bundles)?;
    let request_ids = input
        .engine_requests
        .iter()
        .map(|request| request.request_id.clone())
        .collect::<Vec<_>>();
    let mut config = accounting_config(first_request)?;
    let evaluation_close_frame = read_bundle_table(&evaluation.bundle, "close")?;
    attach_accounting_session_labels(&mut config, &evaluation.bundle, &evaluation_close_frame)?;
    let summary = run_daily_rank_accounting_batch_with_control(
        DailyRankBatchInput {
            config,
            dates: evaluation.dates,
            symbols: evaluation.bundle.symbols,
            close: evaluation.close,
            open: evaluation.open,
            market_fields: evaluation.market_fields,
            include_full_results: include_full_batch_results(&input),
            artifact_output_dir: input.artifact_output_dir,
            artifact_run_id: input.artifact_run_id,
            candidates: evaluation.candidates,
        },
        control.canceled,
        &|table, rows| {
            (control.progress)(serde_json::json!({
                "request_id": control.request_id,
                "stage": "backtester",
                "phase": "daily_rank_artifact_write",
                "table_id": table,
                "rows_processed": rows,
                "candidate_completed": control.candidate_total,
                "candidate_total": control.candidate_total,
                "elapsed_ms": control.started.elapsed().as_millis() as u64,
                "last_heartbeat_at": chrono::Utc::now().to_rfc3339(),
            }))
        },
        &|count| control.emit_candidate_progress(count),
    )
    .map_err(|error| match error {
        DailyRankAccountingError::Canceled => EngineRuntimeError::Canceled,
        other => EngineRuntimeError::Accounting(other.to_string()),
    })?;
    Ok(serde_json::json!({
        "request_count": request_ids.len(),
        "execution_mode": "grouped",
        "shape": "daily_rank",
        "request_ids": request_ids,
        "result": summary,
    }))
}

pub(super) fn official_session_labels(
    bundle: &RuntimeMarketDataBundle, frame: &ArrowTable, times: &[String],
) -> Result<Vec<String>, EngineRuntimeError> {
    let labels = bundle_session_label_map(bundle, frame)?;
    times.iter().map(|time| labels.get(time).map(str::to_owned)
        .ok_or_else(|| EngineRuntimeError::InvalidBundle(format!("missing official session for {time}")))).collect()
}

pub(super) fn execute_fixed_allocation(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let request = &input.engine_request;
    // Fixed allocation has no computed-field warm-up.  Preserve the sealed
    // history bundle for the common request pipeline, but create all
    // checkpoints, returns, trades, costs and equity from the explicit
    // evaluation interval only.
    let evaluation = evaluation_bundle(request, &input.market_data_bundle)?;
    let bundle = &evaluation;
    let weights = fixed_weights(&request.strategy.decision_plan.allocation, &bundle.symbols)?;
    let trigger = request
        .strategy
        .decision_plan
        .rebalance
        .get("trigger")
        .and_then(Value::as_object)
        .and_then(|value| value.get("op"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation("rebalance.trigger.op is required".to_string())
        })?;
    let frame = read_bundle_table(bundle, "close")?;
    let dates = bundle_time_strings(bundle, &frame)?;
    let prices = close_prices(&frame, &bundle.symbols)?;
    let labels = official_session_labels(bundle, &frame, &dates)?;
    let rebalance = request_schedule(request, &labels, trigger)?;
    let selected_assets = weights
        .iter()
        .filter(|(_, weight)| weight.abs() > 1e-12)
        .map(|(symbol, _)| symbol.clone())
        .collect::<Vec<_>>();
    let mut checkpoints = Vec::with_capacity(frame.height());
    for row in 0..frame.height() {
        let returns = bundle
            .symbols
            .iter()
            .enumerate()
            .map(|(column, symbol)| {
                let value = if row == 0 {
                    0.0
                } else {
                    simple_return(prices[column][row], prices[column][row - 1])
                };
                (symbol.clone(), value)
            })
            .collect::<BTreeMap<_, _>>();
        let is_rebalance = rebalance[row];
        checkpoints.push(CheckpointInput {
            time: dates[row].clone(),
            rebalance: is_rebalance,
            returns,
            target_weights: if is_rebalance {
                weights.clone()
            } else {
                BTreeMap::new()
            },
            selected_assets: if is_rebalance {
                selected_assets.clone()
            } else {
                Vec::new()
            },
            ranked_assets: if is_rebalance {
                selected_assets.clone()
            } else {
                Vec::new()
            },
            score: if is_rebalance {
                weights.clone()
            } else {
                BTreeMap::new()
            },
            eligible: if is_rebalance {
                selected_assets
                    .iter()
                    .map(|asset| (asset.clone(), true))
                    .collect()
            } else {
                BTreeMap::new()
            },
            rank_by: is_rebalance.then(|| "fixed_weight".to_string()),
        });
    }
    let mut config = accounting_config(request)?;
    attach_accounting_session_labels(&mut config, bundle, &frame)?;
    let artifact_candidate_id = input
        .artifact_output_dir
        .as_ref()
        .map(|_| request.strategy.strategy_id.clone());
    let policy = crate::rebalance_policy::RebalancePolicy::from_contract(&request.strategy.decision_plan.rebalance)
        .map_err(|reason| EngineRuntimeError::InvalidAllocation(reason.into()))?;
    let summary = crate::accounting::run_accounting_with_policy(AccountingInput {
        config,
        checkpoints,
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: artifact_candidate_id,
    }, &policy)
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    serde_json::to_value(summary).map_err(|error| EngineRuntimeError::Accounting(error.to_string()))
}

pub(super) fn execute_daily_rank(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    let request = &input.engine_request;
    let bundle = &input.market_data_bundle;
    validate_daily_rank_trigger(request)?;
    let history_bundles = [bundle];
    let evaluation = daily_rank_evaluation_data(std::slice::from_ref(request), &history_bundles)?;
    let mut config = accounting_config(request)?;
    let evaluation_close_frame = read_bundle_table(&evaluation.bundle, "close")?;
    attach_accounting_session_labels(&mut config, &evaluation.bundle, &evaluation_close_frame)?;
    let summary = run_daily_rank_accounting_batch(DailyRankBatchInput {
        config,
        dates: evaluation.dates,
        symbols: evaluation.bundle.symbols,
        close: evaluation.close,
        open: evaluation.open,
        market_fields: evaluation.market_fields,
        include_full_results: true,
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        candidates: evaluation.candidates,
    })
    .map_err(|error| EngineRuntimeError::Accounting(error.to_string()))?;
    serde_json::to_value(summary).map_err(|error| EngineRuntimeError::Accounting(error.to_string()))
}

pub(super) fn rank_history_prices(request: &EngineRequestV2, bundle: &RuntimeMarketDataBundle, frame: &ArrowTable) -> Result<Vec<Vec<f64>>, EngineRuntimeError> {
    let sparse = request.simulation.cash_quantity_capability.as_ref().is_some_and(|capability| capability["schema_version"] == "cash_quantity_execution.v5")
        && bundle.execution_stream.bar_spec.unit == ContractBarUnitV1::Day;
    if !sparse { return close_prices(frame, &bundle.symbols); }
    let start = request.workflow.window.as_ref().ok_or_else(|| EngineRuntimeError::InvalidRequest("stock rank financial window missing".into()))?.start.as_str();
    let dates = bundle_time_strings(bundle, frame)?;
    bundle.symbols.iter().map(|symbol| {
        let column=frame.column(symbol).map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?.cast(&DataType::Float64).map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
        column.f64().map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?.iter().enumerate().map(|(row,value)| {
            match value {
                Some(price) if price.is_finite() && price > 0.0 => Ok(price),
                Some(price) if price.is_nan() && dates[row].get(..10).is_some_and(|label| label < start) => Ok(f64::NAN),
                _ => Err(EngineRuntimeError::MarketData(format!("stock rank price unavailable in financial window for {symbol}"))),
            }
        }).collect()
    }).collect()
}

pub(super) fn daily_rank_evaluation_data(
    requests: &[EngineRequestV2],
    history_bundles: &[&RuntimeMarketDataBundle],
) -> Result<DailyRankEvaluationData, EngineRuntimeError> {
    let first_request = requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    if history_bundles.len() != requests.len() {
        return Err(EngineRuntimeError::InvalidBundle(
            "source-domain bundle count does not match daily-rank candidates".to_string(),
        ));
    }
    let history_bundle = history_bundles.first().copied().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    let close_frame = read_bundle_table(history_bundle, "close")?;
    let requires_open = requests.iter().any(daily_rank_executes_next_open);
    let (history_dates, history_open) = if requires_open {
        let open_frame = read_bundle_table(history_bundle, "open")?;
        let dates = aligned_dates(history_bundle, &close_frame, &open_frame)?;
        let prices = rank_history_prices(first_request, history_bundle, &open_frame)?;
        let flattened = (0..open_frame.height())
            .flat_map(|row| prices.iter().map(move |column| column[row]))
            .collect::<Vec<_>>();
        (dates, flattened)
    } else {
        (
            bundle_time_strings(history_bundle, &close_frame)?,
            Vec::new(),
        )
    };
    let prices = rank_history_prices(first_request, history_bundle, &close_frame)?;
    let history_close = (0..close_frame.height())
        .flat_map(|row| prices.iter().map(move |column| column[row]))
        .collect::<Vec<_>>();
    let history_rows = history_dates.len();
    let columns = history_bundle.symbols.len();
    let (evaluation_start, evaluation_rows) =
        evaluation_row_range(first_request, history_bundle, &close_frame)?;
    let mut candidates = Vec::with_capacity(requests.len());
    for (request, candidate_bundle) in requests.iter().zip(history_bundles.iter().copied()) {
        if candidate_bundle.symbols != history_bundle.symbols {
            return Err(EngineRuntimeError::InvalidBundle(
                "candidate source-domain bundle symbols do not match the batch".to_string(),
            ));
        }
        let candidate_close_frame = read_bundle_table(candidate_bundle, "close")?;
        let candidate_dates = bundle_time_strings(candidate_bundle, &candidate_close_frame)?;
        if candidate_dates != history_dates {
            return Err(EngineRuntimeError::InvalidBundle(
                "candidate source-domain bundle timeline does not match the batch".to_string(),
            ));
        }
        let candidate_prices = rank_history_prices(request, candidate_bundle, &candidate_close_frame)?;
        let candidate_history_close = (0..candidate_close_frame.height())
            .flat_map(|row| candidate_prices.iter().map(move |column| column[row]))
            .collect::<Vec<_>>();
        let candidate_market_fields = rank_market_fields(request, candidate_bundle, &candidate_close_frame)?;
        let schedule = official_session_labels(candidate_bundle, &candidate_close_frame, &history_dates)?;
        let mut candidate = daily_rank_candidate(
            request,
            request.strategy.strategy_id.clone(),
            &schedule,
        )?;
        materialize_daily_rank_candidate_for_evaluation(
            request,
            &mut candidate,
            &schedule,
            &candidate_history_close,
            &candidate_market_fields,
            history_rows,
            columns,
            evaluation_start,
            evaluation_rows,
        )?;
        candidates.push(candidate);
    }
    let bundle = evaluation_bundle(first_request, history_bundle)?;
    let dates = history_dates[evaluation_start..evaluation_start + evaluation_rows].to_vec();
    let close = slice_flat_rows(
        &history_close,
        history_rows,
        columns,
        evaluation_start,
        evaluation_rows,
        "close",
    )?;
    let open = if history_open.is_empty() {
        Vec::new()
    } else {
        slice_flat_rows(
            &history_open,
            history_rows,
            columns,
            evaluation_start,
            evaluation_rows,
            "open",
        )?
    };
    Ok(DailyRankEvaluationData {
        bundle,
        dates,
        close,
        open,
        market_fields: BTreeMap::new(),
        candidates,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn materialize_daily_rank_candidate_for_evaluation(
    request: &EngineRequestV2,
    candidate: &mut DailyRankBatchCandidateInput,
    history_dates: &[String],
    history_close: &[f64],
    history_market_fields: &BTreeMap<String, Vec<f64>>,
    history_rows: usize,
    columns: usize,
    evaluation_start: usize,
    evaluation_rows: usize,
) -> Result<(), EngineRuntimeError> {
    let expected_len = history_rows * columns;
    let asset_calendars =
        crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)
            .map_err(EngineRuntimeError::InvalidRequest)?;
    let fields = crate::daily_rank::compute_feature_fields_with_dates_calendars_and_market_fields(
        history_close,
        history_market_fields,
        history_dates,
        history_rows,
        columns,
        &candidate.feature_specs,
        Some(&asset_calendars),
    )
    .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?;
    if let Some(rank_by) = candidate.rank_by.as_deref() {
        super::dependency_readiness::admit_rank(
            request,
            &fields,
            rank_by,
            candidate.eligible_rule.as_ref(),
            evaluation_start,
            columns,
        )?;
    }
    if candidate.eligible.len() != expected_len {
        candidate.eligible = if let Some(rule) = &candidate.eligible_rule {
            evaluate_condition(rule, &fields, history_rows, columns)
                .map_err(|error| EngineRuntimeError::UnsupportedProfile(error.to_string()))?
        } else {
            vec![true; expected_len]
        };
    }
    if request.data_requirements.panel_pit.is_some() {
        let active=history_market_fields.get("pit_active").filter(|v|v.len()==expected_len)
            .ok_or_else(||EngineRuntimeError::InvalidBundle("missing panel membership".into()))?;
        for (eligible,member) in candidate.eligible.iter_mut().zip(active) {
            *eligible &= *member == 1.0;
        }
    }
    if candidate.score.len() != expected_len {
        let rank_by = candidate
            .rank_by
            .as_deref()
            .ok_or_else(|| {
                EngineRuntimeError::InvalidAllocation(
                    "rank_by is required when score is not supplied".to_string(),
                )
            })?
            .trim()
            .to_lowercase();
        candidate.score = fields
            .get(&rank_by)
            .map(|values| values.as_slice().to_vec())
            .ok_or_else(|| {
                EngineRuntimeError::InvalidAllocation(format!(
                    "rank_by field was not produced by Rust computed fields: {rank_by}"
                ))
            })?;
    }
    if crate::cross_sectional::active(&request.strategy.decision_plan) {
        asset_calendars[0].check_session_sequence(history_dates).map_err(EngineRuntimeError::InvalidBundle)?;
        crate::cross_sectional::prepare(request, candidate, &fields, history_dates, history_close,
            evaluation_start, evaluation_rows).map_err(EngineRuntimeError::InvalidAllocation)?;
    }
    candidate.eligible = slice_flat_rows(
        &candidate.eligible,
        history_rows,
        columns,
        evaluation_start,
        evaluation_rows,
        "eligible",
    )?;
    candidate.score = slice_flat_rows(
        &candidate.score,
        history_rows,
        columns,
        evaluation_start,
        evaluation_rows,
        "score",
    )?;
    if !candidate.rebalance.is_empty() {
        if candidate.rebalance.len() != history_rows {
            return Err(EngineRuntimeError::InvalidAllocation(
                "rebalance length does not match history rows".to_string(),
            ));
        }
        candidate.rebalance =
            candidate.rebalance[evaluation_start..evaluation_start + evaluation_rows].to_vec();
    }
    // These values are now explicit and evaluation-aligned. Keeping the
    // producer recipe would allow the accounting kernel to recompute them
    // without the declared history interval.
    candidate.feature_specs.clear();
    candidate.eligible_rule = None;
    candidate.rank_by = None;
    Ok(())
}

pub(super) fn daily_rank_executes_next_open(request: &EngineRequestV2) -> bool {
    request
        .simulation
        .fill_model
        .get("timing")
        .and_then(Value::as_str)
        == Some("signal_close_for_next_bar")
        && request
            .simulation
            .fill_model
            .get("price")
            .and_then(Value::as_str)
            == Some("next_open")
}

pub(super) fn validate_daily_rank_trigger(
    request: &EngineRequestV2,
) -> Result<(), EngineRuntimeError> {
    let trigger = request
        .strategy
        .decision_plan
        .rebalance
        .get("trigger")
        .and_then(|value| value.get("op"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation("rebalance.trigger.op is required".to_string())
        })?;
    match trigger {
        "calendar.every_session"
        | "every_session"
        | "calendar.first_session"
        | "calendar.month_start"
        | "calendar.month_end"
        | "calendar.weekday"
        | "calendar.month_nth_trading_day"
        | "calendar.quarter_start"
        | "calendar.quarter_end"
        | "calendar.year_start"
        | "calendar.year_end"
        | "target.change" => Ok(()),
        _ => Err(EngineRuntimeError::UnsupportedProfile(format!(
            "daily-rank rebalance trigger {trigger} is not implemented"
        ))),
    }
}

pub(super) fn daily_rank_candidate(
    request: &EngineRequestV2,
    candidate_id: String,
    dates: &[String],
) -> Result<DailyRankBatchCandidateInput, EngineRuntimeError> {
    let decision = &request.strategy.decision_plan;
    let selection = &decision.selection;
    let allocation = &decision.allocation;
    let allocation_method = allocation
        .get("method")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation("allocation.method is required".to_string())
        })?;
    let cap = request.simulation.risk["max_positions"].as_u64().map(|n| n as usize);
    let mut sizing = crate::selection::RankSizing::from_contract(selection, allocation_method, cap)
        .map_err(|error| EngineRuntimeError::InvalidAllocation(error.to_string()))?;
    if selection["tie_breaker"] == "symbol" {
        let symbols = &request.data_requirements.symbols;
        let mut indices: Vec<usize> = (0..symbols.len()).collect();
        indices.sort_by_key(|&i| &symbols[i]);
        sizing.symbol_priority = vec![0; symbols.len()];
        for (rank, index) in indices.into_iter().enumerate() {
            sizing.symbol_priority[index] = rank;
        }
    }
    let signed = crate::cross_sectional::signed(selection, allocation_method);
    let buckets = selection.get("reference_subset").is_some();
    let count = |key: &str| selection.get(key).and_then(Value::as_u64).map(|n| n as usize)
        .ok_or_else(|| EngineRuntimeError::InvalidAllocation(format!("selection.{key} is required")));
    let top_n = if buckets || sizing.long_pct.is_some() { 0 } else { count(if signed { "long_top_n" } else { "top_n" })? };
    let short_bottom_n = if !buckets && signed && sizing.short_pct.is_none() { count("short_bottom_n")? } else { 0 };
    let long_gross_exposure = allocation
        .get("long_gross_exposure")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation(
                "allocation.long_gross_exposure is required".to_string(),
            )
        })?;
    let short_gross_exposure = allocation
        .get("short_gross_exposure")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation(
                "allocation.short_gross_exposure is required".to_string(),
            )
        })?;
    let position_limit = allocation
        .get("position_limit")
        .and_then(Value::as_f64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation(
                "allocation.position_limit is required".to_string(),
            )
        })?;
    let rank_by = selection
        .get("rank_by")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation("selection.rank_by is required".to_string())
        })?
        .to_string();
    let trigger = decision
        .rebalance
        .get("trigger")
        .and_then(|value| value.get("op"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            EngineRuntimeError::InvalidAllocation("rebalance.trigger.op is required".to_string())
        })?;
    Ok(DailyRankBatchCandidateInput {
        prepared: None,
        opening: None,
        adjustment: crate::rebalance_policy::RebalancePolicy::from_contract(&decision.rebalance)
            .map_err(|reason| EngineRuntimeError::InvalidAllocation(reason.into()))?,
        candidate_id,
        resolved_params: resolved_params(request),
        eligible: Vec::new(),
        score: Vec::new(),
        rebalance: if trigger == "target.change" {
            Vec::new()
        } else {
            request_schedule(request, dates, trigger)?
        },
        ascending: selection
            .get("rank_order")
            .and_then(Value::as_str)
            .is_some_and(|value| value.eq_ignore_ascii_case("asc")),
        sizing,
        top_n,
        short_bottom_n,
        long_gross_exposure,
        short_gross_exposure,
        position_limit,
        feature_specs: feature_specs(request)?,
        eligible_rule: selection.get("eligible").map(condition_from_value),
        rank_by: Some(rank_by),
        target_change: trigger == "target.change",
        execute_next_open: daily_rank_executes_next_open(request),
    })
}

pub(super) fn feature_specs(
    request: &EngineRequestV2,
) -> Result<Vec<DailyRankFeatureSpec>, EngineRuntimeError> {
    materialize_computed_field_specs(
        &request.strategy.decision_plan.computed_fields,
        &request.workflow.resolved_parameters,
        &request.data_requirements.symbols,
    )
    .map(|specs| {
        specs
            .into_iter()
            .filter(|spec| spec.evaluation_domain.is_none())
            .collect()
    })
    .map_err(|error| {
        EngineRuntimeError::UnsupportedProfile(format!(
            "computed field contract is invalid: {error}"
        ))
    })
}

pub(super) fn required_market_field_names<'a>(
    requests: impl Iterator<Item = &'a EngineRequestV2>,
) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for request in requests {
        let decision = &request.strategy.decision_plan;
        let computed_names = decision
            .computed_fields
            .iter()
            .filter_map(|field| field.get("name").and_then(Value::as_str))
            .map(|name| name.trim().to_lowercase())
            .collect::<BTreeSet<_>>();
        for field in &decision.computed_fields {
            if field["op"].as_str().is_some_and(crate::computed_fields::cross_asset::is_cross_asset) {
                names.insert(field["field"].as_str().unwrap_or("close").to_owned());
            }
            for key in [
                "source",
                "right_source",
                "high_source",
                "high",
                "low_source",
                "low",
                "close_source",
                "true_source",
                "false_source",
            ] {
                if let Some(name) = field.get(key).and_then(Value::as_str) {
                    let normalized = name.trim().to_lowercase();
                    if !computed_names.contains(&normalized) {
                        names.insert(normalized);
                    }
                }
            }
            if field.get("op").and_then(Value::as_str) == Some("indicator.atr") {
                names.extend(["high".to_string(), "low".to_string()]);
            }
        }
        for (_, field) in crate::cross_sectional::roots(decision) {
            if !computed_names.contains(field) { names.insert(field.to_owned()); }
        }
        if let Some(name) = decision.selection.get("rank_by").and_then(Value::as_str) {
            names.insert(name.trim().to_lowercase());
        }
        if let Some(predicate) = decision.rebalance.pointer("/event_window/target/when") {
            let mut operands = BTreeSet::new();
            collect_condition_field_names(predicate, &mut operands);
            names.extend(operands.into_iter().filter(|name| matches!(
                name.as_str(), "open" | "high" | "low" | "volume"
            )));
        }
        if let Some(rule) = decision.selection.get("eligible") {
            collect_condition_field_names(rule, &mut names);
        }
        for key in ["entry", "exit"] {
            if let Some(rule) = decision.signals.get(key) {
                collect_condition_field_names(rule, &mut names);
            }
        }
        if let Some(name) = decision
            .signals
            .get("position_decision")
            .and_then(|value| value.get("field"))
            .and_then(Value::as_str)
        {
            names.insert(name.trim().to_lowercase());
        }
    }
    names.remove("close");
    names
}

pub(super) fn collect_condition_field_names(value: &Value, names: &mut BTreeSet<String>) {
    for key in ["field", "left", "right_field"] {
        if let Some(name) = value.get(key).and_then(Value::as_str) {
            names.insert(name.trim().to_lowercase());
        }
    }
    for key in ["all", "any", "nodes"] {
        if let Some(children) = value.get(key).and_then(Value::as_array) {
            for child in children {
                collect_condition_field_names(child, names);
            }
        }
    }
    for key in ["not", "node", "left", "right"] {
        if let Some(child) = value.get(key) {
            collect_condition_field_names(child, names);
        }
    }
}

/// A sealed reference has one observation per session. It is already
/// cutoff-aligned by MDBv3. Preserve its null eligibility when broadcasting.
pub(super) fn rank_market_fields(request: &EngineRequestV2, bundle: &RuntimeMarketDataBundle,
    frame: &ArrowTable) -> Result<BTreeMap<String, Vec<f64>>, EngineRuntimeError> {
    let mut fields = feature_market_fields(bundle, frame, required_market_field_names(std::iter::once(request)))?;
    if crate::cross_sectional::active(&request.strategy.decision_plan) {
        for (name, values) in &mut fields {
            if bundle.tables[name].kind != RuntimeMarketDataTableKind::Ordinary && values.len() == frame.height() {
                *values = values.iter().flat_map(|v| std::iter::repeat_n(*v,bundle.symbols.len())).collect();
            }
        }
    }
    if let Some(panel)=&request.data_requirements.panel_pit {
        let labels=official_session_labels(bundle,frame,&bundle_time_strings(bundle,frame)?)?;
        panel.project(&request.data_requirements.bar_time.session_model.calendar_id,&bundle.symbols,&panel_cutoffs(bundle,&labels)?,&mut fields)
            .map_err(EngineRuntimeError::InvalidBundle)?;
    }
    Ok(fields)
}

pub(super) fn panel_cutoffs(bundle:&RuntimeMarketDataBundle,labels:&[String])->Result<Vec<i64>,EngineRuntimeError>{
    let windows:BTreeMap<_,_>=bundle.session_windows.iter()
        .map(|s|(&s.session_label,&s.close_timestamp)).collect();
    labels.iter().map(|label| {
        let close=windows.get(label).ok_or_else(||EngineRuntimeError::InvalidBundle("panel session clock missing".into()))?;
        crate::panel_pit::utc(close).map_err(EngineRuntimeError::InvalidBundle)
    }).collect()
}

pub(super) fn feature_market_fields(
    bundle: &RuntimeMarketDataBundle,
    close_frame: &ArrowTable,
    required_names: BTreeSet<String>,
) -> Result<BTreeMap<String, Vec<f64>>, EngineRuntimeError> {
    let mut fields = BTreeMap::new();
    let close_dates = bundle_time_strings(bundle, close_frame)?;
    for role in required_names {
        let Some(table) = bundle.tables.get(&role) else {
            continue;
        };
        let table_kind = table.kind;
        let frame = read_bundle_table(bundle, &role)?;
        if bundle_time_strings(bundle, &frame)? != close_dates {
            return Err(EngineRuntimeError::MarketData(format!(
                "{role} and close table timestamps are not aligned"
            )));
        }
        let values = if frame.column(&role).is_ok() {
            match table_kind {
                RuntimeMarketDataTableKind::ReferenceBase
                | RuntimeMarketDataTableKind::ReferenceDerived => {
                    table_reference_numeric_column(&frame, &role, table_kind)?
                }
                RuntimeMarketDataTableKind::Ordinary => table_numeric_column(&frame, &role)?,
            }
        } else {
            if table_kind != RuntimeMarketDataTableKind::Ordinary {
                return Err(EngineRuntimeError::MarketData(format!(
                    "reference feature table is missing its bound field column: {role}"
                )));
            }
            let columns = bundle
                .symbols
                .iter()
                .map(|symbol| table_numeric_column(&frame, symbol))
                .collect::<Result<Vec<_>, _>>()?;
            (0..frame.height())
                .flat_map(|row| columns.iter().map(move |column| column[row]))
                .collect::<Vec<_>>()
        };
        fields.insert(role, values);
    }
    Ok(fields)
}

pub(super) fn condition_from_value(value: &Value) -> DailyRankConditionInput {
    let children = |key: &str| {
        value
            .get(key)
            .or_else(|| {
                (value.get("op").and_then(Value::as_str) == Some(key))
                    .then(|| value.get("nodes"))
                    .flatten()
            })
            .and_then(Value::as_array)
            .map(|items| items.iter().map(condition_from_value).collect())
            .unwrap_or_default()
    };
    let not_value = value.get("not").or_else(|| {
        (value.get("op").and_then(Value::as_str) == Some("not"))
            .then(|| value.get("node"))
            .flatten()
    });
    DailyRankConditionInput {
        field: value
            .get("field")
            .and_then(Value::as_str)
            .map(str::to_string),
        left: value
            .get("left")
            .and_then(Value::as_str)
            .map(str::to_string),
        op: value.get("op").and_then(Value::as_str).map(str::to_string),
        right_field: value
            .get("right_field")
            .and_then(Value::as_str)
            .map(str::to_string),
        right: value.get("right").and_then(Value::as_f64),
        value: value
            .get("value")
            .or_else(|| value.get("right_value"))
            .and_then(Value::as_f64),
        all: children("all"),
        any: children("any"),
        not: not_value.map(|child| Box::new(condition_from_value(child))),
    }
}
