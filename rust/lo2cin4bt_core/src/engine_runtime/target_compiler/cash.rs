//! Pure strategy targets. Account state and execution remain in the shared driver.
use super::*;
use crate::unified_target_intent::{ExecutionPhase as Phase, UnifiedTargetIntent};
#[path = "../cash_event_window.rs"]
pub(in crate::engine_runtime) mod event_window;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::engine_runtime) struct SessionDecision {
    pub previous_reference: bool,
    pub reason: String,
    pub selection: Value,
}

pub(in crate::engine_runtime) type CashSessionIntent =
    UnifiedTargetIntent<SessionDecision, BTreeMap<String, Value>>;

pub(in crate::engine_runtime) fn cash_intent(
    phase: Phase, previous_reference: bool, weights: BTreeMap<String, Value>,
    reason: impl Into<String>, selection: Value,
) -> CashSessionIntent {
    UnifiedTargetIntent {
        phase, weights,
        schedule: SessionDecision { previous_reference, reason: reason.into(), selection },
    }
}

fn weights(value: &Value, signed:bool) -> Result<BTreeMap<String, Value>, EngineRuntimeError> {
    let map = value.as_object().ok_or_else(|| {
        EngineRuntimeError::InvalidAllocation("target weights must be an object".into())
    })?;
    map.iter()
        .map(|(symbol, value)| {
            let exact = super::super::super::position_decision::exact_allocation_weight(value)?;
            if exact.numerator < 0 && !signed {
                return unsupported("cash targets must be long only");
            }
            Ok((symbol.clone(), value.clone()))
        })
        .collect()
}

pub(super) fn prepare(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
    labels: &[String], manifest: &MarketDataBundleV3, audit: &mut Vec<Value>,
    has_opening_reference: bool,
) -> Result<Vec<Vec<CashSessionIntent>>, EngineRuntimeError> {
    if request.strategy.decision_plan.rebalance.get("event_window").is_some() {
        return event_window::compile(request, bundle, labels, audit);
    }
    let mut result = vec![Vec::new(); labels.len()];
    let signed=request.simulation.cash_quantity_capability.as_ref().is_some_and(|c|c["schema_version"]=="cash_quantity_execution.v5");
    match classify_runtime_route(request)? {
        RuntimeRoute::SingleAssetSignal => {
            return portfolio_signals(request, bundle, labels);
        }
        RuntimeRoute::FixedAllocation => {
            let actions = request.simulation.fill_model["actions"]
                .as_array()
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation("fixed target actions missing".into())
                })?;
            if actions.len() != 1 || actions[0]["action"] != "set_target_weights" {
                return unsupported("fixed cash schedule requires one target action");
            }
            let phase = match actions[0]["price"].as_str() {
                Some("close") => Phase::Close,
                Some("open") if is_static_initial_hold(request) => Phase::Open,
                _ => return unsupported("fixed cash open requires a unique static initial holding"),
            };
            fixed_weights(
                &request.strategy.decision_plan.allocation,
                &request.data_requirements.symbols,
            )?;
            let target = weights(&request.strategy.decision_plan.allocation["weights"],signed)?;
            let trigger = request.strategy.decision_plan.rebalance["trigger"]["op"]
                .as_str()
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation("target trigger missing".into())
                })?;
            let offset=actions[0]["offset_bars"].as_u64().ok_or_else(||error("fixed cash target offset missing"))? as usize;
            if offset>1 || (offset==1 && !super::workflow_window::delayed_static_cash_hold(request)) {
                return unsupported("delayed cash target requires a unique static first-session holding");
            }
            let flags = request_schedule(request, labels, trigger)?;
            for (index, flag) in flags.into_iter().enumerate() {
                if flag {
                    let Some(destination)=result.get_mut(index+offset) else {return unsupported("initial holding has no eligible session with completed reference");};
                    destination.push(cash_intent(phase, true, target.clone(), trigger, json!({})));
                }
            }
        }

        RuntimeRoute::ResetTimer => {
            return prepare_cash_reset_timer(request, bundle, labels, has_opening_reference);
        }
        RuntimeRoute::PositionDecisionSameSession => {
            if !signed || bundle.symbols.len()!=1 {return unsupported("same-session targets require explicit stock margin and one instrument");}
            super::super::super::position_decision::validate_position_decision_same_session_actions(request)?;
            let frame=read_bundle_table(bundle,"close")?;let dates=bundle_time_strings(bundle,&frame)?;
            let symbol=&bundle.symbols[0];let closes=table_price_column(&frame,symbol)?;
            let fields=feature_market_fields(bundle,&frame,required_market_field_names(std::iter::once(request)))?;
            let (start,_)=evaluation_row_range(request,bundle,&frame)?;
            let candidate=super::super::super::position_decision::position_decision_same_session_candidate(
                request, &closes, &fields, &crate::computed_fields::DateView::Slice(&dates), start,
            )?;
            let coverage=bundle.build_coverage_facts(&request.request_hash,manifest).map_err(EngineRuntimeError::InvalidBundle)?;
            let computed=request.strategy.decision_plan.computed_fields.iter().find(|spec|spec["name"]==request.strategy.decision_plan.signals["position_decision"]["field"])
                .ok_or_else(||error("same-session computed decision field missing"))?;
            let feature=computed["evaluation_domain"]["feature_id"].as_str().ok_or_else(||error("same-session requires sealed reference domain"))?;
            let facts=coverage.streams.get(feature).ok_or_else(||error("same-session reference coverage missing"))?;
            for (index,label) in labels.iter().enumerate() {
                let row=dates.iter().position(|date|date.get(..10)==Some(label.as_str())).ok_or_else(||error("same-session execution date missing"))?;
                if !candidate.entry_signal[row] {continue;}
                let fact=facts.records.iter().find(|fact|fact.session_label==*label).ok_or_else(||error("same-session reference clock missing"))?;
                if fact.projection_status!="usable" {continue;}
                let available=parse_utc_nanos(fact.selected_available_timestamp.as_deref().ok_or_else(||error("reference availability missing"))?).map_err(error)?;
                let cutoff=parse_utc_nanos(fact.decision_cutoff_timestamp.as_deref().ok_or_else(||error("reference cutoff missing"))?).map_err(error)?;
                let open=parse_utc_nanos(fact.destination_open_timestamp.as_deref().ok_or_else(||error("reference destination open missing"))?).map_err(error)?;
                if available>cutoff || cutoff>=open {return Err(error("same-session reference clock unavailable"));}
                let weight=candidate.position_weight_series[row];
                let key=if weight>0.0 {"long_weight"}else if weight<0.0 {"short_weight"}else{"flat_weight"};
                let selection=json!({"reference_feature_id":feature,"decision_field":computed["name"],"source_clock":fact,"decision_weight":request.strategy.decision_plan.allocation[key]});
                result[index].push(cash_intent(Phase::Open, true, BTreeMap::from([(symbol.clone(),request.strategy.decision_plan.allocation[key].clone())]), "reference_same_session_direction", selection.clone()));
                // Pre-scheduled same official session close, including explicit flat.
                result[index].push(cash_intent(Phase::Close, false, BTreeMap::from([(symbol.clone(),json!(0))]), "reference_same_session_close_flatten", selection));
            }
        }
        RuntimeRoute::DailyRank => {
            let evaluation =
                super::super::super::rank_signal_execution::daily_rank_evaluation_data(
                    std::slice::from_ref(request),
                    &[bundle],
                )?;
            let candidate = &evaluation.candidates[0];
            if !candidate.execute_next_open
                || (!signed && (candidate.short_bottom_n != 0 || candidate.short_gross_exposure != 0.0))
            {
                return unsupported("cash rank targets require next-session open and a compatible account");
            }
            let clocks = if signed && candidate.prepared.is_none() {
                None
            } else {
                Some(rank_decision_clocks(request, bundle)?)
            };
            let columns = evaluation.bundle.symbols.len();
            let mut flags = None;
            let computed;
            let selected = if let Some(prepared) = &candidate.prepared {
                prepared
            } else {
                let input = crate::selection::RankSelectionInput {
                    rows: evaluation.dates.len(),
                    cols: columns,
                    eligible: candidate.eligible.clone(),
                    score: candidate.score.clone(),
                    ascending: candidate.ascending,
                    sizing: candidate.sizing.clone(),
                    top_n: candidate.top_n,
                    short_bottom_n: candidate.short_bottom_n,
                    long_gross_exposure: candidate.long_gross_exposure,
                    short_gross_exposure: candidate.short_gross_exposure,
                    position_limit: candidate.position_limit,
                };
                if candidate.target_change {
                    flags = Some(crate::daily_rank::target_change_flags(input.clone())
                        .map_err(|e| EngineRuntimeError::InvalidAllocation(e.to_string()))?);
                }
                computed = crate::selection::run_rank_selection(input)
                    .map_err(|e| EngineRuntimeError::InvalidAllocation(e.to_string()))?;
                &computed
            };
            let frame = read_bundle_table(&evaluation.bundle, "close")?;
            let sessions = super::super::super::rank_signal_execution::official_session_labels(
                &evaluation.bundle, &frame, &evaluation.dates,
            )?;
            for (index, label) in labels.iter().enumerate() {
                let current = sessions.binary_search(label)
                    .map_err(|_| EngineRuntimeError::InvalidBundle("rank financial session missing".into()))?;
                let (decision_label, weights, ranked, members, evidence) = if let Some(row) = current.checked_sub(1) {
                    if flags.as_ref().is_some_and(|flags| !flags[row])
                        || (!candidate.target_change && !candidate.rebalance.is_empty() && !candidate.rebalance[row]) {
                        continue;
                    }
                    (sessions[row].as_str(), &selected.target_weights[row*columns..(row+1)*columns],
                        &selected.ranked_indices[row], &selected.selected_indices[row], selected.decision_evidence.get(row))
                } else if let Some(opening) = candidate.opening.as_ref().filter(|_| has_opening_reference) {
                    (opening.session.as_str(), opening.weights.as_slice(), &opening.ranked, &opening.selected, Some(&opening.audit))
                } else {
                    continue;
                };
                let target = evaluation.bundle.symbols.iter().zip(weights)
                    .map(|(symbol, &weight)| (symbol.clone(), rank_weight(weight))).collect();
                let mut selection = json!({"decision_session":decision_label,"ranked_indices":ranked,"selected_indices":members});
                if let Some(evidence) = evidence {
                    selection["sizing"] = evidence.clone();
                }
                if let Some(clocks) = &clocks {
                    let available = clocks.get(decision_label).copied().ok_or_else(|| error("rank decision clock missing"))?;
                    selection["decision_available_ns"] = json!(available);
                }
                result[index].push(cash_intent(Phase::Open, true, target, "rank_completed_close", selection));
            }
        }
        RuntimeRoute::CalendarOverlay | RuntimeRoute::CalendarSameSession => {
            let signals = &request.strategy.decision_plan.signals;
            if signals["entry"]["op"] == "calendar.event_date"
                && signals["exit"]["op"] == "calendar.event_date"
            {
                return explicit_session_targets(request, labels);
            }
            let candidate = super::super::super::calendar_execution::calendar_overlay_candidate(
                request,
                request.strategy.strategy_id.clone(),
            )?;
            let weekday =
                crate::signal_timeline::parse_weekday(&candidate.weekday).ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation("calendar weekday invalid".into())
                })?;
            let actions = request.simulation.fill_model["actions"]
                .as_array()
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation("calendar actions missing".into())
                })?;
            use chrono::Datelike;
            for (index, label) in labels.iter().enumerate() {
                let date = chrono::NaiveDate::parse_from_str(label, "%Y-%m-%d")
                    .map_err(|error| EngineRuntimeError::InvalidBundle(error.to_string()))?;
                let event = candidate.months.contains(&date.month())
                    && crate::signal_timeline::is_nth_weekday_of_month(
                        (date.year(), date.month(), date.day()),
                        candidate.ordinal,
                        weekday,
                    );
                for action in actions {
                    let signal = action["signal"].as_str().unwrap_or_default();
                    if !(event && matches!(signal, "entry" | "exit")
                        || index == 0 && matches!(signal, "baseline" | "rebalance"))
                    {
                        continue;
                    }
                    if !(action["action"] == "set_target_weights" || signed && action["action"] == "flatten") || action["offset_bars"] != 0 {
                        return unsupported(
                            "cash calendar targets require explicit same-session weights",
                        );
                    }
                    let phase = match action["price"].as_str() {
                        Some("open") => Phase::Open,
                        Some("close") => Phase::Close,
                        _ => return unsupported("cash calendar target price unsupported"),
                    };
                    result[index].push(cash_intent(phase, phase == Phase::Open, if action["action"]=="flatten" {request.data_requirements.symbols.iter().map(|s|(s.clone(),json!(0))).collect()} else {weights(&action["weights"],signed)?}, signal, json!({})));
                }
            }
        }
        _ => return unsupported("cash target route unsupported"),
    }
    if result.iter().flatten().any(|intent|intent.weights.keys().any(|symbol|!request.data_requirements.symbols.contains(symbol))) {
        return unsupported("cash target contains unknown instrument");
    }
    Ok(result)
}

fn is_static_initial_hold(request: &EngineRequestV2) -> bool {
    let plan = &request.strategy.decision_plan;
    plan.rebalance == json!({"trigger":{"op":"calendar.first_session"}})
        && plan.computed_fields.is_empty() && plan.signals == json!({}) && plan.selection == json!({})
        && request.simulation.fill_model["actions"][0]["signal"] == "rebalance"
}

pub(in crate::engine_runtime) fn validate_cash_reset_timer(
    request: &EngineRequestV2, inspect_domain: bool,
) -> Result<(), EngineRuntimeError> {
    let fill = &request.simulation.fill_model;
    let plan = &request.strategy.decision_plan;
    let Some(actions) = fill["actions"].as_array() else {
        return unsupported("cash reset timer requires explicit actions");
    };
    if request.simulation.cash_quantity_capability.as_ref().is_none_or(|c| {
        c["schema_version"] != "cash_quantity_execution.v4"
            || c["execution_timing"]["reference_policy"] != "previous_completed_close"
    }) || !request.data_requirements.bar_time.streams.iter().any(|stream| {
            stream.stream_id == request.strategy.stream_binding.execution_stream_id
                && stream.stream_id == request.strategy.stream_binding.decision_stream_id
                && stream.bar_spec.unit == crate::engine_request::ContractBarUnitV1::Day
                && stream.bar_spec.step == 1
        })
        || request.simulation.risk["requires_previous_source_session_proof"] != true
        || plan.signals.get("exit").is_some() || plan.allocation["method"] != "fixed_weights"
        || plan.rebalance != json!({"trigger":{"op":"calendar.first_session"}})
        || actions.len() != 3 || actions[0]["offset_bars"] != 0 || actions[1]["offset_bars"] != 0
        || actions.iter().zip(["rebalance", "entry", "entry"]).any(|(action, name)| {
            action["signal"] != name || action["price"] != "open" || action["action"] != "set_target_weights"
        })
    {
        return unsupported("cash reset timer requires daily open targets with sealed prior-source-session evidence");
    }
    let spec = super::super::super::calendar_execution::reset_timer_contract(request, inspect_domain)?;
    let field = plan.computed_fields.iter().find(|field| field["name"] == spec.signal_field)
        .ok_or_else(|| error("cash reset-timer decision field must be materialized"))?;
    let feature = field["evaluation_domain"]["feature_id"].as_str()
        .ok_or_else(|| error("cash reset-timer decision field requires an external reference domain"))?;
    if request.data_requirements.external_features.iter().all(|reference| {
        reference.feature_id != feature || reference.alignment.policy_version != crate::engine_request::ExternalFeatureAlignmentPolicyV1::AsofAvailableV1
    }) {
        return unsupported("cash reset-timer requires sealed as-of reference mapping");
    }
    for action in actions {
        let target = weights(&action["weights"], false)?;
        if target.keys().ne(request.data_requirements.symbols.iter().collect::<std::collections::BTreeSet<_>>()) {
            return unsupported("cash reset-timer weights must cover the complete universe");
        }
        let numeric = fixed_weights(action, &request.data_requirements.symbols)?;
        let gross = numeric.values().sum::<f64>();
        let risk = &request.simulation.risk;
        if risk["max_gross_exposure"].as_f64().is_none_or(|limit| gross > limit)
            || risk["max_positions"].as_u64().is_none_or(|limit| {
                numeric.values().filter(|weight| **weight > 0.0).count() as u64 > limit
            })
        {
            return unsupported("cash reset-timer target exceeds account risk limits");
        }
    }
    Ok(())
}

fn prepare_cash_reset_timer(
    request: &EngineRequestV2, bundle: &RuntimeMarketDataBundle, labels: &[String],
    has_opening_reference: bool,
) -> Result<Vec<Vec<CashSessionIntent>>, EngineRuntimeError> {
    validate_cash_reset_timer(request, false)?;
    let spec = super::super::super::calendar_execution::reset_timer_spec(request)?;
    let table = read_bundle_table(bundle, &spec.signal_field)?;
    let dates = bundle_time_strings(bundle, &table)?;
    let table_labels = super::super::super::rank_signal_execution::official_session_labels(bundle, &table, &dates)?;
    let table_kind = bundle.tables.get(&spec.signal_field).ok_or_else(|| error("timer table missing"))?.kind;
    let series = table_reference_numeric_column(&table, &spec.signal_field, table_kind)?;
    let indexed: BTreeMap<_, _> = table_labels.iter().map(String::as_str).zip(series).collect();
    let values = labels.iter().map(|date| indexed.get(date.as_str()).copied()
        .ok_or_else(|| error("timer decision session missing from sealed table"))
    ).collect::<Result<Vec<_>, _>>()?;
    let candidate = super::super::super::calendar_execution::reset_timer_candidate(
        request, Some(&values), labels, request.strategy.strategy_id.clone(), spec.hold_bars,
    )?;
    let actions = &request.simulation.fill_model["actions"];
    let baseline = weights(&actions[0]["weights"], false)?;
    let event = weights(&actions[1]["weights"], false)?;
    let restore = weights(&actions[2]["weights"], false)?;
    let mut pending = None;
    let mut result = vec![Vec::new(); labels.len()];
    let first_trade = usize::from(!has_opening_reference);
    if first_trade >= labels.len() {
        return unsupported("cash reset-timer has no eligible opening reference");
    }
    for (row, entered) in candidate.entry_signal.into_iter().enumerate() {
        let expires = crate::signal_timeline::advance_reset_timer(&mut pending, row, entered, spec.hold_bars);
        if row < first_trade {
            if entered { return unsupported("cash reset-timer signal has no completed sizing reference"); }
            continue;
        }
        let reference_proof = if entered {
            let evidence = bundle.preopen_reference_action_evidence(request, &labels[row]).map_err(error)?;
            let [reference] = evidence.as_slice() else {
                return unsupported("cash reset-timer requires one causal pre-open reference");
            };
            Some(reference.clone())
        } else {
            None
        };
        if expires {
            result[row].push(cash_intent(Phase::Open, true, restore.clone(), "reset_timer_restore", json!({})));
        } else if let Some(reference) = reference_proof {
            result[row].push(cash_intent(Phase::Open, true, event.clone(), "reset_timer_entry", json!({"preopen_reference": reference})));
        } else if row == first_trade {
            result[row].push(cash_intent(Phase::Open, true, baseline.clone(), "reset_timer_baseline", json!({})));
        }
    }
    Ok(result)
}

// A computed float can have a decimal denominator beyond the matcher's
// i64 range. Keep every exactly representable target. Only sub-precision
// residuals require conversion to a bounded decimal grid.
fn rank_weight(weight: f64) -> Value {
    let exact = json!(weight);
    if crate::cash_execution_matcher::ExactWeight::from_json(&exact).is_ok() {
        exact
    } else {
        json!((weight * 1e15).trunc() / 1e15)
    }
}

struct DailyFields {
    labels: Vec<String>,
    fields: BTreeMap<String, crate::computed_fields::StoredField>,
    clocks: BTreeMap<String, Vec<Option<i64>>>,
}

fn daily_fields(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
) -> Result<DailyFields, EngineRuntimeError> {
    let frame = read_bundle_table(bundle, "close")?;
    let dates = bundle_time_strings(bundle, &frame)?;
    let timeline = read_bundle_table(bundle, &bundle.execution_stream.timeline_table)?;
    let labels = super::super::super::rank_signal_execution::official_session_labels(bundle, &frame, &dates)?;
    let width = bundle.symbols.len();
    let prices = super::super::super::rank_signal_execution::rank_history_prices(request, bundle, &frame)?;
    let close: Vec<f64> = (0..labels.len()).flat_map(|row| prices.iter().map(move |col| col[row])).collect();
    let specs = feature_specs(request)?;
    let calendars = crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements).map_err(error)?;
    let market = super::super::super::rank_signal_execution::rank_market_fields(request, bundle, &frame)?;
    let fields = crate::daily_rank::compute_feature_fields_with_dates_calendars_and_market_fields(
        &close, &market, &labels, labels.len(), width, &specs, Some(&calendars),
    ).map_err(error)?;
    let mut clocks = crate::computed_fields::availability::decision_clocks(
        &timeline, &bundle.symbols, &labels, &specs, &fields, &calendars,
    ).map_err(error)?;
    let plan = &request.strategy.decision_plan;
    if let Some(panel)=&request.data_requirements.panel_pit {
        let times=super::super::super::rank_signal_execution::panel_cutoffs(bundle,&labels)?;
        let cutoffs:Vec<_>=times.into_iter().flat_map(|t|std::iter::repeat_n(Some(t),width)).collect();
        for key in panel.fields.keys().map(String::as_str).chain(["pit_active"]) {
            clocks.insert(key.into(),cutoffs.clone());
        }
    }
    if crate::cross_sectional::active(plan) {
        for name in market.keys() {
            if bundle.tables.get(name).is_none_or(|t| t.kind == RuntimeMarketDataTableKind::Ordinary) { continue; }
            let table = read_bundle_table(bundle, name)?;
            let column = table.column("available_timestamp").map_err(error)?.str().map_err(error)?;
            let mut available = Vec::with_capacity(width * labels.len());
            for row in 0..labels.len() {
                let clock = column.get(row).map(parse_utc_nanos).transpose().map_err(error)?;
                available.extend(std::iter::repeat_n(clock, width));
            }
            clocks.insert(name.clone(), available);
        }
        clocks = crate::computed_fields::availability::derived_clocks(clocks, &labels, &specs,
            &fields, width, Some(&calendars)).map_err(error)?;
    }
    Ok(DailyFields { labels, fields, clocks })
}

fn portfolio_signals(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
    sessions: &[String],
) -> Result<Vec<Vec<CashSessionIntent>>, EngineRuntimeError> {
    use crate::daily_rank::{evaluate_condition_at, ConditionTruth};
    let DailyFields { labels, fields, clocks } = daily_fields(request, bundle)?;
    let plan = &request.strategy.decision_plan;
    let symbol = plan.allocation["symbol"].as_str().ok_or_else(|| error("missing signal instrument"))?;
    let width = bundle.symbols.len();
    let col = bundle.symbols.iter().position(|s| s == symbol)
        .ok_or_else(|| error("unknown signal instrument"))?;
    let entry = cash_signal::portfolio_rule(request, "entry").map_err(error)?;
    let exit = cash_signal::portfolio_rule(request, "exit").map_err(error)?;
    let mut keys = BTreeSet::new();
    for key in ["entry", "exit"] {
        collect_condition_field_names(&plan.signals[key], &mut keys);
    }
    let mut result = vec![Vec::new(); sessions.len()];
    // A history row can seed a rolling field but cannot submit a trade.
    for (i, pair) in sessions.windows(2).enumerate() {
        let row = labels.binary_search(&pair[0]).map_err(|_| error("signal session missing"))?;
        if labels.get(row + 1) != Some(&pair[1]) {
            return Err(error("next-open signal requires adjacent execution sessions"));
        }
        if i == 0 {
            dependency_readiness::admit_signal_at(request, &fields, row, width, col)?;
        }
        let test = |rule| evaluate_condition_at(rule, &fields, row, width, col)
            .map(|truth| truth == ConditionTruth::True).map_err(error);
        let (reason, weight) = match (test(&entry)?, test(&exit)?) {
            (false, false) => continue,
            (true, true) => return unsupported("simultaneous portfolio entry and exit"),
            (true, false) => ("entry", plan.allocation["target_weight"].clone()),
            (false, true) => ("exit", json!(0)),
        };
        let index = row * width + col;
        let mut inputs = BTreeMap::new();
        let mut available = i64::MIN;
        for key in &keys {
            let value = fields.get(key).ok_or_else(|| error("unknown signal field"))?[index];
            if value.is_finite() {
                let ready = clocks.get(key).and_then(|times| times[index])
                    .ok_or_else(|| error(format!("missing signal clock: {key}")))?;
                available = available.max(ready);
            }
            inputs.insert(key, value);
        }
        let weights = bundle.symbols.iter().map(|s| {
            (s.clone(), if s == symbol { weight.clone() } else { json!(0) })
        }).collect();
        let selection = json!({"decision_session":pair[0], "decision_available_ns":available,
            "symbol":symbol, "inputs":inputs});
        result[i + 1].push(cash_intent(Phase::Open, true, weights, reason, selection));
    }
    Ok(result)
}

fn rank_decision_clocks(
    request: &EngineRequestV2,
    bundle: &RuntimeMarketDataBundle,
) -> Result<BTreeMap<String, i64>, EngineRuntimeError> {
    let DailyFields { labels, fields, clocks } = daily_fields(request, bundle)?;
    let width = bundle.symbols.len();
    let plan = &request.strategy.decision_plan;
    let selection = &plan.selection;
    let mut keys = std::collections::BTreeSet::from(["close".to_owned()]);
    if request.data_requirements.panel_pit.is_some() {
        keys.insert("pit_active".into());
    }
    let mut lags = std::collections::BTreeSet::new();
    for (path, field) in crate::cross_sectional::roots(plan) {
        let lag = if path.starts_with("allocation.market_cap") {
            plan.allocation["lag_sessions"].as_u64().unwrap_or(0) as usize
        } else { 0 };
        lags.insert((field.to_owned(), lag));
    }
    if let Some(rank) = selection.get("rank_by").and_then(Value::as_str) {
        keys.insert(rank.trim().to_ascii_lowercase());
    }
    if let Some(eligible) = selection.get("eligible") {
        super::super::super::rank_signal_execution::collect_condition_field_names(eligible, &mut keys);
    }
    lags.extend(keys.into_iter().map(|name| (name, 0)));
    let mut result = BTreeMap::new();
    for (row, label) in labels.iter().enumerate() {
        let mut available = None;
        let mut complete = true;
        for (key, lag) in &lags {
            let Some(source_row) = row.checked_sub(*lag) else { continue };
            let values = fields.get(key).ok_or_else(|| error("rank decision field missing"))?.as_slice();
            for index in source_row * width..(source_row + 1) * width {
                if values.get(index).is_some_and(|v| v.is_finite()) {
                    if let Some(ready) = clocks.get(key).and_then(|c| c.get(index)).copied().flatten() {
                        available = Some(available.map_or(ready, |previous: i64| previous.max(ready)));
                    } else {
                        complete = false;
                    }
                }
            }
        }
        if let (true, Some(ready)) = (complete, available) {
            result.insert(label.clone(), ready);
        }
    }
    Ok(result)
}

fn explicit_session_targets(
    request: &EngineRequestV2,
    labels: &[String],
) -> Result<Vec<Vec<CashSessionIntent>>, EngineRuntimeError> {
    let signals = &request.strategy.decision_plan.signals;
    let actions = request.simulation.fill_model["actions"]
        .as_array()
        .ok_or_else(|| error("explicit calendar actions missing"))?;
    if actions.len() != 2 || request.simulation.cash_quantity_capability.as_ref()
        .is_none_or(|capability| capability["schema_version"] != "cash_quantity_execution.v4")
        || request.workflow.run_scope != crate::engine_request::RunScopeId::Single
    {
        return unsupported("explicit calendar requires a single cash v4 run and two actions");
    }
    let mut result = vec![Vec::new(); labels.len()];
    for signal in ["entry", "exit"] {
        let dates = crate::calendar_schedule::explicit_event_dates(&signals[signal])
            .map_err(EngineRuntimeError::UnsupportedProfile)?;
        let action = actions.iter().find(|action| action["signal"] == signal)
            .filter(|action| action["offset_bars"].as_u64() == Some(0)
                && action["action"] == "set_target_weights")
            .ok_or_else(|| error("explicit calendar requires named offset-zero target actions"))?;
        let phase = match action["price"].as_str() {
            Some("open") => Phase::Open,
            Some("close") => Phase::Close,
            _ => return unsupported("explicit calendar action.price must be open or close"),
        };
        let target = weights(&action["weights"], false)?;
        if target.keys().any(|symbol| !request.data_requirements.symbols.contains(symbol)) {
            return unsupported("explicit calendar target contains unknown instrument");
        }
        for label in dates {
            match labels.binary_search_by(|session| session.as_str().cmp(label)) {
                Ok(index) => result[index].push(cash_intent(phase, phase == Phase::Open, target.clone(), signal, json!({}))),
                Err(index) if index == 0 && labels.first().is_some_and(|first| label < first.as_str()) => {}
                Err(index) if index == labels.len() && labels.last().is_some_and(|last| label > last.as_str()) => {}
                Err(_) => return unsupported("explicit target date is absent from the execution calendar"),
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_calendar_targets_use_separate_open_and_close_sessions() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
        )).unwrap();
        let mut request: EngineRequestV2 =
            serde_json::from_value(fixture["requests"][5].clone()).unwrap();
        request.workflow.run_scope = crate::engine_request::RunScopeId::Single;
        let symbol = request.data_requirements.symbols[0].clone();
        request.simulation.cash_quantity_capability =
            Some(json!({"schema_version": "cash_quantity_execution.v4"}));
        request.strategy.decision_plan.signals = json!({
            "entry": {"op":"calendar.event_date", "dates":["2022-11-09"]},
            "exit": {"op":"calendar.event_date", "dates":["2023-05-09"]}
        });
        request.simulation.fill_model["actions"] = json!([
            {"signal":"entry", "price":"open", "action":"set_target_weights", "offset_bars":0, "weights":{(symbol.clone()):1}},
            {"signal":"exit", "price":"close", "action":"set_target_weights", "offset_bars":0, "weights":{(symbol.clone()):0}}
        ]);
        let labels = ["2022-11-08", "2022-11-09", "2023-05-08", "2023-05-09"]
            .map(str::to_owned);
        assert_eq!(classify_runtime_route(&request).unwrap(), RuntimeRoute::CalendarOverlay);
        let targets = explicit_session_targets(&request, &labels).unwrap();
        assert!(targets[0].is_empty() && targets[2].is_empty());
        assert_eq!(targets[1][0].phase, Phase::Open);
        assert!(targets[1][0].schedule.previous_reference);
        assert_eq!(targets[1][0].weights[&symbol], json!(1));
        assert_eq!(targets[3][0].phase, Phase::Close);
        assert!(!targets[3][0].schedule.previous_reference);
        assert_eq!(targets[3][0].weights[&symbol], json!(0));
        for (entry, exit) in [("close", "close"), ("close", "open"), ("open", "open")] {
            request.simulation.fill_model["actions"][0]["price"] = json!(entry);
            request.simulation.fill_model["actions"][1]["price"] = json!(exit);
            assert_eq!(classify_runtime_route(&request).unwrap(), RuntimeRoute::CalendarOverlay);
            let targets = explicit_session_targets(&request, &labels).unwrap();
            assert_eq!(targets[1][0].schedule.previous_reference, entry == "open");
            assert_eq!(targets[3][0].schedule.previous_reference, exit == "open");
        }
        let truncated = explicit_session_targets(&request, &labels[..3]).unwrap();
        assert!(truncated[2].is_empty());

        request.strategy.decision_plan.signals["exit"]["dates"] = json!(["2023-05-07"]);
        assert!(explicit_session_targets(&request, &labels).is_err());
    }
}
