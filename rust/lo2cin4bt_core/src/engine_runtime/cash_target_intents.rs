//! Pure strategy targets. Account state and execution remain in the shared driver.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Open,
    Close,
}
#[derive(Clone, Debug)]
pub(super) struct TargetIntent {
    pub phase: Phase,
    pub previous_reference: bool,
    pub weights: BTreeMap<String, Value>,
    pub reason: String,
    pub selection: Value,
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
    labels: &[String], manifest: &MarketDataBundleV3,
) -> Result<Vec<Vec<TargetIntent>>, EngineRuntimeError> {
    let mut result = vec![Vec::new(); labels.len()];
    let signed=request.simulation.cash_quantity_capability.as_ref().is_some_and(|c|c["schema_version"]=="cash_quantity_execution.v5");
    match classify_runtime_route(request)? {
        RuntimeRoute::FixedAllocation => {
            let actions = request.simulation.fill_model["actions"]
                .as_array()
                .ok_or_else(|| {
                    EngineRuntimeError::InvalidAllocation("fixed target actions missing".into())
                })?;
            if actions.len() != 1
                || actions[0]["action"] != "set_target_weights"
                || actions[0]["price"] != "close"
            {
                return unsupported(
                    "fixed cash schedule requires original same-close target action",
                );
            }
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
            let flags = rebalance_flags(labels, trigger)?;
            for (index, flag) in flags.into_iter().enumerate() {
                if flag {
                    let Some(destination)=result.get_mut(index+offset) else {return unsupported("initial holding has no eligible close with completed reference");};
                    destination.push(TargetIntent {
                        phase: Phase::Close,
                        previous_reference: true,
                        weights: target.clone(),
                        reason: trigger.into(),
                        selection: json!({}),
                    });
                }
            }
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
                result[index].push(TargetIntent{phase:Phase::Open,previous_reference:true,weights:BTreeMap::from([(symbol.clone(),request.strategy.decision_plan.allocation[key].clone())]),reason:"reference_same_session_direction".into(),selection:selection.clone()});
                // Pre-scheduled same official session close, including explicit flat.
                result[index].push(TargetIntent{phase:Phase::Close,previous_reference:false,weights:BTreeMap::from([(symbol.clone(),json!(0))]),reason:"reference_same_session_close_flatten".into(),selection});
            }
        }
        RuntimeRoute::DailyRank => {
            let evaluation =
                super::super::super::rank_signal_execution::daily_rank_evaluation_data(
                    &[request.clone()],
                    &[bundle],
                )?;
            let candidate = &evaluation.candidates[0];
            if !signed && (candidate.short_bottom_n != 0
                || candidate.short_gross_exposure != 0.0
                || candidate.execute_next_open)
            {
                return unsupported(
                    "cash rank targets require long-only completed-close decisions",
                );
            }
            let selection_input=crate::selection::RankSelectionInput {
                    rows: evaluation.dates.len(),
                    cols: evaluation.bundle.symbols.len(),
                    eligible: candidate.eligible.clone(),
                    score: candidate.score.clone(),
                    ascending: candidate.ascending,
                    top_n: candidate.top_n,
                    short_bottom_n: candidate.short_bottom_n,
                    long_gross_exposure: candidate.long_gross_exposure,
                    short_gross_exposure: candidate.short_gross_exposure,
                    position_limit: candidate.position_limit,
                };
            let flags=if candidate.target_change { Some(crate::daily_rank::target_change_flags(selection_input.clone()).map_err(|error|EngineRuntimeError::InvalidAllocation(error.to_string()))?) } else {None};
            let selected=crate::selection::run_rank_selection(selection_input).map_err(|error|EngineRuntimeError::InvalidAllocation(error.to_string()))?;
            let columns = evaluation.bundle.symbols.len();
            for (index, label) in labels.iter().enumerate() {
                let decision_label=if candidate.execute_next_open {
                    let current=evaluation.dates.iter().position(|d|d.get(..10)==Some(label.as_str())).ok_or_else(||EngineRuntimeError::InvalidBundle("rank financial session missing".into()))?;
                    if current==0 {continue;}
                    &evaluation.dates[current-1][..10]
                }else{label.as_str()};
                let row = evaluation
                    .dates
                    .iter()
                    .position(|date| date.get(..10) == Some(decision_label))
                    .ok_or_else(|| {
                        EngineRuntimeError::InvalidBundle("rank financial session missing".into())
                    })?;
                if flags.as_ref().is_some_and(|flags|!flags[row]) || (!candidate.target_change && !candidate.rebalance.is_empty() && !candidate.rebalance[row]) {
                    continue;
                }
                let target = evaluation
                    .bundle
                    .symbols
                    .iter()
                    .enumerate()
                    .map(|(column, symbol)| {
                        (
                            symbol.clone(),
                            json!(selected.target_weights[row * columns + column]),
                        )
                    })
                    .collect();
                result[index].push(TargetIntent { phase: if candidate.execute_next_open {Phase::Open}else{Phase::Close}, previous_reference: candidate.execute_next_open, weights: target,
                    reason: "rank_completed_close".into(), selection: json!({"decision_session":decision_label,"ranked_indices":selected.ranked_indices[row],"selected_indices":selected.selected_indices[row]}) });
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
                    result[index].push(TargetIntent {
                        phase,
                        previous_reference: phase == Phase::Open,
                        weights: if action["action"]=="flatten" {request.data_requirements.symbols.iter().map(|s|(s.clone(),json!(0))).collect()} else {weights(&action["weights"],signed)?},
                        reason: signal.into(),
                        selection: json!({}),
                    });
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

fn explicit_session_targets(
    request: &EngineRequestV2,
    labels: &[String],
) -> Result<Vec<Vec<TargetIntent>>, EngineRuntimeError> {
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
    for (signal, phase, price) in [("entry", Phase::Open, "open"), ("exit", Phase::Close, "close")] {
        let condition = &signals[signal];
        if condition.get("path").is_some()
            || !matches!(condition.get("adjustment_policy").and_then(Value::as_str), None | Some("skip"))
        {
            return unsupported("explicit calendar requires pre-resolved inline session dates");
        }
        let dates = condition["dates"]
            .as_array()
            .filter(|dates| !dates.is_empty())
            .ok_or_else(|| error("explicit calendar dates missing"))?;
        let action = actions.iter().find(|action| action["signal"] == signal)
            .filter(|action| action["offset_bars"].as_u64() == Some(0)
                && action["price"] == price && action["action"] == "set_target_weights")
            .ok_or_else(|| error("explicit calendar requires named offset-zero target actions"))?;
        let target = weights(&action["weights"], false)?;
        if target.keys().any(|symbol| !request.data_requirements.symbols.contains(symbol)) {
            return unsupported("explicit calendar target contains unknown instrument");
        }
        let mut seen = std::collections::BTreeSet::new();
        for date in dates {
            let label = date.as_str().ok_or_else(|| error("invalid explicit session label"))?;
            let parsed = chrono::NaiveDate::parse_from_str(label, "%Y-%m-%d")
                .map_err(|_| error("invalid explicit session label"))?;
            if parsed.to_string() != label || !seen.insert(label) {
                return unsupported("explicit session labels must be canonical and unique");
            }
            match labels.binary_search_by(|session| session.as_str().cmp(label)) {
                Ok(index) => result[index].push(TargetIntent {
                    phase,
                    previous_reference: phase == Phase::Open,
                    weights: target.clone(),
                    reason: signal.into(),
                    selection: json!({}),
                }),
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
            "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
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
        assert!(targets[1][0].previous_reference);
        assert_eq!(targets[1][0].weights[&symbol], json!(1));
        assert_eq!(targets[3][0].phase, Phase::Close);
        assert!(!targets[3][0].previous_reference);
        assert_eq!(targets[3][0].weights[&symbol], json!(0));
        let truncated = explicit_session_targets(&request, &labels[..3]).unwrap();
        assert!(truncated[2].is_empty());

        request.strategy.decision_plan.signals["exit"]["dates"] = json!(["2023-05-07"]);
        assert!(explicit_session_targets(&request, &labels).is_err());
    }
}
