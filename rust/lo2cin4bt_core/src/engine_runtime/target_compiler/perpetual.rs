//! Strategy-only sparse targets. No account or financial result computation.
use super::*;
use serde_json::json;
use crate::cash_execution_matcher::ExactWeight;

use crate::unified_target_intent::{ExecutionPhase, UnifiedTargetIntent};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BarDecision {
    pub source_row: usize,
    pub execution_row: usize,
    pub decision_available_ns: Option<i64>,
    pub schedule_expiry: Option<usize>,
}
pub(crate) type PerpetualBarIntent = UnifiedTargetIntent<BarDecision, ExactWeight>;

fn bar_intent(
    phase: ExecutionPhase, source_row: usize, execution_row: usize,
    weight: ExactWeight, schedule_expiry: Option<usize>,
) -> PerpetualBarIntent {
    UnifiedTargetIntent {
        phase, weights: weight,
        schedule: BarDecision { source_row, execution_row, decision_available_ns: None, schedule_expiry },
    }
}

pub(crate) fn schedule_transitions(entry: &[bool], exit: Option<&[bool]>, hold: Option<usize>, first: usize, weight: ExactWeight) -> Result<Vec<PerpetualBarIntent>,EngineRuntimeError> {
    if first>entry.len() || exit.is_some_and(|x| x.len()!=entry.len()) || hold==Some(0) || (exit.is_some()==hold.is_some()) {return Err(invalid("invalid sparse signal/timer shape"));}
    let flat = ExactWeight { numerator: 0, denominator: 1 };
    let mut out=Vec::new();let mut pending=None;
    for row in first..entry.len() {
        // Original timer: previous signal entry, old expiry, then new signal reset.
        if row>first && entry[row-1] {
            out.push(bar_intent(ExecutionPhase::Open, row-1, row, weight.clone(), hold.and_then(|h|(row-1).checked_add(h))));
        }
        if let Some(exits)=exit {
            if row>first && exits[row-1] {out.push(bar_intent(ExecutionPhase::Open, row-1, row, flat.clone(), None));}
        } else {
            if let Some((expiry,parent))=pending {
                if expiry==row {out.push(bar_intent(ExecutionPhase::Close, parent, row, flat.clone(), None));pending=None;}
            }
            if entry[row] {pending=Some((row.checked_add(hold.unwrap()).ok_or_else(||invalid("expiry overflow"))?,row));}
        }
    }
    Ok(out)
}

pub(super) fn evaluate_bar_decisions(
    request: &EngineRequestV2,
    close: &[f64],
    market: &BTreeMap<String, Vec<f64>>,
    dates: &crate::computed_fields::DateView<'_>,
    first: usize,
) -> Result<(Vec<PerpetualBarIntent>, Option<usize>), EngineRuntimeError> {
    let route = validate_timeline_actions(request, None)?;
    if route == RuntimeRoute::FixedAllocation {
        let target=initial_hold_target(&request.strategy.decision_plan.allocation,&request.strategy.decision_plan.rebalance,&request.simulation.fill_model["actions"],&request.data_requirements.symbols,first,close.len())?;
        return Ok((vec![target], None));
    }
    if route == RuntimeRoute::PositionDecisionNextOpen {
        let series = super::position_decision::prepare_position_target_series_with_dates(
            request, close, market, dates, first,
        )?;
        let mut targets = Vec::new();
        for (row, target) in series.targets.into_iter().enumerate().skip(first) {
            if let Some(target) = target {
                targets.push(bar_intent(ExecutionPhase::Open, row, row + 1, target, None));
            }
        }
        return Ok((targets, series.first_ready_index));
    }
    let asset_calendars =
        crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements)
            .map_err(EngineRuntimeError::InvalidRequest)?;
    let prepared = crate::computed_fields::prepare_computed_fields_backed_with_calendars(
        close,
        market,
        dates,
        close.len(),
        1,
        &feature_specs(request)?,
        Some(&asset_calendars),
    )
    .map_err(|e| invalid(&e.to_string()))?;
    let signals=&request.strategy.decision_plan.signals;
    let mut entry_rule=condition_from_value(&signals["entry"]);
    if signals["entry"].get("value").is_some() {entry_rule.value=Some(resolved_f64(signals["entry"].get("value"),request)?);}
    let entry=evaluate_condition(&entry_rule,&prepared.fields,close.len(),1).map_err(|e|invalid(&e.to_string()))?;
    let targets = if signals.get("exit").is_some() {
        let exit=evaluate_condition(&condition_from_value(&signals["exit"]),&prepared.fields,close.len(),1).map_err(|e|invalid(&e.to_string()))?;
        let (entry,exit)=resolve_simultaneous_signal_policy(entry,exit,"reject")?;
        schedule_transitions(&entry, Some(&exit), None, first, signed_weight(request, &request.strategy.decision_plan.allocation["target_weight"])?)?
    } else {
        let spec = reset_timer_spec(request)?;
        let weight = spec.event_weights.get(&request.data_requirements.symbols[0])
            .ok_or_else(|| invalid("timer asset target missing"))?;
        schedule_transitions(&entry, None, Some(spec.hold_bars), first, signed_weight(request, &json!(weight))?)?
    };
    Ok((targets, None))
}

fn signed_weight(request: &EngineRequestV2, value: &Value) -> Result<ExactWeight, EngineRuntimeError> {
    let weight = ExactWeight::from_json(value).map_err(invalid)?;
    let risk = &request.simulation.risk;
    let as_exact = |v: &Value| ExactWeight::from_json(v).map_err(invalid);
    let gross = as_exact(&risk["max_gross_exposure"])?;
    let leverage = as_exact(&json!(request.simulation.account.leverage_limit))?;
    for limit in [gross, leverage] {
        if limit.numerator <= 0 || i128::from(weight.numerator).abs() * i128::from(limit.denominator)
            > i128::from(limit.numerator) * i128::from(weight.denominator) {
            return Err(invalid("target exceeds exposure or leverage contract"));
        }
    }
    match (risk["long_short"].as_str(), risk["allow_short"].as_bool()) {
        (Some("long_only"), Some(false)) if weight.numerator >= 0 => (),
        (Some("short_only"), Some(true)) if weight.numerator <= 0 => (),
        (Some("long_short"), Some(true)) => (),
        _ => return Err(invalid("target direction conflicts with risk contract")),
    }
    Ok(weight)
}

pub(crate) fn validate_timeline_actions(
    request: &EngineRequestV2,
    compiled: Option<RuntimeRoute>,
) -> Result<RuntimeRoute, EngineRuntimeError> {
    let fill=&request.simulation.fill_model;
    if fill.get("adjacent_bar_boundary").is_some_and(|value| !matches!(value.as_str(), Some("strict_gap" | "close_to_next_open_proxy"))) {
        return Err(invalid("unsupported adjacent_bar_boundary"));
    }
    if fill["execution_model"]!="perpetual_ioc_bar_timeline.v2" || fill["timing"]!="timeline" || fill["time_in_force"]!="ioc_market" {return Err(invalid("explicit v2 timeline required"));}
    if fill.get("position_policy").and_then(Value::as_object).is_none_or(|m|m.len()!=1 || !m.contains_key("on_entry_signal_while_holding")) {return Err(invalid("unknown holding policy field"));}
    let policy=fill.pointer("/position_policy/on_entry_signal_while_holding").and_then(Value::as_str);
    if request.data_requirements.symbols.len() != 1 {return Err(invalid("one instrument required"));}
    let route = match compiled {
        Some(route) => route,
        None => classify_route(request).map_err(|e| invalid(&format!("{e:?}")))?,
    };
    match route {
        RuntimeRoute::PositionDecisionNextOpen if policy==Some("ignore_new_signal") => {
            validate_position_decision_next_open_actions(request)?;
            for key in ["long_weight", "short_weight", "flat_weight"] {
                if let Some(value) = request.strategy.decision_plan.allocation.get(key) { signed_weight(request,value)?; }
            }
        },
        RuntimeRoute::FixedAllocation if policy==Some("ignore_new_signal") => {
            if !request.strategy.decision_plan.computed_fields.is_empty() || request.strategy.decision_plan.signals!=json!({}) || request.strategy.decision_plan.selection!=json!({}) {
                return Err(invalid("initial holding cannot depend on strategy signals"));
            }
            signed_weight(request, &request.strategy.decision_plan.allocation["weights"][&request.data_requirements.symbols[0]])?;
            initial_hold_target(&request.strategy.decision_plan.allocation,&request.strategy.decision_plan.rebalance,&fill["actions"],&request.data_requirements.symbols,0,2)?;
        },
        RuntimeRoute::SingleAssetSignal if policy==Some("ignore_new_signal") => {
            validate_next_open_signal_actions(request)?;
            let actions=fill["actions"].as_array().unwrap();
            if actions[0]["signal"]!="entry" || actions[0]["action"]!="enter" || actions[1]["signal"]!="exit" || actions[1]["action"]!="exit" || actions.iter().any(|a|a.as_object().is_none_or(|m|m.len()!=4)) {return Err(invalid("unsupported entry/exit actions"));}
            signed_weight(request, &request.strategy.decision_plan.allocation["target_weight"])?;
        },
        RuntimeRoute::ResetTimer if policy==Some("reset_timer") => {
            let actions = fill["actions"].as_array().ok_or_else(|| invalid("reset timer requires three target actions"))?;
            if actions.len() != 3 || actions[0]["offset_bars"] != 0
                || actions.iter().zip([("rebalance","open"),("entry","open"),("entry","close")])
                    .any(|(action,(signal,phase))| action.as_object().is_none_or(|o| o.len() != 5)
                        || action["signal"] != signal || action["price"] != phase
                        || action["action"] != "set_target_weights") {
                return Err(invalid("reset timer requires the baseline at open, next open entry and close restoration"));
            }
            let spec=super::calendar_execution::reset_timer_contract(request, true)?;let asset=&request.data_requirements.symbols[0];
            if spec.baseline_weights.len()!=1 || spec.event_weights.len()!=1 || spec.restore_weights.len()!=1 || spec.entry_offset_bars!=1 || spec.entry_phase!="open" || spec.restore_phase!="close" || spec.hold_bars==0 || spec.baseline_weights.get(asset)!=Some(&0.0) || spec.event_weights.get(asset).is_none_or(|v|*v==0.0) || spec.restore_weights.get(asset)!=Some(&0.0) {return Err(invalid("unsupported timer target/phase"));}
            signed_weight(request, &json!(spec.event_weights[asset]))?;
        },
        _ => return Err(invalid("unsupported v2 timeline route")),
    }
    Ok(route)
}

fn initial_hold_target(allocation:&Value,rebalance:&Value,actions:&Value,symbols:&[String],first:usize,len:usize)->Result<PerpetualBarIntent,EngineRuntimeError> {
    if first>=len || symbols.len()!=1 || rebalance!=&json!({"trigger":{"op":"calendar.first_session"}}) {
        return Err(invalid("initial holding requires first scored session and one instrument"));
    }
    let weights=&allocation["weights"];
    if allocation["method"]!="fixed_weights" || weights.as_object().is_none_or(|m|m.len()!=1 || !m.contains_key(&symbols[0]))
        || actions!=&json!([{"signal":"rebalance","action":"set_target_weights","offset_bars":0,"price":"open","weights":weights}]) {
        return Err(invalid("initial holding requires a unique static open target"));
    }
    // The static calendar decision is known at first, but sizing/capacity must
    // use an actually completed adjacent bar. Never read the first bar's future close.
    let eligible=first.max(1);
    if eligible>=len {return Err(invalid("initial holding has no eligible open with completed reference"));}
    Ok(bar_intent(ExecutionPhase::Open, first, eligible, ExactWeight::from_json(&weights[&symbols[0]]).map_err(invalid)?, None))
}

fn invalid(s:&str)->EngineRuntimeError {EngineRuntimeError::InvalidRequest(format!("perpetual sparse timeline: {s}"))}

#[cfg(test)]
mod tests {
 use super::*;
 #[test] fn initial_hold_only_first_score_open_no_expiry() {
  let allocation=json!({"method":"fixed_weights","weights":{"BTCUSDT":1}});
  let trigger=json!({"trigger":{"op":"calendar.first_session"}});
  let actions=json!([{"signal":"rebalance","action":"set_target_weights","offset_bars":0,"price":"open","weights":{"BTCUSDT":1}}]);
  let symbols=vec!["BTCUSDT".into()];
  let target=initial_hold_target(&allocation,&trigger,&actions,&symbols,7,20).unwrap();
  assert_eq!((target.schedule.source_row,target.schedule.execution_row,target.phase),(7,7,ExecutionPhase::Open));
  assert_eq!(target.weights,ExactWeight{numerator:1,denominator:1});
  assert!(target.schedule.schedule_expiry.is_none());
  assert!(initial_hold_target(&allocation,&json!({"trigger":{"op":"calendar.every_session"}}),&actions,&symbols,7,20).is_err());
  let cold=initial_hold_target(&allocation,&trigger,&actions,&symbols,0,20).unwrap();
  assert_eq!((cold.schedule.source_row,cold.schedule.execution_row),(0,1));
  assert!(initial_hold_target(&allocation,&trigger,&actions,&symbols,0,1).is_err());
  let mut wrong=actions;wrong[0]["price"]=json!("close");
  assert!(initial_hold_target(&allocation,&trigger,&wrong,&symbols,7,20).is_err());
 }
 #[test] fn r3_sparse_timer_original_expiry_order_composite() {
  let mut e=vec![false;24];e[0]=true;e[1]=true;e[21]=true;
  let h20=schedule_transitions(&e,None,Some(20),0,ExactWeight{numerator:1,denominator:1}).unwrap();
  assert!(!h20.iter().any(|x|x.phase==ExecutionPhase::Close && x.schedule.execution_row==20));
  assert!(h20.iter().any(|x|x.phase==ExecutionPhase::Close && x.schedule.execution_row==21 && x.schedule.source_row==1));
  assert!(h20.iter().any(|x|x.phase==ExecutionPhase::Open && x.schedule.execution_row==22));
  let h1=schedule_transitions(&[true,false,false],None,Some(1),0,ExactWeight{numerator:1,denominator:1}).unwrap();
  assert_eq!(h1.len(),2);assert_eq!((h1[0].schedule.execution_row,h1[0].phase),(1,ExecutionPhase::Open));assert_eq!((h1[1].schedule.execution_row,h1[1].phase),(1,ExecutionPhase::Close));
  let mut exit=vec![false;24];exit[5]=true;
  let cross=schedule_transitions(&e,Some(&exit),None,0,ExactWeight{numerator:1,denominator:1}).unwrap();assert!(cross.iter().any(|x|x.schedule.execution_row==6 && x.weights.numerator==0));
  assert!(schedule_transitions(&e,None,Some(0),0,ExactWeight{numerator:1,denominator:1}).is_err());
 }
}
