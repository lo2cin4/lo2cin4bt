//! Strategy-only sparse targets. No account or financial result computation.
use super::*;
use crate::cash_execution_matcher::ExactWeight;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all="snake_case")]
pub(crate) enum ExecutionPhase { Open, Close }
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SparseTarget {
    pub source_row: usize,
    pub execution_row: usize,
    pub phase: ExecutionPhase,
    pub target: ExactWeight,
    pub expiry_parent: Option<usize>,
    pub schedule_expiry: Option<usize>,
}

pub(crate) fn sparse_targets(entry: &[bool], exit: Option<&[bool]>, hold: Option<usize>, first: usize) -> Result<Vec<SparseTarget>,EngineRuntimeError> {
    if first>entry.len() || exit.is_some_and(|x| x.len()!=entry.len()) || hold==Some(0) || (exit.is_some()==hold.is_some()) {return Err(invalid("invalid sparse signal/timer shape"));}
    let mut out=Vec::new();let mut pending=None;
    for row in first..entry.len() {
        // Original timer: previous signal entry, old expiry, then new signal reset.
        if row>first && entry[row-1] {
            out.push(SparseTarget {source_row:row-1,execution_row:row,phase:ExecutionPhase::Open,target:ExactWeight{numerator:1,denominator:1},expiry_parent:None,schedule_expiry:hold.and_then(|h|(row-1).checked_add(h))});
        }
        if let Some(exits)=exit {
            if row>first && exits[row-1] {out.push(SparseTarget {source_row:row-1,execution_row:row,phase:ExecutionPhase::Open,target:ExactWeight{numerator:0,denominator:1},expiry_parent:None,schedule_expiry:hold.and_then(|h|(row-1).checked_add(h))});}
        } else {
            if let Some((expiry,parent))=pending {
                if expiry==row {out.push(SparseTarget {source_row:parent,execution_row:row,phase:ExecutionPhase::Close,target:ExactWeight{numerator:0,denominator:1},expiry_parent:Some(parent),schedule_expiry:None});pending=None;}
            }
            if entry[row] {pending=Some((row.checked_add(hold.unwrap()).ok_or_else(||invalid("expiry overflow"))?,row));}
        }
    }
    Ok(out)
}

pub(crate) fn prepare_sparse_targets(request:&EngineRequestV2,close:&[f64],market:&BTreeMap<String,Vec<f64>>,first:usize)->Result<Vec<SparseTarget>,EngineRuntimeError> {
    validate_timeline_actions(request)?;
    let prepared=prepare_computed_fields(close,market,&[],close.len(),1,&feature_specs(request)?).map_err(|e|invalid(&e.to_string()))?;
    let signals=&request.strategy.decision_plan.signals;
    let mut entry_rule=condition_from_value(&signals["entry"]);
    if signals["entry"].get("value").is_some() {entry_rule.value=Some(resolved_f64(signals["entry"].get("value"),request)?);}
    let entry=evaluate_condition(&entry_rule,&prepared.fields,close.len(),1).map_err(|e|invalid(&e.to_string()))?;
    if signals.get("exit").is_some() {
        let exit=evaluate_condition(&condition_from_value(&signals["exit"]),&prepared.fields,close.len(),1).map_err(|e|invalid(&e.to_string()))?;
        let (entry,exit)=resolve_simultaneous_signal_policy(entry,exit,"reject")?;
        sparse_targets(&entry,Some(&exit),None,first)
    } else {let spec=reset_timer_spec(request)?;sparse_targets(&entry,None,Some(spec.hold_bars),first)}
}

pub(crate) fn validate_timeline_actions(request:&EngineRequestV2)->Result<(),EngineRuntimeError> {
    let fill=&request.simulation.fill_model;
    if fill["execution_model"]!="perpetual_ioc_bar_timeline.v2" || fill["timing"]!="timeline" || fill["time_in_force"]!="ioc_market" {return Err(invalid("explicit v2 timeline required"));}
    if fill.get("position_policy").and_then(Value::as_object).is_none_or(|m|m.len()!=1 || !m.contains_key("on_entry_signal_while_holding")) {return Err(invalid("unknown holding policy field"));}
    let policy=fill.pointer("/position_policy/on_entry_signal_while_holding").and_then(Value::as_str);
    match classify_route(request).map_err(|e|invalid(&format!("{e:?}")))? {
        RuntimeRoute::SingleAssetSignal if policy==Some("ignore_new_signal") => {
            validate_next_open_signal_actions(request)?;
            let actions=fill["actions"].as_array().unwrap();
            if actions[0]["signal"]!="entry" || actions[0]["action"]!="enter" || actions[1]["signal"]!="exit" || actions[1]["action"]!="exit" || actions.iter().any(|a|a.as_object().is_none_or(|m|m.len()!=4)) || request.strategy.decision_plan.allocation["target_weight"]!=1.0 {return Err(invalid("unsupported long-only entry/exit target"));}
        },
        RuntimeRoute::ResetTimer if policy==Some("reset_timer") => {
            let spec=reset_timer_spec(request)?;let asset=&request.data_requirements.symbols[0];
            if spec.baseline_weights.len()!=1 || spec.event_weights.len()!=1 || spec.restore_weights.len()!=1 || spec.entry_offset_bars!=1 || spec.entry_phase!="open" || spec.restore_phase!="close" || spec.hold_bars==0 || spec.baseline_weights.get(asset)!=Some(&0.0) || spec.event_weights.get(asset)!=Some(&1.0) || spec.restore_weights.get(asset)!=Some(&0.0) {return Err(invalid("unsupported timer target/phase"));}
        },
        _ => return Err(invalid("unsupported v2 timeline route")),
    }
    if request.data_requirements.symbols.len()!=1 || request.simulation.risk["allow_short"]!=false || request.simulation.risk["long_short"]!="long_only" {return Err(invalid("v2 requires single long-only target"));}
    Ok(())
}
fn invalid(s:&str)->EngineRuntimeError {EngineRuntimeError::InvalidRequest(format!("perpetual sparse timeline: {s}"))}

#[cfg(test)]
mod tests {
 use super::*;
 #[test] fn r3_sparse_timer_original_expiry_order_composite() {
  let mut e=vec![false;24];e[0]=true;e[1]=true;e[21]=true;
  let h20=sparse_targets(&e,None,Some(20),0).unwrap();
  assert!(!h20.iter().any(|x|x.phase==ExecutionPhase::Close && x.execution_row==20));
  assert!(h20.iter().any(|x|x.phase==ExecutionPhase::Close && x.execution_row==21 && x.expiry_parent==Some(1)));
  assert!(h20.iter().any(|x|x.phase==ExecutionPhase::Open && x.execution_row==22));
  let h1=sparse_targets(&[true,false,false],None,Some(1),0).unwrap();
  assert_eq!(h1.len(),2);assert_eq!((h1[0].execution_row,h1[0].phase),(1,ExecutionPhase::Open));assert_eq!((h1[1].execution_row,h1[1].phase),(1,ExecutionPhase::Close));
  let mut exit=vec![false;24];exit[5]=true;
  let cross=sparse_targets(&e,Some(&exit),None,0).unwrap();assert!(cross.iter().any(|x|x.execution_row==6 && x.target.numerator==0));
  assert!(sparse_targets(&e,None,Some(0),0).is_err());
 }
}
