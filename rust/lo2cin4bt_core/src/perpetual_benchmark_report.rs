//! Pure, bounded comparison of caller-verified native accounts. No IO/execution.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use crate::perpetual_equity_report::{ValuationRow, MAX_VALUATIONS, MAX_DISPLAY_POINTS};

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Account {
    pub candidate_id: String,
    pub request_hash: String,
    pub result_hash: String,
    pub source_bundle_id: String,
    pub source_content_hash: String,
    pub terms: Value,
    pub window: Value,
    pub performance: Value,
    pub valuations: Vec<ValuationRow>,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PairInput { pub run_id: String, pub relation_hash: String, pub primary: Account, pub benchmark: Account,
    #[serde(default)] pub source_contract: Option<SourceContract> }
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceIdentity { pub source_bundle_id: String, pub source_content_hash: String }
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceContract { pub schema_version: String, pub primary: SourceIdentity, pub benchmark: SourceIdentity }

pub fn project(input: PairInput) -> Result<Value,String> {
    let p=&input.primary; let b=&input.benchmark;
    if p.candidate_id==b.candidate_id || p.request_hash==b.request_hash {return Err("independent_account_identity_required".into());}
    if let Some(contract)=&input.source_contract {
        if contract.schema_version!="independently_sealed_accounts.v1"
            || contract.primary.source_bundle_id!=p.source_bundle_id || contract.primary.source_content_hash!=p.source_content_hash
            || contract.benchmark.source_bundle_id!=b.source_bundle_id || contract.benchmark.source_content_hash!=b.source_content_hash {
            return Err("paired_source_contract_mismatch".into());
        }
    } else if p.source_bundle_id!=b.source_bundle_id || p.source_content_hash!=b.source_content_hash {return Err("paired_source_mismatch".into());}
    if p.terms!=b.terms || p.window!=b.window {return Err("paired_financial_terms_or_window_mismatch".into());}
    let n=p.valuations.len();
    if n>MAX_VALUATIONS || b.valuations.len()!=n {return Err("paired_valuation_count_or_budget_mismatch".into());}
    let mut prior=None;
    let mut equities=Vec::with_capacity(n);
    for (i,(x,y)) in p.valuations.iter().zip(&b.valuations).enumerate() {
        if x.observation_time_ns!=y.observation_time_ns || x.session_label!=y.session_label || x.opening_equity_anchor!=y.opening_equity_anchor {return Err("paired_timestamp_or_anchor_mismatch".into());}
        let t=x.observation_time_ns.parse::<i64>().map_err(|_|"invalid_time")?;
        // Opening cash anchor can share the first observation's timestamp.
        if prior.is_some_and(|v|t<v) || x.opening_equity_anchor!=(i==0) {return Err("valuation_order_or_anchor_invalid".into());}
        prior=Some(t);
        let a=x.equity_atoms.parse::<i64>().map_err(|_|"invalid_equity")?;
        let c=y.equity_atoms.parse::<i64>().map_err(|_|"invalid_equity")?;
        equities.push((a,c));
    }
    let returns=n.saturating_sub(1);
    let reason=if equities.iter().any(|(a,c)|*a<=0 || *c<=0) {Some("non_positive_equity")} else if returns<2 {Some("fewer_than_two_returns")} else {None};
    let mut active=Vec::new();
    if reason.is_none() { for w in equities.windows(2) {active.push((i128::from(w[1].0)-i128::from(w[0].0)) as f64/w[0].0 as f64-(i128::from(w[1].1)-i128::from(w[0].1)) as f64/w[0].1 as f64);} }
    let (mut ir,mut mean,mut std)=(None,None,None);
    let mut ir_reason=reason;
    if !active.is_empty() {
        let m=active.iter().sum::<f64>()/active.len() as f64;
        let s=(active.iter().map(|x|(x-m).powi(2)).sum::<f64>()/(active.len()-1) as f64).sqrt();
        mean=Some(m);std=Some(s);
        let roundoff=8.*f64::EPSILON*active.iter().map(|x|x.abs()).fold(0.,f64::max);
        if s<=roundoff {ir_reason=Some("zero_active_return_dispersion");} else {ir=Some(m/s);}
    }
    let names=[("total_return","Total_return"),("cagr","Annualized_return (CAGR)"),("sharpe","Sharpe"),("calmar","Calmar")];
    let mut metrics=serde_json::Map::new();
    for (name,key) in names { let value=b.performance.get(key).cloned().unwrap_or(Value::Null);metrics.insert(name.into(),json!({"value":value,"reason":if value.is_null(){Some("native_metric_unavailable")}else{None}})); }
    let diff=|key:&str| p.performance.get(key).and_then(Value::as_f64).zip(b.performance.get(key).and_then(Value::as_f64)).map(|(a,c)|a-c);
    let stride=n.saturating_sub(1).div_ceil(MAX_DISPLAY_POINTS-1).max(1);
    let mut points=Vec::new();
    if reason!=Some("non_positive_equity") && n>0 {for i in 0..n {if i%stride==0 || i==n-1 {points.push(json!({"row_index":i,"observation_time_ns":p.valuations[i].observation_time_ns,"session_label":p.valuations[i].session_label,"primary_equity_atoms":p.valuations[i].equity_atoms,"benchmark_equity_atoms":b.valuations[i].equity_atoms}));}}}
    Ok(json!({"schema_version":"perpetual_benchmark_report.v1","run_id":input.run_id,"candidate_id":p.candidate_id,"benchmark_candidate_id":b.candidate_id,"relation_hash":input.relation_hash,"primary_request_hash":p.request_hash,"benchmark_request_hash":b.request_hash,"primary_result_hash":p.result_hash,"benchmark_result_hash":b.result_hash,"source_bundle_id":p.source_bundle_id,"source_content_hash":p.source_content_hash,"available":true,"reason":null,"benchmark_kind":"tradable_buy_and_hold_account","benchmark_source_bundle_id":b.source_bundle_id,"benchmark_source_content_hash":b.source_content_hash,"source_contract":input.source_contract,"benchmark_metrics":metrics,"excess":{"total_return":diff("Total_return"),"cagr":diff("Annualized_return (CAGR)"),"unit":"fraction_difference","percentage_point_display_multiplier":100,"reason":if diff("Total_return").is_none()||diff("Annualized_return (CAGR)").is_none(){Some("native_metric_unavailable")}else{None}},"information_ratio":{"value":ir,"reason":ir_reason,"active_return_mean":mean,"active_return_sample_std":std,"return_count":returns,"frequency":"per_valuation_observation","annualized":false,"formula":"mean((P_t/P_prev-1)-(B_t/B_prev-1))/sample_std(active_returns;ddof=1)"},"valuation_count":n,"display_points":points,"display_points_omitted_count":n.saturating_sub(points.len()),"market_price_reference_is_tradable":false}))
}

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) fn fixture()->PairInput {
        let make=|id:&str,values:&[i64]|Account{candidate_id:id.into(),request_hash:id.into(),result_hash:id.into(),source_bundle_id:"sealed".into(),source_content_hash:"hash".into(),terms:json!({"fee":10}),window:json!({"start":"2025-01-01"}),performance:json!({"Total_return":0.32,"Annualized_return (CAGR)":0.1,"Sharpe":1.,"Calmar":2.}),valuations:values.iter().enumerate().map(|(i,x)|ValuationRow{observation_time_ns:i.to_string(),session_label:i.to_string(),opening_equity_anchor:i==0,equity_atoms:x.to_string()}).collect()};
        PairInput{source_contract:None,run_id:"run".into(),relation_hash:"relation".into(),primary:make("p",&[100,110,132]),benchmark:make("b",&[100,100,110])}
    }
    #[test] fn hand_oracle(){let r=project(fixture()).unwrap();assert!((r["information_ratio"]["active_return_mean"].as_f64().unwrap()-0.1).abs()<1e-12);assert_eq!(r["information_ratio"]["value"],Value::Null);assert_eq!(r["information_ratio"]["reason"],"zero_active_return_dispersion");}
    #[test] fn oracle_nonzero(){let mut f=fixture();f.primary.valuations[2].equity_atoms="121".into();let r=project(f).unwrap();assert!((r["information_ratio"]["value"].as_f64().unwrap()-1./2_f64.sqrt()).abs()<1e-12);}
    #[test] fn mismatches(){let f=fixture();let mut x=f.clone();x.benchmark.source_content_hash="bad".into();assert!(project(x).is_err());let mut x=f.clone();x.benchmark.terms=json!({"fee":11});assert!(project(x).is_err());let mut x=f;x.benchmark.valuations[1].observation_time_ns="9".into();assert!(project(x).is_err());}
    #[test] fn null_reasons(){let mut f=fixture();f.primary.valuations[1].equity_atoms="0".into();assert_eq!(project(f).unwrap()["information_ratio"]["reason"],"non_positive_equity");let mut f=fixture();f.primary.valuations.pop();f.benchmark.valuations.pop();assert_eq!(project(f).unwrap()["information_ratio"]["reason"],"fewer_than_two_returns");}
}

#[cfg(test)] mod independent_source_tests {
 use super::*;
 #[test] fn exact_cross_source_contract_required() {
  let mut value=super::tests::fixture();
  value.benchmark.source_bundle_id="other".into();
  let make=|a:&Account|SourceIdentity{source_bundle_id:a.source_bundle_id.clone(),source_content_hash:a.source_content_hash.clone()};
  assert!(project(value.clone()).is_err());
  value.source_contract=Some(SourceContract{schema_version:"independently_sealed_accounts.v1".into(),primary:make(&value.primary),benchmark:make(&value.benchmark)});
  assert!(project(value.clone()).is_ok());
  value.source_contract.as_mut().unwrap().benchmark.source_content_hash="wrong".into();
  assert!(project(value).is_err());
 }
}
