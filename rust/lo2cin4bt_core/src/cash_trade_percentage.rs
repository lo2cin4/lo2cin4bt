//! Cash evidence adapter. No execution/IO; numeric histogram/ACF remain shared.
use crate::{cash_quantity::{ScaleSpec, price_quantity_to_money}, perpetual_trade_report as trade};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};

enum EvidenceError { Invalid(&'static str), Unavailable(&'static str) }
use EvidenceError::{Invalid, Unavailable};
type EResult<T> = Result<T, EvidenceError>;
fn text<'a>(v: &'a Value, key: &str) -> EResult<&'a str> {
    v[key].as_str().filter(|s|!s.is_empty()).ok_or(Unavailable("cash_opening_field_missing"))
}
fn atom(v: &Value, key: &str) -> EResult<i64> {
    text(v,key)?.parse().map_err(|_|Invalid("cash_invalid_exact_atoms"))
}
fn array<'a>(v: &'a Value, key: &str) -> EResult<&'a Vec<Value>> {
    v[key].as_array().ok_or(Unavailable("cash_opening_population_missing"))
}
fn scale(v: &Value, key: &str) -> EResult<u32> {
    v[key].as_u64().filter(|x|*x<=9).map(|x|x as u32).ok_or(Unavailable("cash_unsupported_scale"))
}
fn valid_hash(v:&Value)->bool {
    v.as_str().and_then(|s|s.strip_prefix("sha256:")).map(|s|s.len()==64 && s.bytes().all(|b|b.is_ascii_hexdigit())).unwrap_or(false)
}
pub(super) fn project(input:&trade::TradeReportInput,e:&Value)->Result<Value,String> {
    match calculate(input,e,false) {
        Ok(v)=>Ok(v),
        Err(Unavailable(reason))=>Ok(json!({"available":false,"reason":reason})),
        Err(Invalid(reason))=>Err(reason.into()),
    }
}

pub(super) fn verified_cycles(input:&trade::TradeReportInput,e:&Value)->Result<Value,String> {
    calculate(input,e,true).map_err(|err| match err { Invalid(reason)|Unavailable(reason)=>reason.to_owned() })
}

fn calculate(input:&trade::TradeReportInput,e:&Value,include_all:bool)->EResult<Value> {
    if e["unavailable_reason"]=="percentage_input_budget_exceeded" {return Err(Unavailable("percentage_input_budget_exceeded"));}
    if serde_json::to_vec(e).map_err(|_|Invalid("cash_invalid_evidence"))?.len()>32*1024*1024 {return Err(Unavailable("percentage_input_budget_exceeded"));}
    for key in ["cycles","fills","financial"] {
        if !valid_hash(&e["source_hashes"][key]) {return Err(Invalid("cash_percentage_source_hash_invalid"));}
    }
    if e["source_hashes"]["cycles"]!=input.source_hash || e["source_hashes"]["fills"]!=input.source_hash {return Err(Invalid("cash_percentage_source_mismatch"));}
    let cycles=array(e,"cycles")?;let fills=array(e,"fills")?;let splits=array(e,"splits")?;
    let saved=input.cycles.as_ref().ok_or(Unavailable("cycles_not_generated"))?;
    if cycles.len()>trade::MAX_REPORT_CYCLES || fills.len()>80000 || splits.len()>80000 {return Err(Unavailable("percentage_input_budget_exceeded"));}
    if cycles.len()!=saved.len() || e["fill_row_count"].as_u64()!=Some(fills.len() as u64) {return Err(Invalid("cash_percentage_exact_set_mismatch"));}
    let mut ids=HashMap::new();
    for (i,(c,s)) in cycles.iter().zip(saved).enumerate() {
        let key=(text(c,"instrument")?,text(c,"cycle_id")?);
        if ids.insert(key,i).is_some() {return Err(Invalid("cash_duplicate_cycle_key"));}
        if c["completed"].as_bool()!=Some(s.completed) || text(c,"net_realized_atoms")?!=s.net_realized_atoms
            || text(c,"currency")?!=input.currency || c["money_scale"].as_u64()!=Some(input.money_scale as u64) {return Err(Invalid("cash_cycle_identity_mismatch"));}
    }
    let mut gross=vec![0i128;cycles.len()];let mut positions=vec![0i128;cycles.len()];let mut seen=vec![false;cycles.len()];
    let mut directions=vec![0i128;cycles.len()];let mut last_time=vec![0i64;cycles.len()];
    let mut last_id=vec![None;cycles.len()];
    let mut quantity_scales=vec![0u32;cycles.len()];
    // Financial order is attested by Python against the hashed canonical table,
    // never inferred from rounded timestamps or instrument-specific rules.
    let mut events=Vec::with_capacity(fills.len()+splits.len());
    for (population,is_split) in [(fills,false),(splits,true)] {
        let mut prior=0;
        for event in population {
            let order=event["financial_order"].as_u64().ok_or(Unavailable("cash_financial_order_unattested"))?;
            if order<=prior {return Err(Invalid("cash_financial_order_mismatch"));}prior=order;
            events.push((order,is_split,event));
        }
    }
    events.sort_by_key(|x|x.0);
    let mut fill_ids=HashSet::new();let mut previous_order=0;
    let mut event_ids=HashSet::new();let mut prior_financial_order=0;let mut prior_time=None;
    for (financial_order,is_split,f) in events {
        let time=atom(f,"event_time_ns")?;
        if financial_order<=prior_financial_order || prior_time.is_some_and(|t|time<t)
            || !event_ids.insert(text(f,"event_id")?) {return Err(Invalid("cash_financial_event_order_identity_mismatch"));}
        prior_financial_order=financial_order;prior_time=Some(time);
        if is_split {
            let instrument=text(f,"instrument")?;
            if text(f,"source_action_id")?!=text(f,"event_id")? {return Err(Invalid("cash_split_source_identity_mismatch"));}
            text(f,"source_row_id")?;
            let numerator=f["split_numerator"].as_u64().filter(|x|*x>0).ok_or(Invalid("cash_split_ratio_invalid"))? as i128;
            let denominator=f["split_denominator"].as_u64().filter(|x|*x>0).ok_or(Invalid("cash_split_ratio_invalid"))? as i128;
            let eligible=atom(f,"eligible_quantity_atoms")? as i128;
            let active:Vec<_>=cycles.iter().enumerate().filter(|(i,c)|c["instrument"]==instrument && positions[*i]!=0).map(|(i,_)|i).collect();
            if active.is_empty() && eligible==0 {continue;}
            if active.len()!=1 {return Err(Unavailable("cash_split_cycle_unattested"));}
            let i=active[0];let factor=10i128.pow(9-quantity_scales[i]);
            if time<last_time[i] || positions[i]!=eligible*factor {return Err(Unavailable("cash_split_eligible_quantity_unattested"));}
            let product=eligible.checked_mul(numerator).ok_or(Unavailable("cash_split_quantity_overflow"))?;
            let after=if f.get("simulation_resolution").is_some_and(|v|!v.is_null()) {
                let action:crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1=serde_json::from_value(f.clone()).map_err(|_|Invalid("cash_split_resolution_invalid"))?;
                let spec=ScaleSpec{money_scale:scale(f,"money_scale")?,price_scale:scale(f,"price_scale")?,quantity_scale:scale(f,"quantity_scale")?,
                    money_increment:atom(f,"money_increment")?,price_increment:atom(f,"price_increment")?,quantity_increment:atom(f,"quantity_increment")?};
                let (quantity,_,_,_)=crate::cash_quantity::verified_split_resolution(i64::try_from(eligible).map_err(|_|Unavailable("cash_split_quantity_overflow"))?,
                    atom(f,"position_basis_atoms")?,atom(f,"entry_fee_pool_atoms")?,&action,&spec,||Ok(false)).map_err(|_|Unavailable("cash_split_resolution_unattested"))?;
                if quantity!=atom(f,"resolved_quantity_atoms")? {return Err(Invalid("cash_split_resolution_quantity_mismatch"));}
                quantity as i128
            } else {
                if product%denominator!=0 {return Err(Unavailable("cash_split_fractional_atoms_unsupported"));}
                product/denominator
            };
            if after==0 || i64::try_from(after).is_err() {return Err(Unavailable("cash_split_quantity_overflow"));}
            positions[i]=after.checked_mul(factor).ok_or(Unavailable("cash_split_quantity_overflow"))?;
            last_time[i]=time;
            continue;
        }
        let id=text(f,"fill_id")?;
        if !fill_ids.insert(id) || text(f,"event_id")?!=id {return Err(Invalid("cash_fill_identity_mismatch"));}
        let order=f["record_order"].as_u64().ok_or(Invalid("cash_fill_order_missing"))?;
        if order<=previous_order {return Err(Invalid("cash_fill_order_mismatch"));}previous_order=order;
        let key=(text(f,"instrument")?,text(f,"cycle_id")?);
        let i=*ids.get(&key).ok_or(Invalid("cash_unknown_cycle_key"))?;
        if text(f,"currency")?!=input.currency || f["money_scale"].as_u64()!=Some(input.money_scale as u64) {return Err(Invalid("cash_fill_currency_scale_mismatch"));}
        let scales=ScaleSpec{money_scale:scale(f,"money_scale")?,price_scale:scale(f,"price_scale")?,quantity_scale:scale(f,"quantity_scale")?,money_increment:1,price_increment:1,quantity_increment:1};
        quantity_scales[i]=scales.quantity_scale;
        let qty=atom(f,"quantity_atoms")?;let price=atom(f,"price_atoms")?;let after=atom(f,"position_quantity_atoms")?;
        let side=match text(f,"side")? {"Buy"=>1i128,"Sell"=>-1i128,_=>return Err(Invalid("cash_fill_side_invalid"))};
        if qty<=0 || price<=0 {return Err(Invalid("cash_fill_price_quantity_invalid"));}
        let gross_price=price_quantity_to_money(price,qty,&scales).map_err(|_|Unavailable("cash_gross_precision_or_overflow"))? as i128;
        let fee=atom(f,"fee_atoms")? as i128;let delta=atom(f,"cash_delta_atoms")? as i128;
        let gross_cash=if side>0 {-delta-fee} else {delta+fee};
        if fee<0 || gross_cash!=gross_price {return Err(Invalid("cash_gross_cash_price_mismatch"));}
        let factor=10i128.pow(9-scales.quantity_scale);let after=after as i128*factor;let signed_qty=side*qty as i128*factor;
        let before=after-signed_qty;
        if before!=0 && after!=0 && before.signum()!=after.signum() {return Err(Unavailable("cash_cross_zero_fill_unsupported"));}
        if (!seen[i] && before!=0) || (seen[i] && before!=positions[i]) {return Err(Unavailable("cash_position_transition_unattested"));}
        let entry=atom(&cycles[i],"entry_time_ns")?;
        if time<entry || (seen[i] && time<last_time[i]) || (!seen[i] && time!=entry) {return Err(Invalid("cash_cycle_fill_time_mismatch"));}
        if before==0 && seen[i] {return Err(Invalid("cash_cycle_reopened_after_zero"));}
        let opening=before==0 || before.signum()==side;
        if opening {
            if directions[i]!=0 && directions[i]!=side {return Err(Invalid("cash_cycle_direction_mismatch"));}
            directions[i]=side;
            gross[i]=gross[i].checked_add(gross_price).ok_or(Unavailable("cash_opening_gross_overflow"))?;
        }
        seen[i]=true;positions[i]=after;last_time[i]=time;last_id[i]=Some(id);
    }
    let mut sequence=Vec::new();
    for (i,c) in cycles.iter().enumerate() {
        if !seen[i] || gross[i]<=0 {return Err(Unavailable("cash_opening_gross_unavailable"));}
        let qscale=scale(c,"quantity_scale")?;
        if positions[i]!=atom(c,"position_quantity_atoms")? as i128*10i128.pow(9-qscale) {return Err(Unavailable("cash_terminal_position_unattested"));}
        if saved[i].completed {
            let exit=atom(c,"exit_time_ns")?;
            if Some(text(c,"fill_id")?)!=last_id[i] || Some(text(c,"event_id")?)!=last_id[i] {return Err(Invalid("cash_cycle_exit_fill_mismatch"));}
            if positions[i]!=0 || exit!=last_time[i] {return Err(Invalid("cash_completed_cycle_not_closed"));}
            let net=atom(c,"net_realized_atoms")?;let ratio=net as f64/gross[i] as f64;
            if !ratio.is_finite() {return Err(Unavailable("return_not_finite"));}
            sequence.push((exit,text(c,"instrument")?,text(c,"cycle_id")?,gross[i],net,ratio,i));
        } else if positions[i]==0 || !c["exit_time_ns"].is_null() {return Err(Invalid("cash_open_cycle_identity_mismatch"));}
    }
    if sequence.len() as u64!=input.expected_summary.completed_count {return Err(Invalid("cash_completed_population_mismatch"));}
    sequence.sort_by(|a,b|a.0.cmp(&b.0).then(a.1.cmp(b.1)).then(a.2.cmp(b.2)));
    let values:Vec<_>=sequence.iter().map(|x|x.5).collect();
    let mut out=trade::summarize_percentages(&values);
    let by_index: HashMap<_,_> = sequence.iter().map(|row|(row.6,row.5)).collect();
    apply_verified_acf(&mut out,input,e,&by_index);
    let samples:Vec<_>=sequence.iter().take(20).map(|x|json!({"instrument":x.1,"cycle_id":x.2,"exit_time_ns":x.0.to_string(),"opening_notional_atoms":x.3.to_string(),"net_realized_atoms":x.4.to_string(),"net_return_fraction":x.5})).collect();
    for (key,value) in [("available",json!(true)),("reason",Value::Null),("definition",json!("cash_cycle_native_net_over_opening_gross_consideration.v1")),("source_hashes",e["source_hashes"].clone()),("cycle_row_count",json!(cycles.len())),("fill_row_count",json!(fills.len())),("completed_count",json!(sequence.len())),("audit_samples",json!(samples))] {out[key]=value;}
    if include_all {
        out["verified_cycles"]=json!(sequence.iter().map(|x|json!({"instrument":x.1,"cycle_id":x.2,"exit_time_ns":x.0.to_string(),"opening_notional_atoms":x.3.to_string(),"net_realized_atoms":x.4.to_string(),"net_return_fraction":x.5})).collect::<Vec<_>>());
        out["verified_cycle_openings"]=json!(cycles.iter().enumerate().map(|(i,c)|json!({
            "instrument":c["instrument"],"cycle_id":c["cycle_id"],"opening_notional_atoms":gross[i].to_string(),"direction":directions[i]
        })).collect::<Vec<_>>());
    }
    Ok(out)
}

fn apply_verified_acf(out:&mut Value,input:&trade::TradeReportInput,e:&Value,by_index:&HashMap<usize,f64>) {
    out["acf"] = match trade::verified_close_order(input,Some(e),true) {
        Ok((ordered,chronology)) => {
            let ordered_returns: Option<Vec<_>> = ordered.iter().map(|(index,_)|by_index.get(index).copied()).collect();
            let Some(ordered_returns)=ordered_returns else {out["acf"]=json!({"available":false,"reason":"chronology_return_population_mismatch","population":"cross_asset_completed_cycles"});return;};
            let mut acf=trade::percentage_acf(&ordered_returns);
            acf["chronology"]=json!(chronology);
            acf["population"]=json!("cross_asset_completed_cycles");
            acf
        },
        Err(reason) => json!({"available":false,"reason":reason,"population":"cross_asset_completed_cycles"}),
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn acf_uses_attested_tie_order_and_missing_chronology_only_disables_acf() {
        let h=format!("sha256:{}","a".repeat(64));
        let names=["B","A","C","D","E"];
        let returns=[0.1,-0.2,0.3,-0.4,0.5];
        let cycles:Vec<_>=names.iter().enumerate().map(|(i,n)|json!({"instrument":n,"cycle_id":"1","completed":true,"net_realized_atoms":(i as i64+1).to_string(),"exit_time_ns":if i<2 {"2".to_string()} else {(i+1).to_string()},"fill_id":format!("f{i}")})).collect();
        let fills:Vec<_>=cycles.iter().enumerate().map(|(i,c)|json!({"fill_id":format!("f{i}"),"instrument":c["instrument"],"cycle_id":"1","event_time_ns":c["exit_time_ns"],"position_quantity_atoms":"0","financial_order":i+1})).collect();
        let saved:Vec<_>=cycles.iter().map(|c|json!({"completed":true,"net_realized_atoms":c["net_realized_atoms"]})).collect();
        let input:trade::TradeReportInput=serde_json::from_value(json!({"run_id":"r","candidate_id":"c","source_hash":h,"currency":"USD","money_scale":0,"cycles":saved,"expected_summary":{"completed_count":5,"winning_count":5,"completed_net_realized_atoms":"15"}})).unwrap();
        let mut evidence=json!({"source_hashes":{"cycles":h},"cycles":cycles,"fills":fills});
        let values:HashMap<usize,f64>=returns.iter().copied().enumerate().collect();
        let mut output=trade::summarize_percentages(&[-0.2,0.1,0.3,-0.4,0.5]);
        let histogram=output["histogram"].clone();
        apply_verified_acf(&mut output,&input,&evidence,&values);
        let expected=trade::summarize_percentages(&returns);
        assert_eq!(output["acf"]["points"],expected["acf"]["points"]);
        assert_eq!(output["acf"]["chronology"],"native_exit_time_then_attested_closing_fill_financial_order");
        assert_eq!(output["histogram"],histogram);
        evidence["fills"][0].as_object_mut().unwrap().remove("financial_order");
        apply_verified_acf(&mut output,&input,&evidence,&values);
        assert_eq!(output["acf"]["available"],false);
        assert_eq!(output["acf"]["reason"],"chronology_closing_order_unattested");
        assert_eq!(output["histogram"],histogram);
        assert!((output["mean_net_fraction"].as_f64().unwrap()-expected["mean_net_fraction"].as_f64().unwrap()).abs()<1e-12);
    }
    fn fixture()->(trade::TradeReportInput,Value) {
        let h=format!("sha256:{}","a".repeat(64));
        let cycle=|instrument,completed,net,entry,exit,pos|json!({"instrument":instrument,"cycle_id":"1","completed":completed,"net_realized_atoms":net,"entry_time_ns":entry,"exit_time_ns":exit,"position_quantity_atoms":pos,"quantity_scale":0,"currency":"USD","money_scale":0});
        let cycles=vec![cycle("A",true,"5","1",json!("4"),"0"),cycle("B",true,"4","5",json!("7"),"0"),cycle("C",false,"0","8",Value::Null,"1")];
        let mut cycles=cycles;
        for (c,id) in cycles.iter_mut().zip(["fill4","fill7",""]) {if !id.is_empty() {c["fill_id"]=json!(id);c["event_id"]=json!(id);}}
        let mut fills=Vec::new();
        for (instrument,side,qty,price,pos,delta,qscale) in [
            ("A","Buy","2","10","2","-20",0),("A","Buy","10","20","30","-20",1),
            ("A","Sell","1","15","2","15",0),("A","Sell","2","15","0","30",0),
            ("B","Sell","2","10","-2","20",0),("B","Buy","1","8","-1","-8",0),("B","Buy","1","8","0","-8",0),
            ("C","Buy","1","10","1","-10",0)] {
            let i=fills.len()+1;let id=format!("fill{i}");
            fills.push(json!({"instrument":instrument,"cycle_id":"1","fill_id":id,"event_id":id,"record_order":i,"financial_order":i*10,"event_time_ns":i.to_string(),"side":side,"quantity_atoms":qty,"price_atoms":price,"position_quantity_atoms":pos,"cash_delta_atoms":delta,"fee_atoms":"0","quantity_scale":qscale,"price_scale":0,"money_scale":0,"currency":"USD"}));
        }
        let saved:Vec<_>=cycles.iter().map(|c|json!({"completed":c["completed"],"net_realized_atoms":c["net_realized_atoms"]})).collect();
        let input=serde_json::from_value(json!({"run_id":"r","candidate_id":"c","source_hash":h,"currency":"USD","money_scale":0,"cycles":saved,"expected_summary":{"completed_count":2,"winning_count":2,"completed_net_realized_atoms":"9"}})).unwrap();
        (input,json!({"source_hashes":{"cycles":h,"fills":h,"financial":h},"cycles":cycles,"fill_row_count":fills.len(),"fills":fills,"splits":[]}))
    }
    #[test]
    fn c4cash_exact_split_replay_long_and_short() {
        let (input,mut e)=fixture();
        for (i,f) in e["fills"].as_array_mut().unwrap().iter_mut().enumerate() {f["financial_order"]=json!((i+1)*10);}
        e["fills"][2]["position_quantity_atoms"]=json!("5");
        e["fills"][3]["quantity_atoms"]=json!("5");e["fills"][3]["cash_delta_atoms"]=json!("75");
        e["fills"][5]["position_quantity_atoms"]=json!("-3");
        e["fills"][6]["quantity_atoms"]=json!("3");e["fills"][6]["cash_delta_atoms"]=json!("-24");
        e["splits"]=json!([
            {"event_id":"splitA","source_action_id":"splitA","source_row_id":"rawA","instrument":"A","financial_order":25,"event_time_ns":"2","eligible_quantity_atoms":"30","split_numerator":2,"split_denominator":1},
            {"event_id":"splitB","source_action_id":"splitB","source_row_id":"rawB","instrument":"B","financial_order":55,"event_time_ns":"5","eligible_quantity_atoms":"-2","split_numerator":2,"split_denominator":1},
            {"event_id":"splitB2","source_action_id":"splitB2","source_row_id":"rawB2","instrument":"B","financial_order":56,"event_time_ns":"5","eligible_quantity_atoms":"-4","split_numerator":1,"split_denominator":2},
            {"event_id":"splitB3","source_action_id":"splitB3","source_row_id":"rawB3","instrument":"B","financial_order":57,"event_time_ns":"5","eligible_quantity_atoms":"-2","split_numerator":2,"split_denominator":1}
        ]);
        let out=project(&input,&e).unwrap();assert_eq!(out["available"],true);
        assert_eq!(out["audit_samples"][0]["opening_notional_atoms"],"40");
        assert_eq!(out["audit_samples"][1]["opening_notional_atoms"],"20");
        for kind in 0..6 {
            let mut bad=e.clone();
            match kind {
                0=>bad["splits"]=json!([]),
                1=>bad["splits"][0]["split_numerator"]=json!(3),
                2=>bad["splits"][0]["split_denominator"]=json!(7),
                3=>bad["splits"][0]["eligible_quantity_atoms"]=json!("31"),
                4=>bad["splits"][0]["source_action_id"]=json!("foreign"),
                _=>bad["splits"][0]["financial_order"]=json!(20),
            }
            let result=project(&input,&bad);
            assert!(result.is_err() || result.unwrap()["available"]==false,"counterexample {kind}");
        }
    }
    #[test]
    fn c4cash_long_partial_short_composite_and_native_scales() {
        let (input,e)=fixture();let out=project(&input,&e).unwrap();
        assert_eq!(out["available"],true);assert_eq!(out["completed_count"],2);assert_eq!(out["fill_row_count"],8);
        assert_eq!(out["audit_samples"][0]["opening_notional_atoms"],"40");assert_eq!(out["audit_samples"][1]["opening_notional_atoms"],"20");
        assert_eq!(out["audit_samples"][0]["net_return_fraction"],0.125);assert_eq!(out["audit_samples"][1]["net_return_fraction"],0.2);
        assert_eq!(out["histogram"].as_array().unwrap().iter().map(|b|b["count"].as_u64().unwrap()).sum::<u64>(),2);
        assert_eq!(out["acf"]["reason"],"fewer_than_five_completed_cycles");
        let base=serde_json::to_value(trade::project_perpetual_trade_report(input.clone()).unwrap()).unwrap();
        let cash=crate::cash_analysis::project(crate::cash_analysis::CashAnalysisInput{equity:None,trade:Some(input),percentage_evidence:Some(e)}).unwrap();
        let cash=serde_json::to_value(cash.trade.unwrap()).unwrap();assert_eq!(cash["statistics"],base["statistics"]);
        assert_eq!(cash["cycle_metrics"]["mean_net_cycle_return_fraction"]["value"],0.1625);
    }
    #[test]
    fn c4cash_identity_and_cash_gross_errors_fail_closed() {
        for kind in 0..4 {
            let (input,mut e)=fixture();
            match kind {0=>e["source_hashes"]["fills"]=json!(format!("sha256:{}","b".repeat(64))),1=>e["cycles"][1]["instrument"]=json!("A"),2=>e["fills"][0]["instrument"]=json!("foreign"),_=>e["fills"][0]["cash_delta_atoms"]=json!("-19")}
            assert!(project(&input,&e).is_err());
        }
    }
    #[test]
    fn c4cash_unsupported_opening_only_disables_percentage() {
        for kind in 0..3 {
            let (input,mut e)=fixture();
            match kind {
                0=>{e["fills"][2]["quantity_atoms"]=json!("4");e["fills"][2]["position_quantity_atoms"]=json!("-1");e["fills"][2]["cash_delta_atoms"]=json!("60");},
                1=>{e["fills"].as_array_mut().unwrap().remove(0);e["fill_row_count"]=json!(7);},
                _=>{e["fills"][0].as_object_mut().unwrap().remove("price_atoms");}
            }
            let old=serde_json::to_value(trade::project_perpetual_trade_report(input.clone()).unwrap()).unwrap();
            let cash=crate::cash_analysis::project(crate::cash_analysis::CashAnalysisInput{equity:None,trade:Some(input),percentage_evidence:Some(e)}).unwrap();
            let cash=serde_json::to_value(cash.trade.unwrap()).unwrap();
            assert_eq!(cash["percentage_analysis"]["available"],false);assert_eq!(cash["statistics"],old["statistics"]);
        }
    }
}
