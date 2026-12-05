//! Checked native cash valuation projection for composition; no strategy execution.
use super::{io, Row, SavedSource};
use crate::cash_quantity::ScaleSpec;
use crate::composition::NavObservation;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn atom(value: &Value, key: &str) -> Result<i64, String> {
    value.get(key).and_then(Value::as_str).ok_or_else(|| format!("missing cash atom: {key}"))?
        .parse().map_err(|_| format!("invalid cash atom: {key}"))
}
fn row_atom(row: &Row, key: &str) -> Result<i64, String> {
    io::text(row, key)?.parse().map_err(|_| format!("invalid cash atom: {key}"))
}
fn scale(position: &Value, name: &str) -> Result<u32, String> {
    let value = position.get(name).and_then(|v|v.as_i64().or_else(||v.as_str()?.parse().ok()))
        .ok_or_else(|| format!("missing cash scale: {name}"))?;
    u32::try_from(value).ok().filter(|x| *x <= 9).ok_or_else(|| format!("invalid cash scale: {name}"))
}

/// Verifies each snapshot against exact cash, signed marked holdings and receivables.
/// `marks` binds each source row to the authenticated market clock; valuation
/// availability, never a requested target weight, determines the observation.
pub(super) fn observation(
    d: &SavedSource, row: &Row, request_id: &str,
    marks: &BTreeMap<String, (String, i64)>, valid_until_ms: i64,
) -> Result<NavObservation, String> {
    if io::text(row,"account_scope")? != "shared_candidate_wallet"
        || io::text(row,"currency")? != d.valuation_currency
        || io::text(row,"price_basis")? != "raw_tradable"
        || request_id.is_empty()
        || !io::text(row,"stable_mark_event_id")?.starts_with(&format!("{request_id}::")) {
        return Err("cash valuation account, currency, basis or request differs".into());
    }
    let event_ns = row_atom(row,"event_time_ns")?;
    let available_ns = row_atom(row,"available_time_ns")?;
    if event_ns < 0 || available_ns < event_ns || available_ns % 1_000_000 != 0 {
        return Err("cash valuation clock is invalid or not exactly milliseconds".into());
    }
    let time_ms = available_ns / 1_000_000;
    if valid_until_ms < time_ms { return Err("cash valuation coverage is invalid".into()); }
    let cash=row_atom(row,"cash_atoms")?; let nav=row_atom(row,"nav_atoms")?;
    let receivable=row_atom(row,"receivable_atoms")?; let market=row_atom(row,"market_value_atoms")?;
    if cash < 0 || nav <= 0 || (cash as i128)+(market as i128)+(receivable as i128)!=nav as i128 {
        return Err("cash valuation NAV reconciliation differs".into());
    }
    let positions:Value=serde_json::from_str(io::text(row,"positions_json")?).map_err(|e|e.to_string())?;
    let positions=positions.as_object().ok_or("cash positions must be an object")?;
    let expected:BTreeSet<_>=d.symbols.iter().map(String::as_str).collect();
    if positions.len()!=expected.len() || positions.keys().any(|s|!expected.contains(s.as_str())) {
        return Err("cash position symbol population differs".into());
    }
    let mut weight=BTreeMap::new(); let mut total_market=0i128; let mut total_receivable=0i128; let mut money_scale=None;
    for (symbol, position) in positions {
        // The native portfolio publisher marks margin holdings as signed_netting;
        // its original long-only transport omits the field and permits no shorts.
        match position.get("position_scope") {
            Some(Value::String(scope)) if scope == "signed_netting" => {},
            None if atom(position,"quantity_atoms")? >= 0 => {},
            _ => return Err("cash position scope or quantity differs".into()),
        }
        let source=position.get("source_row_id").and_then(Value::as_str).ok_or("cash position source missing")?;
        let (source_symbol, mark_ms)=marks.get(source).ok_or("cash position mark not in sealed source")?;
        if source_symbol!=symbol || *mark_ms!=event_ns/1_000_000 || event_ns%1_000_000!=0 {
            return Err("cash position mark symbol or clock differs".into());
        }
        let spec=ScaleSpec {money_scale:scale(position,"money_scale")?,price_scale:scale(position,"price_scale")?,
            quantity_scale:scale(position,"quantity_scale")?,money_increment:atom(position,"money_increment")?,
            price_increment:atom(position,"price_increment")?,quantity_increment:atom(position,"quantity_increment")?};
        spec.validate().map_err(|e|e.to_string())?;
        if money_scale.is_some_and(|s|s!=spec.money_scale){return Err("cash position money scales differ".into());}
        money_scale=Some(spec.money_scale);
        let quantity=atom(position,"quantity_atoms")?; let price=atom(position,"mark_price_atoms")?;
        let value=atom(position,"market_value_atoms")?;
        if crate::stock_margin::signed_value(price,quantity,&spec).map_err(|e|e.to_string())? != value {
            return Err("cash position mark value differs".into());
        }
        total_market += value as i128; total_receivable += atom(position,"receivable_atoms")? as i128;
        weight.insert(symbol.clone(), value as f64 / nav as f64);
    }
    if total_market != market as i128 || total_receivable != receivable as i128 {
        return Err("cash positions disagree with account totals".into());
    }
    let units=10f64.powi(money_scale.ok_or("cash position scale missing")? as i32);
    Ok(NavObservation {time_ms, valid_until_ms, nav:nav as f64/units,
        long_exposure:Some(weight.values().filter(|v|**v>0.0).sum()),
        short_exposure:Some(-weight.values().filter(|v|**v<0.0).sum::<f64>()),
        cash_weight:Some(cash as f64/nav as f64), receivable_weight:Some(receivable as f64/nav as f64),
        position_value_weight:None, valuation_basis:crate::composition::PositionValuationBasis::MarketValue,
        asset_weights:Some(weight)})
}

/// Authenticate the complete projection/fill/cycle population and reuse the
/// existing cash percentage owner for every closed-cycle return (not samples).
fn verified_cycles(
    d:&SavedSource, projection:&[Row], events:&[Row], summary:&Value,
    projection_hash:&str, financial_hash:&str, split_proofs:&[SplitProof],
)->Result<Value,String> {
    use std::collections::{HashMap,HashSet};
    use crate::perpetual_trade_report::{ExpectedTradeSummary,SavedCycle,TradeReportInput};
    let mut fills:HashMap<String,Value>=HashMap::new(); let mut cycles=Vec::new();
    for (index,row) in projection.iter().enumerate() {
        if io::text(row,"Backtest_id")? != d.identity.candidate_id
            || row.get("record_order").and_then(Value::as_u64)!=Some((index+1) as u64) {
            return Err("cash projection candidate/order differs".into());
        }
        let mut value:Value=serde_json::from_str(io::text(row,"projection_json")?).map_err(|e|e.to_string())?;
        match io::text(row,"record_kind")? {
            "fill"=>{
                let id=io::text(row,"fill_id")?;
                if value.get("fill_id").and_then(Value::as_str)!=Some(id)
                    || value.get("event_id").and_then(Value::as_str)!=Some(id)
                    || value.get("order_id")!=row.get("order_id") || value.get("cycle_id")!=row.get("cycle_id") {
                    return Err("cash projection fill identity differs".into());
                }
                value["record_order"]=Value::from((index+1) as u64);
                if fills.insert(id.to_owned(),value).is_some(){return Err("duplicate cash fill".into());}
            }
            "completed_cycle"|"open_cycle"=>{
                let completed=io::text(row,"record_kind")?=="completed_cycle";
                if value.get("completed").and_then(Value::as_bool)!=Some(completed)
                    || value.get("cycle_id")!=row.get("cycle_id") {return Err("cash cycle identity differs".into());}
                cycles.push(value);
            }
            "order"=>{},
            _=>return Err("unknown cash projection record kind".into()),
        }
    }
    let mut by_order=Vec::new();let mut splits=Vec::new();let mut seen=HashSet::new();let mut previous=None;
    for (index,row) in events.iter().enumerate() {
        if row.get("event_order").and_then(Value::as_u64)!=Some((index+1) as u64){return Err("cash financial event order differs".into());}
        let v:Value=serde_json::from_str(io::text(row,"canonical_payload")?).map_err(|e|e.to_string())?;
        let id=io::text(row,"stable_event_id")?;let kind=io::text(row,"event_kind")?;
        let time=row_atom(row,"effective_time_decimal")?;let sequence=row_atom(row,"sequence_decimal")?;
        let row_fill_id = row
            .get("fill_id")
            .ok_or("cash financial event missing fill_id")?;
        let row_time = row
            .get("effective_time_decimal")
            .ok_or("cash financial event missing effective_time_decimal")?;
        let row_sequence = row
            .get("sequence_decimal")
            .ok_or("cash financial event missing sequence_decimal")?;
        if !seen.insert(id.to_owned()) || v["schema"]!="cash_financial_event.v1"
            || v["event_id"].as_str()!=Some(id) || v["event_kind"].as_str()!=Some(kind)
            || v["effective_time_decimal"]!=*row_time || v["sequence_decimal"]!=*row_sequence
            || v["fill_id"]!=*row_fill_id || previous.is_some_and(|p| (time,sequence)<=p) {
            return Err("cash financial event identity/order differs".into());
        }
        previous=Some((time,sequence));
        match kind {
            "fill"=>{
                let fill=fills.remove(id).ok_or("financial fill missing from projection")?;
                for (left,right) in [("event_id","event_id"),("instrument","instrument"),("order_id","order_id"),
                    ("event_time_ns","effective_time_decimal"),("sequence_decimal","sequence_decimal"),("side","side"),
                    ("price_atoms","price_decimal"),("quantity_atoms","quantity_decimal"),("fee_atoms","fee_decimal")] {
                    if fill.get(left)!=v.get(right){return Err(format!("cash financial fill differs: {left}"));}
                }
                let mut fill=fill;fill["financial_order"]=Value::from((index+1) as u64);by_order.push(fill);
            }
            "corporate_action"=>{
                let action=&v["corporate_action"];
                match action["kind"].as_str() {
                    Some("split")=>{
                        let mut item=action.clone();item["event_id"]=Value::String(id.to_owned());
                        item["instrument"]=v["instrument"].clone();item["event_time_ns"]=v["effective_time_decimal"].clone();
                        item["financial_order"]=Value::from((index+1) as u64);
                        let proof=split_proofs.iter().find(|p|p.event_id==id).ok_or("split reducer proof missing")?;
                        item["resolved_quantity_atoms"]=Value::String(proof.after.to_string());
                        item["position_basis_atoms"]=Value::String(proof.basis.to_string());
                        item["entry_fee_pool_atoms"]=Value::String(proof.fee_pool.to_string());
                        item["money_scale"]=Value::from(proof.scales.money_scale);item["price_scale"]=Value::from(proof.scales.price_scale);item["quantity_scale"]=Value::from(proof.scales.quantity_scale);
                        item["money_increment"]=Value::String(proof.scales.money_increment.to_string());item["price_increment"]=Value::String(proof.scales.price_increment.to_string());item["quantity_increment"]=Value::String(proof.scales.quantity_increment.to_string());
                        splits.push(item);
                    }
                    Some("dividend_receivable"|"dividend_simulated_settlement")=>{},
                    _=>return Err("unsupported cash corporate action".into()),
                }
            }
            "mark"|"accepted_order"|"cancel_requested"|"cancel_acknowledged"|"stock_borrow_fee"|"cash_interest_accrual"=>{},
            _=>return Err("unsupported cash financial event kind".into()),
        }
    }
    if !fills.is_empty(){return Err("cash projection contains unmatched fills".into());}
    let scale=cycles.first().and_then(|v|v["money_scale"].as_u64()).ok_or("cash cycle scale missing")?;
    let saved=cycles.iter().map(|v|Ok(SavedCycle{completed:v["completed"].as_bool().ok_or("cycle completion missing")?,
        net_realized_atoms:v["net_realized_atoms"].as_str().ok_or("cycle realized missing")?.to_owned()})).collect::<Result<Vec<_>,String>>()?;
    let expected:ExpectedTradeSummary=serde_json::from_value(serde_json::json!({
        "completed_count":summary["completed_count"],"winning_count":summary["winning_count"],
        "completed_net_realized_atoms":summary["completed_net_realized_atoms"]})).map_err(|e|e.to_string())?;
    let input=TradeReportInput {percentage_evidence:None,run_id:d.identity.run_id.clone(),candidate_id:d.identity.candidate_id.clone(),
        source_hash:projection_hash.to_owned(),currency:d.valuation_currency.clone(),money_scale:u32::try_from(scale).map_err(|_|"scale overflow")?,
        expected_summary:expected,cycles:Some(saved)};
    let evidence=serde_json::json!({"source_hashes":{"cycles":projection_hash,"fills":projection_hash,"financial":financial_hash},
        "cycles":cycles,"fill_row_count":by_order.len(),"fills":by_order,"splits":splits});
    crate::perpetual_trade_report::project_perpetual_trade_report(input.clone())?;
    crate::cash_analysis::verified_cycles(&input,&evidence)
}

/// Join each saved valuation to its exact original financial-journal mark.
fn financial_mark_keys(events:&[Row], valuations:&[Row])->Result<Vec<(i64,i64)>,String> {
    let mut marks=std::collections::HashMap::new();
    for row in events {
        if io::text(row,"event_kind")?!="mark" {continue;}
        let value:Value=serde_json::from_str(io::text(row,"canonical_payload")?).map_err(|e|e.to_string())?;
        let id=value["event_id"].as_str().ok_or("financial mark id missing")?;
        let key=(row_atom(row,"effective_time_decimal")?,row_atom(row,"sequence_decimal")?);
        if marks.insert(id.to_owned(),key).is_some(){return Err("duplicate financial mark id".into());}
    }
    let mut out=Vec::with_capacity(valuations.len());
    for row in valuations {
        let key=*marks.get(io::text(row,"stable_mark_event_id")?).ok_or("valuation financial mark missing")?;
        if key.0!=row_atom(row,"event_time_ns")? || out.last().is_some_and(|last| *last>=key) {
            return Err("valuation financial mark order or time differs".into());
        }
        out.push(key);
    }
    Ok(out)
}

/// Map explicit dividend entitlements to observation-bound account income.
/// Settlement only removes a previously verified receivable; it is never
/// treated as a second income event. All amounts remain exact atoms until the
/// final conversion to the source currency unit.
pub(super) fn dividend_income(
    events:&[Row], valuations:&[Row], marks:&[(i64,i64)], scales:&BTreeMap<String,ScaleSpec>,
    tax_policy:&str, opening_ns:i64,
)->Result<Vec<crate::composition::SourceAccountIncome>,String> {
    use std::collections::HashMap;
    if tax_policy!="not_modeled" {return Err("unsupported or unproven cash dividend tax policy".into());}
    if valuations.is_empty() || marks.len()!=valuations.len(){return Err("cash valuation population or mark keys invalid".into());}
    let mut actions=Vec::new();
    for row in events {
        if io::text(row,"event_kind")?!="corporate_action" {continue;}
        let v:Value=serde_json::from_str(io::text(row,"canonical_payload")?).map_err(|e|e.to_string())?;
        let action=&v["corporate_action"];let kind=action["kind"].as_str().ok_or("corporate action kind missing")?;
        if kind=="split" {continue;}
        if !matches!(kind,"dividend_receivable"|"dividend_simulated_settlement") {return Err("unsupported corporate action".into());}
        actions.push(((row_atom(row,"effective_time_decimal")?,row_atom(row,"sequence_decimal")?),v));
    }
    let mut action_index=0;let mut pending:HashMap<String,(i64,String,i64)>=HashMap::new();let mut balance=0i128;let mut output=Vec::new();
    let mut prior_time=None;
    for (index,row) in valuations.iter().enumerate() {
        let time=row_atom(row,"event_time_ns")?;
        if prior_time.is_some_and(|p|time<=p) {return Err("cash valuation time order differs".into());}
        prior_time=Some(time);
        let mark_key=marks[index];
        while action_index<actions.len() && actions[action_index].0<=mark_key {
            let (_,event)=&actions[action_index];let action=&event["corporate_action"];
            let instrument=event["instrument"].as_str().ok_or("dividend instrument missing")?;
            let spec=scales.get(instrument).ok_or("dividend instrument is not in source")?;
            match action["kind"].as_str() {
                Some("dividend_receivable")=>{
                    let id=action["source_action_id"].as_str().ok_or("dividend action id missing")?;
                    if event["event_id"].as_str()!=Some(id) {return Err("dividend source identity differs".into());}
                    let quantity=atom(action,"eligible_quantity_atoms")?;
                    let price=atom(action,"per_share_money_atoms")?;
                    let price_scale=action["per_share_money_scale"].as_u64().ok_or("dividend scale missing")?;
                    if price < 0 || price_scale != spec.money_scale as u64 {return Err("dividend amount or scale differs".into());}
                    let mut dividend_spec=spec.clone();dividend_spec.price_scale=u32::try_from(price_scale).map_err(|_|"dividend scale overflow")?;
                    dividend_spec.price_increment=1;
                    let amount=if price==0 || quantity==0 {0} else {crate::stock_margin::signed_value(price,quantity,&dividend_spec).map_err(|e|e.to_string())?};
                    let source_row=action["source_row_id"].as_str().filter(|s|!s.is_empty()).ok_or("dividend source row missing")?;
                    if pending.insert(id.to_owned(),(amount,source_row.to_owned(),actions[action_index].0.0)).is_some(){return Err("duplicate dividend entitlement".into());}
                    balance=balance.checked_add(amount as i128).ok_or("receivable overflow")?;
                    if actions[action_index].0.0 < opening_ns && amount != 0 {return Err("dividend income predates source opening anchor".into());}
                    if actions[action_index].0.0 >= opening_ns {output.push(crate::composition::SourceAccountIncome {observation_index:index,
                        idle_cash_interest:None, dividend_income:amount as f64/10f64.powi(spec.money_scale as i32),
                        withholding_tax:None,tax_policy:"not_modeled".into()});}
                }
                Some("dividend_simulated_settlement")=>{
                    let parent=action["parent_action_id"].as_str().ok_or("dividend settlement parent missing")?;
                    let amount=atom(action,"settlement_money_atoms")?;
                    let (expected,source_row,recognized)=pending.remove(parent).ok_or("dividend settlement parent absent")?;
                    let meta=&action["simulated_settlement"];
                    if expected!=amount || action["source_row_id"].as_str()!=Some(source_row.as_str())
                        || meta["schema_version"]!="simulated_dividend_settlement.v1"
                        || meta["settlement_source"]!="simulation_policy_not_provider_payment"
                        || meta["effective_time_ns"].as_i64()!=Some(actions[action_index].0.0)
                        || actions[action_index].0.0<recognized {
                        return Err("dividend settlement does not match entitlement".into());
                    }
                    balance=balance.checked_sub(amount as i128).ok_or("receivable overflow")?;
                }
                _=>unreachable!(),
            }
            action_index+=1;
        }
        if balance != row_atom(row,"receivable_atoms")? as i128 {
            return Err("dividend entitlement/settlement differs from saved receivable".into());
        }
    }
    if action_index!=actions.len(){return Err("dividend action exceeds valuation coverage".into());}
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn row(value:Value)->Row {value.as_object().unwrap().iter().map(|(k,v)|(k.clone(),v.clone())).collect()}
    #[test]
    fn dividend_entitlement_is_not_payment_and_tax_stays_unmodeled() {
        let events=vec![
            row(json!({"event_kind":"corporate_action","effective_time_decimal":"2","sequence_decimal":"1","canonical_payload":json!({"event_id":"div","instrument":"A","corporate_action":{"kind":"dividend_receivable","source_action_id":"div","source_row_id":"source","eligible_quantity_atoms":"2","per_share_money_atoms":"5","per_share_money_scale":0}}).to_string()})),
            row(json!({"event_kind":"corporate_action","effective_time_decimal":"3","sequence_decimal":"1","canonical_payload":json!({"instrument":"A","corporate_action":{"kind":"dividend_simulated_settlement","parent_action_id":"div","source_row_id":"source","settlement_money_atoms":"10","simulated_settlement":{"schema_version":"simulated_dividend_settlement.v1","settlement_source":"simulation_policy_not_provider_payment","effective_time_ns":3}}}).to_string()})),
        ];
        let vals=vec![row(json!({"event_time_ns":"1","sequence_decimal":"0","receivable_atoms":"0"})),row(json!({"event_time_ns":"2","sequence_decimal":"2","receivable_atoms":"10"})),row(json!({"event_time_ns":"3","sequence_decimal":"2","receivable_atoms":"0"}))];
        let spec=ScaleSpec{money_scale:0,price_scale:0,quantity_scale:0,money_increment:1,price_increment:1,quantity_increment:1};
        let scales=BTreeMap::from([("A".to_string(),spec)]);
        let income=dividend_income(&events,&vals,&[(1,0),(2,2),(3,2)],&scales,"not_modeled",1).unwrap();
        assert_eq!(income.len(),1);assert_eq!(income[0].dividend_income,10.0);assert_eq!(income[0].observation_index,1);assert!(income[0].withholding_tax.is_none());
        let mut invalid=vals.clone();invalid[1].insert("receivable_atoms".into(),json!("9"));
        assert!(dividend_income(&events,&invalid,&[(1,0),(2,2),(3,2)],&scales,"not_modeled",1).is_err());
        assert!(dividend_income(&events,&vals,&[(1,0),(2,2),(3,2)],&scales,"unknown",1).is_err());
    }

    #[test]
    fn h13_verified_cycles_missing_fill_id_and_single_position_i64_min_neg_return_err() {
        let source = SavedSource {
            identity: crate::composition::SourceIdentity {
                run_id: "r1".into(),
                candidate_id: "c1".into(),
                parameter_hash: "p1".into(),
                result_hash: "h1".into(),
                data_version: "d1".into(),
            },
            weight_bps: 10_000,
            valuation_currency: "USD".into(),
            period_seconds: 86_400,
            calendar_id: "XNYS".into(),
            execution_stream_id: "exec".into(),
            symbols: vec!["AAPL".into()],
            daily: true,
            tables: BTreeMap::new(),
            cash: Some(super::super::CashSourceMetadata {
                request_id: "req1".into(),
                request_hash: "rh1".into(),
                source_content_hash: "sh1".into(),
                money_scale: 2,
                opening_cash_atoms: "10000".into(),
                final_nav_atoms: "10000".into(),
                tax_policy: "not_modeled".into(),
                trade_summary: json!({"available": true, "completed_count": 0, "winning_count": 0, "completed_net_realized_atoms": "0"}),
                single_spec: Some(super::super::CashSingleSpec {
                    money_scale: 2,
                    price_scale: 2,
                    quantity_scale: 0,
                    money_increment: 1,
                    price_increment: 1,
                    quantity_increment: 1,
                }),
            }),
            perpetual: None,
        };
        // Missing `fill_id` column in financial event row must return Err, not panic.
        let event_without_fill_id = row(json!({
            "event_order": 1,
            "stable_event_id": "ev1",
            "event_kind": "mark",
            "effective_time_decimal": "1000000",
            "sequence_decimal": "1",
            "canonical_payload": json!({
                "schema": "cash_financial_event.v1",
                "event_id": "ev1",
                "event_kind": "mark",
                "effective_time_decimal": "1000000",
                "sequence_decimal": "1",
                "fill_id": null
            }).to_string()
        }));
        let err = verified_cycles(
            &source,
            &[],
            &[event_without_fill_id],
            &json!({}),
            "ph",
            "fh",
            &[],
        )
        .unwrap_err();
        assert!(err.contains("fill_id"), "{err}");

        // `Sell` with `quantity_atoms = i64::MIN` must return overflow Err, not panic on `* -1`.
        let proj_row = row(json!({
            "record_kind": "fill",
            "projection_json": json!({
                "fill_id": "f1",
                "instrument": "AAPL",
                "side": "Sell",
                "quantity_atoms": i64::MIN.to_string(),
                "position_quantity_atoms": "0",
                "cycle_id": "cyc1"
            }).to_string()
        }));
        let ev_row = row(json!({
            "event_kind": "fill",
            "effective_time_decimal": "1000000",
            "sequence_decimal": "1",
            "canonical_payload": json!({"event_id": "f1"}).to_string()
        }));
        let val_row = row(json!({
            "position_quantity_atoms": "0",
            "position_basis_atoms": "0",
            "entry_fee_pool_atoms": "0",
            "market_value_atoms": "0",
            "unrealized_atoms": "0",
            "receivable_atoms": "0",
            "mark_price_atoms": "100",
            "source_row_id": "s1"
        }));
        let err = single_position_views(&source, &[val_row], &[ev_row], &[proj_row], &[(1_000_000, 1)])
            .unwrap_err();
        assert!(err.contains("overflow"), "{err}");
    }
}

/// Reconstruct per-observation, per-cycle attribution from the already
/// authenticated projection and marked positions. Realized deltas and marked
/// unrealized amounts are source values; the resulting flows must later pass
/// the composition core's independent NAV reconciliation.
#[expect(clippy::too_many_arguments, reason = "Keep source, clock, units and financial proof explicit at the attribution boundary")]
fn attribution(
    projection:&[Row],events:&[Row],valuations:&[Row],marks:&[(i64,i64)],verified:&Value,
    income:Vec<crate::composition::SourceAccountIncome>,money_scale:u32,split_proofs:&[SplitProof],opening_ns:i64,opening_atoms:i64,
)->Result<(crate::composition::SourceAttribution,Vec<crate::composition::ClosedAssetTrade>),String> {
    use crate::composition::{AttributionCycle,ClosedAssetTrade,SourceAttribution,SourcePnl};
    use std::collections::HashMap;
    type Key=(String,String);
    fn key(v:&Value)->Result<Key,String>{Ok((v["instrument"].as_str().ok_or("cycle instrument missing")?.to_owned(),v["cycle_id"].as_str().ok_or("cycle id missing")?.to_owned()))}
    fn ns(v:&Value,k:&str)->Result<i64,String>{let n=atom(v,k)?;if n%1_000_000!=0{return Err("cycle time is not exact milliseconds".into());}Ok(n)}
    let units=10f64.powi(money_scale as i32);
    let mut native=HashMap::<Key,Value>::new();let mut fill_values=Vec::new();
    for row in projection {
        match io::text(row,"record_kind")? {
            "completed_cycle"|"open_cycle"=>{let v:Value=serde_json::from_str(io::text(row,"projection_json")?).map_err(|e|e.to_string())?;if native.insert(key(&v)?,v).is_some(){return Err("duplicate native cycle".into());}}
            "fill"=>fill_values.push(serde_json::from_str::<Value>(io::text(row,"projection_json")?).map_err(|e|e.to_string())?),
            _=>{},
        }
    }
    let openings=verified["verified_cycle_openings"].as_array().ok_or("verified full cycle openings missing")?;
    if openings.len()!=native.len(){return Err("verified cycle population differs".into());}
    let mut cycles=Vec::new();let mut index=HashMap::<Key,usize>::new();
    for item in openings {
        let k=key(item)?;let v=native.get(&k).ok_or("verified cycle absent from native projection")?;
        let entry=ns(v,"entry_time_ns")?;let exit=if v["completed"]==true {Some(ns(v,"exit_time_ns")?)} else {None};
        let side=match item["direction"].as_i64(){Some(1)=>"long",Some(-1)=>"short",_=>return Err("cash cycle direction missing".into())};
        let i=cycles.len();if index.insert(k.clone(),i).is_some(){return Err("duplicate verified cycle".into());}
        cycles.push(AttributionCycle{trade_id:format!("{}::{}",k.0,k.1),asset:k.0,side:side.into(),entry_time_ms:entry/1_000_000,exit_time_ms:exit.map(|x|x/1_000_000)});
    }
    let mut closed=Vec::new();
    for item in verified["verified_cycles"].as_array().ok_or("verified closed cycle returns missing")? {
        let k=key(item)?;let i=*index.get(&k).ok_or("closed cycle identity differs")?;
        let value=item["net_return_fraction"].as_f64().filter(|n|n.is_finite()).ok_or("closed cycle return invalid")?;
        closed.push(ClosedAssetTrade{trade_id:cycles[i].trade_id.clone(),asset:cycles[i].asset.clone(),entry_time_ms:cycles[i].entry_time_ms,
            exit_time_ms:cycles[i].exit_time_ms.ok_or("closed cycle exit missing")?,net_return:value});
    }
    let times=marks;
    if times.is_empty() || times.windows(2).any(|x|x[0]>=x[1]) {return Err("valuation ordering invalid".into());}
    let mut amounts:BTreeMap<(usize,usize),[i128;4]>=BTreeMap::new();
    let mut recorded:HashMap<Key,i128>=HashMap::new();
    for fill in &fill_values {
        let k=key(fill)?;let i=*index.get(&k).ok_or("fill cycle not verified")?;
        let t=atom(fill,"event_time_ns")?;let sequence=atom(fill,"sequence_decimal")?;
        let at=times.partition_point(|x| *x < (t,sequence));
        if t<opening_ns || at>=times.len(){return Err("fill lies outside attributed valuation intervals".into());}
        let realized=atom(fill,"realized_delta_atoms")?;let fee=atom(fill,"fee_atoms")?;
        if fee<0{return Err("negative cash fill fee".into());}
        let entry=amounts.entry((at,i)).or_insert([0;4]);entry[0]+=realized as i128;entry[1]+=fee as i128;
        *recorded.entry(k).or_default()+=realized as i128;
        let quantity=atom(fill,"quantity_atoms")?;let after=atom(fill,"position_quantity_atoms")?;
        let direction=match fill["side"].as_str(){Some("Buy")=>1i64,Some("Sell")=>-1i64,_=>return Err("fill side invalid".into())};
        let before=after.checked_sub(quantity.checked_mul(direction).ok_or("quantity overflow")?).ok_or("quantity overflow")?;
        if before==0 || before.signum()==direction {
            let spec=ScaleSpec{money_scale,price_scale:scale(fill,"price_scale")?,quantity_scale:scale(fill,"quantity_scale")?,money_increment:1,price_increment:1,quantity_increment:1};
            let gross=crate::cash_quantity::price_quantity_to_money(atom(fill,"price_atoms")?,quantity,&spec).map_err(|e|e.to_string())?;
            entry[3]+=gross as i128;
        }
    }
    for proof in split_proofs {
        if proof.credit==0 && proof.allocated_basis==0 && proof.allocated_fee==0 {continue;}
        let cycle_id=proof.cycle_id.as_ref().ok_or("split income has no active cycle")?;
        let key=(proof.instrument.clone(),cycle_id.clone());let i=*index.get(&key).ok_or("split cycle not verified")?;
        let at=times.partition_point(|x| *x < (proof.time,proof.sequence));
        if proof.time<opening_ns || at>=times.len(){return Err("split income outside valuation intervals".into());}
        let realized=proof.credit.checked_sub(proof.allocated_basis).and_then(|x|x.checked_sub(proof.allocated_fee)).ok_or("split realized overflow")?;
        // Native closed-cycle return is fill-only. CIL belongs to funded
        // account/cycle P&L, but never changes the saved native return basis.
        amounts.entry((at,i)).or_insert([0;4])[0]+=realized as i128;
    }
    for (k,cycle) in &native {
        if cycle["completed"]==true && recorded.get(k).copied().unwrap_or(0)!=atom(cycle,"net_realized_atoms")? as i128 {
            return Err("cash fill realized deltas differ from native closed cycle".into());
        }
    }
    // Use the original (time, sequence) order, not timestamps alone, so a
    // borrow event at the same instant as a closing/opening fill binds to the
    // cycle that was actually active when that event occurred.
    let mut timeline:Vec<((i64,i64),bool,Value)>=Vec::new();
    for fill in &fill_values {timeline.push(((atom(fill,"event_time_ns")?,atom(fill,"sequence_decimal")?),false,fill.clone()));}
    for row in events {
        if io::text(row,"event_kind")?=="stock_borrow_fee" {
            let v:Value=serde_json::from_str(io::text(row,"canonical_payload")?).map_err(|e|e.to_string())?;
            timeline.push(((row_atom(row,"effective_time_decimal")?,row_atom(row,"sequence_decimal")?),true,v));
        }
    }
    timeline.sort_by_key(|x|x.0);
    if timeline.windows(2).any(|pair|pair[0].0>=pair[1].0){return Err("cash fill/borrow order is ambiguous".into());}
    let mut active:HashMap<String,usize>=HashMap::new();
    for ((t,seq),is_borrow,event) in timeline {
        let instrument=event["instrument"].as_str().ok_or("cash event instrument missing")?;
        if !is_borrow {
            let i=*index.get(&key(&event)?).ok_or("fill cycle not verified")?;
            if active.get(instrument).is_some_and(|existing|*existing!=i){return Err("cash fill crosses active cycle".into());}
            if atom(&event,"position_quantity_atoms")?==0 {active.remove(instrument);} else {active.insert(instrument.to_owned(),i);}
            continue;
        }
        let i=*active.get(instrument).ok_or("borrow fee has no active cycle")?;
        let at=times.partition_point(|x|*x<(t,seq));if t<opening_ns || at>=times.len(){return Err("borrow fee outside valuation intervals".into());}
        let fee=atom(&event,"fee_decimal")?;if fee<0{return Err("negative borrow fee".into());}
        amounts.entry((at,i)).or_insert([0;4])[2]+=fee as i128;
    }
    let mut previous:BTreeMap<String,(Option<usize>,i64)>=BTreeMap::new();
    for (at,row) in valuations.iter().enumerate(){
        let positions:Value=serde_json::from_str(io::text(row,"positions_json")?).map_err(|e|e.to_string())?;
        let positions=positions.as_object().ok_or("positions not an object")?;
        for (symbol,p) in positions {
            let q=atom(p,"quantity_atoms")?;let unrealized=atom(p,"unrealized_atoms")?;
            let cycle=match p["cycle_id"].as_str(){Some(id)=>Some(*index.get(&(symbol.clone(),id.to_owned())).ok_or("marked cycle not in native projection")?),None=>None};
            if (q==0)!=cycle.is_none() || (q==0 && unrealized!=0){return Err("marked position/cycle differs".into());}
            if let Some((Some(i), old_unrealized)) = previous.get(symbol) {
                amounts.entry((at,*i)).or_insert([0;4])[0]-=*old_unrealized as i128;
            }
            if let Some(i)=cycle {amounts.entry((at,i)).or_insert([0;4])[0]+=unrealized as i128;}
            previous.insert(symbol.clone(),(cycle,unrealized));
        }
    }
    let flows=amounts.into_iter().filter(|(_,a)|a.iter().any(|n|*n!=0)).map(|((observation_index,cycle_index),a)|SourcePnl{
        observation_index,cycle_index,gross_pnl:(a[0]+a[1]) as f64/units,trade_cost:a[1] as f64/units,
        borrow_cost:a[2] as f64/units,funding_pnl:0.0,entry_notional:a[3] as f64/units}).collect();
    Ok((SourceAttribution{starting_nav:opening_atoms as f64/units,cycles,flows,account_income:income},closed))
}

/// Convert the documented single-asset valuation row into the common in-memory
/// position view using only committed row fields, exact request scales and
/// original journal fill transitions. No target weights or inferred marks enter.
fn single_position_views(d:&SavedSource, valuations:&[Row], events:&[Row], projection:&[Row], marks:&[(i64,i64)]) -> Result<Vec<Row>,String> {
    let spec=d.cash.as_ref().and_then(|m|m.single_spec.as_ref()).ok_or("single-asset request scale missing")?;
    if d.symbols.len()!=1 || valuations.len()!=marks.len() {return Err("single-asset source population differs".into());}
    let symbol=&d.symbols[0];
    let mut fills=std::collections::HashMap::new();
    for row in projection {
        if io::text(row,"record_kind")?=="fill" {
            let v:Value=serde_json::from_str(io::text(row,"projection_json")?).map_err(|e|e.to_string())?;
            let id=v["fill_id"].as_str().ok_or("single-asset fill id missing")?.to_owned();
            if fills.insert(id,v).is_some(){return Err("duplicate single-asset fill id".into());}
        }
    }
    let mut event_cursor=0usize;let mut quantity=0i64;let mut cycle:Option<String>=None;let mut output=Vec::with_capacity(valuations.len());
    for (row,mark) in valuations.iter().zip(marks) {
        while event_cursor<events.len() {
            let event=&events[event_cursor];let key=(row_atom(event,"effective_time_decimal")?,row_atom(event,"sequence_decimal")?);
            if key>*mark {break;}
            let kind=io::text(event,"event_kind")?;
            if kind=="fill" {
                let v:Value=serde_json::from_str(io::text(event,"canonical_payload")?).map_err(|e|e.to_string())?;
                let id=v["event_id"].as_str().ok_or("single financial fill id missing")?;
                let fill=fills.remove(id).ok_or("single financial fill projection missing")?;
                if fill["instrument"].as_str()!=Some(symbol.as_str()) {return Err("single financial fill instrument differs".into());}
                let qty = atom(&fill, "quantity_atoms")?;
                let delta = match fill["side"].as_str() {
                    Some("Buy") => qty,
                    Some("Sell") => qty.checked_neg().ok_or("single quantity overflow")?,
                    _ => return Err("single fill side invalid".into()),
                };
                quantity=quantity.checked_add(delta).ok_or("single quantity overflow")?;
                if quantity<0 || atom(&fill,"position_quantity_atoms")?!=quantity {return Err("single fill position transition differs".into());}
                cycle=if quantity==0 {None} else {Some(fill["cycle_id"].as_str().ok_or("single active cycle missing")?.to_owned())};
            } else if kind=="corporate_action" {
                let v:Value=serde_json::from_str(io::text(event,"canonical_payload")?).map_err(|e|e.to_string())?;
                if v["corporate_action"]["kind"]=="split" && quantity!=0 {return Err("single position split needs original split proof".into());}
            }
            event_cursor+=1;
        }
        if row_atom(row,"position_quantity_atoms")?!=quantity {return Err("single valuation quantity differs from financial journal".into());}
        let position=serde_json::json!({"quantity_atoms":io::text(row,"position_quantity_atoms")?,"basis_atoms":io::text(row,"position_basis_atoms")?,
            "entry_fee_pool_atoms":io::text(row,"entry_fee_pool_atoms")?,"market_value_atoms":io::text(row,"market_value_atoms")?,
            "unrealized_atoms":io::text(row,"unrealized_atoms")?,"receivable_atoms":io::text(row,"receivable_atoms")?,
            "mark_price_atoms":io::text(row,"mark_price_atoms")?,"source_row_id":io::text(row,"source_row_id")?,"cycle_id":cycle,
            "money_scale":spec.money_scale,"price_scale":spec.price_scale,"quantity_scale":spec.quantity_scale,
            "money_increment":spec.money_increment.to_string(),"price_increment":spec.price_increment.to_string(),"quantity_increment":spec.quantity_increment.to_string()});
        let mut converted=row.clone();converted.insert("account_scope".into(),Value::String("shared_candidate_wallet".into()));
        converted.insert("positions_json".into(),Value::String(serde_json::json!({(symbol):position}).to_string()));output.push(converted);
    }
    if !fills.is_empty(){return Err("single source contains fill after last valuation".into());}
    Ok(output)
}

/// Check corporate-action entitlement against the active signed position using
/// the already-verified native fill transitions and original financial order.
#[derive(Clone,Debug)]
struct SplitProof { event_id:String, instrument:String, cycle_id:Option<String>, time:i64, sequence:i64,
    basis:i64, fee_pool:i64, after:i64, credit:i64, allocated_basis:i64, allocated_fee:i64, scales:ScaleSpec }

fn validate_corporate_positions(events:&[Row],projection:&[Row],scales:&BTreeMap<String,ScaleSpec>)->Result<Vec<SplitProof>,String> {
    use std::collections::HashMap;
    let mut fills=HashMap::<String,Value>::new();
    for row in projection {
        if io::text(row,"record_kind")?=="fill" {
            let v:Value=serde_json::from_str(io::text(row,"projection_json")?).map_err(|e|e.to_string())?;
            let id=v["fill_id"].as_str().ok_or("fill id missing")?.to_owned();
            if fills.insert(id,v).is_some(){return Err("duplicate fill".into());}
        }
    }
    // These are original reducer projection fields, updated only by proved
    // fills and the exact original split reducer; dividends do not change them.
    let mut positions=HashMap::<String,(i64,i64,i64,Option<String>)>::new();let mut splits=Vec::new();
    for row in events {
        let kind=io::text(row,"event_kind")?;
        if kind!="fill" && kind!="corporate_action" {continue;}
        let v:Value=serde_json::from_str(io::text(row,"canonical_payload")?).map_err(|e|e.to_string())?;
        let symbol=v["instrument"].as_str().ok_or("corporate instrument missing")?;
        let (current,basis,fee_pool,cycle)=positions.get(symbol).cloned().unwrap_or((0,0,0,None));
        if kind=="fill" {
            let id=v["event_id"].as_str().ok_or("financial fill id missing")?;
            let fill=fills.remove(id).ok_or("financial fill projection missing")?;
            let quantity=atom(&fill,"quantity_atoms")?;
            let direction=match fill["side"].as_str(){Some("Buy")=>1i64,Some("Sell")=>-1i64,_=>return Err("invalid fill side".into())};
            let after=current.checked_add(quantity.checked_mul(direction).ok_or("quantity overflow")?).ok_or("quantity overflow")?;
            if atom(&fill,"position_quantity_atoms")?!=after {return Err("financial fill position transition differs".into());}
            let active=if after==0{None}else{Some(fill["cycle_id"].as_str().ok_or("active fill cycle missing")?.to_owned())};
            positions.insert(symbol.to_owned(),(after,atom(&fill,"position_basis_atoms")?,atom(&fill,"entry_fee_pool_atoms")?,active));
        } else {
            let action=&v["corporate_action"];
            match action["kind"].as_str() {
                Some("dividend_receivable")=>if atom(action,"eligible_quantity_atoms")?!=current{return Err("dividend eligible position differs".into())},
                Some("split")=>{
                    if atom(action,"eligible_quantity_atoms")?!=current{return Err("split eligible position differs".into());}
                    let parsed:crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1=serde_json::from_value(action.clone()).map_err(|e|e.to_string())?;
                    let spec=scales.get(symbol).ok_or("split instrument scales missing")?.clone();
                    let (after,credit,allocated_basis,allocated_fee)=crate::cash_quantity::verified_split_resolution(current,basis,fee_pool,&parsed,&spec,||Ok(current<0)).map_err(|e|e.to_string())?;
                    if current!=0 && after==0 {return Err("split fully closed position requires explicit cycle closure".into());}
                    let new_basis=basis.checked_sub(allocated_basis).ok_or("split basis overflow")?;
                    let new_fee=fee_pool.checked_sub(allocated_fee).ok_or("split fee overflow")?;
                    splits.push(SplitProof{event_id:v["event_id"].as_str().ok_or("split event id missing")?.to_owned(),instrument:symbol.to_owned(),cycle_id:cycle.clone(),
                        time:row_atom(row,"effective_time_decimal")?,sequence:row_atom(row,"sequence_decimal")?,basis,fee_pool,after,credit,allocated_basis,allocated_fee,scales:spec});
                    positions.insert(symbol.to_owned(),(after,new_basis,new_fee,cycle));
                }
                Some("dividend_simulated_settlement")=>{},
                _=>return Err("unsupported corporate action".into()),
            }
        }
    }
    if !fills.is_empty(){return Err("unmatched projection fills".into());}
    Ok(splits)
}

/// Load a typed cash descriptor only from committed, hash-checked evidence.
/// Legacy source handling remains in source.rs; this path must independently
/// prove source identity, marked holdings, cycles and period attribution.
pub(super) fn load(root:&std::path::Path,d:&SavedSource,budget:&mut io::ReadBudget,cancelled:&dyn Fn()->bool)
    ->Result<crate::composition::StrategySource,String> {
    use crate::composition::{SamplingPeriod,StrategySource};
    let meta=d.cash.as_ref().ok_or("cash source metadata missing")?;
    let mut expected:BTreeSet<&str>=BTreeSet::from(["canonical","cash_performance","cash_valuation_result","cash_valuation_manifest",
        "cash_execution_manifest","cash_financial_events","cash_fill_lineage","cash_execution_projection",
        "cash_valuation_series","cash_equity_curve","execution_rows","session_windows"]);
    if meta.single_spec.is_some(){expected.insert("cash_single_request");}
    if d.tables.keys().map(String::as_str).collect::<BTreeSet<_>>()!=expected {return Err("cash source evidence roles differ".into());}
    let prefix=format!("run_snapshots/{}/",d.identity.run_id);
    if d.tables.values().any(|r|!r.relative_path.replace('\\',"/").starts_with(&prefix)) {return Err("cash evidence belongs to another run".into());}
    let control=|role:&str| io::read_control_json(root,&d.tables[role],cancelled);
    if let Some(spec)=&meta.single_spec {
        let collection=io::read_control_collection(root,&d.tables["cash_single_request"],cancelled)?;
        let requests=collection.as_array().ok_or("single-asset request collection invalid")?;
        if requests.len()!=d.tables["cash_single_request"].row_count{return Err("single request collection count differs".into());}
        let matched:Vec<_>=requests.iter().filter(|r|r["request_id"].as_str()==Some(meta.request_id.as_str()) && r["request_hash"].as_str()==Some(meta.request_hash.as_str())).collect();
        if matched.len()!=1 {return Err("single request identity missing or ambiguous".into());}
        let cap=&matched[0]["simulation"]["cash_quantity_capability"];
        if cap["model"]!="cash_spot_quantity" || cap["position_scope"]!="long_only_netting"
          || cap["money_scale"].as_u64()!=Some(spec.money_scale as u64) || cap["price_scale"].as_u64()!=Some(spec.price_scale as u64)
          || cap["quantity_scale"].as_u64()!=Some(spec.quantity_scale as u64) || cap["money_increment"].as_i64()!=Some(spec.money_increment)
          || cap["price_increment"].as_i64()!=Some(spec.price_increment) || cap["quantity_increment"].as_i64()!=Some(spec.quantity_increment) {
            return Err("single-asset request scale or capability differs".into());
        }
    }
    let canonical=control("canonical")?;let performance=control("cash_performance")?;
    let valuation_result=control("cash_valuation_result")?;let valuation_manifest=control("cash_valuation_manifest")?;
    let projection_manifest=control("cash_execution_manifest")?;
    let matches:Vec<_>=canonical["candidates"].as_array().ok_or("canonical cash candidates missing")?.iter()
        .filter(|v|v["strategy_id"].as_str()==Some(d.identity.candidate_id.as_str())).collect();
    if canonical["artifact_type"]!="cash_spot_bundle" || canonical["validation"]["status"]!="valid" || matches.len()!=1 {
        return Err("canonical cash candidate is not uniquely valid".into());
    }
    let native=matches[0];let report=&native["run_validation"]["result_validation"];
    if native["result_type"]!="cash_spot" || report["status"]!="valid"
        || report["result_hash"].as_str()!=Some(d.identity.result_hash.as_str())
        || canonical["result_hashes"].as_array().is_none_or(|hashes|!hashes.iter().any(|h|h.as_str()==Some(d.identity.result_hash.as_str())))
        || report["errors"].as_array().is_none_or(|v|!v.is_empty())
        || native["request_id"].as_str()!=Some(meta.request_id.as_str())
        || native["request_hash"].as_str()!=Some(meta.request_hash.as_str())
        || native["source_content_hash"].as_str()!=Some(meta.source_content_hash.as_str())
        || native["source_bundle_id"].as_str()!=Some(d.identity.data_version.as_str())
        || d.identity.data_version!=format!("mdbv3-sha256-{}",meta.source_content_hash) {
        return Err("cash canonical/native/source binding differs".into());
    }
    for v in [&performance,&valuation_result,&valuation_manifest] {
        if v["candidate_id"].as_str()!=Some(d.identity.candidate_id.as_str())
            || v["request_hash"].as_str()!=Some(meta.request_hash.as_str())
            || v["source_content_hash"].as_str()!=Some(meta.source_content_hash.as_str())
            || v["source_bundle_id"].as_str()!=Some(d.identity.data_version.as_str()) {
            return Err("cash control candidate/request/source differs".into());
        }
    }
    if performance["result_hash"].as_str()!=Some(d.identity.result_hash.as_str())
        || performance["money_scale"].as_u64()!=Some(meta.money_scale as u64)
        || performance["opening_cash_atoms"].as_str()!=Some(meta.opening_cash_atoms.as_str())
        || performance["dividend_withholding_tax"].as_str()!=Some(meta.tax_policy.as_str())
        || valuation_result["nav_status"]!="available" || valuation_result["series_complete"]!=true
        || valuation_result["final_nav_atoms"].as_str()!=Some(meta.final_nav_atoms.as_str())
        || valuation_manifest["series_complete"]!=true || valuation_manifest["request_id"].as_str()!=Some(meta.request_id.as_str())
        || valuation_manifest["artifact_file_sha256"].as_str()!=d.tables["cash_valuation_series"].content_hash.strip_prefix("sha256:")
        || projection_manifest["candidate_id"].as_str()!=Some(d.identity.candidate_id.as_str())
        || projection_manifest["input_key"].as_str()!=Some(meta.source_content_hash.as_str())
        || projection_manifest["artifact_file_sha256"].as_str()!=d.tables["cash_execution_projection"].content_hash.strip_prefix("sha256:")
        || projection_manifest["financial_artifact_sha256"].as_str()!=d.tables["cash_financial_events"].content_hash.strip_prefix("sha256:")
        || projection_manifest["trade_summary"]!=meta.trade_summary || meta.trade_summary["available"]!=true
        || meta.trade_summary["net_source"]!="original_cash_reducer_realized_delta_including_allocated_entry_and_exit_fees.v1" {
        return Err("cash control artifacts or report identity differ".into());
    }
    for (role,field) in [("cash_valuation_series","row_count"),("cash_execution_projection","row_count")] {
        let manifest=if role=="cash_valuation_series" {&valuation_manifest} else {&projection_manifest};
        if manifest[field].as_u64()!=Some(d.tables[role].selected_rows as u64){return Err("cash source row count differs".into());}
    }
    let read=|role:&str,candidate:Option<&str>,budget:&mut io::ReadBudget|io::read(root,&d.tables[role],candidate,budget,cancelled);
    let events=read("cash_financial_events",None,budget)?;let lineage=read("cash_fill_lineage",None,budget)?;
    let projection=read("cash_execution_projection",Some(&d.identity.candidate_id),budget)?;
    let original_valuations=read("cash_valuation_series",None,budget)?;let curve=read("cash_equity_curve",Some(&d.identity.candidate_id),budget)?;
    let marks_for_order=financial_mark_keys(&events,&original_valuations)?;
    let valuations=if meta.single_spec.is_some(){single_position_views(d,&original_valuations,&events,&projection,&marks_for_order)?}else{original_valuations};
    let market=read("execution_rows",None,budget)?;let sessions=read("session_windows",None,budget)?;
    if valuations.is_empty() || curve.len()!=valuations.len()+1 {return Err("cash equity anchor or valuation population differs".into());}
    let projected_ids:BTreeSet<_>=projection.iter().filter(|r|r.get("record_kind").and_then(Value::as_str)==Some("fill"))
        .map(|r|io::text(r,"fill_id").map(str::to_owned)).collect::<Result<_,_>>()?;
    let mut lineage_ids=BTreeSet::new();
    for row in &lineage {
        let id=io::text(row,"fill_id")?;io::text(row,"execution_source_row_id")?;io::text(row,"destination_row_id")?;
        if !lineage_ids.insert(id.to_owned()){return Err("duplicate cash fill lineage".into());}
    }
    if lineage_ids!=projected_ids || lineage_ids.len()!=lineage.len(){return Err("cash fill lineage population differs".into());}
    let first=row_atom(&valuations[0],"event_time_ns")?;let last=row_atom(valuations.last().unwrap(),"event_time_ns")?;
    if first%1_000_000!=0 || last%1_000_000!=0 {return Err("cash source clock precision differs".into());}
    let in_range=market.iter().filter_map(|r|match io::millis(r,"event_timestamp") {Ok(t) if t>=first/1_000_000 && t<=last/1_000_000=>Some(Ok(r.clone())),Ok(_)=>None,Err(e)=>Some(Err(e))}).collect::<Result<Vec<_>,_>>()?;
    let bars=super::source::market_clock(d,&in_range,&sessions,cancelled)?;
    if bars.len()!=valuations.len(){return Err("cash valuation and full execution clock counts differ".into());}
    let mut marks=BTreeMap::new();
    for row in &in_range {let id=io::text(row,"source_row_id")?.to_owned();let value=(io::text(row,"symbol")?.to_owned(),io::millis(row,"event_timestamp")?);
        if marks.insert(id,value).is_some(){return Err("duplicate market source identity".into());}}
    let opening:i64=meta.opening_cash_atoms.parse().map_err(|_|"cash opening amount invalid")?;
    let money_units=10f64.powi(meta.money_scale as i32);
    if meta.money_scale>9 || opening<=0 || super::source::utc(io::text(&curve[0],"Time")?)?!=bars[0].open
        || (io::number(&curve[0],"Equity_value")?-opening as f64/money_units).abs()>1e-8*(opening as f64/money_units).abs().max(1.0) {
        return Err("cash original opening anchor differs".into());
    }
    let mut observations=Vec::new();
    for (i,(row,bar)) in valuations.iter().zip(&bars).enumerate() {
        if row_atom(row,"event_time_ns")? != bar.event*1_000_000 || row_atom(row,"available_time_ns")? != bar.available*1_000_000 {
            return Err("cash valuation clock differs from sealed execution clock".into());
        }
        let until=if i+1<bars.len(){bars[i+1].available-1}else{bar.available};
        let obs=observation(d,row,&meta.request_id,&marks,until)?;
        if super::source::utc(io::text(&curve[i+1],"Time")?)?!=bar.event
            || (io::number(&curve[i+1],"Equity_value")?-obs.nav).abs()>1e-8*obs.nav.abs().max(1.0) {
            return Err("cash original equity curve and valuation differ".into());
        }
        observations.push(obs);
    }
    if row_atom(valuations.last().unwrap(),"nav_atoms")?.to_string()!=meta.final_nav_atoms {
        return Err("cash initial or final NAV differs".into());
    }
    let positions:Value=serde_json::from_str(io::text(&valuations[0],"positions_json")?).map_err(|e|e.to_string())?;
    let mut scales=BTreeMap::new();
    for (symbol,p) in positions.as_object().ok_or("cash positions missing")? {
        let spec=ScaleSpec{money_scale:scale(p,"money_scale")?,price_scale:scale(p,"price_scale")?,quantity_scale:scale(p,"quantity_scale")?,
            money_increment:atom(p,"money_increment")?,price_increment:atom(p,"price_increment")?,quantity_increment:atom(p,"quantity_increment")?};
        if spec.money_scale!=meta.money_scale{return Err("cash money scale differs".into());}scales.insert(symbol.clone(),spec);
    }
    let split_proofs=validate_corporate_positions(&events,&projection,&scales)?;
    let verified=verified_cycles(d,&projection,&events,&meta.trade_summary,&d.tables["cash_execution_projection"].content_hash,&d.tables["cash_financial_events"].content_hash,&split_proofs)?;
    let marks=financial_mark_keys(&events,&valuations)?;
    let opening_ns=bars[0].open.checked_mul(1_000_000).ok_or("source opening time overflow")?;
    let mut income=dividend_income(&events,&valuations,&marks,&scales,&meta.tax_policy,opening_ns)?;
    for row in &events {
        if io::text(row, "event_kind")? != "cash_interest_accrual" { continue; }
        let key = (row_atom(row,"effective_time_decimal")?,row_atom(row,"sequence_decimal")?);
        let index = marks.partition_point(|mark| *mark < key);
        if key.0 < opening_ns || index == marks.len() { return Err("interest outside valuation intervals".into()); }
        let event: Value = serde_json::from_str(io::text(row,"canonical_payload")?).map_err(|e|e.to_string())?;
        let accrual: crate::idle_cash_interest::Accrual = serde_json::from_value(event["idle_cash_interest"].clone()).map_err(|e|e.to_string())?;
        let spec = event["instrument"].as_str().and_then(|symbol| scales.get(symbol)).ok_or("interest currency scale missing")?;
        if accrual.amount(spec.money_increment).map_err(|e|e.to_string())? != accrual.interest_atoms {
            return Err("idle cash interest amount differs".into());
        }
        income.push(crate::composition::SourceAccountIncome {observation_index:index, dividend_income:0.0,
            idle_cash_interest:Some(accrual.interest_atoms as f64 / 10f64.powi(spec.money_scale as i32)),
            withholding_tax:None, tax_policy:"not_modeled".into()});
    }
    income.sort_by_key(|row| row.observation_index);
    let (attribution,closed)=attribution(&projection,&events,&valuations,&marks,&verified,income,meta.money_scale,&split_proofs,opening_ns,opening)?;
    Ok(StrategySource {identity:d.identity.clone(),weight_bps:d.weight_bps,period:SamplingPeriod::Fixed{seconds:d.period_seconds},
        valuation_currency:d.valuation_currency.clone(),cash_flow_adjusted:true,observations,closed_asset_trades:Some(closed),attribution:Some(attribution)})
}
