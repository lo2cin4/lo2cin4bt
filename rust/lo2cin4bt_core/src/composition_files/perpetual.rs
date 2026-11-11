//! Saved perpetual source view. Reads authenticated native output only; no execution.
use super::{io, Row, SavedSource};
use crate::composition::{AttributionCycle,ClosedAssetTrade,NavObservation,PositionValuationBasis,SamplingPeriod,SourceAttribution,SourcePnl,StrategySource};
use crate::cash_quantity::{ScaleSpec,price_quantity_to_money};
use serde_json::{json,Value};
use std::collections::{BTreeMap,HashMap,BTreeSet};
use std::path::Path;

fn number(v:&Value,k:&str)->Result<i64,String>{v.get(k).and_then(|x|x.as_str().and_then(|s|s.parse().ok()).or_else(||x.as_i64())).ok_or_else(||format!("perpetual atom missing or invalid: {k}"))}
fn atom(row:&Row,k:&str)->Result<i64,String>{number(&Value::Object(row.clone().into_iter().collect()),k)}
fn object(row:&Row)->Value{Value::Object(row.clone().into_iter().collect())}
fn ms(ns:i64)->Result<i64,String>{if ns<0 || ns%1_000_000!=0 {return Err("perpetual source clock precision differs".into());}Ok(ns/1_000_000)}
fn scale(v:&Value,k:&str)->Result<u32,String>{u32::try_from(number(v,k)?).ok().filter(|n|*n<=9).ok_or_else(||format!("perpetual scale invalid: {k}"))}

pub(super) fn load(root:&Path,d:&SavedSource,budget:&mut io::ReadBudget,cancelled:&dyn Fn()->bool)->Result<StrategySource,String>{
    let meta=d.perpetual.as_ref().ok_or("perpetual metadata missing")?;
    let roles=BTreeSet::from(["canonical","perpetual_result","perpetual_request","market_manifest","execution_equity_curve","perpetual_account_history","perpetual_fills","perpetual_orders","perpetual_trade_cycles","perpetual_valuation_series","execution_rows","session_windows"]);
    if d.tables.keys().map(String::as_str).collect::<BTreeSet<_>>()!=roles || d.symbols.len()!=1 {return Err("perpetual source evidence roles or instrument population differs".into());}
    let prefix=format!("run_snapshots/{}/",d.identity.run_id);
    if d.tables.values().any(|r|!r.relative_path.replace('\\',"/").starts_with(&prefix)){return Err("perpetual evidence belongs to another run".into());}
    let canonical=io::read_control_json(root,&d.tables["canonical"],cancelled)?;
    let matches:Vec<_>=canonical["candidates"].as_array().ok_or("perpetual canonical candidates missing")?.iter().filter(|c|c["strategy_id"].as_str()==Some(d.identity.candidate_id.as_str())).collect();
    if canonical["artifact_type"]!="perpetual_backtest_bundle" || matches.len()!=1 || matches[0]["run_validation"]["status"]!="valid" || matches[0]["run_validation"]["result_validation"]["status"]!="valid"
      || matches[0]["run_validation"]["result_validation"]["result_hash"].as_str()!=Some(d.identity.result_hash.as_str()) || matches[0]["run_validation"]["result_validation"]["errors"].as_array().is_none_or(|v|!v.is_empty()) {
        return Err("perpetual canonical validation differs".into());
    }
    let result=io::read_control_json(root,&d.tables["perpetual_result"],cancelled)?;
    if result["schema_version"]!="perpetual_backtest_result.v1" || result["status"]!="complete" || result["validator"]!="sealed_perpetual_source_journal_and_tables.v1"
      || result["candidate_id"].as_str()!=Some(d.identity.candidate_id.as_str()) || result["request_id"].as_str()!=Some(d.identity.candidate_id.as_str())
      || result["request_hash"].as_str()!=Some(meta.request_hash.as_str()) || result["source_content_hash"].as_str()!=Some(meta.source_content_hash.as_str())
      || d.identity.data_version!=format!("mdbv3-sha256-{}",meta.source_content_hash) || result["source_bundle_id"].as_str()!=Some(d.identity.data_version.as_str()) {
        return Err("perpetual result/source/request binding differs".into());
    }
    let market_manifest=io::read_control_json(root,&d.tables["market_manifest"],cancelled)?;
    let exec=&market_manifest["tables"]["execution_rows"];
    let logical=exec["logical_rows_hash"].as_str().filter(|x|x.len()==64 && x.bytes().all(|b|b.is_ascii_hexdigit())).ok_or("perpetual execution logical hash missing")?;
    if market_manifest["schema_version"]!="market_data_bundle.v3" || market_manifest["seal"]["state"]!="sealed"
      || market_manifest["seal"]["content_hash"].as_str()!=Some(meta.source_content_hash.as_str())
      || exec["logical_rows_hash_algorithm"]!="arrow-logical-row-sha256.v1" || exec["row_count"].as_u64()!=Some(d.tables["execution_rows"].row_count as u64) {
        return Err("perpetual sealed execution manifest differs".into());
    }
    let collection=io::read_control_collection(root,&d.tables["perpetual_request"],cancelled)?;
    let requests=collection.as_array().ok_or("perpetual request collection invalid")?;
    if requests.len()!=d.tables["perpetual_request"].row_count {return Err("perpetual request population differs".into());}
    let bound:Vec<_>=requests.iter().filter(|r|r["request_id"].as_str()==Some(d.identity.candidate_id.as_str()) && r["request_hash"].as_str()==Some(meta.request_hash.as_str())).collect();
    if bound.len()!=1 || bound[0]["simulation"]["account"]["account_type"]!="usdt_perpetual" || bound[0]["simulation"]["account"]["balance_mode"]!="cash" {return Err("perpetual request capability differs".into());}
    let acct=&result["execution_spec"]["account"];let initial=number(acct,"initial_wallet")?;let sc=&acct["scales"];
    let scales=ScaleSpec{money_scale:scale(sc,"money_scale")?,price_scale:scale(sc,"price_scale")?,quantity_scale:scale(sc,"quantity_scale")?,money_increment:number(sc,"money_increment")?,price_increment:number(sc,"price_increment")?,quantity_increment:number(sc,"quantity_increment")?};
    scales.validate().map_err(|e|e.to_string())?;
    if initial<=0 || bound[0]["simulation"]["account"]["starting_balance_atoms"].as_str()!=Some(initial.to_string().as_str())
       || acct["identity"]["candidate_id"].as_str()!=Some(d.identity.candidate_id.as_str()) || acct["identity"]["base_currency"].as_str()!=Some(d.valuation_currency.as_str())
       || acct["identity"]["instrument"].as_str()!=Some(d.symbols[0].as_str()) {return Err("perpetual account identity or initial wallet differs".into());}
    for role in ["execution_equity_curve","perpetual_account_history","perpetual_fills","perpetual_orders","perpetual_trade_cycles","perpetual_valuation_series"] {
        if result["artifacts"][role]["sha256"].as_str()!=Some(d.tables[role].content_hash.as_str()) || result["artifacts"][role]["row_count"].as_u64()!=Some(d.tables[role].selected_rows as u64)
          || matches[0]["run_validation"]["result_validation"]["table_row_counts"][role].as_u64()!=Some(d.tables[role].selected_rows as u64){return Err(format!("perpetual source artifact binding differs: {role}"));}
    }
    let read=|role:&str,candidate:Option<&str>,budget:&mut io::ReadBudget|io::read(root,&d.tables[role],candidate,budget,cancelled);
    let curve=read("execution_equity_curve",Some(&d.identity.candidate_id),budget)?;let journal=read("perpetual_account_history",Some(&d.identity.candidate_id),budget)?;
    let mut fills=read("perpetual_fills",Some(&d.identity.candidate_id),budget)?;let _orders=read("perpetual_orders",Some(&d.identity.candidate_id),budget)?;
    let cycles=read("perpetual_trade_cycles",Some(&d.identity.candidate_id),budget)?;let valuations=read("perpetual_valuation_series",Some(&d.identity.candidate_id),budget)?;
    let market=read("execution_rows",None,budget)?;let sessions=read("session_windows",None,budget)?;
    if valuations.len()<2 || curve.len()!=valuations.len() || journal.is_empty(){return Err("perpetual source valuation population differs".into());}
    let first=ms(atom(&valuations[1],"observation_time_ns")?)?;let last=ms(atom(valuations.last().unwrap(),"observation_time_ns")?)?;
    let in_range=market.iter().filter_map(|r|match io::millis(r,"event_timestamp"){Ok(t) if t>=first&&t<=last=>Some(Ok(r.clone())),Ok(_)=>None,Err(e)=>Some(Err(e))}).collect::<Result<Vec<_>,_>>()?;
    let bars=super::source::market_clock(d,&in_range,&sessions,cancelled)?;
    if bars.len()+1!=valuations.len(){return Err("perpetual valuation and sealed clock count differs".into());}
    // Existing native runtime assigns the single-stream timeline's global
    // ordered index and derives its valuation identity from the sealed logical
    // execution-table hash.  Do not substitute the transport source_row_id.
    let ids:HashMap<String,i64>=market.iter().enumerate().map(|(i,r)|Ok((format!("{logical}::execution::{i}"),io::millis(r,"available_timestamp")?))).collect::<Result<_,String>>()?;
    if ids.len()!=market.len(){return Err("duplicate perpetual source row identity".into());}
    let mut receipts=HashMap::<String,Value>::new();let mut prev_cursor=0u64;let mut max_event_time=0i64;let mut journal_max_times=Vec::with_capacity(journal.len());
    for row in &journal {
        let cursor=row.get("journal_cursor").and_then(Value::as_u64).ok_or("perpetual journal cursor missing")?;
        if cursor!=prev_cursor+1{return Err("perpetual journal cursor is not contiguous".into());}prev_cursor=cursor;
        max_event_time=max_event_time.max(atom(row,"event_time_ns")?);journal_max_times.push(max_event_time);
        let wallet=atom(row,"wallet_atoms")? as i128;let realized=atom(row,"realized_pnl_atoms")? as i128;let fee=atom(row,"fees_atoms")? as i128;let funding=atom(row,"funding_net_atoms")? as i128;
        if fee<0 || wallet != initial as i128+realized-fee+funding || wallet+atom(row,"unrealized_pnl_atoms")? as i128!=atom(row,"equity_atoms")? as i128 {return Err("perpetual journal wallet/equity reconciliation differs".into());}
        let payload:Value=serde_json::from_str(io::text(row,"canonical_payload")?).map_err(|e|e.to_string())?;
        if let Some(rows)=payload["outcome"]["Activation"]["fills"].as_array(){for f in rows {
            let receipt=&f["account_receipt"];let id=receipt["event_id"].as_str().ok_or("perpetual fill receipt id missing")?;
            if receipts.insert(id.to_owned(),receipt.clone()).is_some(){return Err("duplicate perpetual fill receipt".into());}
        }}
    }
    for row in &mut fills {
        let id=io::text(row,"fill_id")?;let receipt=receipts.remove(id).ok_or("perpetual fill receipt not in journal")?;
        if number(&receipt,"fee")?!=atom(row,"fee_atoms")? {return Err("perpetual fill fee differs from receipt".into());}
        row.insert("receipt".into(),receipt);
    }
    if !receipts.is_empty(){return Err("journal has unbound perpetual fills".into());}
    let summary=&result["summary"]["trade_summary"];
    let saved=cycles.iter().map(|c|Ok(crate::perpetual_trade_report::SavedCycle{completed:c.get("completed").and_then(Value::as_bool).ok_or("perpetual cycle completion missing")?,net_realized_atoms:io::text(c,"net_realized_atoms")?.to_owned()})).collect::<Result<Vec<_>,String>>()?;
    let expected:crate::perpetual_trade_report::ExpectedTradeSummary=serde_json::from_value(json!({"completed_count":summary["completed_count"],"winning_count":summary["winning_count"],"completed_net_realized_atoms":summary["completed_net_realized_atoms"]})).map_err(|e|e.to_string())?;
    let source_hash=d.tables["perpetual_trade_cycles"].content_hash.clone();
    let input=crate::perpetual_trade_report::TradeReportInput{percentage_evidence:None,run_id:d.identity.run_id.clone(),candidate_id:d.identity.candidate_id.clone(),source_hash:source_hash.clone(),currency:d.valuation_currency.clone(),money_scale:scales.money_scale,expected_summary:expected,cycles:Some(saved)};
    let evidence=json!({"source_hashes":{"cycles":source_hash,"fills":d.tables["perpetual_fills"].content_hash,"journal":d.tables["perpetual_account_history"].content_hash},"scales":&scales,"cycles":cycles.iter().map(object).collect::<Vec<_>>(),"fill_row_count":fills.len(),"fills":fills.iter().map(object).collect::<Vec<_>>()});
    let verified=crate::perpetual_trade_report::verified_percentage_cycles(&input,&evidence)?;
    let mut cycle_index=HashMap::new();let mut ledger_cycles=Vec::new();
    for row in &cycles {
        let id=io::text(row,"cycle_id")?.to_owned();let i=ledger_cycles.len();if cycle_index.insert(id.clone(),i).is_some(){return Err("duplicate perpetual cycle".into());}
        let entry=ms(atom(row,"entry_time_ns")?)?;let exit=if row.get("completed")==Some(&Value::Bool(true)){Some(ms(atom(row,"exit_time_ns")?)?)}else{None};
        ledger_cycles.push(AttributionCycle{trade_id:id,asset:io::text(row,"instrument")?.to_owned(),side:io::text(row,"side")?.to_owned(),entry_time_ms:entry,exit_time_ms:exit});
    }
    let closed=verified["verified_cycles"].as_array().ok_or("verified perpetual cycles missing")?.iter().map(|v|{let id=v["cycle_id"].as_str().ok_or("verified perpetual cycle id missing")?;let c=&ledger_cycles[*cycle_index.get(id).ok_or("verified perpetual cycle unknown")?];Ok(ClosedAssetTrade{trade_id:id.to_owned(),asset:c.asset.clone(),entry_time_ms:c.entry_time_ms,exit_time_ms:c.exit_time_ms.ok_or("perpetual closed cycle exit missing")?,net_return:v["net_return_fraction"].as_f64().filter(|x|x.is_finite()).ok_or("perpetual return invalid")?})}).collect::<Result<Vec<_>,String>>()?;
    let mut observations=Vec::new();let units=10f64.powi(scales.money_scale as i32);
    for (i,row) in valuations.iter().enumerate(){
        let time=ms(atom(row,"observation_time_ns")?)?;let cursor=row.get("journal_cursor").and_then(Value::as_u64).ok_or("valuation journal cursor missing")? as usize;
        if i==0 {if row.get("opening_equity_anchor")!=Some(&Value::Bool(true)) || cursor!=0 || time!=bars[0].open || atom(row,"wallet_atoms")?!=initial || atom(row,"position_quantity_atoms")?!=0 || atom(row,"equity_atoms")?!=initial{return Err("perpetual initial anchor differs".into());}}
        else {let bar=&bars[i-1];if time!=bar.available || ids.get(io::text(row,"source_row_id")?)!=Some(&time) || cursor>journal.len() || (cursor>0 && journal_max_times[cursor-1]>atom(row,"observation_time_ns")?) {return Err("perpetual valuation source clock/cursor differs".into());}
            if cursor==0 {
                if atom(row,"wallet_atoms")?!=initial || atom(row,"equity_atoms")?!=initial || atom(row,"position_quantity_atoms")?!=0 || atom(row,"position_basis_atoms")?!=0 || atom(row,"realized_pnl_atoms")?!=0 || atom(row,"fees_atoms")?!=0 || atom(row,"funding_net_atoms")?!=0 || atom(row,"unrealized_pnl_atoms")?!=0 {return Err("perpetual pre-journal valuation differs from initial account".into());}
            } else {
                for k in ["wallet_atoms","position_quantity_atoms","position_basis_atoms","realized_pnl_atoms","fees_atoms","funding_net_atoms","mark_price_atoms","unrealized_pnl_atoms","equity_atoms"] {if row.get(k)!=journal[cursor-1].get(k){return Err(format!("perpetual valuation journal state differs: {k}"));}}
            }
        }
        let equity=atom(row,"equity_atoms")?;let wallet=atom(row,"wallet_atoms")?;let unreal=atom(row,"unrealized_pnl_atoms")?;let qty=atom(row,"position_quantity_atoms")?;
        if equity<=0 || wallet as i128+unreal as i128!=equity as i128{return Err("perpetual valuation NAV differs".into());}
        let notional=if qty==0{0}else{let price=atom(row,"mark_price_atoms")?;price_quantity_to_money(price,qty.checked_abs().ok_or("perpetual quantity overflow")?,&scales).map_err(|e|e.to_string())?.checked_mul(qty.signum()).ok_or("perpetual notional overflow")?};
        if super::source::utc(io::text(&curve[i],"Time")?)?!=time || (io::number(&curve[i],"Equity_value")?-equity as f64/units).abs()>1e-8*(equity as f64/units).abs().max(1.0){return Err("perpetual equity curve differs from native valuation".into());}
        let until=if i+1<valuations.len(){ms(atom(&valuations[i+1],"observation_time_ns")?)?-1}else{time};
        observations.push(NavObservation{time_ms:time,valid_until_ms:until,nav:equity as f64/units,long_exposure:Some((notional.max(0)) as f64/equity as f64),short_exposure:Some((-notional.min(0)) as f64/equity as f64),cash_weight:Some(wallet as f64/equity as f64),receivable_weight:Some(0.0),position_value_weight:Some(unreal as f64/equity as f64),valuation_basis:PositionValuationBasis::SeparatePositionValue,asset_weights:Some(BTreeMap::from([(d.symbols[0].clone(),notional as f64/equity as f64)]))});
    }
    let attribution=period_attribution(&journal,&fills,&cycles,&valuations,&cycle_index,initial,scales)?;
    Ok(StrategySource{identity:d.identity.clone(),weight_bps:d.weight_bps,period:SamplingPeriod::Fixed{seconds:d.period_seconds},valuation_currency:d.valuation_currency.clone(),cash_flow_adjusted:true,observations,closed_asset_trades:Some(closed),attribution:Some(attribution)})
}

/// Attribute exact stored journal deltas to the original fill-linked cycles.
/// No fills, prices, funding rates, or terminal trades are reconstructed.
fn period_attribution(journal:&[Row],fills:&[Row],cycles:&[Row],valuations:&[Row],cycle_index:&HashMap<String,usize>,initial:i64,scales:ScaleSpec)->Result<SourceAttribution,String>{
    let mut by_fill=HashMap::new();for row in fills {let id=io::text(row,"fill_id")?.to_owned();if by_fill.insert(id,row).is_some(){return Err("duplicate perpetual fill".into());}}
    let mut definitions=Vec::new();for row in cycles {definitions.push(AttributionCycle{trade_id:io::text(row,"cycle_id")?.to_owned(),asset:io::text(row,"instrument")?.to_owned(),side:io::text(row,"side")?.to_owned(),entry_time_ms:ms(atom(row,"entry_time_ns")?)?,exit_time_ms:if row.get("completed")==Some(&Value::Bool(true)){Some(ms(atom(row,"exit_time_ns")?)?)}else{None}});}
    let mut amounts:BTreeMap<(usize,usize),[i128;4]>=BTreeMap::new();let mut cursor=0usize;let mut active:Option<usize>=None;let mut prev_unreal=0i64;let mut prev_active=None;
    let (mut old_realized,mut old_fee,mut old_funding)=(0i64,0i64,0i64);
    for (at,val) in valuations.iter().enumerate().skip(1){
        let target=val.get("journal_cursor").and_then(Value::as_u64).ok_or("perpetual valuation cursor missing")? as usize;
        if target<cursor || target>journal.len(){return Err("perpetual valuation cursor order differs".into());}
        while cursor<target {
            let row=&journal[cursor];let realized=atom(row,"realized_pnl_atoms")?;let fee=atom(row,"fees_atoms")?;let funding=atom(row,"funding_net_atoms")?;
            let dr=realized.checked_sub(old_realized).ok_or("perpetual realized overflow")?;let df=fee.checked_sub(old_fee).ok_or("perpetual fee overflow")?;let du=funding.checked_sub(old_funding).ok_or("perpetual funding overflow")?;
            if df<0{return Err("perpetual cumulative fee decreased".into());}
            let event:Value=serde_json::from_str(io::text(row,"canonical_payload")?).map_err(|e|e.to_string())?;
            let mut sum_realized=0i128;let mut sum_fee=0i128;
            if let Some(items)=event["outcome"]["Activation"]["fills"].as_array(){for item in items {
                let receipt=&item["account_receipt"];let id=receipt["event_id"].as_str().ok_or("perpetual event receipt missing")?;
                let fill=by_fill.get(id).ok_or("perpetual event fill is not committed")?;
                let opened=number(receipt,"opened_quantity")?;let closed=number(receipt,"closed_quantity")?;let realized_delta=number(receipt,"realized_delta")?;
                let closed_fee=atom(fill,"closed_fee_atoms")?;let open_fee=atom(fill,"open_fee_atoms")?;
                if opened<0 || closed<0 || closed_fee<0 || open_fee<0 || closed_fee as i128+open_fee as i128!=number(receipt,"fee")? as i128 {return Err("perpetual event split fee differs".into());}
                if closed>0 {
                    let id=io::text(fill,"close_cycle_id")?;let i=*cycle_index.get(id).ok_or("perpetual closing cycle missing")?;
                    if active!=Some(i){return Err("perpetual closing cycle differs from active cycle".into());}
                    let a=amounts.entry((at,i)).or_insert([0;4]);a[0]+=realized_delta as i128;a[1]+=closed_fee as i128;
                } else if realized_delta!=0 || closed_fee!=0 {return Err("perpetual realized amount without closing fill".into());}
                if opened>0 {
                    let id=io::text(fill,"open_cycle_id")?;let i=*cycle_index.get(id).ok_or("perpetual opening cycle missing")?;
                    if closed==0 && active.is_some_and(|prior|prior!=i){return Err("perpetual opening cycle differs from active cycle".into());}
                    let gross=price_quantity_to_money(atom(fill,"price_atoms")?,opened,&scales).map_err(|e|e.to_string())?;
                    let a=amounts.entry((at,i)).or_insert([0;4]);a[1]+=open_fee as i128;a[3]+=gross as i128;active=Some(i);
                }
                let q=number(&receipt["after"],"quantity")?;
                if q==0 {active=None;} else if active.is_none(){return Err("perpetual nonflat receipt lacks active cycle".into());}
                sum_realized+=realized_delta as i128;sum_fee+=number(receipt,"fee")? as i128;
            }}
            if sum_realized!=dr as i128 || sum_fee!=df as i128{return Err("perpetual journal fill realized/fee deltas differ".into());}
            if du!=0 {if io::text(row,"event_kind")?!="funding"{return Err("perpetual funding delta has wrong event kind".into());}let i=active.ok_or("perpetual funding has no active cycle")?;amounts.entry((at,i)).or_insert([0;4])[2]+=du as i128;}
            if (atom(row,"position_quantity_atoms")?==0)!=active.is_none(){return Err("perpetual journal position/cycle differs".into());}
            old_realized=realized;old_fee=fee;old_funding=funding;cursor+=1;
        }
        if let Some(i)=prev_active {amounts.entry((at,i)).or_insert([0;4])[0]-=prev_unreal as i128;}
        let unreal=atom(val,"unrealized_pnl_atoms")?;
        if let Some(i)=active {amounts.entry((at,i)).or_insert([0;4])[0]+=unreal as i128;} else if unreal!=0{return Err("flat perpetual valuation has unrealized P&L".into());}
        prev_active=active;prev_unreal=unreal;
    }
    if cursor!=journal.len(){return Err("perpetual journal extends beyond final valuation".into());}
    // The total NAV can reconcile even if two adjacent cycles exchange a fee
    // or funding amount.  Check each completed native cycle independently.
    let mut totals=vec![[0i128;3];cycles.len()];
    for ((_,i),a) in &amounts {for k in 0..3 {totals[*i][k]+=a[k];}}
    for (i,cycle) in cycles.iter().enumerate() {
        if cycle.get("completed")!=Some(&Value::Bool(true)){continue;}
        let realized=atom(cycle,"realized_pnl_atoms")? as i128;
        let fee=atom(cycle,"fees_atoms")? as i128;
        let funding=atom(cycle,"funding_atoms")? as i128;
        let net=atom(cycle,"net_realized_atoms")? as i128;
        if totals[i]!=[realized,fee,funding] || realized-fee+funding!=net {
            return Err(format!("perpetual completed cycle realized/fees/funding/net differs: {}",io::text(cycle,"cycle_id")?));
        }
    }
    let units=10f64.powi(scales.money_scale as i32);
    let flows=amounts.into_iter().filter(|(_,a)|a.iter().any(|n|*n!=0)).map(|((observation_index,cycle_index),a)|SourcePnl{observation_index,cycle_index,gross_pnl:a[0] as f64/units,trade_cost:a[1] as f64/units,borrow_cost:0.0,funding_pnl:a[2] as f64/units,entry_notional:a[3] as f64/units}).collect();
    Ok(SourceAttribution{starting_nav:initial as f64/units,cycles:definitions,flows,account_income:Vec::new()})
}
