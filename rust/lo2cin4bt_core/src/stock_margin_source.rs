//! Independent same-session direction/clock replay from sealed reference and mapping tables.
use std::{collections::BTreeMap,path::Path,fs::File};
use arrow_array::{Array,RecordBatch,StringArray,Float64Array,BooleanArray,TimestampNanosecondArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Value,json};
use crate::{engine_request::EngineRequestV2,market_data_kernel::MarketDataBundleV3};
#[derive(Clone,Debug)]
pub(crate) struct ReferenceDirection {pub source_id:String,pub event:i64,pub available:i64,pub cutoff:i64,pub open:i64,pub weight:Option<Value>}
fn text(b:&RecordBatch,name:&str,i:usize)->Result<String,String> {let a=b.column_by_name(name).and_then(|a|a.as_any().downcast_ref::<StringArray>()).ok_or_else(||format!("reference replay text {name}"))?;if a.is_null(i){return Err(format!("reference replay null {name}"));}Ok(a.value(i).into())}
fn time(b:&RecordBatch,name:&str,i:usize)->Result<i64,String> {let a=b.column_by_name(name).and_then(|a|a.as_any().downcast_ref::<TimestampNanosecondArray>()).ok_or_else(||format!("reference replay time {name}"))?;if a.is_null(i){return Err(format!("reference replay null {name}"));}Ok(a.value(i))}
fn batches(path:&Path)->Result<Vec<RecordBatch>,String> {let reader=ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?.with_batch_size(1024).build().map_err(|e|e.to_string())?;let mut result=Vec::new();let mut n=0;for b in reader {let b=b.map_err(|e|e.to_string())?;n+=b.num_rows();if n>32768 {return Err("reference replay bounded row capacity exceeded".into());}result.push(b);}Ok(result)}
pub(crate) fn clock_available(event:i64,available:i64,cutoff:i64,open:i64)->bool {event.checked_add(1_000_000_000)==Some(available) && available<=cutoff && cutoff<open}
pub(crate) fn same_session_directions(request:&EngineRequestV2,manifest:&MarketDataBundleV3,root:&Path)->Result<BTreeMap<String,ReferenceDirection>,String> {
 let signal=&request.strategy.decision_plan.signals["position_decision"];
 if signal.is_null() {return Ok(BTreeMap::new());}
 let spec=request.strategy.decision_plan.computed_fields.iter().find(|v|v["name"]==signal["field"]).ok_or("reference replay computed field missing")?;
 if spec["op"]!="indicator.momentum" || spec["period"]!=1 || spec["evaluation_domain"]["kind"]!="reference_stream" {return Err("stock same-session supports sealed one-session reference momentum".into());}
 let feature=spec["evaluation_domain"]["feature_id"].as_str().ok_or("reference replay feature missing")?;
 let identity=request.data_requirements.external_features.iter().find(|v|v.feature_id==feature).ok_or("reference replay identity missing")?;
 let identity_json=serde_json::to_value(identity).map_err(|e|e.to_string())?;
 if identity_json["alignment"]["session_relation"]!="same_official_session_label" || identity_json["alignment"]["carry_policy"]!="forbidden" || identity_json["availability"]["lag"]!="PT1S" {return Err("reference replay original session/lag policy differs".into());}
 let table=manifest.tables.reference_rows.get(feature).ok_or("reference replay raw table missing")?;
 let mut raw=Vec::new();
 for b in batches(&root.join(&table.path))? {
  let values=b.column_by_name("value").and_then(|a|a.as_any().downcast_ref::<Float64Array>()).ok_or("reference replay value type")?;
  for i in 0..b.num_rows() {if values.is_null(i) || !values.value(i).is_finite() || values.value(i)<=0.0 {return Err("reference replay nonpositive source".into());}raw.push((text(&b,"source_row_id",i)?,text(&b,"source_session_label",i)?,time(&b,"event_timestamp",i)?,time(&b,"available_timestamp",i)?,values.value(i)));}
 }
 raw.sort_by_key(|r|r.2);let mut sources=BTreeMap::new();let mut previous=None;
 for (id,label,event,available,value) in raw {
  let weight=previous.map(|p:f64|{let key=if value>p {"long_weight"}else if value<p {"short_weight"}else{"flat_weight"};request.strategy.decision_plan.allocation[key].clone()});
  if sources.insert(id.clone(),(label,event,available,weight)).is_some() {return Err("reference replay duplicate source row".into());}previous=Some(value);
 }
 let mapping=manifest.tables.eligibility_mapping.as_ref().ok_or("reference replay mapping missing")?;let mut expected=BTreeMap::new();
 for b in batches(&root.join(&mapping.path))? {
  let eligible=b.column_by_name("eligible").and_then(|a|a.as_any().downcast_ref::<BooleanArray>()).ok_or("reference replay eligible type")?;
  for i in 0..b.num_rows() {
   if text(&b,"feature_id",i)?!=feature || eligible.is_null(i) || !eligible.value(i) {continue;}
   let id=text(&b,"source_row_id",i)?;let destination=text(&b,"destination_session_label",i)?;let source_label=text(&b,"source_session_label",i)?;
   let (label,event,available,weight)=sources.get(&id).ok_or("reference replay mapping source missing")?;
   let cutoff=time(&b,"order_cutoff_timestamp",i)?;let open=time(&b,"destination_open_timestamp",i)?;
   if &source_label!=label || source_label!=destination || *event!=time(&b,"selected_event_timestamp",i)? || *available!=time(&b,"selected_available_timestamp",i)? || !clock_available(*event,*available,cutoff,open) {return Err("reference replay same-session clock/source differs".into());}
   if expected.insert(destination,ReferenceDirection{source_id:id,event:*event,available:*available,cutoff,open,weight:weight.clone()}).is_some() {return Err("reference replay duplicate destination".into());}
  }
 }
 Ok(expected)
}
pub(crate) fn verify_target(expected:&ReferenceDirection,selection:&Value,weight:&Value,open_phase:bool)->Result<(),String> {
 let clock=&selection["source_clock"];
 let parse=|key:&str| clock[key].as_str().ok_or_else(||format!("reference target clock missing {key}")).and_then(|s|crate::bar_aggregation::parse_utc_nanos(s).map_err(|e|e.to_string()));
 if clock["selected_source_row_id"]!=json!(expected.source_id) || parse("selected_event_timestamp")?!=expected.event || parse("selected_available_timestamp")?!=expected.available || parse("decision_cutoff_timestamp")?!=expected.cutoff || parse("destination_open_timestamp")?!=expected.open || (open_phase && expected.weight.as_ref()!=Some(weight)) || (!open_phase && weight!=&json!(0)) {return Err("reference target direction/clock differs from independent raw replay".into());}
 Ok(())
}
