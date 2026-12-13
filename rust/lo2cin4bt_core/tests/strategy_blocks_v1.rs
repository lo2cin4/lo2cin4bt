use lo2cin4bt_core::strategy_compiler::compile;
use serde_json::{json, Value};

fn config() -> Value {
    let mut doc:Value=serde_json::from_str(include_str!("../../../backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json")).unwrap();
    doc.as_object_mut().unwrap().remove("signals");
    doc.as_object_mut().unwrap().remove("computed_fields");
    doc["platform"]["workflow_id"] = json!("single_backtest");
    doc["platform"]["run_type"] = json!("test");
    doc["parameter_domains"] = json!({});
    doc["combo_limits"] = json!({});
    doc["strategy_blocks"] = json!({"version":1,"nodes":[
      {"id":"price","op":"bar.close","version":1},
      {"id":"fast","op":"indicator.sma","version":1,"inputs":["price"],"period":15},
      {"id":"slow","op":"indicator.sma","version":1,"inputs":["price"],"period":100},
      {"id":"up","op":"crosses_above","version":1,"inputs":["fast","slow"]},
      {"id":"down","op":"crosses_below","version":1,"inputs":["fast","slow"]}],
      "entry":"up","exit":"down"});
    doc
}

#[test]
fn lower_into_existing_authoritative_plan() {
    let mut doc = config();
    let first = compile(doc.to_string().as_bytes(), lo2cin4bt_core::strategy_compiler::AdmissionIntent::NewRun).unwrap();
    let req = &first["engine_request"];
    assert_eq!(
        req["strategy"]["decision_plan"]["signals"]["entry"]["field"],
        "fast"
    );
    assert_eq!(req["strategy"]["plan_hash"], req["lineage"]["plan_hash"]);
    assert_eq!(first["block_plan"]["order"].as_array().unwrap().len(), 5);
    doc["strategy_blocks"]["nodes"]
        .as_array_mut()
        .unwrap()
        .reverse();
    let second = compile(doc.to_string().as_bytes(), lo2cin4bt_core::strategy_compiler::AdmissionIntent::NewRun).unwrap();
    assert_eq!(first, second);
    doc["strategy_blocks"]["nodes"][3]["period"] = json!(16);
    let third = compile(doc.to_string().as_bytes(), lo2cin4bt_core::strategy_compiler::AdmissionIntent::NewRun).unwrap();
    assert_ne!(
        req["lineage"]["plan_hash"],
        third["engine_request"]["lineage"]["plan_hash"]
    );
}

#[test]
fn reject_current_open_before_preflight() {
    let mut doc = config();
    doc["fill_model"]["actions"][0]["offset_bars"] = json!(0);
    let error = compile(doc.to_string().as_bytes(), lo2cin4bt_core::strategy_compiler::AdmissionIntent::NewRun).unwrap_err();
    assert!(error.to_string().contains("lookahead"));
}
