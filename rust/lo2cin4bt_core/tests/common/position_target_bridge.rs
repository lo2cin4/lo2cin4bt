use lo2cin4bt_core::engine_request::EngineRequestV2;
use lo2cin4bt_core::engine_runtime::prepare_position_target_series;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(crate) fn request(kind: &str) -> EngineRequestV2 {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
    ))
    .unwrap();
    let mut r: EngineRequestV2 = serde_json::from_value(fixture["requests"][0].clone()).unwrap();
    r.data_requirements.symbols = vec!["QQQ".into()];
    r.strategy.profile_contract["allow_short"] = json!(true);
    r.simulation.account.account_type = serde_json::from_value(json!("margin")).unwrap();
    r.simulation.account.starting_balance_atoms = None;
    r.simulation.account.dividend_settlement_policy = None;
    r.simulation.account.dividend_reinvestment_policy = None;
    r.simulation.cash_quantity_capability = None;
    r.simulation.instrument_terms = None;
    r.simulation.risk["allow_short"] = json!(true);
    r.simulation.fill_model["timing"] = json!("timeline");
    r.simulation.fill_model["actions"] = json!([{"signal":"position_decision","action":"apply_position_decision","offset_bars":1,"price":"open"}]);
    r.strategy.decision_plan.computed_fields = serde_json::from_value(if kind == "threshold" { json!([{"name":"decision","op":"math.subtract","source":"close","value":100.0}]) } else { json!([
        {"name":"average","op":format!("indicator.{kind}"),"source":"close","period":2},
        {"name":"spread","op":"math.subtract","source":"close","right_source":"average"},
        {"name":"previous","op":"transform.lag","source":"spread","period":1},
        {"name":"up_now","op":"transform.where","source":"spread","condition":"gt","value":0,"true_value":1,"false_value":0},
        {"name":"up","op":"transform.where","source":"previous","condition":"le","value":0,"true_source":"up_now","false_value":0},
        {"name":"down_now","op":"transform.where","source":"spread","condition":"lt","value":0,"true_value":-1,"false_value":0},
        {"name":"down","op":"transform.where","source":"previous","condition":"ge","value":0,"true_source":"down_now","false_value":0},
        {"name":"decision","op":"math.add","source":"up","right_source":"down"}
    ]) }).unwrap();
    r.strategy.decision_plan.signals = json!({"position_decision":{"kind":"long_short_flat","field":"decision","positive":"long","negative":"short","zero":"no_action","missing":"no_action","same_target_policy":"hold_until_change"}});
    r.strategy.decision_plan.allocation = json!({"method":"position_state","long_weight":0.5,"short_weight":-0.25,"flat_weight":0.0,"target_weight":1.0,"cash_policy":"keep_unallocated_cash"});
    r.strategy.decision_plan.factor_pipeline = json!({});
    r.strategy.decision_plan.selection = json!({});
    r.strategy.decision_plan.rebalance = json!({});
    r.strategy.decision_plan.required_operations = r
        .strategy
        .decision_plan
        .computed_fields
        .iter()
        .map(|v| serde_json::from_value(v["op"].clone()).unwrap())
        .collect();
    // The canonical CONFIG compiler publishes a set, not one declaration per
    // field. This fixture's repeated where fields must do the same.
    r.strategy.decision_plan.required_operations.dedup();
    r.strategy.decision_plan.required_actions =
        serde_json::from_value(json!(["apply_position_decision"])).unwrap();
    r.request_hash = r.computed_hash().unwrap();
    r
}

#[test]
fn sma_ema_and_non_average_configs_produce_exact_targets_through_one_evaluator() {
    for kind in ["sma", "ema", "threshold"] {
        let r = request(kind);
        let series = prepare_position_target_series(
            &r,
            &[100.0, 90.0, 110.0, 80.0, 130.0, 70.0, 140.0],
            &BTreeMap::new(),
            if kind == "threshold" { 0 } else { 2 },
        )
        .unwrap();
        assert!(series.hold_until_change);
        let targets: Vec<_> = series
            .targets
            .iter()
            .map(|t| t.as_ref().map(|w| (w.numerator, w.denominator)))
            .collect();
        assert_eq!(
            &targets[2..],
            &[
                Some((1, 2)),
                Some((-1, 4)),
                Some((1, 2)),
                Some((-1, 4)),
                Some((1, 2))
            ]
        );
        if kind == "threshold" {
            assert_eq!(targets[0], None);
            assert_eq!(targets[1], Some((-1, 4)));
        } else {
            assert_eq!(&targets[..2], &[None, None]);
        }
    }
}

#[test]
fn future_prices_do_not_change_earlier_targets_and_zero_keeps_no_action() {
    for kind in ["sma", "ema", "threshold"] {
        let r = request(kind);
        let start = if kind == "threshold" { 0 } else { 2 };
        let a = prepare_position_target_series(
            &r,
            &[100.0, 90.0, 110.0, 80.0, 130.0, 70.0],
            &BTreeMap::new(),
            start,
        )
        .unwrap();
        let b = prepare_position_target_series(
            &r,
            &[100.0, 90.0, 110.0, 80.0, 1.0, 9999.0],
            &BTreeMap::new(),
            start,
        )
        .unwrap();
        assert_eq!(&a.targets[..4], &b.targets[..4]);
    }
}

#[test]
fn canonical_scientific_weights_are_exact_and_stale_requests_are_rejected() {
    let mut r = request("threshold");
    r.strategy.decision_plan.allocation["long_weight"] = json!(1e-7);
    r.request_hash = r.computed_hash().unwrap();
    let result = prepare_position_target_series(&r, &[101.0], &BTreeMap::new(), 0).unwrap();
    let weight = result.targets[0].as_ref().unwrap();
    assert_eq!((weight.numerator, weight.denominator), (1, 10_000_000));
    r.strategy.decision_plan.allocation["long_weight"] = json!(0.8);
    assert!(prepare_position_target_series(&r, &[101.0], &BTreeMap::new(), 0).is_err());
}
