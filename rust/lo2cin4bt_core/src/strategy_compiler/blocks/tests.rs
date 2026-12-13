use super::*;
use serde_json::json;

fn base() -> Value {
    json!({"data":{"stream_binding":{"execution_stream_id":"daily","decision_stream_id":"daily"},
 "bar_time":{"streams":[{"stream_id":"daily","timestamp_semantics":{"availability_policy":"bar_close"}}]}},
 "fill_model":{"actions":[{"signal":"entry","offset_bars":1},{"signal":"exit","offset_bars":1}]},
 "strategy_blocks":{"version":1,"nodes":[
 {"id":"price","op":"bar.close","version":1},
 {"id":"fast","op":"indicator.sma","version":1,"inputs":["price"],"period":15},
 {"id":"slow","op":"indicator.sma","version":1,"inputs":["price"],"period":100},
 {"id":"up","op":"crosses_above","version":1,"inputs":["fast","slow"]},
 {"id":"down","op":"crosses_below","version":1,"inputs":["fast","slow"]}],
 "entry":"up","exit":"down"}})
}

#[test]
fn unchanged_legacy() {
    let mut old = json!({"computed_fields":[]});
    let expected = old.clone();
    assert!(lower(&mut old).unwrap().is_none());
    assert_eq!(old, expected);
}
#[test]
fn stable_across_declaration_order_not_parameters() {
    let mut a = base();
    let mut b = a.clone();
    b["strategy_blocks"]["nodes"]
        .as_array_mut()
        .unwrap()
        .reverse();
    let mut c = base();
    c["strategy_blocks"]["nodes"][1]["period"] = json!(20);
    let plan = lower(&mut a).unwrap().unwrap();
    assert_eq!(plan, lower(&mut b).unwrap().unwrap());
    assert_eq!(a, b);
    assert_ne!(plan, lower(&mut c).unwrap().unwrap());
    assert_eq!(a["signals"]["entry"]["op"], "crosses_above");
    assert_eq!(a["computed_fields"].as_array().unwrap().len(), 2);
}
#[test]
fn lowered_cross_uses_shared_computed_fields_and_condition_readiness() {
    use crate::computed_fields::{compute_fields, ComputedFieldSpec};
    use crate::daily_rank::{evaluate_condition_at, ConditionTruth, DailyRankConditionInput};

    let mut config = base();
    config["strategy_blocks"]["nodes"][1]["period"] = json!(1);
    config["strategy_blocks"]["nodes"][2]["period"] = json!(2);
    lower(&mut config).unwrap();
    let specs: Vec<ComputedFieldSpec> =
        serde_json::from_value(config["computed_fields"].clone()).unwrap();
    let entry: DailyRankConditionInput =
        serde_json::from_value(config["signals"]["entry"].clone()).unwrap();
    let fields = compute_fields(&[3., 2., 4.], &BTreeMap::new(), &[], 3, 1, &specs).unwrap();
    assert!(fields["slow"][0].is_nan());
    assert_eq!(fields["slow"][1..], [2.5, 3.]);
    assert_eq!(
        evaluate_condition_at(&entry, &fields, 1, 1, 0).unwrap(),
        ConditionTruth::Unknown
    );
    assert_eq!(
        evaluate_condition_at(&entry, &fields, 2, 1, 0).unwrap(),
        ConditionTruth::True
    );
    assert!(evaluate_condition_at(&entry, &BTreeMap::<String, Vec<f64>>::new(), 0, 1, 0).is_err());
}

#[test]
fn malformed_graphs_fail_closed() {
    for (pointer, value, error) in [
        (
            "/strategy_blocks/nodes/1/inputs/0",
            json!("missing"),
            "missing",
        ),
        ("/strategy_blocks/nodes/1/inputs/0", json!("fast"), "cycle"),
        ("/strategy_blocks/nodes/1/op", json!("plugin"), "unknown"),
        ("/strategy_blocks/nodes/1/version", json!(2), "version"),
        ("/strategy_blocks/nodes/2/id", json!("fast"), "duplicate"),
        ("/strategy_blocks/nodes/2/period", json!(0), "period"),
        ("/strategy_blocks/nodes/3/inputs/1", json!("down"), "type"),
        ("/strategy_blocks/entry", json!("price"), "event"),
        (
            "/data/stream_binding/decision_stream_id",
            json!("other"),
            "align",
        ),
        ("/fill_model/actions/0/offset_bars", json!(0), "lookahead"),
    ] {
        let mut v = base();
        *v.pointer_mut(pointer).unwrap() = value;
        let actual = lower(&mut v).unwrap_err();
        assert!(actual.contains(error), "{pointer}: {actual}");
    }
}
