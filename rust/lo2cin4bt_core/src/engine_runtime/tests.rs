use super::*;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs::File;
use std::time::Instant;

const REQUEST_FIXTURE: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const BUNDLE_FIXTURE: &str =
    include_str!("../../tests/fixtures/market-data-bundle-v2-test-only.json");

fn reference_value_frame(value: Option<f64>, eligible: Option<bool>) -> DataFrame {
    DataFrame::new(
        1,
        vec![
            Series::new("feature".into(), vec![value]).into(),
            Series::new("feature__eligible".into(), vec![eligible]).into(),
        ],
    )
    .expect("reference value fixture")
}

#[test]
fn base_reference_eligible_accepts_only_finite_values() {
    assert_eq!(
        table_reference_numeric_column(
            &reference_value_frame(Some(42.0), Some(true)),
            "feature",
            RuntimeMarketDataTableKind::ReferenceBase,
        )
        .unwrap(),
        vec![42.0]
    );
    assert!(table_reference_numeric_column(
        &reference_value_frame(Some(f64::NAN), Some(true)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceBase,
    )
    .is_err());
    assert!(table_reference_numeric_column(
        &reference_value_frame(None, Some(true)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceBase,
    )
    .is_err());
}

#[test]
fn derived_reference_eligible_accepts_finite_or_explicit_warmup_nan() {
    assert_eq!(
        table_reference_numeric_column(
            &reference_value_frame(Some(42.0), Some(true)),
            "feature",
            RuntimeMarketDataTableKind::ReferenceDerived,
        )
        .unwrap(),
        vec![42.0]
    );
    let warmup = table_reference_numeric_column(
        &reference_value_frame(Some(f64::NAN), Some(true)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceDerived,
    )
    .unwrap();
    assert!(warmup[0].is_nan());
    assert!(table_reference_numeric_column(
        &reference_value_frame(None, Some(true)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceDerived,
    )
    .is_err());
    assert!(table_reference_numeric_column(
        &reference_value_frame(Some(f64::INFINITY), Some(true)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceDerived,
    )
    .is_err());
}

#[test]
fn base_reference_ineligible_requires_null_and_materializes_nan() {
    let missing = table_reference_numeric_column(
        &reference_value_frame(None, Some(false)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceBase,
    )
    .unwrap();
    assert!(missing[0].is_nan());
    assert!(table_reference_numeric_column(
        &reference_value_frame(Some(42.0), Some(false)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceBase,
    )
    .is_err());
}

#[test]
fn derived_reference_ineligible_requires_null_and_materializes_nan() {
    let missing = table_reference_numeric_column(
        &reference_value_frame(None, Some(false)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceDerived,
    )
    .unwrap();
    assert!(missing[0].is_nan());
    assert!(table_reference_numeric_column(
        &reference_value_frame(Some(f64::NAN), Some(false)),
        "feature",
        RuntimeMarketDataTableKind::ReferenceDerived,
    )
    .is_err());
}

#[test]
fn calendar_session_offset_signal_marks_t_minus_eight_sessions() {
    let request = direct_daily_request();
    let entry = serde_json::json!({
        "op": "calendar.session_offset_from_month_end",
        "offset_sessions": -2
    });
    let dates = vec![
        "2024-01-25".to_string(),
        "2024-01-26".to_string(),
        "2024-01-29".to_string(),
        "2024-01-30".to_string(),
        "2024-01-31".to_string(),
        "2024-02-27".to_string(),
        "2024-02-28".to_string(),
        "2024-02-29".to_string(),
    ];

    let signal = calendar_session_offset_signal(&entry, &request, &dates).unwrap();
    let mut column = Series::new("Time".into(), &dates[..5]);
    column.append(&Series::new("Time".into(), &dates[5..])).unwrap();
    assert_eq!(calendar_session_offset_signal(&entry, &request, column.str().unwrap()).unwrap(), signal,
        "chunked borrowed calendar dates must preserve the owned date semantics");
    for offset in [-99, 0, 1] {
        let entry = serde_json::json!({"op":"calendar.session_offset_from_month_end", "offset_sessions":offset});
        assert_eq!(calendar_session_offset_signal(&entry, &request, &dates).map_err(|error| error.to_string()),
            calendar_session_offset_signal(&entry, &request, column.str().unwrap()).map_err(|error| error.to_string()));
    }

    assert_eq!(
        signal,
        vec![false, false, true, false, false, true, false, false]
    );
}

fn direct_daily_request() -> EngineRequestV2 {
    let fixture: Value = serde_json::from_str(REQUEST_FIXTURE).unwrap();
    let mut request: EngineRequestV2 =
        serde_json::from_value(fixture["requests"][0].clone()).unwrap();
    request.data_requirements.symbols = vec!["QQQ".to_string()];
    request.simulation.account.starting_balance = 100.0;
    request.simulation.account.starting_balance_atoms = None;
    request.simulation.account.dividend_settlement_policy = None;
    request.simulation.account.dividend_reinvestment_policy = None;
    request.simulation.cash_quantity_capability = None;
    request.simulation.instrument_terms = None;
    // These legacy direct-runtime tests exercise the normalized weight compiler.
    // The source fixture's physical cash auction policy is not inherited.
    request.simulation.fill_model["price"] = serde_json::json!("close_to_close");
    request
}

fn direct_daily_bundle() -> MarketDataBundleV2 {
    serde_json::from_str(BUNDLE_FIXTURE).unwrap()
}

fn next_open_signal_request(request: EngineRequestV2) -> EngineRequestV2 {
    let mut value = serde_json::to_value(request).unwrap();
    value["strategy"]["decision_plan"] = serde_json::json!({
        "factor_pipeline": {},
        "computed_fields": [],
        "signals": {
            "entry": {"field": "close", "op": "lt", "right": 105.0},
            "exit": {"field": "close", "op": "lt", "right": 0.0},
            "side": "long",
            "target_weight": 1.0
        },
        "selection": {},
        "allocation": {
            "method": "position_state",
            "target_weight": 1.0,
            "cash_policy": "keep_unallocated_cash"
        },
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "required_operations": ["calendar.every_session", "gt", "lt"],
        "required_actions": ["enter", "exit"]
    });
    value["simulation"]["fill_model"]["timing"] = serde_json::json!("timeline");
    value["simulation"]["fill_model"]["actions"] = serde_json::json!([
        {
            "signal": "entry",
            "offset_bars": 1,
            "price": "open",
            "action": "enter"
        },
        {
            "signal": "exit",
            "offset_bars": 1,
            "price": "open",
            "action": "exit"
        }
    ]);
    serde_json::from_value(value).unwrap()
}

fn next_open_position_decision_request(request: EngineRequestV2) -> EngineRequestV2 {
    let mut value = serde_json::to_value(request).unwrap();
    value["strategy"]["decision_plan"] = serde_json::json!({
        "factor_pipeline": {},
        "computed_fields": [
            {"name": "price_minus_sma", "op": "math.subtract", "source": "close", "value": 105.0}
        ],
        "signals": {
            "position_decision": {
                "kind": "long_short_flat",
                "field": "price_minus_sma",
                "positive": "long",
                "negative": "short",
                "zero": "flat",
                "missing": "no_action"
            }
        },
        "selection": {},
        "allocation": {
            "method": "position_state",
            "long_weight": 1.0,
            "short_weight": -1.0,
            "flat_weight": 0.0,
            "target_weight": 1.0,
            "cash_policy": "keep_unallocated_cash"
        },
        "rebalance": {},
        "required_operations": ["math.subtract"],
        "required_actions": ["apply_position_decision"]
    });
    value["strategy"]["profile_contract"]["allow_short"] = serde_json::json!(true);
    value["simulation"]["account"]["account_type"] = serde_json::json!("margin");
    value["simulation"]["risk"]["allow_short"] = serde_json::json!(true);
    value["simulation"]["fill_model"]["timing"] = serde_json::json!("timeline");
    value["simulation"]["fill_model"]["actions"] = serde_json::json!([
        {
            "signal": "position_decision",
            "offset_bars": 1,
            "price": "open",
            "action": "apply_position_decision"
        }
    ]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn multi_level_session_request() -> EngineRequestV2 {
    let mut value = serde_json::to_value(direct_daily_request()).unwrap();
    let provider_id = value["data_requirements"]["provider"]
        .as_str()
        .unwrap()
        .to_string();
    let streams = value["data_requirements"]["bar_time"]["streams"]
        .as_array_mut()
        .unwrap();
    streams.clear();
    let timestamp_semantics = serde_json::json!({
        "timestamp_convention": "bar_close",
        "interval_boundary": "left_open_right_closed",
        "bar_open_time_column": "bar_open_timestamp",
        "bar_close_time_column": "bar_close_timestamp",
        "available_time_column": "available_timestamp",
        "session_label_column": "session_label",
        "availability_policy": "bar_close"
    });
    streams.push(serde_json::json!({
        "stream_id": "execution_1m",
        "role": "execution",
        "source": {"kind": "external", "provider_id": provider_id},
        "bar_spec": {
            "aggregation": "time", "step": 1, "unit": "minute",
            "price_type": "last", "alignment": "session_open"
        },
        "timestamp_semantics": timestamp_semantics.clone()
    }));
    for (stream_id, parent_stream_id, step, unit) in [
        ("derived_5m", "execution_1m", 5, "minute"),
        ("derived_1h", "derived_5m", 1, "hour"),
        ("decision_session", "derived_1h", 1, "day"),
    ] {
        let partial_final_bar_policy = if stream_id == "derived_1h" {
            "emit"
        } else {
            "omit"
        };
        streams.push(serde_json::json!({
            "stream_id": stream_id,
            "role": "decision",
            "source": {
                "kind": "derived",
                "parent_stream_id": parent_stream_id,
                "aggregation_engine": "shared_rust",
                "empty_bar_policy": "omit",
                "partial_first_bar_policy": "omit",
                "partial_final_bar_policy": partial_final_bar_policy
            },
            "bar_spec": {
                "aggregation": "time", "step": step, "unit": unit,
                "price_type": "last", "alignment": "session_open"
            },
            "timestamp_semantics": timestamp_semantics.clone()
        }));
    }
    value["strategy"]["stream_binding"] = serde_json::json!({
        "execution_stream_id": "execution_1m",
        "decision_stream_id": "decision_session"
    });
    for feature in value["data_requirements"]["external_features"]
        .as_array_mut()
        .unwrap()
    {
        feature["alignment"]["destination_execution_stream_id"] = serde_json::json!("execution_1m");
    }
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request = next_open_signal_request(request);
    request.simulation.fill_model["cost"]["transaction_cost"] = serde_json::json!(0.001);
    request.simulation.fill_model["cost"]["slippage"] = serde_json::json!(0.0005);
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn calendar_week_request() -> EngineRequestV2 {
    let mut value = serde_json::to_value(direct_daily_request()).unwrap();
    let streams = value["data_requirements"]["bar_time"]["streams"]
        .as_array_mut()
        .unwrap();
    let timestamp_semantics = streams[0]["timestamp_semantics"].clone();
    streams.push(serde_json::json!({
        "stream_id": "decision_1w",
        "role": "decision",
        "source": {
            "kind": "derived",
            "parent_stream_id": "execution_daily",
            "aggregation_engine": "shared_rust",
            "empty_bar_policy": "omit",
            "partial_first_bar_policy": "omit",
            "partial_final_bar_policy": "omit"
        },
        "bar_spec": {
            "aggregation": "time",
            "step": 1,
            "unit": "week",
            "price_type": "last",
            "alignment": "calendar_period_start"
        },
        "timestamp_semantics": timestamp_semantics
    }));
    value["strategy"]["stream_binding"] = serde_json::json!({
        "execution_stream_id": "execution_daily",
        "decision_stream_id": "decision_1w"
    });
    let request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    next_open_signal_request(request)
}

fn calendar_month_request() -> EngineRequestV2 {
    let mut value = serde_json::to_value(calendar_week_request()).unwrap();
    let stream = value["data_requirements"]["bar_time"]["streams"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|stream| stream["stream_id"] == "decision_1w")
        .unwrap();
    stream["stream_id"] = serde_json::json!("decision_1mo");
    stream["bar_spec"]["unit"] = serde_json::json!("month");
    value["strategy"]["stream_binding"]["decision_stream_id"] = serde_json::json!("decision_1mo");
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn minute_timestamp(day: &str, minute_offset: usize) -> String {
    let total_minutes = 13 * 60 + 30 + minute_offset;
    format!(
        "{day}T{:02}:{:02}:00Z",
        total_minutes / 60,
        total_minutes % 60
    )
}

fn xnys_normal_and_half_day_minute_frames() -> BTreeMap<String, DataFrame> {
    let mut row_keys = Vec::new();
    let mut open_times = Vec::new();
    let mut session_labels = Vec::new();
    let mut sequence = Vec::new();
    let mut open = Vec::new();
    let mut high = Vec::new();
    let mut low = Vec::new();
    let mut close = Vec::new();
    let mut volume = Vec::new();
    let mut global_index = 0usize;
    for (day, minute_count) in [("2024-07-02", 390usize), ("2024-07-03", 210usize)] {
        for minute in 0..minute_count {
            let price = 100.0 + global_index as f64 * 0.01;
            open_times.push(minute_timestamp(day, minute));
            row_keys.push(minute_timestamp(day, minute + 1));
            session_labels.push(day.to_string());
            sequence.push((global_index + 1) as u64);
            open.push(price);
            high.push(price + 0.02);
            low.push(price - 0.02);
            close.push(price + 0.01);
            volume.push(100.0 + minute as f64);
            global_index += 1;
        }
    }
    BTreeMap::from([
        (
            "open".to_string(),
            df!("Time" => row_keys.clone(), "QQQ" => open).unwrap(),
        ),
        (
            "high".to_string(),
            df!("Time" => row_keys.clone(), "QQQ" => high).unwrap(),
        ),
        (
            "low".to_string(),
            df!("Time" => row_keys.clone(), "QQQ" => low).unwrap(),
        ),
        (
            "close".to_string(),
            df!("Time" => row_keys.clone(), "QQQ" => close).unwrap(),
        ),
        (
            "volume".to_string(),
            df!("Time" => row_keys.clone(), "QQQ" => volume).unwrap(),
        ),
        (
            "execution_timeline".to_string(),
            df!(
                "Time" => row_keys.clone(),
                "external_execution_sequence" => sequence,
                "bar_open_timestamp" => open_times,
                "bar_close_timestamp" => row_keys.clone(),
                "available_timestamp" => row_keys,
                "session_label" => session_labels,
            )
            .unwrap(),
        ),
    ])
}

fn daily_frames() -> BTreeMap<String, DataFrame> {
    BTreeMap::from([
        (
            "open".to_string(),
            df!("Time" => &["2024-07-03"], "QQQ" => &[100.0]).unwrap(),
        ),
        (
            "high".to_string(),
            df!("Time" => &["2024-07-03"], "QQQ" => &[102.0]).unwrap(),
        ),
        (
            "low".to_string(),
            df!("Time" => &["2024-07-03"], "QQQ" => &[99.0]).unwrap(),
        ),
        (
            "close".to_string(),
            df!("Time" => &["2024-07-03"], "QQQ" => &[101.0]).unwrap(),
        ),
        (
            "volume".to_string(),
            df!("Time" => &["2024-07-03"], "QQQ" => &[1_000.0]).unwrap(),
        ),
        (
            "execution_timeline".to_string(),
            df!(
                "Time" => &["2024-07-03"],
                "external_execution_sequence" => &[1_u64],
                "bar_open_timestamp" => &["2024-07-03T13:30:00Z"],
                "bar_close_timestamp" => &["2024-07-03T17:00:00Z"],
                "available_timestamp" => &["2024-07-03T17:00:00Z"],
                "session_label" => &["2024-07-03"],
            )
            .unwrap(),
        ),
    ])
}

fn two_session_daily_frames() -> BTreeMap<String, DataFrame> {
    BTreeMap::from([
        (
            "open".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05"], "QQQ" => &[100.0, 110.0]).unwrap(),
        ),
        (
            "high".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05"], "QQQ" => &[102.0, 112.0]).unwrap(),
        ),
        (
            "low".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05"], "QQQ" => &[99.0, 109.0]).unwrap(),
        ),
        (
            "close".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05"], "QQQ" => &[101.0, 111.0]).unwrap(),
        ),
        (
            "volume".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05"], "QQQ" => &[1_000.0, 1_100.0]).unwrap(),
        ),
        (
            "execution_timeline".to_string(),
            df!(
                "Time" => &["2024-07-03", "2024-07-05"],
                "external_execution_sequence" => &[1_u64, 2],
                "bar_open_timestamp" => &[
                    "2024-07-03T13:30:00Z",
                    "2024-07-05T13:30:00Z",
                ],
                "bar_close_timestamp" => &[
                    "2024-07-03T17:00:00Z",
                    "2024-07-05T20:00:00Z",
                ],
                "available_timestamp" => &[
                    "2024-07-03T17:00:00Z",
                    "2024-07-05T20:00:00Z",
                ],
                "session_label" => &["2024-07-03", "2024-07-05"],
            )
            .unwrap(),
        ),
    ])
}

fn three_session_daily_frames() -> BTreeMap<String, DataFrame> {
    BTreeMap::from([
        (
            "open".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05", "2024-07-08"], "QQQ" => &[100.0, 110.0, 120.0]).unwrap(),
        ),
        (
            "high".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05", "2024-07-08"], "QQQ" => &[102.0, 112.0, 122.0]).unwrap(),
        ),
        (
            "low".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05", "2024-07-08"], "QQQ" => &[99.0, 109.0, 119.0]).unwrap(),
        ),
        (
            "close".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05", "2024-07-08"], "QQQ" => &[101.0, 111.0, 121.0]).unwrap(),
        ),
        (
            "volume".to_string(),
            df!("Time" => &["2024-07-03", "2024-07-05", "2024-07-08"], "QQQ" => &[1_000.0, 1_100.0, 1_200.0]).unwrap(),
        ),
        (
            "execution_timeline".to_string(),
            df!(
                "Time" => &["2024-07-03", "2024-07-05", "2024-07-08"],
                "external_execution_sequence" => &[1_u64, 2, 3],
                "bar_open_timestamp" => &["2024-07-03T13:30:00Z", "2024-07-05T13:30:00Z", "2024-07-08T13:30:00Z"],
                "bar_close_timestamp" => &["2024-07-03T17:00:00Z", "2024-07-05T20:00:00Z", "2024-07-08T20:00:00Z"],
                "available_timestamp" => &["2024-07-03T17:00:00Z", "2024-07-05T20:00:00Z", "2024-07-08T20:00:00Z"],
                "session_label" => &["2024-07-03", "2024-07-05", "2024-07-08"]
            )
            .unwrap(),
        ),
    ])
}

fn jan_seed_daily_frames() -> BTreeMap<String, DataFrame> {
    let dates = [
        "2010-01-01",
        "2010-01-02",
        "2010-01-03",
        "2010-01-04",
        "2010-01-05",
        "2010-01-06",
        "2010-01-07",
        "2010-01-08",
    ];
    let opens = [
        "2010-01-01T14:30:00Z",
        "2010-01-02T14:30:00Z",
        "2010-01-03T14:30:00Z",
        "2010-01-04T14:30:00Z",
        "2010-01-05T14:30:00Z",
        "2010-01-06T14:30:00Z",
        "2010-01-07T14:30:00Z",
        "2010-01-08T14:30:00Z",
    ];
    let closes = [
        "2010-01-01T21:00:00Z",
        "2010-01-02T21:00:00Z",
        "2010-01-03T21:00:00Z",
        "2010-01-04T21:00:00Z",
        "2010-01-05T21:00:00Z",
        "2010-01-06T21:00:00Z",
        "2010-01-07T21:00:00Z",
        "2010-01-08T21:00:00Z",
    ];
    let close = [8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0];
    let open = [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0];
    BTreeMap::from([
        ("open".to_string(), df!("Time" => &dates, "QQQ" => &open).unwrap()),
        (
            "high".to_string(),
            df!("Time" => &dates, "QQQ" => &[11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0, 18.0]).unwrap(),
        ),
        (
            "low".to_string(),
            df!("Time" => &dates, "QQQ" => &[7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0]).unwrap(),
        ),
        ("close".to_string(), df!("Time" => &dates, "QQQ" => &close).unwrap()),
        (
            "volume".to_string(),
            df!("Time" => &dates, "QQQ" => &[1_000.0, 1_001.0, 1_002.0, 1_003.0, 1_004.0, 1_005.0, 1_006.0, 1_007.0]).unwrap(),
        ),
        (
            "execution_timeline".to_string(),
            df!(
                "Time" => &dates,
                "external_execution_sequence" => &[1_u64, 2, 3, 4, 5, 6, 7, 8],
                "bar_open_timestamp" => &opens,
                "bar_close_timestamp" => &closes,
                "available_timestamp" => &closes,
                "session_label" => &dates,
            )
            .unwrap(),
        ),
    ])
}

fn jan_seed_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(next_open_signal_request(direct_daily_request())).unwrap();
    value["workflow"]["window"] = serde_json::json!({
        "history_start": "2010-01-01",
        "start": "2010-01-04",
        "end": "2010-01-08"
    });
    value["data_requirements"]["evaluation_policy"] = serde_json::json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": mode
    });
    value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([{
        "name": "sma_3",
        "op": "indicator.sma",
        "source": "close",
        "period": 3
    }]);
    value["strategy"]["decision_plan"]["signals"]["entry"] =
        serde_json::json!({"field": "sma_3", "op": "gt", "right": 0.0});
    value["strategy"]["decision_plan"]["required_operations"] =
        serde_json::json!(["calendar.every_session", "gt", "lt", "indicator.sma"]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_position_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(jan_seed_request(mode)).unwrap();
    value["strategy"]["decision_plan"] = serde_json::json!({
        "factor_pipeline": {},
        "computed_fields": [{
            "name": "sma_3",
            "op": "indicator.sma",
            "source": "close",
            "period": 3
        }],
        "signals": {
            "position_decision": {
                "kind": "long_short_flat",
                "field": "sma_3",
                "positive": "long",
                "negative": "short",
                "zero": "flat",
                "missing": "no_action"
            }
        },
        "selection": {},
        "allocation": {
            "method": "position_state",
            "long_weight": 1.0,
            "short_weight": -1.0,
            "flat_weight": 0.0,
            "target_weight": 1.0,
            "cash_policy": "keep_unallocated_cash"
        },
        "rebalance": {},
        "required_operations": ["indicator.sma"],
        "required_actions": ["apply_position_decision"]
    });
    value["strategy"]["profile_contract"]["allow_short"] = serde_json::json!(true);
    value["simulation"]["account"]["account_type"] = serde_json::json!("margin");
    value["simulation"]["risk"]["allow_short"] = serde_json::json!(true);
    value["simulation"]["fill_model"]["timing"] = serde_json::json!("timeline");
    value["simulation"]["fill_model"]["actions"] = serde_json::json!([{
        "signal": "position_decision",
        "offset_bars": 1,
        "price": "open",
        "action": "apply_position_decision"
    }]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_rank_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(direct_daily_request()).unwrap();
    value["workflow"]["window"] = serde_json::json!({
        "history_start": "2010-01-01",
        "start": "2010-01-04",
        "end": "2010-01-08"
    });
    value["data_requirements"]["evaluation_policy"] = serde_json::json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": mode
    });
    value["strategy"]["profile_contract"]["symbol_count"] = serde_json::json!(1);
    value["strategy"]["profile_contract"]["ranking_key"] = serde_json::json!("momentum_3");
    value["strategy"]["profile_contract"]["holdings_cap"] = serde_json::json!(1);
    value["strategy"]["decision_plan"] = serde_json::json!({
        "factor_pipeline": {},
        "computed_fields": [{
            "name": "momentum_3",
            "op": "indicator.momentum",
            "source": "close",
            "period": 3
        }],
        "signals": {},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "right": 0.0},
            "rank_by": "momentum_3",
            "top_n": 1,
            "rank_order": "desc"
        },
        "allocation": {
            "method": "equal_weight",
            "position_limit": 1.0,
            "cash_policy": "keep_unallocated_cash",
            "long_gross_exposure": 1.0,
            "short_gross_exposure": 0.0
        },
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "required_operations": ["calendar.every_session", "gt", "indicator.momentum"],
        "required_actions": []
    });
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_insufficient_prehistory_request(mut request: EngineRequestV2) -> EngineRequestV2 {
    let mut value = serde_json::to_value(&request).unwrap();
    value["workflow"]["window"] = serde_json::json!({
        "history_start": "2010-01-04",
        "start": "2010-01-04",
        "end": "2010-01-08"
    });
    request = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_ready_but_false_signal_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(jan_seed_request(mode)).unwrap();
    value["strategy"]["decision_plan"]["signals"]["entry"] = serde_json::json!({
        "field": "sma_3",
        "op": "gt",
        "right": 200.0
    });
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_unused_nan_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(jan_seed_request(mode)).unwrap();
    value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([
        {
            "name": "sma_3",
            "op": "indicator.sma",
            "source": "close",
            "period": 3
        },
        {
            "name": "unused_sma",
            "op": "indicator.sma",
            "source": "close",
            "period": 99
        }
    ]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_lag_crossover_request(mode: &str, start: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(jan_seed_request(mode)).unwrap();
    value["workflow"]["window"]["start"] = serde_json::json!(start);
    value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([
        {
            "name": "sma_3",
            "op": "indicator.sma",
            "source": "close",
            "period": 3
        },
        {
            "name": "lag1",
            "op": "transform.lag",
            "source": "sma_3",
            "period": 1
        }
    ]);
    value["strategy"]["decision_plan"]["signals"]["entry"] = serde_json::json!({
        "field": "lag1",
        "op": "crosses_above",
        "right": 0.0
    });
    value["strategy"]["decision_plan"]["required_operations"] = serde_json::json!([
        "calendar.every_session",
        "cross_up",
        "indicator.sma",
        "transform.lag"
    ]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_fallback_short_circuit_request() -> EngineRequestV2 {
    let mut value = serde_json::to_value(jan_seed_request("prehistory")).unwrap();
    value["workflow"]["window"] = serde_json::json!({
        "history_start": "2010-01-04",
        "start": "2010-01-04",
        "end": "2010-01-08"
    });
    value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([
        {
            "name": "sma_3",
            "op": "indicator.sma",
            "source": "close",
            "period": 3
        },
        {
            "name": "filled_sma",
            "op": "transform.fill_missing",
            "source": "sma_3",
            "value": 0.0
        },
        {
            "name": "where_root",
            "op": "transform.where",
            "source": "close",
            "condition": "gt",
            "value": 0.0,
            "true_value": 5.0,
            "false_source": "sma_3"
        }
    ]);
    value["strategy"]["decision_plan"]["signals"]["entry"] = serde_json::json!({
        "all": [
            {"field": "filled_sma", "op": "gt", "right": -1.0},
            {"field": "where_root", "op": "gt", "right": 0.0},
            {"field": "close", "op": "lt", "right": 0.0},
            {"field": "sma_3", "op": "gt", "right": 0.0}
        ]
    });
    value["strategy"]["decision_plan"]["signals"]["exit"] = serde_json::json!({
        "any": [
            {"field": "filled_sma", "op": "gt", "right": -1.0},
            {"field": "where_root", "op": "gt", "right": 0.0},
            {"field": "close", "op": "gt", "right": 0.0},
            {"field": "sma_3", "op": "gt", "right": 0.0}
        ]
    });
    value["strategy"]["decision_plan"]["required_operations"] = serde_json::json!([
        "calendar.every_session",
        "gt",
        "lt",
        "indicator.sma",
        "transform.fill_missing",
        "transform.where"
    ]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_fixed_calendar_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(next_open_signal_request(direct_daily_request())).unwrap();
    value["workflow"]["window"] = serde_json::json!({
        "history_start": "2010-01-01",
        "start": "2010-01-04",
        "end": "2010-01-08"
    });
    value["data_requirements"]["evaluation_policy"] = serde_json::json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": mode
    });
    value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([]);
    value["strategy"]["decision_plan"]["signals"]["entry"] =
        serde_json::json!({"field": "close", "op": "lt", "right": 105.0});
    value["strategy"]["decision_plan"]["required_operations"] =
        serde_json::json!(["calendar.every_session", "lt"]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_unavailable_signal_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(jan_seed_request(mode)).unwrap();
    value["strategy"]["decision_plan"]["signals"]["entry"] = serde_json::json!({
        "not": {
            "field": "sma_3",
            "op": "gt",
            "right": 200.0
        }
    });
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_unavailable_rank_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(jan_seed_rank_request(mode)).unwrap();
    value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([{
        "name": "sma_3",
        "op": "indicator.sma",
        "source": "close",
        "period": 3
    }]);
    value["strategy"]["decision_plan"]["selection"]["eligible"] = serde_json::json!({
        "not": {
            "field": "sma_3",
            "op": "gt",
            "right": 200.0
        }
    });
    value["strategy"]["decision_plan"]["selection"]["rank_by"] = serde_json::json!("close");
    value["strategy"]["decision_plan"]["required_operations"] =
        serde_json::json!(["calendar.every_session", "gt", "indicator.sma"]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_unavailable_reset_timer_request(mode: &str) -> EngineRequestV2 {
    let mut value = serde_json::to_value(next_open_signal_request(direct_daily_request())).unwrap();
    value["workflow"]["window"] = serde_json::json!({
        "history_start": "2010-01-01",
        "start": "2010-01-04",
        "end": "2010-01-08"
    });
    value["data_requirements"]["evaluation_policy"] = serde_json::json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": mode
    });
    value["strategy"]["strategy_profile_id"] = serde_json::json!("calendar_event_portfolio");
    value["strategy"]["profile_contract"] = serde_json::json!({
        "profile_id": "calendar_event_portfolio",
        "preset_id": "",
        "contract_kind": "calendar_event",
        "symbol_count": 1,
        "timeline_actions_defined": true,
        "timeline_actions_count": 3,
        "allocation_method": "fixed_weights"
    });
    value["strategy"]["decision_plan"] = serde_json::json!({
        "factor_pipeline": {},
        "computed_fields": [{
            "name": "sma_3",
            "op": "indicator.sma",
            "source": "close",
            "period": 3
        }],
        "signals": {
            "entry": {
                "field": "sma_3",
                "op": "gt",
                "right": 200.0,
                "not": {
                    "field": "sma_3",
                    "op": "gt",
                    "right": 200.0
                },
                "conflict_policy": "reset_timer_on_reentry_signal"
            }
        },
        "selection": {},
        "allocation": {
            "method": "fixed_weights",
            "weights": {"QQQ": 0.0},
            "cash_policy": "keep_unallocated_cash"
        },
        "rebalance": {"trigger": {"op": "calendar.first_session"}},
        "required_operations": ["calendar.first_session", "gt", "indicator.sma"],
        "required_actions": ["set_target_weights"]
    });
    value["simulation"]["fill_model"]["position_policy"] =
        serde_json::json!({"on_entry_signal_while_holding": "reset_timer"});
    value["simulation"]["fill_model"]["baseline_weights"] = serde_json::json!({"QQQ": 0.0});
    value["simulation"]["fill_model"]["actions"] = serde_json::json!([
        {
            "signal": "rebalance",
            "offset_bars": 0,
            "price": "open",
            "action": "set_target_weights",
            "weights": {"QQQ": 0.0}
        },
        {
            "signal": "entry",
            "offset_bars": 0,
            "price": "open",
            "action": "set_target_weights",
            "weights": {"QQQ": 1.0}
        },
        {
            "signal": "entry",
            "offset_bars": 1,
            "price": "close",
            "action": "set_target_weights",
            "weights": {"QQQ": 0.0}
        }
    ]);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn jan_seed_bundle() -> (MarketDataBundleV2, std::path::PathBuf) {
    let mut bundle = direct_daily_bundle();
    let dates = [
        "2010-01-01",
        "2010-01-02",
        "2010-01-03",
        "2010-01-04",
        "2010-01-05",
        "2010-01-06",
        "2010-01-07",
        "2010-01-08",
    ];
    bundle.row_count = dates.len();
    bundle.time_range.start = dates[0].to_string();
    bundle.time_range.end = dates[dates.len() - 1].to_string();
    let template = bundle.session_windows[0].clone();
    bundle.session_windows = dates
        .iter()
        .map(|date| {
            let mut session = template.clone();
            session.session_label = (*date).to_string();
            session.open_timestamp = format!("{date}T14:30:00Z");
            session.close_timestamp = format!("{date}T21:00:00Z");
            session
        })
        .collect();
    for table in bundle.tables.values_mut() {
        table.row_count = dates.len();
    }
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let temp = std::env::temp_dir().join(format!(
        "lo2cin4bt-f2a-jan-seed-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&temp).unwrap();
    for (name, mut frame) in jan_seed_daily_frames() {
        let path = temp.join(format!("{name}.parquet"));
        ParquetWriter::new(File::create(&path).unwrap())
            .finish(&mut frame)
            .unwrap();
        bundle.tables.get_mut(&name).unwrap().path = Some(path.to_string_lossy().to_string());
    }
    bundle.content_hash = bundle.computed_content_hash().unwrap();
    bundle.bundle_id = format!("mdb-{}", &bundle.content_hash[..16]);
    (bundle, temp)
}

#[test]
fn f2a_a02_cold_start_sma3_next_open_keeps_all_five_scored_nav_rows() {
    let request = jan_seed_request("cold_start");
    let (bundle, temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: request,
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("cold-start Jan 2010 next-open fixture should execute");

    let candidate = &result["results"][0];
    let timeline = &candidate["timeline"];
    let dates = [
        "2010-01-04",
        "2010-01-05",
        "2010-01-06",
        "2010-01-07",
        "2010-01-08",
    ];
    let daily = timeline["daily_events"].as_array().unwrap();
    let events = timeline["events"].as_array().unwrap();
    assert_eq!(daily.len(), dates.len());
    assert_eq!(events.len(), dates.len() * 2);
    for (row, date) in daily.iter().zip(dates) {
        assert_eq!(row["date"], date);
    }
    assert!(daily[..3].iter().all(|row| row["cash_weight"] == 1.0));
    assert!(events[..6]
        .iter()
        .all(|row| row["actions"].as_array().unwrap().is_empty()));
    assert_eq!(events[6]["date"], "2010-01-07T21:00:00Z");
    assert_eq!(events[6]["phase"], "open");
    assert_eq!(events[6]["actions"][0]["action"], "enter");
    assert_eq!(candidate["days"], 5);
    assert_eq!(candidate["active_rebalances"], 1);
    assert_eq!(
        timeline["result_tables"]["equity_curve"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    std::fs::remove_dir_all(temp).unwrap();
}

#[test]
fn f2a_a03_prehistory_seeds_readiness_without_pre_score_financial_output() {
    let (bundle, temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_request("prehistory"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("prehistory Jan 2010 next-open fixture should execute");

    let candidate = &result["results"][0];
    let timeline = &candidate["timeline"];
    let daily = timeline["daily_events"].as_array().unwrap();
    let events = timeline["events"].as_array().unwrap();
    assert_eq!(daily.len(), 5);
    assert_eq!(events.len(), 10);
    assert!(daily
        .iter()
        .all(|row| row["date"].as_str().unwrap() >= "2010-01-04"));
    assert!(events
        .iter()
        .all(|row| row["date"].as_str().unwrap() >= "2010-01-04"));
    assert!(events[0]["actions"].as_array().unwrap().is_empty());
    assert_eq!(events[2]["date"], "2010-01-05T21:00:00Z");
    assert_eq!(events[2]["actions"][0]["action"], "enter");
    assert_eq!(daily[0]["cash_weight"], 1.0);
    assert_eq!(
        timeline["result_tables"]["equity_curve"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    std::fs::remove_dir_all(temp).unwrap();
}

#[test]
fn f2a_a05_cold_seed_isolated_from_prehistory_order_and_future_mutation() {
    let (prehistory_bundle, prehistory_temp) = jan_seed_bundle();
    let _prehistory = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_request("prehistory"),
        market_data_bundle: prehistory_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("prehistory run should not warm a later cold run");
    let _ = std::fs::remove_dir_all(prehistory_temp);

    let (cold_bundle, cold_temp) = jan_seed_bundle();
    let cold = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_request("cold_start"),
        market_data_bundle: cold_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("fresh cold run should execute");
    let _ = std::fs::remove_dir_all(cold_temp);

    let (cold_first_bundle, cold_first_temp) = jan_seed_bundle();
    let cold_first = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_request("cold_start"),
        market_data_bundle: cold_first_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("reverse-order cold run should execute");
    let _ = std::fs::remove_dir_all(cold_first_temp);
    let (prehistory_after_bundle, prehistory_after_temp) = jan_seed_bundle();
    let _prehistory_after = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_request("prehistory"),
        market_data_bundle: prehistory_after_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("prehistory after cold run should execute");
    let _ = std::fs::remove_dir_all(prehistory_after_temp);
    assert_eq!(
        cold["results"][0]["timeline"], cold_first["results"][0]["timeline"],
        "prehistory/cold execution order changed the fresh cold result"
    );

    let (mutated_bundle, mutated_temp) = jan_seed_bundle();
    let mut mutated_close = jan_seed_daily_frames().remove("close").unwrap();
    mutated_close
        .replace(
            "QQQ",
            Series::new(
                "QQQ".into(),
                &[8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 16.0, 17.0],
            )
            .into(),
        )
        .unwrap();
    let mutated_path = mutated_temp.join("close_future_mutated.parquet");
    ParquetWriter::new(File::create(&mutated_path).unwrap())
        .finish(&mut mutated_close)
        .unwrap();
    let mut mutated_bundle = mutated_bundle;
    mutated_bundle.tables.get_mut("close").unwrap().path =
        Some(mutated_path.to_string_lossy().to_string());
    mutated_bundle.content_hash = mutated_bundle.computed_content_hash().unwrap();
    mutated_bundle.bundle_id = format!("mdb-{}", &mutated_bundle.content_hash[..16]);
    let mutated = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_request("cold_start"),
        market_data_bundle: mutated_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("future-mutated cold run should execute");

    let cold_timeline = &cold["results"][0]["timeline"];
    let mutated_timeline = &mutated["results"][0]["timeline"];
    for index in 0..3 {
        assert_eq!(
            cold_timeline["daily_events"][index], mutated_timeline["daily_events"][index],
            "future observation changed earlier NAV at row {index}"
        );
        assert_eq!(
            cold_timeline["events"][index], mutated_timeline["events"][index],
            "future observation changed earlier decision at row {index}"
        );
    }
    assert_eq!(
        cold_timeline["events"][6]["actions"],
        mutated_timeline["events"][6]["actions"]
    );
    let _ = std::fs::remove_dir_all(mutated_temp);
}

#[test]
fn f2a_a06_cold_start_daily_rank_keeps_scored_grid() {
    let (bundle, temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_rank_request("cold_start"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("cold-start daily-rank fixture should execute");
    let candidate = &result["results"][0];
    assert_eq!(candidate["days"], 5);
    assert_eq!(candidate["summary"]["events"].as_array().unwrap().len(), 5);
    assert_eq!(candidate["active_rebalances"], 1);
    assert_eq!(
        candidate["summary"]["events"][3]["selected_indices"],
        serde_json::json!([0])
    );
    assert_eq!(
        candidate["summary"]["events"][0]["selected_indices"],
        serde_json::json!([])
    );
    assert_eq!(
        candidate["summary"]["result_tables"]["equity_curve"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    assert_eq!(
        candidate["summary"]["result_tables"]["holdings"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let _ = std::fs::remove_dir_all(temp);
}

#[test]
fn f2a_a06_cold_start_position_decision_uses_next_open() {
    let (bundle, temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_position_request("cold_start"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("cold-start position-decision fixture should execute");
    let events = result["results"][0]["timeline"]["events"]
        .as_array()
        .unwrap();
    assert!(events[..6]
        .iter()
        .all(|event| event["actions"].as_array().unwrap().is_empty()));
    assert_eq!(events[6]["date"], "2010-01-07");
    assert_eq!(events[6]["phase"], "open");
    assert_eq!(events[6]["actions"][0]["action"], "apply_position_decision");
    assert_eq!(events[6]["actions"][0]["target_weights"]["QQQ"], 1.0);
    let _ = std::fs::remove_dir_all(temp);
}

#[test]
fn f2a_a06_cold_start_fixed_calendar_remains_actionable() {
    let (bundle, temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_fixed_calendar_request("cold_start"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("cold-start fixed/calendar fixture should execute");
    let candidate = &result["results"][0];
    assert_eq!(candidate["days"], 5);
    assert_eq!(candidate["active_rebalances"], 1);
    assert_eq!(
        candidate["timeline"]["daily_events"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    assert_eq!(
        candidate["timeline"]["events"][2]["date"],
        "2010-01-05T21:00:00Z"
    );
    assert_eq!(
        candidate["timeline"]["events"][2]["actions"][0]["action"],
        "enter"
    );
    let _ = std::fs::remove_dir_all(temp);
}

#[test]
fn f2b1_b2_single_asset_signal_not_unavailable_sma_is_non_actionable() {
    let (bundle, temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_unavailable_signal_request("cold_start"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("unavailable signal fixture should execute");
    let candidate = &result["results"][0];
    let events = candidate["timeline"]["events"].as_array().unwrap();
    assert!(events[..6]
        .iter()
        .all(|event| event["actions"].as_array().unwrap().is_empty()));
    assert_eq!(events[6]["date"], "2010-01-07T21:00:00Z");
    assert_eq!(events[6]["actions"][0]["action"], "enter");
    assert_eq!(
        candidate["timeline"]["result_tables"]["equity_curve"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    let _ = std::fs::remove_dir_all(temp);
}

#[test]
fn f2b2b_r1_prehistory_rejects_insufficient_signal_causal_readiness() {
    let (bundle, _temp) = jan_seed_bundle();
    let request = jan_seed_insufficient_prehistory_request(jan_seed_request("prehistory"));
    let error = execute_engine_request(EngineRequestExecutionInput {
        engine_request: request,
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("prehistory must reject an SMA-3 root at the first scored decision");
    assert!(error
        .to_string()
        .contains("prehistory_dependency_not_ready"));
    assert!(error.to_string().contains("sma_3"));
    assert!(error.to_string().contains("decision_row=0"));
}

#[test]
fn f2b2b_r4_prehistory_rejects_insufficient_rank_root() {
    let (bundle, _temp) = jan_seed_bundle();
    let request = jan_seed_insufficient_prehistory_request(jan_seed_rank_request("prehistory"));
    let error = execute_engine_request(EngineRequestExecutionInput {
        engine_request: request,
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("prehistory must reject an unavailable rank root at the first decision");
    assert!(error
        .to_string()
        .contains("prehistory_dependency_not_ready"));
    assert!(error.to_string().contains("momentum_3"));
}

#[test]
fn f2b2b_r4_prehistory_batch_rejects_insufficient_position_root() {
    let (bundle, _temp) = jan_seed_bundle();
    let request = jan_seed_insufficient_prehistory_request(jan_seed_position_request("prehistory"));
    let error = execute_engine_request_batch(EngineRequestBatchExecutionInput {
        engine_requests: vec![request.clone(), request],
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("prehistory batch must reject an unavailable position root");
    assert!(error
        .to_string()
        .contains("prehistory_dependency_not_ready"));
    assert!(error.to_string().contains("sma_3"));
}

#[test]
fn f2b2b_r4_prehistory_batch_rejects_insufficient_signal_root() {
    let (bundle, _temp) = jan_seed_bundle();
    let request = jan_seed_insufficient_prehistory_request(jan_seed_request("prehistory"));
    let error = execute_engine_request_batch(EngineRequestBatchExecutionInput {
        engine_requests: vec![request.clone(), request],
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("prehistory signal batch must reject an unavailable signal root");
    assert!(error
        .to_string()
        .contains("prehistory_dependency_not_ready"));
    assert!(error.to_string().contains("sma_3"));
}

#[test]
fn f2b2b_r2_prehistory_sufficient_roots_keep_next_open_timing() {
    let (position_bundle, _position_temp) = jan_seed_bundle();
    let position = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_position_request("prehistory"),
        market_data_bundle: position_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("sufficient prehistory position root should execute");
    let position_events = position["results"][0]["timeline"]["events"]
        .as_array()
        .unwrap();
    assert_eq!(position_events[6]["date"], "2010-01-07");
    assert_eq!(position_events[6]["phase"], "open");
    assert_eq!(
        position_events[6]["actions"][0]["action"],
        "apply_position_decision"
    );

    let (rank_bundle, _rank_temp) = jan_seed_bundle();
    let rank = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_rank_request("prehistory"),
        market_data_bundle: rank_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("sufficient prehistory rank root should execute");
    assert_eq!(rank["results"][0]["days"], 5);
    assert_eq!(
        rank["results"][0]["summary"]["events"][3]["decision_row"],
        3
    );
}

#[test]
fn f2b2b_r2_prehistory_ready_but_false_signal_succeeds() {
    let (bundle, _temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_ready_but_false_signal_request("prehistory"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("finite but false prehistory signal must remain admissible");
    assert_eq!(result["results"][0]["days"], 5);
}

#[test]
fn f2b2b_r3_prehistory_unused_nan_does_not_reject_ready_root() {
    let (bundle, _temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_unused_nan_request("prehistory"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("a valid unused NaN computed field must not block a ready root");
    assert_eq!(result["results"][0]["days"], 5);
}

#[test]
fn f2b2b_r5_prehistory_lag_crossover_uses_previous_decision_operand() {
    let (insufficient_bundle, _insufficient_temp) = jan_seed_bundle();
    let insufficient = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_lag_crossover_request("prehistory", "2010-01-04"),
        market_data_bundle: insufficient_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("first Jan-04 crossover row lacks the lag1 previous operand");
    assert!(insufficient
        .to_string()
        .contains("prehistory_dependency_not_ready"));
    assert!(insufficient.to_string().contains("lag1"));
    assert!(insufficient.to_string().contains("decision_row=3"));

    let (sufficient_bundle, _sufficient_temp) = jan_seed_bundle();
    let sufficient = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_lag_crossover_request("prehistory", "2010-01-06"),
        market_data_bundle: sufficient_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("Jan-06 crossover has a finite current and previous lag1 operand");
    assert_eq!(sufficient["results"][0]["days"], 3);
    assert_eq!(
        sufficient["results"][0]["timeline"]["daily_events"][0]["date"],
        "2010-01-06"
    );
}

#[test]
fn f2b2b_r5_prehistory_fallback_and_short_circuit_remain_admissible() {
    let (bundle, _temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_fallback_short_circuit_request(),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("finite fill_missing/where and tri-state short-circuit roots must execute");
    assert_eq!(result["results"][0]["days"], 5);
}

#[test]
fn f2b1_b3_rank_unknown_eligibility_does_not_block_later_known_true_selection() {
    let (bundle, temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_unavailable_rank_request("cold_start"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("unavailable rank fixture should execute");
    let candidate = &result["results"][0];
    let events = candidate["summary"]["events"].as_array().unwrap();
    assert!(events[..2]
        .iter()
        .all(|event| event["selected_indices"] == serde_json::json!([])));
    assert!(events[2..]
        .iter()
        .all(|event| event["selected_indices"] == serde_json::json!([0])));
    let holdings = candidate["summary"]["result_tables"]["holdings"]
        .as_array()
        .unwrap();
    assert!(holdings
        .iter()
        .all(|row| row["Time"].as_str().unwrap() >= "2010-01-06"));
    let _ = std::fs::remove_dir_all(temp);
}

#[test]
fn f2b1_b4_calendar_reset_timer_unknown_entry_stays_idle_until_known() {
    let (_bundle, temp) = jan_seed_bundle();
    let request = jan_seed_unavailable_reset_timer_request("cold_start");
    let dates = [
        "2010-01-01",
        "2010-01-02",
        "2010-01-03",
        "2010-01-04",
        "2010-01-05",
        "2010-01-06",
        "2010-01-07",
        "2010-01-08",
    ]
    .into_iter()
    .map(str::to_string)
    .collect::<Vec<_>>();
    let entry_signal = super::calendar_execution::reset_timer_candidate(
        &request,
        Some(&[
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            12.0,
            13.0,
            14.0,
        ]),
        &dates,
        request.strategy.strategy_id.clone(),
        1,
    )
    .expect("calendar evaluator should produce entry signal");
    assert_eq!(
        entry_signal.entry_signal,
        vec![false, false, false, false, false, true, true, true]
    );
    let config = timeline_accounting_config(&request).expect("calendar accounting config");
    let output = crate::run_reset_timer_batch(ResetTimerBatchInput {
        config,
        assets: vec!["QQQ".to_string()],
        dates: dates[3..].to_vec(),
        open: BTreeMap::from([("QQQ".to_string(), vec![13.0, 14.0, 15.0, 16.0, 17.0])]),
        close: BTreeMap::from([("QQQ".to_string(), vec![11.0, 12.0, 13.0, 14.0, 15.0])]),
        baseline_weights: BTreeMap::from([("QQQ".to_string(), 0.0)]),
        event_weights: BTreeMap::from([("QQQ".to_string(), 1.0)]),
        restore_weights: BTreeMap::from([("QQQ".to_string(), 0.0)]),
        entry_offset_bars: 0,
        entry_phase: "open".to_string(),
        restore_phase: "close".to_string(),
        include_full_results: true,
        artifact_output_dir: None,
        artifact_run_id: None,
        candidates: vec![ResetTimerCandidateInput {
            entry_signal: entry_signal.entry_signal[3..].to_vec(),
            ..entry_signal
        }],
    })
    .expect("calendar reset-timer consumer should execute");
    let output = serde_json::to_value(output).unwrap();
    let candidate = &output["results"][0];
    let events = candidate["timeline"]["events"].as_array().unwrap();
    assert_eq!(events[0]["actions"][0]["action"], "set_target_weights");
    assert!(events[..3].iter().all(|event| {
        event["actions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|action| action["reason"] != "reset timer entry")
    }));
    assert!(events[3..].iter().any(|event| event["actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["reason"] == "reset timer entry")));
    let _ = std::fs::remove_dir_all(temp);
}

#[test]
fn f2b1_b4_calendar_fixed_action_remains_independent() {
    let (bundle, temp) = jan_seed_bundle();
    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: jan_seed_fixed_calendar_request("cold_start"),
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("known calendar fixture should execute");
    let candidate = &result["results"][0];
    assert_eq!(
        candidate["timeline"]["events"][2]["actions"][0]["action"],
        "enter"
    );
    let _ = std::fs::remove_dir_all(temp);
}

fn xnys_calendar_week_daily_frames() -> BTreeMap<String, DataFrame> {
    let dates = [
        "2024-03-08",
        "2024-03-11",
        "2024-03-12",
        "2024-03-13",
        "2024-03-14",
        "2024-03-15",
        "2024-03-18",
    ];
    let opens = [
        "2024-03-08T14:30:00Z",
        "2024-03-11T13:30:00Z",
        "2024-03-12T13:30:00Z",
        "2024-03-13T13:30:00Z",
        "2024-03-14T13:30:00Z",
        "2024-03-15T13:30:00Z",
        "2024-03-18T13:30:00Z",
    ];
    let closes = [
        "2024-03-08T21:00:00Z",
        "2024-03-11T20:00:00Z",
        "2024-03-12T20:00:00Z",
        "2024-03-13T20:00:00Z",
        "2024-03-14T20:00:00Z",
        "2024-03-15T20:00:00Z",
        "2024-03-18T20:00:00Z",
    ];
    BTreeMap::from([
        (
            "open".to_string(),
            df!("Time" => &dates, "QQQ" => &[100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.0])
                .unwrap(),
        ),
        (
            "high".to_string(),
            df!("Time" => &dates, "QQQ" => &[102.0, 103.0, 104.0, 105.0, 106.0, 107.0, 108.0])
                .unwrap(),
        ),
        (
            "low".to_string(),
            df!("Time" => &dates, "QQQ" => &[99.0, 100.0, 101.0, 102.0, 103.0, 104.0, 105.0])
                .unwrap(),
        ),
        (
            "close".to_string(),
            df!("Time" => &dates, "QQQ" => &[101.0, 102.0, 103.0, 104.0, 105.0, 106.0, 107.0])
                .unwrap(),
        ),
        (
            "volume".to_string(),
            df!("Time" => &dates, "QQQ" => &[10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0]).unwrap(),
        ),
        (
            "execution_timeline".to_string(),
            df!(
                "Time" => &dates,
                "external_execution_sequence" => &[1_u64, 2, 3, 4, 5, 6, 7],
                "bar_open_timestamp" => &opens,
                "bar_close_timestamp" => &closes,
                "available_timestamp" => &closes,
                "session_label" => &dates,
            )
            .unwrap(),
        ),
    ])
}

fn xnys_calendar_month_daily_frames() -> BTreeMap<String, DataFrame> {
    let dates = ["2024-01-31", "2024-02-01", "2024-02-02", "2024-03-01"];
    let opens = [
        "2024-01-31T14:30:00Z",
        "2024-02-01T14:30:00Z",
        "2024-02-02T14:30:00Z",
        "2024-03-01T14:30:00Z",
    ];
    let closes = [
        "2024-01-31T21:00:00Z",
        "2024-02-01T21:00:00Z",
        "2024-02-02T21:00:00Z",
        "2024-03-01T21:00:00Z",
    ];
    BTreeMap::from([
        (
            "open".to_string(),
            df!("Time" => &dates, "QQQ" => &[100.0, 101.0, 102.0, 103.0]).unwrap(),
        ),
        (
            "high".to_string(),
            df!("Time" => &dates, "QQQ" => &[102.0, 103.0, 104.0, 105.0]).unwrap(),
        ),
        (
            "low".to_string(),
            df!("Time" => &dates, "QQQ" => &[99.0, 100.0, 101.0, 102.0]).unwrap(),
        ),
        (
            "close".to_string(),
            df!("Time" => &dates, "QQQ" => &[101.0, 102.0, 103.0, 104.0]).unwrap(),
        ),
        (
            "volume".to_string(),
            df!("Time" => &dates, "QQQ" => &[1_000.0, 1_100.0, 1_200.0, 1_300.0]).unwrap(),
        ),
        (
            "execution_timeline".to_string(),
            df!(
                "Time" => &dates,
                "external_execution_sequence" => &[1_u64, 2, 3, 4],
                "bar_open_timestamp" => &opens,
                "bar_close_timestamp" => &closes,
                "available_timestamp" => &closes,
                "session_label" => &dates,
            )
            .unwrap(),
        ),
    ])
}

#[test]
fn source_numeric_preflight_shares_chunks_and_rejects_late_invalid_values() {
    let mut prices = Series::new("QQQ".into(), [100.0, 101.0]);
    prices.append(&Series::new("QQQ".into(), [102.0, 103.0])).unwrap();
    let frame = DataFrame::new(4, vec![prices.into()]).unwrap();
    let original = frame.column("QQQ").unwrap().f64().unwrap();
    assert!(original.chunks().len() > 1);
    for validated in [validated_price_column(&frame, "QQQ").unwrap(),
                      table_numeric_values(&frame, "QQQ").unwrap()] {
        let values = validated.f64().unwrap();
        assert_eq!(values.chunks().len(), original.chunks().len());
        for (source, borrowed) in original.downcast_iter().zip(values.downcast_iter()) {
            assert_eq!(source.values().as_ptr(), borrowed.values().as_ptr());
        }
        assert_eq!(values.iter().flatten().collect::<Vec<_>>(), vec![100.0, 101.0, 102.0, 103.0]);
    }
    for bad in [None, Some(f64::NAN), Some(f64::INFINITY), Some(0.0), Some(-1.0)] {
        let mut prices = Series::new("QQQ".into(), [Some(100.0), Some(101.0)]);
        prices.append(&Series::new("QQQ".into(), [Some(102.0), bad])).unwrap();
        let frame = DataFrame::new(4, vec![prices.into()]).unwrap();
        let error = validated_price_column(&frame, "QQQ").unwrap_err().to_string();
        assert!(error.contains("close table contains invalid price for QQQ"));
        assert_eq!(close_prices(&frame, &["QQQ".into()]).unwrap_err().to_string(), error);
        if let Some(value) = bad.filter(|value| value.is_finite()) {
            assert_eq!(table_numeric_column(&frame, "QQQ").unwrap(), vec![100.0, 101.0, 102.0, value]);
        } else {
            assert!(table_numeric_values(&frame, "QQQ").unwrap_err().to_string()
                .contains("feature table contains invalid value for QQQ"));
        }
    }
}

#[test]
fn source_preparation_borrows_time_columns_without_materializing_bars() {
    let opens = Series::new("open".into(), ["2024-07-05T13:30:00Z", "2024-07-05T13:31:00Z"]);
    let closes = Series::new("close".into(), ["2024-07-05T13:31:00Z", "2024-07-05T13:32:00Z"]);
    let sessions = Series::new("session".into(), ["2024-07-05"; 2]);
    let sequence = vec![3, 7];
    let columns = ColumnarSourceBars { stream_id: "execution_minute", sequence: &sequence,
        open_timestamps: opens.str().unwrap(), close_timestamps: closes.str().unwrap(),
        available_timestamps: closes.str().unwrap(), session_labels: sessions.str().unwrap(),
        open: Series::new("open".into(), [100.0, 101.0]).into(),
        high: Series::new("high".into(), [102.0, 103.0]).into(),
        low: Series::new("low".into(), [99.0, 100.0]).into(),
        close: Series::new("close".into(), [101.0, 102.0]).into(),
        volume: Series::new("volume".into(), [10.0, 20.0]).into() };
    for (i, bar) in columns.rows().enumerate() {
        assert_eq!(bar.bar_open_timestamp.as_ptr(), opens.str().unwrap().get(i).unwrap().as_ptr(), "open time cloned");
        assert_eq!(bar.event_timestamp.as_ptr(), closes.str().unwrap().get(i).unwrap().as_ptr(), "close time cloned");
        assert_eq!(bar.available_timestamp.as_ptr(), closes.str().unwrap().get(i).unwrap().as_ptr(), "available time cloned");
        assert_eq!(bar.session_label.as_ptr(), sessions.str().unwrap().get(i).unwrap().as_ptr(), "session label cloned");
    }
    let second = columns.rows().nth(1).unwrap();
    assert_eq!(second.external_execution_sequence, 7);
    assert_eq!((second.open, second.high, second.low, second.close, second.volume),
               (101.0, 103.0, 100.0, 102.0, 20.0));
    let index = ExecutionBarIndex::from_rows(sequence.len(), columns.rows()).unwrap();
    assert_eq!(index.next_eligible(closes.str().unwrap().get(0).unwrap(), 3).unwrap(), 1);
    assert!(index.next_eligible(closes.str().unwrap().get(1).unwrap(), 7).is_err());
    let owned = columns.rows().map(SourceBarView::to_owned).collect::<Vec<_>>();
    assert_eq!(ExecutionBarIndex::new(&owned).unwrap().next_eligible(&owned[0].available_timestamp, 3).unwrap(), 1);
}

#[test]
fn source_preparation_preserves_multiple_symbols_and_decision_metadata() {
    let mut request = direct_daily_request();
    let mut bundle = direct_daily_bundle();
    request.data_requirements.symbols = vec!["AAA".into(), "QQQ".into()];
    bundle.symbols = request.data_requirements.symbols.clone();
    let mut frames = daily_frames();
    for name in ["open", "high", "low", "close", "volume"] {
        let frame = frames.get_mut(name).unwrap();
        let column = frame.column("QQQ").unwrap().clone().with_name("AAA".into());
        frame.with_column(column).unwrap();
    }
    let prepared = prepare_runtime_streams_from_frames(
        &request, &RuntimeMarketDataBundle::from_v2(&bundle), &frames).unwrap();
    assert_eq!(prepared.execution_bars_by_symbol["AAA"], prepared.execution_bars_by_symbol["QQQ"]);
    for symbol in ["AAA", "QQQ"] {
        let bar = &prepared.execution_bars_by_symbol[symbol][0];
        let decision = &prepared.decision_bars_by_symbol[symbol][0];
        assert_eq!(decision.bar_open_timestamp, bar.bar_open_timestamp);
        assert_eq!(decision.event_timestamp, bar.event_timestamp);
        assert_eq!(decision.available_timestamp, bar.available_timestamp);
        assert_eq!(decision.source_execution_sequence, bar.external_execution_sequence);
        assert_eq!(decision.next_execution_index, None);
    }
}

#[test]
fn r3_direct_validation_preserves_clock_and_sequence_rejection() {
    let request=direct_daily_request();
    let bundle=RuntimeMarketDataBundle::from_v2(&direct_daily_bundle());
    let frames=daily_frames();
    assert!(prepare_runtime_streams_with_retention(&request,&bundle,&frames,true).is_ok());
    let (prepared,retained,owned)=prepare_runtime_streams_with_retention(&request,&bundle,&frames,false).unwrap();
    assert!(prepared.is_none());assert_eq!((retained,owned),(0,0));
    {
        let (column,values) = (bundle.execution_stream.timestamp_semantics.available_time_column.clone(),vec!["invalid";frames[&bundle.execution_stream.timeline_table].height()]);
        let mut bad=frames.clone();bad.get_mut(&bundle.execution_stream.timeline_table).unwrap().with_column(Series::new(column.into(),values).into()).unwrap();
        assert!(prepare_runtime_streams_with_retention(&request,&bundle,&bad,true).is_err());
        assert!(prepare_runtime_streams_with_retention(&request,&bundle,&bad,false).is_err());
    }
    let mut bad=frames.clone();let height=bad[&bundle.execution_stream.timeline_table].height();
    bad.get_mut(&bundle.execution_stream.timeline_table).unwrap().with_column(Series::new(bundle.execution_stream.timestamp_semantics.external_execution_sequence_column.clone().into(),vec![None::<u64>;height]).into()).unwrap();
    assert!(prepare_runtime_streams_with_retention(&request,&bundle,&bad,true).is_err());
    assert!(prepare_runtime_streams_with_retention(&request,&bundle,&bad,false).is_err());
}

#[test]
fn direct_daily_preparation_binds_decision_to_execution_without_aggregation() {
    let request = direct_daily_request();
    let bundle = direct_daily_bundle();
    let prepared = prepare_runtime_streams_from_frames(
        &request,
        &RuntimeMarketDataBundle::from_v2(&bundle),
        &daily_frames(),
    )
    .unwrap();

    assert!(!prepared.aggregated);
    assert_eq!(prepared.execution_stream_id, "execution_daily");
    assert_eq!(prepared.decision_stream_id, "execution_daily");
    assert_eq!(prepared.execution_bars_by_symbol["QQQ"].len(), 1);
    assert_eq!(prepared.decision_bars_by_symbol["QQQ"].len(), 1);
    assert_eq!(
        prepared.decision_bars_by_symbol["QQQ"][0].next_execution_index,
        None
    );
}

#[test]
fn trusted_event_file_source_preserves_action_audit_and_duplicate_rejection() {
    use crate::timeline::event_sources::TimelineEventSource;
    use crate::result_validator::{JsonLinesResultRows,JsonLinesResultWriter};
    let request=next_open_signal_request(direct_daily_request());
    let mut bundle=direct_daily_bundle();bundle.row_count=2;
    for table in bundle.tables.values_mut() {table.row_count=2;}
    let mut second=bundle.session_windows[0].clone();
    second.session_label="2024-07-05".into();second.open_timestamp="2024-07-05T13:30:00Z".into();second.close_timestamp="2024-07-05T20:00:00Z".into();
    bundle.session_windows.push(second);
    let prepared=prepare_runtime_streams_from_frames(&request,&RuntimeMarketDataBundle::from_v2(&bundle),&two_session_daily_frames()).unwrap();
    let candidate=SingleAssetSignalCandidateInput {candidate_id:"source:single_backtest:fixed".into(),resolved_params:BTreeMap::new(),
        entry_signal:vec![true,true],exit_signal:vec![false,false],target_weight:1.0};
    let bars=&prepared.execution_bars_by_symbol["QQQ"];
    let summary=crate::signal_timeline::run_single_asset_next_open_signal_timeline(crate::signal_timeline::SingleAssetNextOpenSignalInput {
        config:crate::timeline::TimelineAccountingConfig {
            session_label_by_event_time:bars.iter().map(|bar|(bar.event_timestamp.clone(),bar.session_label.clone())).collect(),
            ..Default::default()
        },asset:"QQQ".into(),
        dates:bars.iter().map(|bar|bar.event_timestamp.clone()).collect(),
        open:bars.iter().map(|bar|bar.open).collect(),close:bars.iter().map(|bar|bar.close).collect(),
        entry_signal:candidate.entry_signal.clone(),exit_signal:candidate.exit_signal.clone(),target_weight:1.0,
    }).unwrap();
    let directory=tempfile::tempdir().unwrap();
    for duplicate in [false,true] {
        let mut events=summary.events.clone();
        if duplicate {events.push(events.iter().find(|event|!event.actions.is_empty()).unwrap().clone());}
        let timeline=crate::signal_timeline::TrustedSignalTimeline::Inline {events:events.clone(),rebalance_audit:summary.result_tables.rebalance_audit.clone(),rebalance_trades:summary.result_tables.rebalance_trades.clone()};
        let mut writer=JsonLinesResultWriter::create(directory.path().join(format!("events-{duplicate}.jsonl")),65536).unwrap();
        for event in &events {writer.append_serializable(event).unwrap();}
        let source=writer.finish().unwrap();
        let mut old_audit=build_bar_time_audit(&request,&prepared).unwrap();let mut audit=old_audit.clone();
        let old=attach_bar_time_action_evidence(&mut old_audit,&candidate,&timeline,"QQQ");
        let actual=position_decision::attach_bar_time_action_evidence_from_source(&mut audit,&candidate,&source,"QQQ",&||false);
        match (actual,old) {
            (Ok(actual),Ok(old))=>{assert_eq!(format!("{actual:?}"),format!("{old:?}"));
                assert_eq!(serde_json::to_value(audit).unwrap(),serde_json::to_value(old_audit).unwrap());},
            (Err(actual),Err(old))=>assert_eq!(actual.to_string(),old.to_string()),
            _=>panic!("event source and slice disagree"),
        }
        if !duplicate {
            let mut rebalance_writer=JsonLinesResultWriter::create(directory.path().join("rebalance.jsonl"),65536).unwrap();
            for row in &summary.result_tables.rebalance_audit {rebalance_writer.append(row).unwrap();}
            let rebalance=rebalance_writer.finish().unwrap();
            let mut trade_writer=JsonLinesResultWriter::create(directory.path().join("trades.jsonl"),65536).unwrap();
            for row in &summary.result_tables.rebalance_trades {trade_writer.append(row).unwrap();}
            let trades=trade_writer.finish().unwrap();
            let expected=position_decision::materialize_and_validate_candidate_audit(&request,&prepared,&candidate,&timeline,&summary.result_validation,bars,"QQQ").unwrap();
            let actual=position_decision::materialize_and_validate_candidate_audit_sources(&request,&prepared,&candidate,&source,&rebalance,&trades,&summary.result_validation,bars,"QQQ",&||false).unwrap();
            assert_eq!(actual.0,expected.0);
            assert_eq!(serde_json::to_value(actual.1).unwrap(),serde_json::to_value(expected.1).unwrap());
        }
        let canceled=std::cell::Cell::new(false);let mut seen=0;
        assert!(matches!(source.visit_events(&||canceled.get(),&mut |_| {seen+=1;canceled.set(true);Ok(())}),
            Err(crate::timeline::TimelineAccountingError::Canceled)));
        assert_eq!(seen,1);
        seen=0;
        assert!(source.visit_events(&||false,&mut |_| {seen+=1;Err(crate::timeline::TimelineAccountingError::InvalidAction("sink failure".into()))}).is_err());
        assert_eq!(seen,1);
    }
    let missing=JsonLinesResultRows::new(directory.path().join("missing.jsonl"),1,1024);
    let mut audit=build_bar_time_audit(&request,&prepared).unwrap();
    assert!(matches!(position_decision::attach_bar_time_action_evidence_from_source(&mut audit,&candidate,&missing,"QQQ",&||true),Err(EngineRuntimeError::Canceled)));
}

#[test]
fn terminal_signal_is_not_mapped_into_the_execution_kernel() {
    let request = next_open_signal_request(direct_daily_request());
    let mut bundle = direct_daily_bundle();
    bundle.row_count = 2;
    for table in bundle.tables.values_mut() {
        table.row_count = 2;
    }
    let mut second_session = bundle.session_windows[0].clone();
    second_session.session_label = "2024-07-05".to_string();
    second_session.open_timestamp = "2024-07-05T13:30:00Z".to_string();
    second_session.close_timestamp = "2024-07-05T20:00:00Z".to_string();
    bundle.session_windows.push(second_session);
    let prepared = prepare_runtime_streams_from_frames(
        &request,
        &RuntimeMarketDataBundle::from_v2(&bundle),
        &two_session_daily_frames(),
    )
    .unwrap();
    let decisions = &prepared.decision_bars_by_symbol["QQQ"];
    let candidate = SingleAssetSignalCandidateInput {
        candidate_id: "terminal_contract:single_backtest:fixed".to_string(),
        resolved_params: BTreeMap::new(),
        entry_signal: vec![true, false],
        exit_signal: vec![false, false],
        target_weight: 1.0,
    };
    let remapped = remap_signal_candidate_to_execution(candidate.clone(), decisions, 2).unwrap();
    assert_eq!(remapped.entry_signal, vec![true, false]);

    let mut terminal_signal = candidate;
    terminal_signal.entry_signal[1] = true;
    let remapped_terminal =
        remap_signal_candidate_to_execution(terminal_signal, decisions, 2).unwrap();
    assert_eq!(remapped_terminal.entry_signal, vec![true, false]);
}

#[test]
fn signal_bar_time_audit_rejects_risk_generated_fills_but_allows_margin() {
    let mut drawdown = next_open_signal_request(direct_daily_request());
    drawdown.simulation.risk["max_drawdown"] = serde_json::json!(0.1);
    let error = validate_next_open_signal_actions(&drawdown).unwrap_err();
    assert!(matches!(error, EngineRuntimeError::UnsupportedProfile(_)));
    assert!(error.to_string().contains("risk-generated"));

    let mut margin = next_open_signal_request(direct_daily_request());
    margin.simulation.account.account_type = crate::engine_request::AccountType::Margin;
    assert!(validate_next_open_signal_actions(&margin).is_ok());
}

#[test]
fn direct_daily_active_signal_uses_validated_next_execution_open_audit() {
    let request = next_open_signal_request(direct_daily_request());
    let mut bundle = direct_daily_bundle();
    bundle.row_count = 2;
    for table in bundle.tables.values_mut() {
        table.row_count = 2;
    }
    let mut second_session = bundle.session_windows[0].clone();
    second_session.session_label = "2024-07-05".to_string();
    second_session.open_timestamp = "2024-07-05T13:30:00Z".to_string();
    second_session.close_timestamp = "2024-07-05T20:00:00Z".to_string();
    bundle.session_windows.push(second_session);
    let runtime_bundle = RuntimeMarketDataBundle::from_v2(&bundle);
    let prepared =
        prepare_runtime_streams_from_frames(&request, &runtime_bundle, &two_session_daily_frames())
            .unwrap();

    let result = execute_single_asset_signal(
        RuntimeEngineRequestExecutionInput {
            engine_request: request,
            market_data_bundle: runtime_bundle,
            artifact_output_dir: None,
            artifact_run_id: None,
        },
        &prepared,
    )
    .unwrap();

    let audit = &result["bar_time_audit"];
    assert_eq!(audit["aggregated"], false);
    assert_eq!(audit["mapping_count"], 1);
    assert_eq!(audit["terminal_decision_count"], 1);
    assert_eq!(
        audit["mappings"][0]["decision_event_time"],
        "2024-07-03T17:00:00Z"
    );
    assert_eq!(
        audit["mappings"][0]["execution_bar_open_time"],
        "2024-07-05T13:30:00Z"
    );
    assert_eq!(audit["mappings"][0]["external_execution_sequence"], 2);
    assert_eq!(audit["mappings"][0]["execution_open_price"], 110.0);
    assert_eq!(result["results"][0]["active_rebalances"], 1);
}

#[test]
fn simultaneous_signal_exit_priority_resolves_conflict_without_lookahead() {
    let mut request = next_open_signal_request(direct_daily_request());
    request.strategy.decision_plan.signals["exit"] = serde_json::json!({
        "field": "close",
        "op": "gt",
        "right": 0.0
    });
    request.simulation.fill_model["position_policy"]["simultaneous_signal_policy"] =
        serde_json::json!("exit_priority");

    let mut bundle = direct_daily_bundle();
    bundle.row_count = 2;
    for table in bundle.tables.values_mut() {
        table.row_count = 2;
    }
    let mut second_session = bundle.session_windows[0].clone();
    second_session.session_label = "2024-07-05".to_string();
    second_session.open_timestamp = "2024-07-05T13:30:00Z".to_string();
    second_session.close_timestamp = "2024-07-05T20:00:00Z".to_string();
    bundle.session_windows.push(second_session);
    let runtime_bundle = RuntimeMarketDataBundle::from_v2(&bundle);
    let prepared =
        prepare_runtime_streams_from_frames(&request, &runtime_bundle, &two_session_daily_frames())
            .unwrap();

    let result = execute_single_asset_signal(
        RuntimeEngineRequestExecutionInput {
            engine_request: request,
            market_data_bundle: runtime_bundle,
            artifact_output_dir: None,
            artifact_run_id: None,
        },
        &prepared,
    )
    .expect("explicit exit_priority should resolve the same-bar conflict");

    assert_eq!(result["results"][0]["active_rebalances"], 0);
    assert_eq!(
        result["bar_time_audit"]["mappings"][0]["signal_action"],
        "exit"
    );
    assert_eq!(
        result["bar_time_audit"]["mappings"][0]["action_status"],
        "no_op"
    );
    let check = result["results"][0]["result_validation"]["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["check_id"] == "bar_time_no_look_ahead")
        .unwrap();
    assert_eq!(check["status"], "passed");
}

#[test]
fn unspecified_simultaneous_signal_policy_preserves_reject_semantics() {
    let (entry, exit) = super::position_decision::resolve_simultaneous_signal_policy(
        vec![true],
        vec![true],
        "reject",
    )
    .expect("reject is the canonical unspecified-policy behavior");

    assert_eq!(entry, vec![true]);
    assert_eq!(exit, vec![true]);
}

#[test]
fn signed_position_decision_executes_at_next_open_and_holds_direction() {
    let request = next_open_position_decision_request(direct_daily_request());
    let mut bundle = direct_daily_bundle();
    bundle.row_count = 3;
    bundle.time_range.start = "2024-07-03".to_string();
    bundle.time_range.end = "2024-07-08".to_string();
    for table in bundle.tables.values_mut() {
        table.row_count = 3;
    }
    let mut second_session = bundle.session_windows[0].clone();
    second_session.session_label = "2024-07-05".to_string();
    second_session.open_timestamp = "2024-07-05T13:30:00Z".to_string();
    second_session.close_timestamp = "2024-07-05T20:00:00Z".to_string();
    bundle.session_windows.push(second_session);
    let mut third_session = bundle.session_windows[1].clone();
    third_session.session_label = "2024-07-08".to_string();
    third_session.open_timestamp = "2024-07-08T13:30:00Z".to_string();
    third_session.close_timestamp = "2024-07-08T20:00:00Z".to_string();
    bundle.session_windows.push(third_session);
    let temp = std::env::temp_dir().join(format!(
        "lo2cin4bt-next-open-position-decision-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&temp).unwrap();
    for (name, frame) in three_session_daily_frames() {
        let path = temp.join(format!("{name}.parquet"));
        let mut frame = frame;
        ParquetWriter::new(File::create(&path).unwrap())
            .finish(&mut frame)
            .unwrap();
        bundle.tables.get_mut(&name).unwrap().path = Some(path.to_string_lossy().to_string());
    }
    bundle.content_hash = bundle.computed_content_hash().unwrap();
    bundle.bundle_id = format!("mdb-{}", &bundle.content_hash[..16]);
    let runtime_bundle = RuntimeMarketDataBundle::from_v2(&bundle);
    let result = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: request,
        market_data_bundle: runtime_bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("signed position decision should execute");

    let events = &result["results"][0]["timeline"]["events"];
    assert!(events[0]["actions"].as_array().unwrap().is_empty());
    assert_eq!(events[2]["actions"][0]["action"], "apply_position_decision");
    assert_eq!(events[2]["actions"][0]["target_weights"]["QQQ"], -1.0);
    assert_eq!(events[2]["active_positions"], 1);
    assert_eq!(events[4]["actions"][0]["target_weights"]["QQQ"], 1.0);
    std::fs::remove_dir_all(temp).unwrap();
}

#[test]
fn signed_position_zero_no_action_keeps_the_existing_target() {
    let mut request = next_open_position_decision_request(direct_daily_request());
    request.strategy.decision_plan.signals["position_decision"]["zero"] =
        serde_json::json!("no_action");
    request.request_hash = request.computed_hash().unwrap();
    request.validate().unwrap();
    let closes = [110.0, 110.0, 105.0, 100.0, 100.0, 105.0, 110.0];
    let candidate =
        position_decision_same_session_candidate(&request, &closes, &BTreeMap::new(), &crate::computed_fields::DateView::Slice(&[]), 0).unwrap();
    assert_eq!(
        candidate.entry_signal,
        [true, true, false, true, true, false, true]
    );
    for (actual, expected) in
        candidate
            .position_weight_series
            .iter()
            .zip([1.0, 1.0, f64::NAN, -1.0, -1.0, f64::NAN, 1.0])
    {
        assert!(actual == &expected || (actual.is_nan() && expected.is_nan()));
    }

    request.strategy.decision_plan.signals["position_decision"]["zero"] = serde_json::json!("flat");
    request.request_hash = request.computed_hash().unwrap();
    let flat =
        position_decision_same_session_candidate(&request, &closes, &BTreeMap::new(), &crate::computed_fields::DateView::Slice(&[]), 0).unwrap();
    assert!(flat.entry_signal[2]);
    assert_eq!(flat.position_weight_series[2], 0.0);
}

#[test]
fn grouped_signal_batch_keeps_candidate_specific_audits_and_validation() {
    let mut first = next_open_signal_request(direct_daily_request());
    first.request_id = "request-active".to_string();
    first.strategy.base_strategy_id = "candidate-active".to_string();
    first.strategy.strategy_id = "candidate-active:single_backtest:fixed".to_string();
    first.strategy.decision_plan.signals["entry"]["right"] = serde_json::json!(200.0);
    first.request_hash = first.computed_hash().unwrap();
    let mut second = first.clone();
    second.request_id = "request-inactive".to_string();
    second.strategy.base_strategy_id = "candidate-inactive".to_string();
    second.strategy.strategy_id = "candidate-inactive:single_backtest:fixed".to_string();
    second.strategy.decision_plan.signals["entry"]["right"] = serde_json::json!(100.0);
    second.request_hash = second.computed_hash().unwrap();

    let mut bundle = direct_daily_bundle();
    bundle.row_count = 2;
    bundle.time_range.start = "2024-07-03".to_string();
    bundle.time_range.end = "2024-07-05".to_string();
    for table in bundle.tables.values_mut() {
        table.row_count = 2;
    }
    let mut second_session = bundle.session_windows[0].clone();
    second_session.session_label = "2024-07-05".to_string();
    second_session.open_timestamp = "2024-07-05T13:30:00Z".to_string();
    second_session.close_timestamp = "2024-07-05T20:00:00Z".to_string();
    bundle.session_windows.push(second_session);
    let temp =
        std::env::temp_dir().join(format!("lo2cin4bt-grouped-signal-{}", std::process::id()));
    std::fs::create_dir_all(&temp).unwrap();
    for (name, frame) in two_session_daily_frames() {
        let path = temp.join(format!("{name}.parquet"));
        let mut frame = frame;
        ParquetWriter::new(File::create(&path).unwrap())
            .finish(&mut frame)
            .unwrap();
        bundle.tables.get_mut(&name).unwrap().path = Some(path.to_string_lossy().to_string());
    }
    bundle.content_hash = bundle.computed_content_hash().unwrap();
    bundle.bundle_id = format!("mdb-{}", &bundle.content_hash[..16]);

    let result = execute_engine_request_batch(EngineRequestBatchExecutionInput {
        engine_requests: vec![first, second],
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    assert_eq!(result["execution_mode"], "grouped");
    assert_eq!(result["shape"], "signal_timeline");
    assert_eq!(result["derived_bar_cache"]["build_count"], 1);
    assert_eq!(result["derived_bar_cache"]["candidate_count"], 2);
    assert_eq!(result["derived_bar_cache"]["enabled"], false);
    assert!(result["derived_bar_cache"]["market_data_bundle_hash"]
        .as_str()
        .is_some_and(|value| value.len() == 64));
    assert!(result["derived_bar_cache"]["stream_graph_hash"]
        .as_str()
        .is_some_and(|value| value.len() == 64));
    assert_eq!(result["bar_time_audits"].as_array().unwrap().len(), 2);
    assert_eq!(
        result["bar_time_audits"][0]["candidate_id"],
        "candidate-active:single_backtest:fixed"
    );
    assert_eq!(
        result["bar_time_audits"][0]["audit"]["mappings"][0]["signal_action"],
        "enter"
    );
    assert_eq!(
        result["bar_time_audits"][0]["audit"]["terminal_decisions"][0]["status"],
        "skipped"
    );
    assert_eq!(
        result["bar_time_audits"][0]["audit"]["terminal_decisions"][0]["reason"],
        "no_eligible_next_execution_bar"
    );
    assert!(result["bar_time_audits"][0]["audit"]["terminal_decisions"][0]["action_id"].is_null());
    assert!(
        result["bar_time_audits"][0]["audit"]["terminal_decisions"][0]["eligible_fill_id"]
            .is_null()
    );
    assert!(result["bar_time_audits"][1]["audit"]["mappings"][0]["signal_action"].is_null());
    assert_eq!(
        result["bar_time_audits"][1]["audit"]["terminal_decisions"][0]["status"],
        "no_signal"
    );
    for candidate in result["result"]["results"].as_array().unwrap() {
        let checks = candidate["result_validation"]["checks"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|check| check["check_id"] == "bar_time_no_look_ahead")
            .count();
        assert_eq!(checks, 1);
        assert_eq!(
            candidate["result_validation"],
            candidate["timeline"]["result_validation"]
        );
    }
    std::fs::remove_dir_all(temp).unwrap();
}

#[test]
fn summary_only_signal_batch_artifact_hashes_are_order_independent() {
    let mut first = next_open_signal_request(direct_daily_request());
    first.request_id = "request-summary-only-active".to_string();
    first.strategy.base_strategy_id = "candidate-summary-only-active".to_string();
    first.strategy.strategy_id = "candidate-summary-only-active:single_backtest:fixed".to_string();
    first.request_hash = first.computed_hash().unwrap();
    let mut second = first.clone();
    second.request_id = "request-summary-only-inactive".to_string();
    second.strategy.base_strategy_id = "candidate-summary-only-inactive".to_string();
    second.strategy.strategy_id =
        "candidate-summary-only-inactive:single_backtest:fixed".to_string();
    second.request_hash = second.computed_hash().unwrap();

    let mut bundle = direct_daily_bundle();
    bundle.row_count = 2;
    bundle.time_range.start = "2024-07-03".to_string();
    bundle.time_range.end = "2024-07-05".to_string();
    for table in bundle.tables.values_mut() {
        table.row_count = 2;
    }
    let mut second_session = bundle.session_windows[0].clone();
    second_session.session_label = "2024-07-05".to_string();
    second_session.open_timestamp = "2024-07-05T13:30:00Z".to_string();
    second_session.close_timestamp = "2024-07-05T20:00:00Z".to_string();
    bundle.session_windows.push(second_session);
    let temp = std::env::temp_dir().join(format!(
        "lo2cin4bt-summary-only-artifacts-{}",
        std::process::id()
    ));
    let forward_artifacts = temp.join("forward");
    let reverse_artifacts = temp.join("reverse");
    std::fs::create_dir_all(&temp).unwrap();
    for (name, frame) in two_session_daily_frames() {
        let path = temp.join(format!("{name}.parquet"));
        let mut frame = frame;
        ParquetWriter::new(File::create(&path).unwrap())
            .finish(&mut frame)
            .unwrap();
        bundle.tables.get_mut(&name).unwrap().path = Some(path.to_string_lossy().to_string());
    }
    bundle.content_hash = bundle.computed_content_hash().unwrap();
    bundle.bundle_id = format!("mdb-{}", &bundle.content_hash[..16]);
    let mut runtime_bundle = RuntimeMarketDataBundle::from_v2(&bundle);
    apply_workflow_history_window(&first, &mut runtime_bundle).unwrap();
    let reverse_runtime_bundle = runtime_bundle.clone();
    let control = BatchExecutionControl::disabled(2, runtime_bundle.row_count);

    let result = execute_signal_request_batch_with_control(
        RuntimeEngineRequestBatchExecutionInput {
            engine_requests: vec![first.clone(), second.clone()],
            market_data_bundle: runtime_bundle,
            source_domain: None,
            artifact_output_dir: Some(forward_artifacts.to_string_lossy().to_string()),
            artifact_run_id: Some("summary-only-test".to_string()),
            result_materialization: ResultMaterializationV1::SummaryOnly,
        },
        &control,
    )
    .unwrap();

    assert!(result.get("bar_time_audits").is_none());
    assert!(result.get("artifact_bundle").is_none());
    let output_entries = std::fs::read_dir(&forward_artifacts)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    assert!(!output_entries
        .iter()
        .any(|name| name == "candidate_artifacts"));
    let descriptors = result["candidate_artifact_index"].as_array().unwrap();
    assert_eq!(descriptors.len(), 2);
    let locator_path = descriptors[0]["locator_path"].as_str().unwrap();
    assert!(std::path::Path::new(locator_path).is_file());
    assert_eq!(descriptors[0]["storage_mode"], "shared_columnar");
    assert_eq!(
        descriptors[0]["locator_schema"],
        "candidate_detail_locator_manifest.v1"
    );
    assert!(descriptors[0]["bundle_paths"].is_null());
    assert!(descriptors[0]["bundle_parts"].is_null());
    let forward_manifest: Value =
        serde_json::from_slice(&std::fs::read(locator_path).unwrap()).unwrap();
    assert_eq!(
        forward_manifest["table_paths"].as_object().unwrap().len(),
        12
    );
    assert_eq!(
        std::fs::read_dir(std::path::Path::new(locator_path).parent().unwrap())
            .unwrap()
            .count(),
        13,
        "twelve shared Parquet tables plus one locator must be published"
    );
    let mut forward_table_bytes = BTreeMap::new();
    for (table_name, table_paths) in forward_manifest["table_paths"].as_object().unwrap() {
        assert_eq!(table_paths.as_array().unwrap().len(), 1);
        let table_path = table_paths.as_array().unwrap()[0].as_str().unwrap();
        let bytes = std::fs::read(table_path).unwrap();
        assert!(!bytes.is_empty());
        forward_table_bytes.insert(table_name.clone(), bytes);
    }
    for descriptor in descriptors {
        assert_eq!(
            descriptor["schema_version"],
            "candidate_artifact_descriptor.v1"
        );
        assert_eq!(descriptor["artifact_type"], "backtest_candidate_detail");
        assert_eq!(descriptor["storage_mode"], "shared_columnar");
        assert!(descriptor["candidate_id"].as_str().is_some());
        assert!(descriptor["request_id"].as_str().is_some());
        assert!(descriptor["request_hash"].as_str().is_some());
        assert!(descriptor["bundle_paths"].is_null());
        assert!(descriptor["bundle_parts"].is_null());
    }
    for candidate in result["result"]["results"].as_array().unwrap() {
        let checks = candidate["result_validation"]["checks"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|check| check["check_id"] == "bar_time_no_look_ahead")
            .count();
        assert_eq!(checks, 1);
    }

    let reverse_control = BatchExecutionControl::disabled(2, reverse_runtime_bundle.row_count);
    let reverse_result = execute_signal_request_batch_with_control(
        RuntimeEngineRequestBatchExecutionInput {
            engine_requests: vec![second, first],
            market_data_bundle: reverse_runtime_bundle,
            source_domain: None,
            artifact_output_dir: Some(reverse_artifacts.to_string_lossy().to_string()),
            artifact_run_id: Some("summary-only-test".to_string()),
            result_materialization: ResultMaterializationV1::SummaryOnly,
        },
        &reverse_control,
    )
    .unwrap();
    let reverse_descriptors = reverse_result["candidate_artifact_index"]
        .as_array()
        .unwrap();
    assert_eq!(reverse_descriptors.len(), 2);
    let reverse_manifest: Value = serde_json::from_slice(
        &std::fs::read(reverse_descriptors[0]["locator_path"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    for (table_name, forward_bytes) in forward_table_bytes {
        let reverse_path = reverse_manifest["table_paths"][&table_name]
            .as_array()
            .unwrap()[0]
            .as_str()
            .unwrap();
        assert_eq!(forward_bytes, std::fs::read(reverse_path).unwrap());
    }
    assert_eq!(
        forward_manifest["schema_version"],
        reverse_manifest["schema_version"]
    );
    let normalized_candidates = |manifest: &Value| {
        let mut candidates = manifest["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|candidate| {
                let tables = candidate["tables"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(table_name, table)| {
                        let filename = std::path::Path::new(table["path"].as_str().unwrap())
                            .file_name()
                            .unwrap()
                            .to_string_lossy()
                            .into_owned();
                        (
                            table_name.clone(),
                            serde_json::json!({
                                "filename": filename,
                                "row_count": table["row_count"],
                            }),
                        )
                    })
                    .collect::<BTreeMap<_, _>>();
                serde_json::json!({
                    "candidate_id": candidate["candidate_id"],
                    "tables": tables,
                })
            })
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| {
            left["candidate_id"]
                .as_str()
                .cmp(&right["candidate_id"].as_str())
        });
        candidates
    };
    assert_eq!(
        normalized_candidates(&forward_manifest),
        normalized_candidates(&reverse_manifest)
    );
    for candidate in forward_manifest["candidates"].as_array().unwrap() {
        let reversed=reverse_manifest["candidates"].as_array().unwrap().iter()
            .find(|row|row["candidate_id"]==candidate["candidate_id"]).unwrap();
        assert_eq!(candidate["candidate_index"].as_u64().unwrap()+reversed["candidate_index"].as_u64().unwrap(),1);
    }
    assert_eq!(
        forward_manifest["result_table_kernel"],
        reverse_manifest["result_table_kernel"]
    );
    std::fs::remove_dir_all(temp).unwrap();
}

#[test]
fn one_minute_to_five_minute_decision_maps_to_strict_next_one_minute_open() {
    let request = direct_daily_request();
    let mut value = serde_json::to_value(request).unwrap();
    let streams = value["data_requirements"]["bar_time"]["streams"]
        .as_array_mut()
        .unwrap();
    streams[0]["stream_id"] = serde_json::json!("execution_1m");
    streams[0]["bar_spec"]["unit"] = serde_json::json!("minute");
    streams.push(serde_json::json!({
        "stream_id": "decision_5m",
        "role": "decision",
        "source": {
            "kind": "derived",
            "parent_stream_id": "execution_1m",
            "aggregation_engine": "shared_rust",
            "empty_bar_policy": "omit",
            "partial_first_bar_policy": "omit",
            "partial_final_bar_policy": "omit"
        },
        "bar_spec": {
            "aggregation": "time",
            "step": 5,
            "unit": "minute",
            "price_type": "last",
            "alignment": "session_open"
        },
        "timestamp_semantics": {
            "timestamp_convention": "bar_close",
            "interval_boundary": "left_open_right_closed",
            "bar_open_time_column": "bar_open_timestamp",
            "bar_close_time_column": "bar_close_timestamp",
            "available_time_column": "available_timestamp",
            "session_label_column": "session_label",
            "availability_policy": "bar_close"
        }
    }));
    value["strategy"]["stream_binding"] = serde_json::json!({
        "execution_stream_id": "execution_1m",
        "decision_stream_id": "decision_5m"
    });
    let request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    let request = next_open_signal_request(request);

    let mut bundle = direct_daily_bundle();
    bundle.execution_stream.stream_id = "execution_1m".to_string();
    bundle.execution_stream.row_key_kind = MarketDataIndexKind::EventTimestamp;
    bundle.execution_stream.bar_spec.step = 1;
    bundle.execution_stream.bar_spec.unit = ContractBarUnitV1::Minute;
    bundle.row_count = 6;
    bundle.session_windows[0].close_timestamp = "2024-07-03T13:36:00Z".to_string();
    for table in bundle.tables.values_mut() {
        table.row_count = 6;
    }
    let row_keys = [
        "2024-07-03T13:31:00Z",
        "2024-07-03T13:32:00Z",
        "2024-07-03T13:33:00Z",
        "2024-07-03T13:34:00Z",
        "2024-07-03T13:35:00Z",
        "2024-07-03T13:36:00Z",
    ];
    let frames = BTreeMap::from([
        (
            "open".to_string(),
            df!("Time" => &row_keys, "QQQ" => &[100.0, 101.0, 102.0, 103.0, 104.0, 105.0]).unwrap(),
        ),
        (
            "high".to_string(),
            df!("Time" => &row_keys, "QQQ" => &[101.0, 102.0, 103.0, 104.0, 105.0, 106.0]).unwrap(),
        ),
        (
            "low".to_string(),
            df!("Time" => &row_keys, "QQQ" => &[99.0, 100.0, 101.0, 102.0, 103.0, 104.0]).unwrap(),
        ),
        (
            "close".to_string(),
            df!("Time" => &row_keys, "QQQ" => &[100.5, 101.5, 102.5, 103.5, 104.5, 105.5]).unwrap(),
        ),
        (
            "volume".to_string(),
            df!("Time" => &row_keys, "QQQ" => &[10.0, 11.0, 12.0, 13.0, 14.0, 15.0]).unwrap(),
        ),
        (
            "execution_timeline".to_string(),
            df!(
                "Time" => &row_keys,
                "external_execution_sequence" => &[1_u64, 2, 3, 4, 5, 6],
                "bar_open_timestamp" => &[
                    "2024-07-03T13:30:00Z",
                    "2024-07-03T13:31:00Z",
                    "2024-07-03T13:32:00Z",
                    "2024-07-03T13:33:00Z",
                    "2024-07-03T13:34:00Z",
                    "2024-07-03T13:35:00Z",
                ],
                "bar_close_timestamp" => &row_keys,
                "available_timestamp" => &row_keys,
                "session_label" => &[
                    "2024-07-03",
                    "2024-07-03",
                    "2024-07-03",
                    "2024-07-03",
                    "2024-07-03",
                    "2024-07-03",
                ],
            )
            .unwrap(),
        ),
    ]);

    let runtime_bundle = RuntimeMarketDataBundle::from_v2(&bundle);
    let prepared = prepare_runtime_streams_from_frames(&request, &runtime_bundle, &frames).unwrap();
    let decisions = &prepared.decision_bars_by_symbol["QQQ"];
    assert!(prepared.aggregated);
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].event_timestamp, "2024-07-03T13:35:00Z");
    assert_eq!(decisions[0].next_execution_index, Some(5));
    assert_eq!(
        prepared.execution_bars_by_symbol["QQQ"][5].bar_open_timestamp,
        "2024-07-03T13:35:00Z"
    );

    let result = execute_single_asset_signal(
        RuntimeEngineRequestExecutionInput {
            engine_request: request,
            market_data_bundle: runtime_bundle,
            artifact_output_dir: None,
            artifact_run_id: None,
        },
        &prepared,
    )
    .unwrap();
    let audit = &result["bar_time_audit"];
    assert_eq!(audit["aggregated"], true);
    assert_eq!(audit["mapping_count"], 1);
    assert_eq!(audit["mappings"][0]["source_count"], 5);
    assert_eq!(
        audit["mappings"][0]["source_first_external_execution_sequence"],
        1
    );
    assert_eq!(audit["mappings"][0]["decision_source_sequence"], 5);
    assert_eq!(
        audit["mappings"][0]["execution_bar_open_time"],
        "2024-07-03T13:35:00Z"
    );
    assert_eq!(audit["mappings"][0]["external_execution_sequence"], 6);
    assert_eq!(audit["mappings"][0]["execution_open_price"], 105.0);
    assert_eq!(result["results"][0]["active_rebalances"], 1);
    let bar_time_check = result["results"][0]["result_validation"]["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["check_id"] == "bar_time_no_look_ahead")
        .unwrap();
    assert_eq!(bar_time_check["status"], "passed");
    assert!(bar_time_check["message"]
        .as_str()
        .unwrap()
        .contains("1 ordering/eligibility rows"));
}

#[test]
fn one_minute_to_five_minute_to_hour_to_session_executes_at_next_external_open() {
    let request = multi_level_session_request();
    let mut bundle = direct_daily_bundle();
    bundle.execution_stream.stream_id = "execution_1m".to_string();
    bundle.execution_stream.row_key_kind = MarketDataIndexKind::EventTimestamp;
    bundle.execution_stream.bar_spec.step = 1;
    bundle.execution_stream.bar_spec.unit = ContractBarUnitV1::Minute;
    bundle.row_count = 600;
    bundle.time_range.start = "2024-07-02T13:31:00Z".to_string();
    bundle.time_range.end = "2024-07-03T17:00:00Z".to_string();
    bundle.session_windows = vec![
        crate::MarketDataSessionWindowV2 {
            session_label: "2024-07-02".to_string(),
            open_timestamp: "2024-07-02T13:30:00Z".to_string(),
            close_timestamp: "2024-07-02T20:00:00Z".to_string(),
        },
        crate::MarketDataSessionWindowV2 {
            session_label: "2024-07-03".to_string(),
            open_timestamp: "2024-07-03T13:30:00Z".to_string(),
            close_timestamp: "2024-07-03T17:00:00Z".to_string(),
        },
    ];
    for table in bundle.tables.values_mut() {
        table.row_count = 600;
    }
    let frames = xnys_normal_and_half_day_minute_frames();
    let runtime_bundle = RuntimeMarketDataBundle::from_v2(&bundle);
    let validation_peak = validate_runtime_streams_from_frames(&request, &runtime_bundle, &frames).unwrap();
    assert_eq!(validation_peak, 2, "derived graph must still be prepared and checked");
    let mut invalid_graph = request.clone();
    invalid_graph.strategy.stream_binding.decision_stream_id = "missing_decision_parent".into();
    let retained_error = prepare_runtime_streams_from_frames(&invalid_graph, &runtime_bundle, &frames).unwrap_err();
    let streamed_error = validate_runtime_streams_from_frames(&invalid_graph, &runtime_bundle, &frames).unwrap_err();
    assert_eq!(retained_error.to_string(), streamed_error.to_string());
    let prepared = prepare_runtime_streams_from_frames(
        &request,
        &RuntimeMarketDataBundle::from_v2(&bundle),
        &frames,
    )
    .unwrap();
    let decisions = &prepared.decision_bars_by_symbol["QQQ"];
    let golden: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/golden/canonical_pipeline_golden_v1.json"
    ))
    .unwrap();
    let expected = &golden["phase2_multitimeframe"];
    let graph = request
        .data_requirements
        .bar_time
        .streams
        .iter()
        .map(|stream| stream.stream_id.as_str())
        .collect::<Vec<_>>()
        .join("->");
    assert_eq!(graph, expected["graph"]);
    let one_hour_policy = request
        .data_requirements
        .bar_time
        .streams
        .iter()
        .find(|stream| stream.stream_id == "derived_1h")
        .and_then(|stream| match &stream.source {
            BarStreamSourceV1::Derived {
                partial_final_bar_policy,
                ..
            } => Some(match partial_final_bar_policy {
                FinalPartialBarPolicyV1::Omit => "omit",
                FinalPartialBarPolicyV1::Emit => "emit",
            }),
            BarStreamSourceV1::External { .. } => None,
        })
        .unwrap();
    assert_eq!(one_hour_policy, expected["partial_final_policy_1h"]);
    assert_eq!(decisions.len(), 2);
    assert_eq!(decisions[0].aggregation_lineage.len(), 3);
    assert_eq!(
        decisions[0]
            .aggregation_lineage
            .iter()
            .map(|lineage| lineage.parent_bar_count)
            .collect::<Vec<_>>(),
        vec![390, 78, 7]
    );
    assert_eq!(
        decisions[1]
            .aggregation_lineage
            .iter()
            .map(|lineage| lineage.parent_bar_count)
            .collect::<Vec<_>>(),
        vec![210, 42, 4]
    );
    assert_eq!(
        decisions
            .iter()
            .map(|decision| decision.source_count)
            .collect::<Vec<_>>(),
        vec![390, 210]
    );
    assert_eq!(decisions[0].open, 100.0);
    assert!((decisions[0].high - 103.91).abs() < 1e-12);
    assert!((decisions[0].low - 99.98).abs() < 1e-12);
    assert!((decisions[0].close - 103.9).abs() < 1e-12);
    assert_eq!(
        decisions[0].volume,
        (100..490).map(|value| value as f64).sum::<f64>()
    );
    assert_eq!(decisions[0].event_timestamp, "2024-07-02T20:00:00Z");
    assert_eq!(decisions[0].available_timestamp, "2024-07-02T20:00:00Z");
    assert!((decisions[1].open - 103.9).abs() < 1e-12);
    assert!((decisions[1].high - 106.01).abs() < 1e-12);
    assert!((decisions[1].low - 103.88).abs() < 1e-12);
    assert!((decisions[1].close - 106.0).abs() < 1e-12);
    assert_eq!(
        decisions[1].volume,
        (100..310).map(|value| value as f64).sum::<f64>()
    );
    assert_eq!(decisions[1].event_timestamp, "2024-07-03T17:00:00Z");
    assert_eq!(decisions[1].available_timestamp, "2024-07-03T17:00:00Z");
    assert_eq!(decisions[0].next_execution_index, Some(390));
    let next_execution_index = decisions[0].next_execution_index.unwrap();
    let next_execution = &prepared.execution_bars_by_symbol["QQQ"][next_execution_index];
    assert_eq!(
        next_execution_index,
        expected["next_execution"]["index"].as_u64().unwrap() as usize
    );
    assert_eq!(
        next_execution.bar_open_timestamp,
        expected["next_execution"]["open_timestamp"]
    );
    assert_eq!(
        next_execution.external_execution_sequence,
        expected["next_execution"]["external_execution_sequence"]
    );
    assert!(
        (next_execution.open - expected["next_execution"]["open_price"].as_f64().unwrap()).abs()
            < 1e-12
    );
    assert_eq!(
        next_execution.session_label,
        expected["next_execution"]["session_label"]
    );
    for (index, decision) in decisions.iter().enumerate() {
        let expected_decision = &expected["decisions"][index];
        assert_eq!(decision.session_label, expected_decision["session_label"]);
        for (actual, field) in [
            (decision.open, "open"),
            (decision.high, "high"),
            (decision.low, "low"),
            (decision.close, "close"),
            (decision.volume, "volume"),
        ] {
            assert!(
                (actual - expected_decision[field].as_f64().unwrap()).abs() < 1e-12,
                "golden decision {index} field {field} differs"
            );
        }
        assert_eq!(
            decision.event_timestamp,
            expected_decision["event_timestamp"]
        );
        assert_eq!(
            decision.available_timestamp,
            expected_decision["available_timestamp"]
        );
        assert_eq!(decision.source_count, expected_decision["source_count"]);
        assert_eq!(
            serde_json::json!(decision
                .aggregation_lineage
                .iter()
                .map(|lineage| lineage.parent_bar_count)
                .collect::<Vec<_>>()),
            expected_decision["lineage_parent_bar_counts"]
        );
        assert_eq!(
            serde_json::json!(decision
                .aggregation_lineage
                .iter()
                .map(|lineage| lineage.external_source_bar_count)
                .collect::<Vec<_>>()),
            expected_decision["lineage_external_source_bar_counts"]
        );
    }

    let temp = std::env::temp_dir().join(format!("lo2cin4bt-multilevel-{}", std::process::id(),));
    std::fs::create_dir_all(&temp).unwrap();
    for (name, frame) in &frames {
        let path = temp.join(format!("{name}.parquet"));
        let mut frame = frame.clone();
        ParquetWriter::new(File::create(&path).unwrap())
            .finish(&mut frame)
            .unwrap();
        bundle.tables.get_mut(name).unwrap().path = Some(path.to_string_lossy().to_string());
    }
    bundle.content_hash = bundle.computed_content_hash().unwrap();
    bundle.bundle_id = format!("mdb-{}", &bundle.content_hash[..16]);

    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: request.clone(),
        market_data_bundle: bundle.clone(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    assert_eq!(result["results"][0]["active_rebalances"], 1);
    assert_eq!(
        result["results"][0]["active_rebalances"],
        expected["result"]["active_rebalances"]
    );
    assert_eq!(
        result["bar_time_audit"]["mappings"][0]["execution_bar_open_time"],
        "2024-07-03T13:30:00Z"
    );
    assert_eq!(
        result["bar_time_audit"]["mappings"][0]["aggregation_lineage"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let events = result["results"][0]["timeline"]["events"]
        .as_array()
        .unwrap();
    let cost_events = events
        .iter()
        .filter(|event| event["trade_cost"].as_f64().unwrap_or(0.0) > 0.0)
        .collect::<Vec<_>>();
    assert_eq!(cost_events.len(), 1);
    assert_eq!(
        cost_events.len(),
        expected["result"]["cost_event_count"].as_u64().unwrap() as usize
    );
    assert_eq!(cost_events[0]["date"], "2024-07-03T13:31:00Z");
    assert_eq!(
        cost_events[0]["date"],
        expected["result"]["cost_event_timestamp"]
    );
    assert_eq!(
        prepared.execution_bars_by_symbol["QQQ"][390].session_label,
        "2024-07-03"
    );
    let turnover = cost_events[0]["turnover"].as_f64().unwrap();
    let equity_before_trade = cost_events[0]["equity_before_trade"].as_f64().unwrap();
    let actual_cost_rate = request.simulation.fill_model["cost"]["transaction_cost"]
        .as_f64()
        .unwrap()
        + request.simulation.fill_model["cost"]["slippage"]
            .as_f64()
            .unwrap();
    assert!((actual_cost_rate - expected["result"]["cost_rate"].as_f64().unwrap()).abs() < 1e-12);
    let expected_trade_cost = equity_before_trade * turnover * actual_cost_rate;
    assert!((cost_events[0]["trade_cost"].as_f64().unwrap() - expected_trade_cost).abs() < 1e-12);
    assert!((turnover - expected["result"]["turnover"].as_f64().unwrap()).abs() < 1e-12);
    assert!(
        (cost_events[0]["trade_cost"].as_f64().unwrap()
            - expected["result"]["trade_cost"].as_f64().unwrap())
        .abs()
            < 1e-12
    );
    assert!(cost_events[0]["actions"][0]["orders"]
        .as_array()
        .is_some_and(|orders| !orders.is_empty()));
    let fill_id = result["bar_time_audit"]["mappings"][0]["eligible_fill_id"]
        .as_str()
        .unwrap();
    assert_eq!(fill_id, expected["result"]["eligible_fill_id"]);
    assert_eq!(
        cost_events[0]["actions"][0]["orders"][0]["order_id"],
        fill_id
    );
    let settlements = result["results"][0]["timeline"]["result_tables"]["settlements"]
        .as_array()
        .unwrap();
    assert_eq!(settlements.len(), 1);
    assert_eq!(settlements[0]["Order_id"], fill_id);
    assert_eq!(settlements[0]["Asset"], "QQQ");
    assert_eq!(settlements[0]["Status"], "settled");
    assert_eq!(
        settlements[0]["Status"],
        expected["result"]["settlement_status"]
    );
    assert_eq!(
        result["bar_time_audit"]["terminal_decisions"][0]["status"],
        expected["result"]["terminal_status"]
    );
    assert_eq!(
        result["bar_time_audit"]["terminal_decisions"][0]["signal_action"],
        expected["result"]["terminal_signal_action"]
    );
    let check = result["results"][0]["result_validation"]["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["check_id"] == "bar_time_no_look_ahead")
        .unwrap();
    assert_eq!(check["status"], expected["result"]["bar_time_check_status"]);

    let artifact_dir = temp.join("artifacts");
    let artifact_result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: request,
        market_data_bundle: bundle,
        artifact_output_dir: Some(artifact_dir.to_string_lossy().to_string()),
        artifact_run_id: Some("multilevel".to_string()),
    })
    .unwrap();
    assert!(artifact_result["artifact_bundle"].is_object());
    assert!(artifact_result["results"][0]["timeline"].is_null());
    assert_eq!(
        artifact_result["results"][0]["result_validation"]["checks"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|check| check["check_id"] == "bar_time_no_look_ahead")
            .count(),
        1
    );
    std::fs::remove_dir_all(&temp).unwrap();
}

#[test]
fn direct_daily_to_calendar_week_preserves_lineage_and_next_session_fill() {
    let request = calendar_week_request();
    let mut bundle = direct_daily_bundle();
    let frames = xnys_calendar_week_daily_frames();
    let dates = [
        "2024-03-08",
        "2024-03-11",
        "2024-03-12",
        "2024-03-13",
        "2024-03-14",
        "2024-03-15",
        "2024-03-18",
    ];
    let opens = [
        "2024-03-08T14:30:00Z",
        "2024-03-11T13:30:00Z",
        "2024-03-12T13:30:00Z",
        "2024-03-13T13:30:00Z",
        "2024-03-14T13:30:00Z",
        "2024-03-15T13:30:00Z",
        "2024-03-18T13:30:00Z",
    ];
    let closes = [
        "2024-03-08T21:00:00Z",
        "2024-03-11T20:00:00Z",
        "2024-03-12T20:00:00Z",
        "2024-03-13T20:00:00Z",
        "2024-03-14T20:00:00Z",
        "2024-03-15T20:00:00Z",
        "2024-03-18T20:00:00Z",
    ];
    bundle.row_count = dates.len();
    bundle.time_range.start = dates[0].to_string();
    bundle.time_range.end = dates[dates.len() - 1].to_string();
    bundle.session_windows = dates
        .iter()
        .zip(opens)
        .zip(closes)
        .map(|((session_label, open_timestamp), close_timestamp)| {
            crate::MarketDataSessionWindowV2 {
                session_label: (*session_label).to_string(),
                open_timestamp: open_timestamp.to_string(),
                close_timestamp: close_timestamp.to_string(),
            }
        })
        .collect();
    for table in bundle.tables.values_mut() {
        table.row_count = dates.len();
    }

    let prepared = prepare_runtime_streams_from_frames(
        &request,
        &RuntimeMarketDataBundle::from_v2(&bundle),
        &frames,
    )
    .unwrap();
    let decisions = &prepared.decision_bars_by_symbol["QQQ"];

    assert!(prepared.aggregated);
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].session_label, "2024-03-15");
    assert_eq!(decisions[0].bar_open_timestamp, "2024-03-11T13:30:00Z");
    assert_eq!(decisions[0].event_timestamp, "2024-03-15T20:00:00Z");
    assert_eq!(decisions[0].source_count, 5);
    assert_eq!(decisions[0].aggregation_lineage.len(), 1);
    assert_eq!(decisions[0].aggregation_lineage[0].parent_bar_count, 5);
    assert_eq!(decisions[0].next_execution_index, Some(6));
    assert_eq!(
        prepared.execution_bars_by_symbol["QQQ"][6].bar_open_timestamp,
        "2024-03-18T13:30:00Z"
    );
}

#[test]
fn direct_daily_to_calendar_month_runs_through_validator_with_next_session_fill() {
    let request = calendar_month_request();
    let mut bundle = direct_daily_bundle();
    let frames = xnys_calendar_month_daily_frames();
    let dates = ["2024-01-31", "2024-02-01", "2024-02-02", "2024-03-01"];
    let opens = [
        "2024-01-31T14:30:00Z",
        "2024-02-01T14:30:00Z",
        "2024-02-02T14:30:00Z",
        "2024-03-01T14:30:00Z",
    ];
    let closes = [
        "2024-01-31T21:00:00Z",
        "2024-02-01T21:00:00Z",
        "2024-02-02T21:00:00Z",
        "2024-03-01T21:00:00Z",
    ];
    bundle.row_count = dates.len();
    bundle.time_range.start = dates[0].to_string();
    bundle.time_range.end = dates[dates.len() - 1].to_string();
    bundle.session_windows = dates
        .iter()
        .zip(opens)
        .zip(closes)
        .map(|((session_label, open_timestamp), close_timestamp)| {
            crate::MarketDataSessionWindowV2 {
                session_label: (*session_label).to_string(),
                open_timestamp: open_timestamp.to_string(),
                close_timestamp: close_timestamp.to_string(),
            }
        })
        .collect();
    for table in bundle.tables.values_mut() {
        table.row_count = dates.len();
    }

    let prepared = prepare_runtime_streams_from_frames(
        &request,
        &RuntimeMarketDataBundle::from_v2(&bundle),
        &frames,
    )
    .unwrap();
    let decisions = &prepared.decision_bars_by_symbol["QQQ"];

    assert!(prepared.aggregated);
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].session_label, "2024-02-02");
    assert_eq!(decisions[0].bar_open_timestamp, "2024-02-01T14:30:00Z");
    assert_eq!(decisions[0].event_timestamp, "2024-02-02T21:00:00Z");
    assert_eq!(decisions[0].source_count, 2);
    assert_eq!(decisions[0].aggregation_lineage[0].parent_bar_count, 2);
    assert!(!decisions[0].aggregation_lineage[0].partial);
    assert_eq!(decisions[0].next_execution_index, Some(3));
    assert_eq!(
        prepared.execution_bars_by_symbol["QQQ"][3].bar_open_timestamp,
        "2024-03-01T14:30:00Z"
    );

    let temp =
        std::env::temp_dir().join(format!("lo2cin4bt-calendar-month-{}", std::process::id()));
    std::fs::create_dir_all(&temp).unwrap();
    for (name, frame) in &frames {
        let path = temp.join(format!("{name}.parquet"));
        let mut frame = frame.clone();
        ParquetWriter::new(File::create(&path).unwrap())
            .finish(&mut frame)
            .unwrap();
        bundle.tables.get_mut(name).unwrap().path = Some(path.to_string_lossy().to_string());
    }
    bundle.content_hash = bundle.computed_content_hash().unwrap();
    bundle.bundle_id = format!("mdb-{}", &bundle.content_hash[..16]);

    let result = execute_engine_request(EngineRequestExecutionInput {
        engine_request: request,
        market_data_bundle: bundle,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    assert_eq!(result["results"][0]["active_rebalances"], 1);
    assert_eq!(
        result["bar_time_audit"]["mappings"][0]["decision_event_time"],
        "2024-02-02T21:00:00Z"
    );
    assert_eq!(
        result["bar_time_audit"]["mappings"][0]["execution_bar_open_time"],
        "2024-03-01T14:30:00Z"
    );
    let check = result["results"][0]["result_validation"]["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["check_id"] == "bar_time_no_look_ahead")
        .unwrap();
    assert_eq!(check["status"], "passed");
    std::fs::remove_dir_all(&temp).unwrap();
}

#[test]
fn bar_time_audit_rejects_same_or_earlier_execution_sequence_mapping() {
    let request = next_open_signal_request(direct_daily_request());
    let mut bundle = direct_daily_bundle();
    bundle.row_count = 2;
    for table in bundle.tables.values_mut() {
        table.row_count = 2;
    }
    let mut second_session = bundle.session_windows[0].clone();
    second_session.session_label = "2024-07-05".to_string();
    second_session.open_timestamp = "2024-07-05T13:30:00Z".to_string();
    second_session.close_timestamp = "2024-07-05T20:00:00Z".to_string();
    bundle.session_windows.push(second_session);
    let mut prepared = prepare_runtime_streams_from_frames(
        &request,
        &RuntimeMarketDataBundle::from_v2(&bundle),
        &two_session_daily_frames(),
    )
    .unwrap();

    prepared.decision_bars_by_symbol.get_mut("QQQ").unwrap()[0].next_execution_index = Some(0);
    let same_bar_error = prepared.validate().unwrap_err();
    assert!(same_bar_error.to_string().contains("not strictly later"));

    prepared.decision_bars_by_symbol.get_mut("QQQ").unwrap()[0].next_execution_index = Some(1);
    prepared.decision_bars_by_symbol.get_mut("QQQ").unwrap()[1].next_execution_index = Some(0);
    let earlier_sequence_error = prepared.validate().unwrap_err();
    assert!(earlier_sequence_error
        .to_string()
        .contains("not strictly later"));
}

#[test]
fn derived_binding_is_rejected_for_profiles_without_an_active_prepared_route() {
    let request = direct_daily_request();
    let bundle = direct_daily_bundle();
    let mut prepared = prepare_runtime_streams_from_frames(
        &request,
        &RuntimeMarketDataBundle::from_v2(&bundle),
        &daily_frames(),
    )
    .unwrap();
    prepared.aggregated = true;
    prepared.decision_stream_id = "derived_decision".to_string();

    let error = validate_prepared_profile_binding(&request, &prepared).unwrap_err();
    assert!(error
        .to_string()
        .contains("derived decision streams are active only"));
}

#[test]
fn event_timestamp_values_are_preserved_separately_from_session_labels() {
    let frame = df!(
        "Time" => &[
            "2024-07-03T13:31:00Z",
            "2024-07-03T13:32:00Z",
        ],
        "Session" => &["2024-07-03", "2024-07-03"],
    )
    .unwrap();

    assert_eq!(
        time_strings(&frame, "Time", MarketDataIndexKind::EventTimestamp).unwrap(),
        vec![
            "2024-07-03T13:31:00Z".to_string(),
            "2024-07-03T13:32:00Z".to_string(),
        ]
    );
    assert_eq!(
        session_label_strings(&frame, "Session").unwrap(),
        vec!["2024-07-03".to_string(), "2024-07-03".to_string()]
    );
}

#[test]
fn session_label_values_require_exact_daily_string_transport() {
    let frame = df!(
        "Time" => &[
            "2024-01-02",
            "2024-01-03",
        ],
    )
    .unwrap();

    assert_eq!(
        time_strings(&frame, "Time", MarketDataIndexKind::SessionLabel).unwrap(),
        vec!["2024-01-02".to_string(), "2024-01-03".to_string()]
    );
}

#[test]
fn v2_row_keys_reject_datetime_transport_and_noncanonical_utc_offsets() {
    let datetime = Series::new("Time".into(), &[1_704_153_600_000_i64])
        .cast(&DataType::Datetime(TimeUnit::Milliseconds, None))
        .unwrap();
    let datetime_frame = DataFrame::new(1, vec![datetime.into()]).unwrap();
    assert!(
        time_strings(&datetime_frame, "Time", MarketDataIndexKind::SessionLabel)
            .unwrap_err()
            .to_string()
            .contains("v2 String transport")
    );

    let offset_frame = df!("Time" => &["2024-01-02T00:00:00+00:00"]).unwrap();
    assert!(time_strings(&offset_frame, "Time", MarketDataIndexKind::EventTimestamp).is_err());
}

#[test]
fn event_availability_must_be_utc_ordered_and_not_precede_the_event() {
    let frame = df!(
        "Time" => &[
            "2024-07-03T13:31:00Z",
            "2024-07-03T13:32:00Z",
        ],
        "Available" => &[
            "2024-07-03T13:31:00Z",
            "2024-07-03T13:31:59Z",
        ],
    )
    .unwrap();
    let events = time_strings(&frame, "Time", MarketDataIndexKind::EventTimestamp).unwrap();

    assert!(validate_available_timeline(&frame, &events, "Available").is_err());
    assert!(time_strings(
        &df!("Time" => &["2024-07-03 13:31:00"]).unwrap(),
        "Time",
        MarketDataIndexKind::EventTimestamp,
    )
    .is_err());
}

#[test]
fn time_column_validation_preserves_full_column_error_precedence() {
    let invalid = "invalid-late-timestamp";
    let valid = "2024-07-03T13:31:00Z";
    let frame = df!("Available" => &[valid, invalid]).unwrap();
    let expected = normalize_utc_timestamp(invalid).unwrap_err().to_string();
    // The late raw error precedes both an early relational error and length mismatch.
    assert_eq!(validate_available_timeline(&frame,
        &["2024-07-03T13:32:00Z".into(), valid.into()], "Available")
        .unwrap_err().to_string(), expected);
    assert_eq!(validate_available_timeline(&frame, &[], "Available")
        .unwrap_err().to_string(), expected);
    let frame = df!("Time" => &[Some(invalid), None]).unwrap();
    assert!(table_timestamp_column(&frame, "Time").unwrap_err().to_string()
        .contains("Time contains a null value"));
    // Row-key validation has a different, row-ordered precedence.
    assert_eq!(time_strings(&frame, "Time", MarketDataIndexKind::EventTimestamp)
        .unwrap_err().to_string(), expected);
    let frame = df!("Time" => &[Some(valid), None]).unwrap();
    assert!(time_strings(&frame, "Time", MarketDataIndexKind::EventTimestamp)
        .unwrap_err().to_string().contains("invalid Time value"));
}

#[test]
fn validated_time_columns_borrow_original_buffers_and_keep_key_identity() {
    let frame = df!("Time" => &["2024-07-03T13:31:00Z",
        "2024-07-03T13:31:00.000Z"]).unwrap();
    let original = frame.column("Time").unwrap().str().unwrap();
    let values = validated_time_values(&frame, "Time", MarketDataIndexKind::EventTimestamp)
        .unwrap();
    assert!(std::ptr::eq(original, values));
    for (original, borrowed) in original.iter().zip(values.iter()) {
        assert!(std::ptr::eq(original.unwrap().as_ptr(), borrowed.unwrap().as_ptr()));
    }
    assert!(values.iter().flatten().eq([
        "2024-07-03T13:31:00Z", "2024-07-03T13:31:00.000Z"]));
    // Equivalent clock instants are still different transport row keys.
    assert!(!values.iter().flatten().eq([
        "2024-07-03T13:31:00Z", "2024-07-03T13:31:00Z"]));
    let typed = table_string_values(&frame, "Time").unwrap();
    assert!(std::ptr::eq(original, typed));
    let empty = df!("Time" => Vec::<String>::new()).unwrap();
    assert_eq!(validated_time_values(&empty, "Time", MarketDataIndexKind::EventTimestamp)
        .unwrap().len(), 0);
    let invalid = df!("Time" => &["2024-07-03T13:31:00Z", "bad"]).unwrap();
    assert!(validated_time_values(&invalid, "Time", MarketDataIndexKind::EventTimestamp).is_err());
}

#[test]
fn time_column_validation_preserves_lexical_values_and_clock_guards() {
    let valid = ["2024-07-03T13:31:00Z", "2024-07-03T13:31:00.000Z"];
    let frame = df!("Time" => &valid).unwrap();
    assert_eq!(table_timestamp_column(&frame, "Time").unwrap(), valid);
    assert_eq!(time_strings(&frame, "Time", MarketDataIndexKind::EventTimestamp)
        .unwrap(), valid);
    // Canonical transport validation does not add new calendar rules.
    let frame = df!("Time" => &["2024-99-99"]).unwrap();
    assert_eq!(time_strings(&frame, "Time", MarketDataIndexKind::SessionLabel)
        .unwrap(), ["2024-99-99"]);
    let events = vec!["2024-07-03T13:30:00Z".into(); 2];
    let frame = df!("Available" => &["2024-07-03T13:32:00Z", valid[0]]).unwrap();
    assert!(validate_available_timeline(&frame, &events, "Available")
        .unwrap_err().to_string().contains("move backwards"));
    let frame = df!("Available" => &[valid[0]]).unwrap();
    assert!(validate_available_timeline(&frame, &events, "Available")
        .unwrap_err().to_string().contains("different lengths"));
    assert!(validate_available_timeline(&frame,
        &["2024-07-03T13:32:00Z".into()], "Available")
        .unwrap_err().to_string().contains("precedes event timestamp"));
}

#[test]
fn phase2b_workload_plan_enforces_recommended_chunk_size_and_typed_progress() {
    let plan = serde_json::json!({"recommended_chunk_size": 2});
    assert_eq!(recommended_chunk_size(Some(&plan), 5).unwrap(), 2);
    assert!(recommended_chunk_size(Some(&serde_json::json!({})), 5).is_err());

    let events = RefCell::new(Vec::new());
    let control = BatchExecutionControl {
        request_id: "phase2b-test",
        candidate_total: 5,
        row_count: 7,
        chunk_size: 2,
        started: Instant::now(),
        canceled: &|| false,
        progress: &|value| events.borrow_mut().push(value),
        phase_timing_enabled: false,
    };
    control.emit_candidate_progress(2);
    let event = events.borrow().first().cloned().unwrap();
    for key in [
        "request_id",
        "stage",
        "candidate_completed",
        "candidate_total",
        "rows_processed",
        "elapsed_ms",
        "last_heartbeat_at",
        "chunk_index",
        "chunk_total",
    ] {
        assert!(event.get(key).is_some(), "missing progress key: {key}");
    }
    assert_eq!(event["candidate_completed"], 2);
    assert_eq!(event["rows_processed"], 14);
    assert_eq!(event["chunk_index"], 1);
    assert_eq!(event["chunk_total"], 3);
}

#[test]
fn grouped_signal_preparation_progress_is_typed_and_distinct_from_completion() {
    let events = RefCell::new(Vec::new());
    let control = BatchExecutionControl {
        request_id: "signal-preparation-test",
        candidate_total: 5,
        row_count: 7,
        chunk_size: 2,
        started: Instant::now(),
        canceled: &|| false,
        progress: &|value| events.borrow_mut().push(value),
        phase_timing_enabled: false,
    };

    control.emit_signal_preparation_progress(2);
    let event = events.borrow().first().cloned().unwrap();
    assert_eq!(event["phase"], "computed_signals");
    assert_eq!(event["candidate_evaluated"], 2);
    assert_eq!(event["candidate_total"], 5);
    assert_eq!(event["rows_processed"], 14);
    assert_eq!(event["chunk_index"], 1);
    assert_eq!(event["chunk_total"], 3);
    assert!(event.get("candidate_completed").is_none());
}

#[test]
fn post_candidate_phase_timing_is_bounded_and_typed() {
    let events = RefCell::new(Vec::new());
    let control = BatchExecutionControl {
        request_id: "post-candidate-phase-test",
        candidate_total: 4,
        row_count: 7,
        chunk_size: 2,
        started: Instant::now(),
        canceled: &|| false,
        progress: &|value| events.borrow_mut().push(value),
        phase_timing_enabled: true,
    };

    control.emit_post_candidate_phase_timing("validation", 12);
    let event = events.borrow().first().cloned().unwrap();
    assert_eq!(event["stage"], "backtester");
    assert_eq!(event["phase"], "validation");
    assert_eq!(event["candidate_completed"], 4);
    assert_eq!(event["candidate_total"], 4);
    assert_eq!(event["rows_processed"], 28);
    assert_eq!(event["phase_elapsed_ms"], 12);
    assert!(event["elapsed_ms"].as_u64().is_some());
    assert!(event["last_heartbeat_at"].as_str().is_some());
}

#[test]
fn grouped_signal_preparation_reuses_identical_computed_field_specs() {
    let spec = DailyRankFeatureSpec {
        name: "sma_10".to_string(),
        op: "indicator.sma".to_string(),
        source: Some("close".to_string()),
        period: Some(2),
        ..Default::default()
    };
    let close = vec![1.0, 2.0, 3.0, 4.0];
    let market_fields = BTreeMap::new();
    let mut cache = BTreeMap::new();

    let first = cached_feature_fields(
        &close,
        &market_fields,
        std::slice::from_ref(&spec),
        &mut cache,
    )
    .expect("first computed-field evaluation should succeed");
    let cache_size_after_first = cache.len();
    let second = cached_feature_fields(&close, &market_fields, &[spec], &mut cache)
        .expect("cached computed-field evaluation should succeed");

    assert_eq!(cache_size_after_first, 1);
    assert_eq!(cache.len(), cache_size_after_first);
    let first_values = &first["sma_10"];
    let second_values = &second["sma_10"];
    assert_eq!(first_values.len(), second_values.len());
    assert!(first_values
        .iter()
        .zip(second_values)
        .all(|(left, right)| (left.is_nan() && right.is_nan()) || left == right));
}

#[test]
fn m2_c1_computed_field_cache_invalidates_when_calendar_changes() {
    use crate::computed_fields::DateView;
    use crate::exchange_calendar::{ExchangeCalendar, ExchangeCalendarId};
    let spec = DailyRankFeatureSpec {
        name: "calendar_return".to_string(),
        op: "indicator.calendar_return".to_string(),
        source: Some("close".to_string()),
        sampling: Some("month_end".to_string()),
        start_lag: Some(1),
        end_lag: Some(0),
        ..Default::default()
    };
    let close = [100.0, 125.0];
    let sessions = ["2024-02-29".to_string(), "2024-03-28".to_string()];
    let dates = DateView::Slice(&sessions);
    let market_fields = BTreeMap::new();
    let mut cache = BTreeMap::new();

    let xnys = [ExchangeCalendar::new(ExchangeCalendarId::Xnys)];
    let crypto = [ExchangeCalendar::new(ExchangeCalendarId::Crypto247)];

    let first = cached_feature_fields_with_calendars(
        &close,
        &market_fields,
        &dates,
        std::slice::from_ref(&spec),
        &mut cache,
        Some(&xnys),
    )
    .expect("XNYS evaluation should populate cache");
    assert_eq!(first["calendar_return"].as_slice()[1], 0.25);
    assert_eq!(cache.len(), 1);

    // Same calendar -> cache hit (size stays 1).
    cached_feature_fields_with_calendars(
        &close,
        &market_fields,
        &dates,
        std::slice::from_ref(&spec),
        &mut cache,
        Some(&xnys),
    )
    .expect("XNYS repeat evaluation should hit cache");
    assert_eq!(cache.len(), 1);

    // Different calendar -> distinct cache key (size becomes 2).
    let switched = cached_feature_fields_with_calendars(
        &close,
        &market_fields,
        &dates,
        std::slice::from_ref(&spec),
        &mut cache,
        Some(&crypto),
    )
    .expect("CRYPTO_24_7 evaluation must not collide with XNYS cache entry");
    assert!(switched["calendar_return"].as_slice()[1].is_nan());
    assert_eq!(cache.len(), 2);
}

#[test]
fn phase2b_cancel_control_is_checked_before_batch_work() {
    let control = BatchExecutionControl {
        request_id: "phase2b-cancel",
        candidate_total: 2,
        row_count: 3,
        chunk_size: 1,
        started: Instant::now(),
        canceled: &|| true,
        progress: &|_| {},
        phase_timing_enabled: false,
    };
    assert!(matches!(
        control.check_canceled(),
        Err(EngineRuntimeError::Canceled)
    ));
}

#[test]
fn grouped_validation_obeys_cancel_before_touching_requests() {
    let bundle = RuntimeMarketDataBundle::from_v2(&direct_daily_bundle());
    let input = RuntimeEngineRequestBatchExecutionInput {
        engine_requests: vec![direct_daily_request()],
        market_data_bundle: bundle,
        source_domain: None,
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
    };
    let control = BatchExecutionControl {
        canceled: &|| true,
        ..BatchExecutionControl::disabled(1, input.market_data_bundle.row_count)
    };
    assert!(matches!(
        validate_batch_bundle_and_requests_with_control(&input, &control),
        Err(EngineRuntimeError::Canceled)
    ));
}

#[test]
fn preparation_phase_timing_never_claims_financial_completion() {
    let events = RefCell::new(Vec::new());
    let control = BatchExecutionControl {
        progress: &|value| events.borrow_mut().push(value),
        phase_timing_enabled: true,
        ..BatchExecutionControl::disabled(620, 3_461_760)
    };
    control.emit_phase_timing("source_domain", Instant::now());
    let event = &events.borrow()[0];
    assert_eq!(event["candidate_completed"], 0);
    assert_eq!(event["rows_processed"], 0);
}

#[test]
fn grouped_validation_reuses_streams_but_checks_each_request_and_cancels() {
    let mut first = direct_daily_request();
    first.request_hash = first.computed_hash().unwrap();
    let mut second = first.clone();
    second.request_id = "stream-cache-second".into();
    second.request_hash = second.computed_hash().unwrap();
    let mut bundle = RuntimeMarketDataBundle::from_v2(&direct_daily_bundle());
    for (name, frame) in daily_frames() {
        bundle.tables.get_mut(&name).unwrap().frame = Some(frame);
    }
    let mut input = RuntimeEngineRequestBatchExecutionInput {
        engine_requests: vec![first, second],
        market_data_bundle: bundle,
        source_domain: None,
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
    };
    let events = RefCell::new(Vec::new());
    let control = BatchExecutionControl {
        progress: &|value| events.borrow_mut().push(value),
        ..BatchExecutionControl::disabled(2, 1)
    };
    validate_batch_bundle_and_requests_with_control(&input, &control).unwrap();
    assert_eq!(events.borrow().len(), 2);
    assert_eq!(events.borrow()[1]["prepared_contract_count"], 1);
    assert_eq!(events.borrow()[1]["candidate_validated"], 2);
    assert_eq!(events.borrow()[1]["candidate_completed"], 0);

    input.engine_requests[1].request_hash = "forged".into();
    assert!(validate_batch_bundle_and_requests_with_control(&input, &control).is_err());
    input.engine_requests[1].request_hash = input.engine_requests[1].computed_hash().unwrap();
    let cancel = std::cell::Cell::new(false);
    let canceled_control = BatchExecutionControl {
        canceled: &|| cancel.get(),
        progress: &|_| cancel.set(true),
        ..BatchExecutionControl::disabled(2, 1)
    };
    assert!(matches!(validate_batch_bundle_and_requests_with_control(&input, &canceled_control), Err(EngineRuntimeError::Canceled)));
}


#[test]
fn reset_timer_prepares_only_current_candidate_before_financial_completion() {
    let (bundle, _retained_temp) = jan_seed_bundle();
    let first = jan_seed_unavailable_reset_timer_request("cold_start");
    let requests = (0..4).map(|index| {
        let mut request = first.clone();
        request.request_id = format!("lazy-reset-request-{index}");
        request.strategy.base_strategy_id = format!("lazy_reset_{index}");
        request.strategy.strategy_id = format!("lazy_reset_{index}:single_backtest:fixed");
        for action in request.simulation.fill_model["actions"].as_array_mut().unwrap() {
            if action["signal"] == "entry" && action["offset_bars"] == 0 {
                action["offset_bars"] = serde_json::json!(1);
            }
        }
        request.request_hash = request.computed_hash().unwrap();
        request
    }).collect::<Vec<_>>();
    let mut runtime = RuntimeMarketDataBundle::from_v2(&bundle);
    apply_workflow_history_window(&requests[0], &mut runtime).unwrap();
    accounting_inputs::OWNED_TIME_ROWS.with(|rows| rows.set(0));
    let events = RefCell::new(Vec::new());
    let control = BatchExecutionControl {
        request_id: "lazy-reset-regression",
        progress: &|value| {
            if value["phase"] == "financial_dates" {
                accounting_inputs::OWNED_TIME_ROWS.with(|rows| assert_eq!(rows.get(), 0,
                    "history alignment must borrow time columns rather than clone complete date histories"));
            }
            events.borrow_mut().push(value)
        },
        phase_timing_enabled: true,
        ..BatchExecutionControl::disabled(4, runtime.row_count)
    };
    let result = execute_reset_timer_request_batch(RuntimeEngineRequestBatchExecutionInput {
        engine_requests: requests,
        market_data_bundle: runtime,
        source_domain: None,
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
    }, &control).unwrap();
    if let Some(path) = std::env::var_os("LO2CIN4BT_LAZY_RESET_BASELINE") {
        let path = std::path::PathBuf::from(path);
        if path.exists() {
            let expected: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(result, expected, "financial tables, metrics and validation changed");
        } else {
            std::fs::write(path, serde_json::to_vec_pretty(&result).unwrap()).unwrap();
        }
    }
    let events = events.borrow();
    let preparation = events.iter()
        .filter(|event| event["phase"].as_str().is_some_and(|phase| phase.starts_with("financial_")))
        .collect::<Vec<_>>();
    assert_eq!(preparation.iter().map(|event| event["phase"].as_str().unwrap()).collect::<Vec<_>>(),
        vec!["financial_dates", "financial_features", "financial_readiness",
             "financial_evaluation_dates", "financial_prices", "financial_session_labels"]);
    for event in preparation {
        assert_eq!(event["candidate_completed"], 0);
        assert_eq!(event["rows_processed"], 0);
    }
    let first_completed = events.iter().position(|event| event["candidate_completed"] == 1)
        .expect("first genuine financial completion");
    let prepared_before_first = events[..first_completed].iter()
        .filter(|event| event["phase"] == "computed_signals")
        .filter_map(|event| event["candidate_evaluated"].as_u64())
        .max().unwrap_or(0);
    assert_eq!(prepared_before_first, 1, "later candidates were materialized eagerly");
    assert_eq!(result["result"]["candidate_count"], 4);
}

#[test]
fn stream_contract_validation_does_not_retain_direct_decisions() {
    let mut request = direct_daily_request();
    let mut bundle = direct_daily_bundle();
    request.data_requirements.symbols = vec!["AAA".into(), "QQQ".into()];
    bundle.symbols = request.data_requirements.symbols.clone();
    let mut frames = daily_frames();
    for name in ["open", "high", "low", "close", "volume"] {
        let frame = frames.get_mut(name).unwrap();
        let column = frame.column("QQQ").unwrap().clone().with_name("AAA".into());
        frame.with_column(column).unwrap();
    }
    let bundle = RuntimeMarketDataBundle::from_v2(&bundle);
    let peak = validate_runtime_streams_from_frames(&request, &bundle, &frames).unwrap();
    assert_eq!(peak, 0, "validation retains a full direct decision history");
    let (_, _, source_rows) = prepare_runtime_streams_with_retention(&request, &bundle, &frames, false).unwrap();
    assert_eq!(source_rows, 0, "validation still materializes full root SourceBar histories");
    let retained = prepare_runtime_streams_from_frames(&request, &bundle, &frames).unwrap();
    assert_eq!(retained.decision_bars_by_symbol.len(), 2);
    assert_eq!(retained.decision_bars_by_symbol["AAA"].len(), 1);
    let mut invalid = frames.clone();
    invalid.get_mut("high").unwrap().with_column(Series::new("AAA".into(), &[0.0_f64]).into()).unwrap();
    let old = prepare_runtime_streams_from_frames(&request, &bundle, &invalid).unwrap_err();
    let new = validate_runtime_streams_from_frames(&request, &bundle, &invalid).unwrap_err();
    assert_eq!(old.to_string(), new.to_string());
}

#[test]
fn stream_contract_validation_preserves_timeline_rejections() {
    let request = direct_daily_request();
    let bundle = RuntimeMarketDataBundle::from_v2(&direct_daily_bundle());
    for (column, invalid_value) in [
        ("bar_open_timestamp", "2024-07-03T18:00:00Z"),
        ("available_timestamp", "2024-07-03T12:00:00Z"),
        ("bar_close_timestamp", "not-a-time"),
        ("session_label", "unknown-session"),
        ("Time", "wrong-row-key"),
    ] {
        let mut frames = daily_frames();
        frames.get_mut("execution_timeline").unwrap()
            .with_column(Series::new(column.into(), &[invalid_value]).into()).unwrap();
        let retained = prepare_runtime_streams_from_frames(&request, &bundle, &frames).unwrap_err();
        let streamed = validate_runtime_streams_from_frames(&request, &bundle, &frames).unwrap_err();
        assert_eq!(retained.to_string(), streamed.to_string(), "{column}");
    }
    let mut empty = bundle.clone();
    empty.symbols.clear();
    assert!(validate_runtime_streams_from_frames(&request, &empty, &daily_frames()).is_err());
}


fn borrowed_window_test_bundle() -> RuntimeMarketDataBundle {
    let mut bundle = RuntimeMarketDataBundle::from_v2(&direct_daily_bundle());
    bundle.row_count = 2;
    for table in bundle.tables.values_mut() {
        table.row_count = 2;
    }
    for (name, frame) in two_session_daily_frames() {
        bundle.tables.get_mut(&name).unwrap().frame = Some(frame);
    }
    bundle
}

#[test]
fn borrowed_window_slice_preserves_range_and_owns_no_time_rows() {
    let mut bundle = borrowed_window_test_bundle();
    let expected = bundle.tables["close"].frame.as_ref().unwrap().slice(1, 1);
    accounting_inputs::OWNED_TIME_ROWS.with(|rows| rows.set(0));
    slice_runtime_bundle_to_session_range(&mut bundle, "2024-07-05", "2024-07-05").unwrap();
    assert_eq!(bundle.row_count, 1);
    assert_eq!(bundle.tables["close"].frame.as_ref().unwrap(), &expected);
    for table in bundle.tables.values() {
        assert_eq!(table.row_count, 1);
    }
    accounting_inputs::OWNED_TIME_ROWS.with(|rows| assert_eq!(rows.get(), 0));
}

#[test]
fn borrowed_window_slice_rejects_empty_and_noncontiguous_ranges() {
    let mut bundle = borrowed_window_test_bundle();
    let error = slice_runtime_bundle_to_session_range(&mut bundle, "2025-01-01", "2025-01-02").unwrap_err();
    assert!(error.to_string().contains("does not intersect"));
    bundle.row_count = 3;
    for (name, table) in &mut bundle.tables {
        table.row_count = 3;
        if name != "execution_timeline" {
            table.frame = Some(df!("Time" => &["2024-07-03", "2024-07-04", "2024-07-05"],
                "QQQ" => &[100.0, 105.0, 110.0]).unwrap());
        }
    }
    let timeline = bundle.tables.get_mut("execution_timeline").unwrap();
    timeline.row_count = 3;
    timeline.frame = Some(df!("Time" => &["2024-07-03", "2024-07-04", "2024-07-05"],
        "session_label" => &["2024-07-03", "2025-01-01", "2024-07-05"]).unwrap());
    let error = slice_runtime_bundle_to_session_range(&mut bundle, "2024-07-03", "2024-07-05").unwrap_err();
    assert!(error.to_string().contains("not one contiguous"));
}

#[test]
fn borrowed_window_slice_preserves_null_type_and_time_rejections() {
    for (column, series, cause) in [
        ("session_label", Series::new("session_label".into(), &[Some("2024-07-03"), None]), "contains a null value"),
        ("session_label", Series::new("session_label".into(), &[1_i64, 2]), "String transport"),
        ("Time", Series::new("Time".into(), &[Some("2024-07-03"), None]), "invalid Time value"),
        ("Time", Series::new("Time".into(), &[1_i64, 2]), "String transport"),
        ("Time", Series::new("Time".into(), &["2024-07-03", "not-a-session"]), "canonical YYYY-MM-DD"),
    ] {
        let mut bundle = borrowed_window_test_bundle();
        bundle.tables.get_mut("execution_timeline").unwrap().frame.as_mut().unwrap()
            .replace(column, series.into()).unwrap();
        let error = slice_runtime_bundle_to_session_range(&mut bundle, "2024-07-03", "2024-07-05").unwrap_err();
        assert!(error.to_string().contains(cause), "{error}");
    }
}

#[test]
fn borrowed_window_slice_rejects_misaligned_keys_and_lengths() {
    for keys in [vec!["2024-07-05", "2024-07-03"], vec!["2024-07-03"]] {
        let mut bundle = borrowed_window_test_bundle();
        let expected_error = if keys.len() == 2 { "execution-aligned table close" } else { "row_count does not match bundle manifest" };
        let values = vec![100.0; keys.len()];
        bundle.tables.get_mut("close").unwrap().frame = Some(df!("Time" => keys, "QQQ" => values).unwrap());
        let error = slice_runtime_bundle_to_session_range(&mut bundle, "2024-07-03", "2024-07-05").unwrap_err();
        assert!(error.to_string().contains(expected_error), "{error}");
    }
}


#[test]
fn borrowed_window_evaluation_range_preserves_session_event_and_effective_windows() {
    for event_axis in [false, true] {
        let mut bundle = borrowed_window_test_bundle();
        if event_axis {
            bundle.execution_stream.row_key_kind = MarketDataIndexKind::EventTimestamp;
            for table in bundle.tables.values_mut() {
                table.frame.as_mut().unwrap().replace("Time", Series::new("Time".into(),
                    &["2024-07-03T13:30:00Z", "2024-07-05T13:30:00Z"]).into()).unwrap();
            }
        }
        let frame = bundle.tables["close"].frame.as_ref().unwrap();
        let mut request = direct_daily_request();
        request.workflow.window = Some(serde_json::from_value(serde_json::json!({
            "history_start":"2024-07-03", "start":"2024-07-05", "end":"2024-07-05"
        })).unwrap());
        accounting_inputs::OWNED_TIME_ROWS.with(|rows| rows.set(0));
        assert_eq!(evaluation_row_range(&request, &bundle, frame).unwrap(), (1, 1));
        bundle.effective_scoring_context = Some(serde_json::from_value(serde_json::json!({
            "schema_version":"effective_scoring_context.v1", "request_hash":"h", "bundle_id":"b",
            "bundle_content_hash":"h", "coverage_facts_hash":"h", "roles_identity_hash":"h",
            "planner_identity_hash":"h", "requested_start":"2024-07-03", "requested_end":"2024-07-05",
            "effective_score_start":"2024-07-03", "effective_score_end":"2024-07-05",
            "history_start":"2024-07-03", "mode":"cold_start", "computation_start":"2024-07-03",
            "removed_leading":[], "removed_trailing":[]
        })).unwrap());
        let frame = bundle.tables["close"].frame.as_ref().unwrap();
        assert_eq!(evaluation_row_range(&request, &bundle, frame).unwrap(), (0, 2));
        accounting_inputs::OWNED_TIME_ROWS.with(|rows| assert_eq!(rows.get(), 0));
    }
}

fn multi_bar_runtime_bundle(closes: &[f64]) -> RuntimeMarketDataBundle {
    let mut bundle = direct_daily_bundle();
    let dates = (0..closes.len())
        .map(|i| format!("2024-07-{:02}", i + 1))
        .collect::<Vec<_>>();
    bundle.row_count = dates.len();
    bundle.time_range.start = dates[0].clone();
    bundle.time_range.end = dates[dates.len() - 1].clone();
    let template = bundle.session_windows[0].clone();
    bundle.session_windows = dates
        .iter()
        .map(|date| {
            let mut window = template.clone();
            window.session_label = date.clone();
            window.open_timestamp = format!("{date}T13:30:00Z");
            window.close_timestamp = format!("{date}T20:00:00Z");
            window
        })
        .collect();
    let opens: Vec<f64> = closes.iter().map(|c| c - 0.5).collect();
    let highs: Vec<f64> = closes.iter().map(|c| c + 1.0).collect();
    let lows: Vec<f64> = closes.iter().map(|c| c - 1.0).collect();
    let volumes: Vec<f64> = vec![1_000.0; closes.len()];
    let open_ts: Vec<String> = dates.iter().map(|d| format!("{d}T13:30:00Z")).collect();
    let close_ts: Vec<String> = dates.iter().map(|d| format!("{d}T20:00:00Z")).collect();
    let seqs: Vec<i64> = (0..closes.len() as i64).collect();
    let mut runtime = RuntimeMarketDataBundle::from_v2(&bundle);
    for (name, values) in [
        ("open", opens),
        ("high", highs),
        ("low", lows),
        ("close", closes.to_vec()),
        ("volume", volumes),
    ] {
        let table = runtime.tables.get_mut(name).unwrap();
        table.row_count = dates.len();
        table.frame = Some(df!("Time" => &dates, "QQQ" => &values).unwrap());
    }
    let timeline = runtime.tables.get_mut("execution_timeline").unwrap();
    timeline.row_count = dates.len();
    timeline.frame = Some(
        df!(
            "Time" => &dates,
            "bar_open_timestamp" => &open_ts,
            "bar_close_timestamp" => &close_ts,
            "available_timestamp" => &close_ts,
            "session_label" => &dates,
            "external_execution_sequence" => &seqs,
        )
        .unwrap(),
    );
    runtime
}

#[test]
fn c1_single_asset_signal_batch_merkle_cache_matches_single_when_upstream_params_differ() {
    let closes = [
        100.0, 102.0, 96.0, 94.0, 105.0, 110.0, 95.0, 90.0, 108.0, 115.0, 98.0, 112.0,
    ];
    let runtime = multi_bar_runtime_bundle(&closes);
    let make_req = |id: &str, fast_period: usize| -> EngineRequestV2 {
        let mut req = next_open_signal_request(direct_daily_request());
        req.request_id = format!("req-{id}");
        req.strategy.base_strategy_id = id.to_string();
        req.strategy.strategy_id = format!("{id}:single_backtest:fixed");
        req.strategy.decision_plan.computed_fields = vec![
            serde_json::json!({"name": "fast_ma", "op": "indicator.sma", "source": "close", "period": fast_period}),
            serde_json::json!({"name": "slow_ma", "op": "indicator.sma", "source": "close", "period": 4}),
            serde_json::json!({"name": "spread", "op": "math.subtract", "source": "fast_ma", "right_source": "slow_ma"}),
            serde_json::json!({"name": "lag_spread", "op": "transform.lag", "source": "spread", "period": 1}),
        ];
        req.strategy.decision_plan.signals = serde_json::json!({
            "entry": {"field": "lag_spread", "op": "gt", "right": 0.0},
            "exit": {"field": "lag_spread", "op": "lt", "right": 0.0},
            "side": "long",
            "target_weight": 1.0
        });
        req.strategy.decision_plan.required_operations = serde_json::from_value(serde_json::json!([
            "calendar.every_session",
            "indicator.sma",
            "math.subtract",
            "transform.lag",
            "gt",
            "lt"
        ]))
        .unwrap();
        req.simulation.cash_quantity_capability = None;
        req.simulation.instrument_terms = None;
        req.simulation.account.starting_balance_atoms = None;
        req.simulation.account.dividend_settlement_policy = None;
        req.request_hash = req.computed_hash().unwrap();
        req
    };
    let req_fast2 = make_req("fast2", 2);
    let req_fast3 = make_req("fast3", 3);

    let single_0 = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: req_fast2.clone(),
        market_data_bundle: runtime.clone(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    let single_1 = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: req_fast3.clone(),
        market_data_bundle: runtime.clone(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    let batch = execute_runtime_engine_request_batch(RuntimeEngineRequestBatchExecutionInput {
        engine_requests: vec![req_fast2, req_fast3],
        market_data_bundle: runtime,
        source_domain: None,
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
    })
    .unwrap();

    assert_eq!(batch["execution_mode"], "grouped");
    let b0 = &batch["result"]["results"][0];
    let b1 = &batch["result"]["results"][1];
    let s0 = &single_0["results"][0];
    let s1 = &single_1["results"][0];
    assert_eq!(b0["final_equity"], s0["final_equity"]);
    assert_eq!(b1["final_equity"], s1["final_equity"]);
    assert_eq!(b0["total_return"], s0["total_return"]);
    assert_eq!(b1["total_return"], s1["total_return"]);
    assert_ne!(
        b0["final_equity"], b1["final_equity"],
        "candidates with distinct upstream fast_ma periods must not collide on downstream spread/lag_spread"
    );
    // slow_ma is shared (1 entry), fast_ma (2), spread (2), lag_spread (2) => 7 unique fields.
    assert_eq!(batch["computed_field_cache"]["unique_field_count"], 7);
}

#[test]
fn c2_position_decision_next_open_batch_respects_distinct_source_domain_bundles() {
    let closes = [100.0, 106.0, 112.0, 104.0, 115.0, 122.0];
    let base = multi_bar_runtime_bundle(&closes);
    let dates = (0..closes.len())
        .map(|i| format!("2024-07-{:02}", i + 1))
        .collect::<Vec<_>>();
    let with_signal_table = |values: &[f64], hash_tag: &str| -> RuntimeMarketDataBundle {
        let mut bundle = base.clone();
        bundle.content_hash = hash_tag.repeat(64);
        bundle.tables.insert(
            "signal_alpha".to_string(),
            crate::runtime_market_data_view::RuntimeMarketDataTable {
                path: None,
                frame: Some(df!("Time" => &dates, "QQQ" => values).unwrap()),
                row_count: dates.len(),
                kind: RuntimeMarketDataTableKind::Ordinary,
            },
        );
        bundle
    };
    let bundle_long = with_signal_table(&[1.0, 1.0, 1.0, 1.0, 1.0, 1.0], "a");
    let bundle_short = with_signal_table(&[-1.0, -1.0, -1.0, -1.0, -1.0, -1.0], "b");

    let make_req = |id: &str| -> EngineRequestV2 {
        let mut req = next_open_position_decision_request(direct_daily_request());
        req.request_id = format!("req-{id}");
        req.strategy.base_strategy_id = id.to_string();
        req.strategy.strategy_id = format!("{id}:single_backtest:fixed");
        req.strategy.decision_plan.computed_fields = vec![serde_json::json!({
            "name": "scaled_alpha",
            "op": "math.multiply",
            "source": "signal_alpha",
            "value": 1.0
        })];
        req.strategy.decision_plan.signals["position_decision"]["field"] =
            serde_json::json!("scaled_alpha");
        req.strategy.decision_plan.required_operations =
            serde_json::from_value(serde_json::json!(["math.multiply"])).unwrap();
        req.simulation.cash_quantity_capability = None;
        req.simulation.instrument_terms = None;
        req.simulation.account.starting_balance_atoms = None;
        req.simulation.account.dividend_settlement_policy = None;
        req.request_hash = req.computed_hash().unwrap();
        req
    };
    let req_a = make_req("plan_a");
    let req_b = make_req("plan_b");

    let single_a = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: req_a.clone(),
        market_data_bundle: bundle_long.clone(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    let single_b = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: req_b.clone(),
        market_data_bundle: bundle_short.clone(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    let batch = execute_runtime_engine_request_batch(RuntimeEngineRequestBatchExecutionInput {
        engine_requests: vec![req_a, req_b],
        market_data_bundle: bundle_long.clone(),
        source_domain: Some(RuntimeSourceDomainBatchContext {
            plan_keys: vec!["plan-long".to_string(), "plan-short".to_string()],
            bundles: BTreeMap::from([
                ("plan-long".to_string(), bundle_long),
                ("plan-short".to_string(), bundle_short),
            ]),
        }),
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
    })
    .unwrap();

    assert_eq!(batch["execution_mode"], "grouped");
    assert_eq!(batch["shape"], "position_decision_next_open");
    assert_eq!(
        batch["result"]["results"][0]["final_equity"],
        single_a["results"][0]["final_equity"]
    );
    assert_eq!(
        batch["result"]["results"][1]["final_equity"],
        single_b["results"][0]["final_equity"]
    );
    assert_ne!(
        batch["result"]["results"][0]["final_equity"],
        batch["result"]["results"][1]["final_equity"],
        "second candidate must use its own source_domain bundle, not candidate 0's bundle"
    );
}

#[test]
fn c3_reset_timer_batch_sweeping_computed_field_parameter_matches_single_execution() {
    let closes = [
        100.0, 100.0, 100.0, 100.0, 100.0, 130.0, 90.0, 95.0, 135.0, 140.0, 150.0,
    ];
    let runtime = multi_bar_runtime_bundle(&closes);
    let make_req = |id: &str, period: usize| -> EngineRequestV2 {
        let mut req = jan_seed_unavailable_reset_timer_request("prehistory");
        req.simulation.cash_quantity_capability = None;
        req.simulation.instrument_terms = None;
        req.simulation.account.starting_balance_atoms = None;
        req.simulation.account.dividend_settlement_policy = None;
        for action in req.simulation.fill_model["actions"].as_array_mut().unwrap() {
            if action["signal"] == "entry" && action["offset_bars"] == 0 {
                action["offset_bars"] = serde_json::json!(1);
            }
        }
        req.request_id = format!("req-{id}");
        req.strategy.base_strategy_id = id.to_string();
        req.strategy.strategy_id = format!("{id}:single_backtest:fixed");
        req.workflow.window = Some(serde_json::from_value(serde_json::json!({
            "history_start": "2024-07-01",
            "start": "2024-07-06",
            "end": "2024-07-11"
        })).unwrap());
        req.strategy.decision_plan.computed_fields = vec![serde_json::json!({
            "name": "sma_sig",
            "op": "indicator.sma",
            "source": "close",
            "period": period
        })];
        req.strategy.decision_plan.signals = serde_json::json!({
            "entry": {
                "field": "sma_sig",
                "op": "gt",
                "right": 112.0,
                "conflict_policy": "reset_timer_on_reentry_signal"
            }
        });
        req.request_hash = req.computed_hash().unwrap();
        req
    };
    let req_p2 = make_req("p2", 2);
    let req_p5 = make_req("p5", 5);

    let single_0 = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: req_p2.clone(),
        market_data_bundle: runtime.clone(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    let single_1 = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: req_p5.clone(),
        market_data_bundle: runtime.clone(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    let batch = execute_runtime_engine_request_batch(RuntimeEngineRequestBatchExecutionInput {
        engine_requests: vec![req_p2, req_p5],
        market_data_bundle: runtime,
        source_domain: None,
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
    })
    .unwrap();

    assert_eq!(batch["execution_mode"], "grouped");
    assert_eq!(batch["shape"], "reset_timer");
    assert_eq!(
        batch["result"]["results"][0]["final_equity"],
        single_0["results"][0]["final_equity"]
    );
    assert_eq!(
        batch["result"]["results"][1]["final_equity"],
        single_1["results"][0]["final_equity"]
    );
    assert_ne!(
        batch["result"]["results"][0]["final_equity"],
        batch["result"]["results"][1]["final_equity"],
        "reset-timer batch sweeping computed-field period must not reuse candidate 0's feature values"
    );
}
