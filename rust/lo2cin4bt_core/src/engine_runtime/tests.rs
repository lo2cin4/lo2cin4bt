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
                    "candidate_index": candidate["candidate_index"],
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
