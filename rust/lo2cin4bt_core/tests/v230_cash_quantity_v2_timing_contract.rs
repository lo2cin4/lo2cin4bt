use lo2cin4bt_core::cash_quantity_contract::parse_optional_capability;
use lo2cin4bt_core::{
    execute_engine_request_v3, EngineRequestExecutionV3Input, EngineRequestV2,
    EngineRuntimeError, MarketDataBundleV3,
};
use serde_json::{json, Value};
use tempfile::tempdir;

const ENGINE_REQUEST_FIXTURES: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const MARKET_DATA_BUNDLE_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const EXTERNAL_FEATURE_TIME_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/external-feature-time-v1.example.json"
);

fn capability_v1() -> Value {
    json!({
        "schema_version": "cash_quantity_execution.v1",
        "model": "cash_spot_quantity",
        "account_scope": "cash",
        "position_scope": "long_only_netting",
        "settlement_scope": "single_currency",
        "base_currency": "USD",
        "order_type": "market",
        "time_in_force": "ioc",
        "price_basis": "raw_tradable",
        "price_scale": 2,
        "quantity_scale": 0,
        "money_scale": 2,
        "price_increment": 1,
        "quantity_increment": 1,
        "money_increment": 1,
        "rounding": "round_half_even",
        "sizing_rounding": "floor_to_quantity_increment",
        "fee_model": {
            "kind": "fixed_plus_notional_bps",
            "fixed_fee_atoms": "0",
            "notional_bps": 0,
            "fee_currency": "USD"
        },
        "slippage_model": {"kind": "basis_points", "bps": 0},
        "settlement_currency_source": {
            "provider": "instrument-master",
            "connector": "sealed-instrument-metadata-v1",
            "canonical_source_id": "instrument_currency",
            "instrument": "QQQ",
            "currency_field": "settlement_currency",
            "source_identity": "instrument-master-v1:QQQ"
        },
        "raw_price_source": {
            "basis": "raw_tradable",
            "instrument_price_field": "close",
            "execution_price_field": "open",
            "provider": "market-data",
            "connector": "sealed-raw-ohlcv-v1",
            "canonical_source_id": "execution_daily",
            "source_identity": "execution_daily:QQQ:raw:v1",
            "corporate_action_policy": "reject_if_unresolved"
        },
        "capacity_policy": {
            "kind": "prior_completed_bar",
            "quantity_field": "volume",
            "completed_at_field": "close_timestamp",
            "source_id_field": "source_id",
            "identity_field": "source_identity",
            "max_fills_per_order": 1
        }
    })
}

fn simulation_with(capability: Value) -> Value {
    json!({"cash_quantity_capability": capability})
}

fn capability_v2() -> Value {
    let mut capability = capability_v1();
    capability["schema_version"] = json!("cash_quantity_execution.v2");
    capability["execution_timing"] =
        json!({"mode":"strict_next_execution_open_quote"});
    capability
}

#[test]
fn v2_accepts_existing_cash_fields_with_explicit_strict_next_open_timing() {
    assert!(parse_optional_capability(&simulation_with(capability_v2())).is_ok());
}

#[test]
fn v2_requires_non_null_strict_next_open_timing() {
    let mut missing = capability_v2();
    missing
        .as_object_mut()
        .expect("capability object")
        .remove("execution_timing");
    assert!(parse_optional_capability(&simulation_with(missing)).is_err());

    let mut null_timing = capability_v2();
    null_timing["execution_timing"] = Value::Null;
    assert!(parse_optional_capability(&simulation_with(null_timing)).is_err());
}

#[test]
fn v2_rejects_wrong_timing_mode_and_unknown_timing_fields() {
    let mut wrong_mode = capability_v2();
    wrong_mode["execution_timing"]["mode"] = json!("next_bar_open");
    assert!(parse_optional_capability(&simulation_with(wrong_mode)).is_err());

    let mut unknown_timing_field = capability_v2();
    unknown_timing_field["execution_timing"]["fallback"] = json!("daily_open");
    assert!(parse_optional_capability(&simulation_with(unknown_timing_field)).is_err());

    let mut unknown_capability_field = capability_v2();
    unknown_capability_field["implicit_timing"] = json!(true);
    assert!(parse_optional_capability(&simulation_with(unknown_capability_field)).is_err());
}

#[test]
fn v1_shape_stays_valid_and_rejects_v2_timing_field() {
    assert!(parse_optional_capability(&simulation_with(capability_v1())).is_ok());

    let mut v1_with_timing = capability_v1();
    v1_with_timing["execution_timing"] =
        json!({"mode":"strict_next_execution_open_quote"});
    assert!(parse_optional_capability(&simulation_with(v1_with_timing)).is_err());
}

#[test]
fn v2_runtime_fails_closed_before_creating_any_run_artifact() {
    let fixtures: Value =
        serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("engine request fixtures");
    let mut request = fixtures["requests"][0].clone();
    let external_feature: Value =
        serde_json::from_str(EXTERNAL_FEATURE_TIME_FIXTURE).expect("typed external feature");
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] =
        json!("execution_1d");
    request["data_requirements"]["external_features"] = json!([external_feature]);
    request["simulation"]["cash_quantity_capability"] = capability_v2();
    request["simulation"]["account"]["starting_balance"] = json!(100.0);
    request["simulation"]["account"]["starting_balance_atoms"] = json!("10000");
    if let Some(simulation) = request["simulation"].as_object_mut() {
        simulation.remove("instrument_terms");
    }
    if let Some(account) = request["simulation"]["account"].as_object_mut() {
        account.remove("dividend_settlement_policy");
        account.remove("dividend_reinvestment_policy");
    }
    request["request_hash"] = json!("");
    let mut request: EngineRequestV2 =
        serde_json::from_value(request).expect("valid v2 EngineRequest");
    request.request_hash = request.computed_hash().expect("request hash");
    request.validate().expect("request contract validation");

    let bundle: MarketDataBundleV3 =
        serde_json::from_str(MARKET_DATA_BUNDLE_FIXTURE).expect("sealed v3 bundle fixture");
    let bundle_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1")
        .to_string_lossy()
        .into_owned();
    let output = tempdir().expect("artifact output directory");
    let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: bundle,
        market_data_bundle_root: bundle_root,
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some("v2-quote-guard".to_string()),
    })
    .expect_err("v2 must fail closed until the quote-backed runtime consumer exists");

    assert!(
        matches!(
            error,
            EngineRuntimeError::InvalidBundle(ref message)
                if message == "cash_quantity_execution.v2 requires sealed cash_open_quote_evidence"
        ),
        "missing quote table must fail closed with the exact typed error: {error:?}"
    );
    let run_root = output
        .path()
        .join("cash-runtime-v230")
        .join("v2-quote-guard");
    assert!(
        !run_root.exists(),
        "v2 guard must precede run-root creation"
    );
    assert!(
        output
            .path()
            .read_dir()
            .expect("artifact output root")
            .next()
            .is_none(),
        "v2 guard must publish no output artifact"
    );
}
