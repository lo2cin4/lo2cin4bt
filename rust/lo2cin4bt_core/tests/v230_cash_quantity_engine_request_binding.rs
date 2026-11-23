use lo2cin4bt_core::engine_runtime::ResultMaterializationV1;
use lo2cin4bt_core::{
    execute_engine_request_batch_v3_with_callbacks, execute_engine_request_v3,
    EngineRequestBatchExecutionV3Input, EngineRequestExecutionV3Input, EngineRequestV2,
    EngineRuntimeError, MarketDataBundleV3,
};
use serde_json::{json, Value};

const ENGINE_REQUEST_FIXTURES: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const MARKET_DATA_BUNDLE_V3_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);

fn legacy_fixture_request() -> Value {
    let fixtures: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixtures");
    let mut request = fixtures["requests"][0].clone();
    if let Some(simulation) = request["simulation"].as_object_mut() {
        simulation.remove("cash_quantity_capability");
        simulation.remove("instrument_terms");
    }
    if let Some(account) = request["simulation"]["account"].as_object_mut() {
        account.remove("starting_balance_atoms");
        account.remove("dividend_settlement_policy");
        account.remove("dividend_reinvestment_policy");
    }
    let typed = rehash_engine_request(request);
    serde_json::to_value(&typed).expect("rehashed legacy fixture")
}

fn valid_cash_quantity_capability() -> Value {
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

fn rehash_engine_request(mut request: Value) -> EngineRequestV2 {
    request["request_hash"] = json!("");
    let mut typed: EngineRequestV2 = serde_json::from_value(request)
        .expect("request JSON must deserialize after the binding is implemented");
    typed.request_hash = typed.computed_hash().expect("request hash");
    typed
}

fn opted_in_request() -> EngineRequestV2 {
    let mut request = legacy_fixture_request();
    request["simulation"]["cash_quantity_capability"] = valid_cash_quantity_capability();
    request["simulation"]["account"]["starting_balance"] = json!(100.0);
    request["simulation"]["account"]["starting_balance_atoms"] = json!("10000");
    rehash_engine_request(request)
}

fn v3_bundle_fixture() -> MarketDataBundleV3 {
    serde_json::from_str(MARKET_DATA_BUNDLE_V3_FIXTURE).expect("v3 bundle fixture")
}

#[test]
fn legacy_fixture_hash_and_absent_capability_remain_stable() {
    let request = legacy_fixture_request();
    let typed: EngineRequestV2 = serde_json::from_value(request.clone()).expect("legacy request");
    assert_eq!(
        typed.request_hash,
        typed.computed_hash().expect("legacy hash")
    );
    let serialized = serde_json::to_value(&typed).expect("legacy serialization");
    assert!(serialized["simulation"]
        .get("cash_quantity_capability")
        .is_none());
    assert!(serialized["simulation"]["account"]
        .get("starting_balance_atoms")
        .is_none());
}

#[test]
fn capability_null_is_presence_error_during_engine_request_deserialize() {
    let mut request = legacy_fixture_request();
    request["simulation"]["cash_quantity_capability"] = Value::Null;
    let error = serde_json::from_value::<EngineRequestV2>(request)
        .expect_err("explicit null capability must be rejected");
    assert!(error.to_string().contains("capability_null"), "{error}");
}

#[test]
fn malformed_capability_is_rejected_before_request_hash_validation() {
    let mut request = legacy_fixture_request();
    let mut capability = valid_cash_quantity_capability();
    capability["model"] = json!("weight_only");
    request["simulation"]["cash_quantity_capability"] = capability;
    let error = serde_json::from_value::<EngineRequestV2>(request)
        .expect_err("wrong capability model must be rejected");
    assert!(error.to_string().contains("capability_field"), "{error}");
}

#[test]
fn cash_quantity_request_fails_closed_on_sealed_reference_identity_mismatch() {
    let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: opted_in_request(),
        market_data_bundle: v3_bundle_fixture(),
        market_data_bundle_root: String::new(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("cash request fixture must be rejected when its identity differs from the bundle");
    match error {
        EngineRuntimeError::SealedExecutionIdentityMismatch(message) => assert_eq!(
            message,
            "v3 reference identity order does not match EngineRequest at index 0: requested=benchmark_spy, sealed=reference_market_direction"
        ),
        other => panic!("expected sealed reference identity mismatch: {other:?}"),
    }
}

#[test]
fn mixed_batch_rejects_opted_in_candidate_before_bundle_or_accounting_preparation() {
    let legacy = rehash_engine_request(legacy_fixture_request());
    let opted_in = opted_in_request();
    for requests in [
        vec![legacy.clone(), opted_in.clone()],
        vec![opted_in, legacy],
    ] {
        let error = execute_engine_request_batch_v3_with_callbacks(
            EngineRequestBatchExecutionV3Input {
                engine_requests: requests,
                market_data_bundle: v3_bundle_fixture(),
                market_data_bundle_root: String::new(),
                artifact_output_dir: None,
                artifact_run_id: None,
                result_materialization: ResultMaterializationV1::SummaryOnly,
                workload_plan: None,
                candidate_artifact_run_ids: None,
            },
            "cash-binding-red",
            &|| false,
            &|_| {},
        )
        .expect_err("mixed batch must fail closed for an opted-in candidate");
        match error {
            EngineRuntimeError::UnsupportedProfile(message) => assert!(
                message.contains("cash_quantity_runtime_adapter_unavailable"),
                "{message}"
            ),
            other => panic!("mixed batch reached legacy preparation: {other:?}"),
        }
    }
}
