include!("perpetual_execution_contract.rs");
#[path = "position_target_bridge.rs"]
mod strategy_fixture;

fn canonical_request_value() -> Value {
    let mut r = strategy_fixture::request("sma");
    r.simulation.account.base_currency = "USDT".into();
    r.simulation.account.starting_balance = 1000.0;
    r.simulation.risk = json!({"max_positions":1,"max_gross_exposure":1.0,"allow_short":true,"long_short":"long_short"});
    let mut value = serde_json::to_value(&r).unwrap();
    let mut model = spec(&r);
    model["schema_version"] = json!("perpetual_execution_request.v2");
    model["capacity_policy"] = json!("known_completed_volume.v1");
    model["liquidation_policy"] = json!("reject_unsupported.v1");
    for pointer in [
        "/account/initial_wallet",
        "/account/max_mark_age_ns",
        "/account/scales/money_increment",
        "/account/scales/price_increment",
        "/account/scales/quantity_increment",
        "/cost/fee/fixed_fee",
    ] {
        let number = model.pointer(pointer).unwrap().as_i64().unwrap();
        *model.pointer_mut(pointer).unwrap() = json!(number.to_string());
    }
    value["simulation"]["perpetual_execution_spec"] = model;
    value["simulation"]["account"]["account_type"] = json!("usdt_perpetual");
    value["simulation"]["account"]["balance_mode"] = json!("cash");
    value["simulation"]["account"]["starting_balance_atoms"] = json!("100000000000");
    value["data_requirements"]["provider_config"]["market_type"] = json!("usdt_perpetual");
    value["simulation"]["fill_model"] = json!({"execution_model":"perpetual_ioc_bar_timeline.v2","position_policy":{"on_entry_signal_while_holding":"ignore_new_signal"},
        "timing":"timeline","time_in_force":"ioc_market","actions":r.simulation.fill_model["actions"]});
    value
}

#[test]
fn canonical_perpetual_request_keeps_lossless_model_in_its_hash() {
    let raw = canonical_request_value();
    let mut r: EngineRequestV2 = serde_json::from_value(raw.clone())
        .expect("canonical perpetual account/model must deserialize");
    r.request_hash = r.computed_hash().unwrap();
    r.validate().unwrap();
    let mut changed = serde_json::to_value(&r).unwrap();
    changed["simulation"]["perpetual_execution_spec"]["cost"]["slippage"]["bps"] = json!(6);
    let changed: EngineRequestV2 = serde_json::from_value(changed).unwrap();
    assert_ne!(r.request_hash, changed.computed_hash().unwrap());
    assert!(changed.validate().is_err());
}

fn checked(raw: Value) -> Result<EngineRequestV2, String> {
    let mut r: EngineRequestV2 = serde_json::from_value(raw).map_err(|error| error.to_string())?;
    r.request_hash = r.computed_hash().map_err(|error| error.to_string())?;
    r.validate().map_err(|error| error.to_string())?;
    Ok(r)
}

#[test]
fn model_never_rounds_integers_above_browser_exact_range() {
    let mut raw = canonical_request_value()["simulation"]["perpetual_execution_spec"].clone();
    raw["account"]["initial_wallet"] = json!("9007199254740993");
    raw["cost"]["fee"]["fixed_fee"] = json!("9007199254740995");
    let decoded = lo2cin4bt_core::perpetual_request_contract::decode(&raw).unwrap();
    assert_eq!(decoded.account.initial_wallet, 9007199254740993);
    assert_eq!(decoded.cost.fee.fixed_fee, 9007199254740995);
    assert_eq!(
        lo2cin4bt_core::perpetual_request_contract::encode(&decoded).unwrap(),
        raw
    );
}

#[test]
fn integer_numbers_null_overflow_or_noncanonical_strings_are_rejected() {
    let baseline = canonical_request_value();
    for pointer in [
        "/account/initial_wallet",
        "/account/max_mark_age_ns",
        "/account/scales/money_increment",
        "/account/scales/price_increment",
        "/account/scales/quantity_increment",
        "/cost/fee/fixed_fee",
    ] {
        for bad in [
            json!(1),
            json!(null),
            json!("01"),
            json!("+1"),
            json!("-0"),
            json!("1.0"),
            json!(" 1"),
            json!("9223372036854775808"),
        ] {
            let mut raw = baseline["simulation"]["perpetual_execution_spec"].clone();
            *raw.pointer_mut(pointer).unwrap() = bad;
            assert!(
                lo2cin4bt_core::perpetual_request_contract::decode(&raw).is_err(),
                "{pointer}"
            );
        }
    }
    let mut raw = baseline;
    raw["simulation"]["perpetual_execution_spec"] = Value::Null;
    assert!(serde_json::from_value::<EngineRequestV2>(raw).is_err());
}

#[test]
fn explicit_account_model_cannot_be_cash_margin_spot_or_mismatched_wallet() {
    for (pointer, value) in [
        ("/simulation/account/account_type", json!("margin")),
        ("/simulation/account/account_type", json!("cash")),
        (
            "/simulation/account/balance_mode",
            json!("normalized_equity"),
        ),
        ("/simulation/account/position_mode", json!("hedging")),
        (
            "/simulation/account/starting_balance_atoms",
            json!("100000000001"),
        ),
        ("/simulation/venue/book_type", json!("l2_mbp")),
        ("/simulation/venue/settlement_days", json!(2)),
        (
            "/data_requirements/provider_config/market_type",
            json!("spot"),
        ),
    ] {
        let mut raw = canonical_request_value();
        *raw.pointer_mut(pointer).unwrap() = value;
        assert!(checked(raw).is_err(), "{pointer}");
    }
    let mut raw = canonical_request_value();
    raw["simulation"]
        .as_object_mut()
        .unwrap()
        .remove("perpetual_execution_spec");
    assert!(checked(raw).is_err());
}

#[test]
fn legacy_fee_margin_or_gtc_fields_are_not_ignored() {
    for field in [
        "cost",
        "margin",
        "liquidity",
        "min_order_delta",
        "atomic_batch",
        "baseline_weights",
        "price",
    ] {
        let mut raw = canonical_request_value();
        raw["simulation"]["fill_model"][field] = json!({});
        assert!(checked(raw).is_err(), "{field}");
    }
    let mut raw = canonical_request_value();
    raw["simulation"]["fill_model"]["time_in_force"] = json!("gtc");
    assert!(checked(raw).is_err());
}

#[test]
fn canonical_request_refuses_a_second_different_prepared_model() {
    let r = checked(canonical_request_value()).unwrap();
    let raw = r.simulation.perpetual_execution_spec.as_ref().unwrap();
    let mut decoded = lo2cin4bt_core::perpetual_request_contract::decode(raw).unwrap();
    assert!(decoded.validate_for_request(&r).is_ok());
    decoded.cost.fee.notional_bps += 1;
    assert!(decoded.validate_for_request(&r).is_err());
}

#[test]
fn legacy_requests_do_not_gain_new_fields_or_different_hashes() {
    let fixtures: Value = serde_json::from_str(include_str!(
        "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
    ))
    .unwrap();
    for raw in fixtures["requests"].as_array().unwrap() {
        let r: EngineRequestV2 = serde_json::from_value(raw.clone()).unwrap();
        assert!(r.simulation.perpetual_execution_spec.is_none());
        assert_eq!(serde_json::to_value(&r).unwrap(), *raw);
        assert_eq!(
            r.computed_hash().unwrap(),
            raw["request_hash"].as_str().unwrap()
        );
    }
}

#[test]
#[ignore = "requires original real sealed source and a fresh caller-owned output"]
fn canonical_request_alone_drives_real_source_fees_and_complete_validation() {
    use lo2cin4bt_core::engine_runtime::{
        execute_engine_request_v3, EngineRequestExecutionV3Input,
    };
    use lo2cin4bt_core::MarketDataBundleV3;
    use std::path::PathBuf;
    let saved: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap()).unwrap(),
    )
    .unwrap();
    let manifest_path = PathBuf::from(saved["manifest"].as_str().unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let mut raw: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PERPETUAL_STRATEGY_REQUEST").unwrap()).unwrap(),
    )
    .unwrap();
    let original: PerpetualExecutionSpec = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PERPETUAL_EXECUTION_SPEC").unwrap()).unwrap(),
    )
    .unwrap();
    raw["simulation"]["account"]["account_type"] = json!("usdt_perpetual");
    raw["simulation"]["account"]["balance_mode"] = json!("cash");
    raw["simulation"]["account"]["starting_balance_atoms"] =
        json!(original.account.initial_wallet.to_string());
    raw["simulation"]["perpetual_execution_spec"] =
        lo2cin4bt_core::perpetual_request_contract::encode(&original).unwrap();
    raw["data_requirements"]["provider_config"]["market_type"] = json!("usdt_perpetual");
    let actions = raw["simulation"]["fill_model"]["actions"].clone();
    raw["simulation"]["fill_model"] = json!({"execution_model":"perpetual_ioc_bar_timeline.v2","position_policy":{"on_entry_signal_while_holding":"ignore_new_signal"},
        "timing":"timeline","time_in_force":"ioc_market","actions":actions});
    let request = checked(raw).unwrap();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_SEALED_PERIOD_OUTPUT").unwrap());
    assert!(!root.exists());
    std::fs::create_dir_all(&root).unwrap();
    let bundle_root = manifest_path.parent().unwrap().to_str().unwrap();
    // Execution obtains the sole model from the request. No side-config argument.
    let prepared =
        lo2cin4bt_core::perpetual_request_contract::prepare(&request, &manifest, bundle_root)
            .unwrap();
    let journal = root.join("period.sqlite");
    let receipt = prepared.execute(&journal).unwrap();
    assert!(receipt.actual_fills > 0);
    let coverage =
        lo2cin4bt_core::perpetual_request_contract::prepare(&request, &manifest, bundle_root)
            .unwrap()
            .prepare_source_validation()
            .unwrap();
    let snapshot = coverage.verify(&journal, &receipt).unwrap();
    assert!(snapshot.account.fees > 0);
    // The formal result route must not fall back into normalized margin while
    // canonical result/index/frontend integration is still pending.
    let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request.clone(),
        market_data_bundle: manifest,
        market_data_bundle_root: bundle_root.into(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("perpetual_canonical_result_adapter_pending"));
    std::fs::write(
        root.join("request.json"),
        serde_json::to_vec_pretty(&request).unwrap(),
    )
    .unwrap();
    std::fs::write(
        root.join("execution-receipt.json"),
        serde_json::to_vec_pretty(&receipt).unwrap(),
    )
    .unwrap();
    println!(
        "{}",
        json!({"canonical_request_source":"pass", "actual_fills":receipt.actual_fills,
        "account_inputs":receipt.account_inputs, "single_model":true,
        "request_hash":request.request_hash, "public_result_admitted":false})
    );
}
