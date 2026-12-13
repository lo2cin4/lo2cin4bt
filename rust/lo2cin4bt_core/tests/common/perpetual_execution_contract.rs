use lo2cin4bt_core::engine_request::EngineRequestV2;
use lo2cin4bt_core::perpetual_execution_contract::PerpetualExecutionSpec;
use serde_json::{json, Value};

fn request() -> EngineRequestV2 {
    let fixtures: Value = serde_json::from_str(include_str!(
        "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
    ))
    .unwrap();
    let mut r: EngineRequestV2 = serde_json::from_value(fixtures["requests"][0].clone()).unwrap();
    r.simulation.account.base_currency = "USDT".into();
    r.simulation.account.starting_balance = 1000.0;
    r.simulation.account.starting_balance_atoms = None;
    r.simulation.account.dividend_settlement_policy = None;
    r.simulation.account.dividend_reinvestment_policy = None;
    r.simulation.cash_quantity_capability = None;
    r.simulation.instrument_terms = None;
    r.data_requirements.symbols = vec!["QQQ".into()];
    r.request_hash = r.computed_hash().unwrap();
    r
}

fn spec(r: &EngineRequestV2) -> Value {
    json!({
        "schema_version":"perpetual_execution_spec.v2",
        "account":{
            "identity":{"execution_id":r.request_id,"candidate_id":r.strategy.strategy_id,
                "strategy_id":r.strategy.strategy_id,"account_id":"local-account",
                "base_currency":"USDT","instrument":r.data_requirements.symbols[0]},
            "scales":{"money_scale":8,"price_scale":8,"quantity_scale":3,
                "money_increment":1,"price_increment":1000,"quantity_increment":1},
            "initial_wallet":100000000000_i64,"initial_margin_bps":1000,
            "maintenance_margin_bps":500,"terms_policy":"explicit-fixed-assumption.v1",
            "max_mark_age_ns":3600000000000_i64,"same_timestamp":"FundingBeforeFill",
            "max_events":100000
        },
        "cost":{"fee":{"fixed_fee":0,"notional_bps":10},
            "slippage":{"bps":5},"max_fills_per_order":1},
        "open_eligibility":"first_strictly_later_open"
    })
}

#[test]
fn configured_cost_and_account_survive_lossless_roundtrip() {
    let r = request();
    let raw = spec(&r);
    let parsed: PerpetualExecutionSpec = serde_json::from_value(raw.clone()).unwrap();
    let validated = parsed.validate_for_request(&r).unwrap();
    assert_eq!(serde_json::to_value(&parsed).unwrap(), raw);
    assert_eq!(validated.spec().cost.fee.notional_bps, 10);
    assert_eq!(validated.spec().cost.slippage.bps, 5);
    assert_eq!(validated.contract_hash().len(), 64);
}

#[test]
fn financial_or_clock_changes_alter_execution_contract_identity() {
    let r = request();
    let raw = spec(&r);
    let baseline: PerpetualExecutionSpec = serde_json::from_value(raw.clone()).unwrap();
    let base = baseline
        .validate_for_request(&r)
        .unwrap()
        .contract_hash()
        .to_owned();
    for pointer in [
        "/cost/fee/notional_bps",
        "/cost/slippage/bps",
        "/account/initial_margin_bps",
    ] {
        let mut changed = raw.clone();
        *changed.pointer_mut(pointer).unwrap() = json!(11);
        if pointer.ends_with("initial_margin_bps") {
            *changed.pointer_mut(pointer).unwrap() = json!(1100);
        }
        let parsed: PerpetualExecutionSpec = serde_json::from_value(changed).unwrap();
        assert_ne!(
            base,
            parsed.validate_for_request(&r).unwrap().contract_hash()
        );
    }
    let mut changed = raw;
    changed["open_eligibility"] = json!("exact_next_bar");
    let parsed: PerpetualExecutionSpec = serde_json::from_value(changed).unwrap();
    assert_ne!(
        base,
        parsed.validate_for_request(&r).unwrap().contract_hash()
    );
}

#[test]
fn mismatched_run_asset_currency_or_wallet_is_rejected() {
    let r = request();
    for (pointer, replacement) in [
        ("/account/identity/execution_id", json!("other-run")),
        ("/account/identity/candidate_id", json!("other-candidate")),
        ("/account/identity/strategy_id", json!("other-strategy")),
        ("/account/identity/instrument", json!("OTHERUSDT")),
        ("/account/identity/base_currency", json!("USD")),
        ("/account/initial_wallet", json!(99900000000_i64)),
    ] {
        let mut raw = spec(&r);
        *raw.pointer_mut(pointer).unwrap() = replacement;
        let parsed: PerpetualExecutionSpec = serde_json::from_value(raw).unwrap();
        assert!(parsed.validate_for_request(&r).is_err(), "{pointer}");
    }
}

#[test]
fn invalid_margin_cost_or_precision_is_rejected() {
    let r = request();
    for (pointer, replacement) in [
        ("/account/maintenance_margin_bps", json!(1100)),
        ("/account/scales/price_increment", json!(0)),
        ("/account/max_mark_age_ns", json!(-1)),
        ("/cost/fee/notional_bps", json!(-1)),
        ("/cost/slippage/bps", json!(-1)),
        ("/cost/max_fills_per_order", json!(0)),
    ] {
        let mut raw = spec(&r);
        *raw.pointer_mut(pointer).unwrap() = replacement;
        let parsed: PerpetualExecutionSpec = serde_json::from_value(raw).unwrap();
        assert!(parsed.validate_for_request(&r).is_err(), "{pointer}");
    }
}

#[test]
fn unknown_null_or_wrong_model_version_never_defaults_silently() {
    let r = request();
    let mut raw = spec(&r);
    raw["undeclared"] = json!(true);
    assert!(serde_json::from_value::<PerpetualExecutionSpec>(raw).is_err());
    let mut raw = spec(&r);
    raw["cost"] = Value::Null;
    assert!(serde_json::from_value::<PerpetualExecutionSpec>(raw).is_err());
    let mut raw = spec(&r);
    raw["schema_version"] = json!("perpetual_execution_spec.v999");
    assert!(serde_json::from_value::<PerpetualExecutionSpec>(raw)
        .unwrap()
        .validate_for_request(&r)
        .is_err());
}

#[test]
fn a_single_instrument_spec_cannot_silently_fund_a_multi_instrument_request() {
    let mut r = request();
    let parsed: PerpetualExecutionSpec = serde_json::from_value(spec(&r)).unwrap();
    r.data_requirements.symbols.push("OTHER".into());
    r.request_hash = r.computed_hash().unwrap();
    assert!(parsed.validate_for_request(&r).is_err());
}

#[path = "perpetual_canonical_request.rs"]
mod perpetual_canonical_request;
