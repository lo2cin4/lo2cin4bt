#![allow(clippy::float_cmp)]

#[path = "../src/cash_quantity_contract.rs"]
mod cash_quantity_contract;

use cash_quantity_contract::{
    canonical_request_hash, parse_optional_capability, serialize_optional_capability,
    validate_cost_contract, validate_scale_contract, validate_starting_balance_atoms,
    validate_starting_balance_compatibility,
};
use serde_json::{json, Map, Value};

fn valid_capability() -> Value {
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

#[test]
fn absent_capability_is_legacy_and_serialization_omits_field() {
    let mut simulation = json!({"fill_model": {"actions": []}});
    assert_eq!(parse_optional_capability(&simulation).unwrap(), None);
    serialize_optional_capability(simulation.as_object_mut().unwrap(), None).unwrap();
    assert!(!simulation.as_object().unwrap().contains_key("cash_quantity_capability"));
}

#[test]
fn explicit_null_is_rejected_as_presence_error() {
    let simulation = json!({"cash_quantity_capability": null});
    let error = parse_optional_capability(&simulation).unwrap_err();
    assert_eq!(error.code(), "capability_null");
}

#[test]
fn valid_request_fragment_accepts_preseal_sources_without_final_bundle_hash() {
    let capability = valid_capability();
    assert!(capability.get("content_hash").is_none());
    assert!(capability["raw_price_source"].get("source_identity").is_some());
    assert!(capability["settlement_currency_source"].get("source_identity").is_some());
    let simulation = json!({"cash_quantity_capability": capability});
    assert!(parse_optional_capability(&simulation).is_ok());
}

#[test]
fn configured_increment_product_must_be_exact_at_money_scale() {
    assert!(validate_scale_contract(2, 0, 2, 1, 1, 1).is_ok());
    let error = validate_scale_contract(1, 1, 1, 1, 1, 1).unwrap_err();
    assert_eq!(error.code(), "unsupported_precision_contract");
}

#[test]
fn integer_bps_and_nonnegative_fee_are_bounded() {
    assert!(validate_cost_contract(0, 9_999, 0).is_ok());
    assert_eq!(validate_cost_contract(10_000, 0, 0).unwrap_err().code(), "unsupported_cost_contract");
    assert_eq!(validate_cost_contract(0, -1, 0).unwrap_err().code(), "unsupported_cost_contract");
    assert_eq!(validate_cost_contract(0, 0, -1).unwrap_err().code(), "unsupported_cost_contract");
}

#[test]
fn starting_balance_atoms_are_canonical_nonnegative_i64_strings() {
    assert_eq!(validate_starting_balance_atoms("1000000", 2).unwrap(), 1_000_000);
    for invalid in ["01", "+1", "-1", "", "9223372036854775808"] {
        assert_eq!(validate_starting_balance_atoms(invalid, 2).unwrap_err().code(), "unsupported_exact_starting_balance");
    }
}

#[test]
fn legacy_f64_is_only_a_strict_compatibility_check_and_never_authority() {
    assert!(validate_starting_balance_compatibility("1000000", 2, Some(10_000.0)).is_ok());
    assert!(validate_starting_balance_compatibility("1000000", 2, None).is_ok());
    assert_eq!(validate_starting_balance_compatibility("1000000", 2, Some(0.1)).unwrap_err().code(), "unsupported_legacy_starting_balance_ambiguity");
}

#[test]
fn request_hash_includes_capability_but_legacy_absence_remains_distinct() {
    let legacy = json!({"schema_version":"engine_request.v2","simulation":{}});
    let opted_in = json!({"schema_version":"engine_request.v2","simulation":{"cash_quantity_capability":valid_capability()}});
    let legacy_hash = canonical_request_hash(&legacy).unwrap();
    let opted_in_hash = canonical_request_hash(&opted_in).unwrap();
    assert_ne!(legacy_hash, opted_in_hash);
    assert_eq!(canonical_request_hash(&legacy).unwrap(), legacy_hash);
}

#[test]
fn capability_rejects_unknown_nested_keys_and_wrong_discriminators() {
    let mut unknown = valid_capability();
    unknown
        .as_object_mut()
        .unwrap()
        .insert("side".into(), json!("buy"));
    let error = parse_optional_capability(&json!({
        "cash_quantity_capability": unknown
    }))
    .unwrap_err();
    assert_eq!(error.code(), "capability_field");

    let mut nested = valid_capability();
    nested["fee_model"]
        .as_object_mut()
        .unwrap()
        .insert("unexpected".into(), json!(true));
    let error = parse_optional_capability(&json!({
        "cash_quantity_capability": nested
    }))
    .unwrap_err();
    assert_eq!(error.code(), "capability_field");

    for (field, value) in [
        ("schema_version", json!("cash_quantity_execution.v2")),
        ("model", json!("weight_only")),
        ("account_scope", json!("margin")),
    ] {
        let mut wrong = valid_capability();
        wrong.as_object_mut().unwrap().insert(field.into(), value);
        assert_eq!(
            parse_optional_capability(&json!({
                "cash_quantity_capability": wrong
            }))
            .unwrap_err()
            .code(),
            "capability_field"
        );
    }
}

#[test]
fn capability_rejects_blank_or_null_fee_currency_and_source_identity() {
    let mut blank_currency = valid_capability();
    blank_currency["fee_model"]
        .as_object_mut()
        .unwrap()
        .insert("fee_currency".into(), json!(""));
    assert_eq!(
        parse_optional_capability(&json!({
            "cash_quantity_capability": blank_currency
        }))
        .unwrap_err()
        .code(),
        "capability_field"
    );

    let mut null_currency = valid_capability();
    null_currency["fee_model"]
        .as_object_mut()
        .unwrap()
        .insert("fee_currency".into(), Value::Null);
    assert_eq!(
        parse_optional_capability(&json!({
            "cash_quantity_capability": null_currency
        }))
        .unwrap_err()
        .code(),
        "capability_field"
    );

    let mut blank_source = valid_capability();
    blank_source["raw_price_source"]
        .as_object_mut()
        .unwrap()
        .insert("source_identity".into(), json!(""));
    assert_eq!(
        parse_optional_capability(&json!({
            "cash_quantity_capability": blank_source
        }))
        .unwrap_err()
        .code(),
        "capability_field"
    );

    let mut null_source = valid_capability();
    null_source["settlement_currency_source"]
        .as_object_mut()
        .unwrap()
        .insert("source_identity".into(), Value::Null);
    assert_eq!(
        parse_optional_capability(&json!({
            "cash_quantity_capability": null_source
        }))
        .unwrap_err()
        .code(),
        "capability_field"
    );
}
