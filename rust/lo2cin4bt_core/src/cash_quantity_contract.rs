//! Standalone F4A cash/quantity contract boundary.
//!
//! This module is intentionally pure: it validates a request fragment,
//! canonical atom/scales/cost values, and presence semantics. It does not
//! resolve production metadata and does not integrate the runtime.

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

pub const CAPABILITY_FIELD: &str = "cash_quantity_capability";
const MAX_SCALE: u32 = 9;
const BPS_LIMIT: i64 = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractError {
    code: &'static str,
}

impl ContractError {
    pub const fn new(code: &'static str) -> Self {
        Self { code }
    }

    pub const fn code(&self) -> &'static str {
        self.code
    }
}

impl std::fmt::Display for ContractError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.code)
    }
}

impl std::error::Error for ContractError {}

#[derive(Debug, Clone, PartialEq)]
pub struct CashQuantityCapabilityV1 {
    pub raw: Value,
}

pub fn parse_optional_capability(
    simulation: &Value,
) -> Result<Option<CashQuantityCapabilityV1>, ContractError> {
    let object = simulation
        .as_object()
        .ok_or_else(|| ContractError::new("capability_parent_shape"))?;
    let Some(value) = object.get(CAPABILITY_FIELD) else {
        return Ok(None);
    };
    if value.is_null() {
        return Err(ContractError::new("capability_null"));
    }
    validate_capability(value)?;
    Ok(Some(CashQuantityCapabilityV1 { raw: value.clone() }))
}

pub fn serialize_optional_capability(
    simulation: &mut Map<String, Value>,
    capability: Option<&CashQuantityCapabilityV1>,
) -> Result<(), ContractError> {
    match capability {
        None => {
            simulation.remove(CAPABILITY_FIELD);
            Ok(())
        }
        Some(capability) => {
            validate_capability(&capability.raw)?;
            simulation.insert(CAPABILITY_FIELD.to_owned(), capability.raw.clone());
            Ok(())
        }
    }
}

pub fn validate_starting_balance_atoms(
    atoms: &str,
    money_scale: u32,
) -> Result<i64, ContractError> {
    if money_scale > MAX_SCALE || !is_canonical_nonnegative_integer(atoms) {
        return Err(ContractError::new("unsupported_exact_starting_balance"));
    }
    atoms
        .parse::<i64>()
        .map_err(|_| ContractError::new("unsupported_exact_starting_balance"))
}

pub fn validate_starting_balance_compatibility(
    atoms: &str,
    money_scale: u32,
    legacy_f64: Option<f64>,
) -> Result<(), ContractError> {
    let atom_value = validate_starting_balance_atoms(atoms, money_scale)?;
    let Some(legacy) = legacy_f64 else {
        return Ok(());
    };
    if !legacy.is_finite() || legacy < 0.0 {
        return Err(ContractError::new(
            "unsupported_legacy_starting_balance_ambiguity",
        ));
    }
    let factor = 10_f64.powi(money_scale as i32);
    let scaled = legacy * factor;
    if !scaled.is_finite() || scaled != atom_value as f64 {
        return Err(ContractError::new(
            "unsupported_legacy_starting_balance_ambiguity",
        ));
    }
    Ok(())
}

pub fn validate_scale_contract(
    price_scale: u32,
    quantity_scale: u32,
    money_scale: u32,
    price_increment: i64,
    quantity_increment: i64,
    money_increment: i64,
) -> Result<(), ContractError> {
    if [price_scale, quantity_scale, money_scale]
        .into_iter()
        .any(|scale| scale > MAX_SCALE)
        || price_increment <= 0
        || quantity_increment <= 0
        || money_increment <= 0
    {
        return Err(ContractError::new("unsupported_precision_contract"));
    }

    let source_scale = price_scale
        .checked_add(quantity_scale)
        .ok_or_else(|| ContractError::new("unsupported_precision_contract"))?;
    let product = (price_increment as i128)
        .checked_mul(quantity_increment as i128)
        .ok_or_else(|| ContractError::new("unsupported_precision_contract"))?;
    if source_scale > money_scale {
        let denominator = power10(source_scale - money_scale)?;
        if product % denominator != 0 {
            return Err(ContractError::new("unsupported_precision_contract"));
        }
    }
    Ok(())
}

pub fn validate_cost_contract(
    notional_bps: i64,
    slippage_bps: i64,
    fixed_fee_atoms: i64,
) -> Result<(), ContractError> {
    if !(0..BPS_LIMIT).contains(&notional_bps)
        || !(0..BPS_LIMIT).contains(&slippage_bps)
        || fixed_fee_atoms < 0
    {
        return Err(ContractError::new("unsupported_cost_contract"));
    }
    Ok(())
}

pub fn canonical_request_hash(request: &Value) -> Result<String, ContractError> {
    let bytes = serde_jcs::to_vec(request)
        .map_err(|_| ContractError::new("unsupported_request_canonicalization"))?;
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    Ok(hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

/// A pinned date is an inclusive daily session label, never an acquisition instant.
pub(crate) fn stock_basis_date(
    stock: &Map<String, Value>,
) -> Result<Option<chrono::NaiveDate>, ContractError> {
    match (stock.get("basis_asof_policy").and_then(Value::as_str), stock.get("basis_asof_date")) {
        (Some("retrieval_time"), None) => Ok(None),
        (Some("historical_cutoff"), Some(Value::String(raw))) => {
            chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d")
                .ok()
                .filter(|date| raw.len() == 10 && date.to_string() == *raw)
                .map(Some)
                .ok_or(ContractError::new("invalid_basis_asof_date_expected_YYYY-MM-DD"))
        }
        (Some("historical_cutoff"), _) => Err(ContractError::new("historical_cutoff_requires_basis_asof_date")),
        (Some("retrieval_time"), _) => Err(ContractError::new("retrieval_time_forbids_basis_asof_date")),
        _ => Err(ContractError::new("invalid_basis_asof_policy")),
    }
}

fn validate_capability(value: &Value) -> Result<(), ContractError> {
    let object = value
        .as_object()
        .ok_or_else(|| ContractError::new("capability_shape"))?;
    let schema_version = string_field(object, "schema_version")?;
    if schema_version == "cash_quantity_execution.v2"
        || schema_version == "cash_quantity_execution.v3"
        || schema_version == "cash_quantity_execution.v4"
        || schema_version == "cash_quantity_execution.v5"
    {
        reject_unknown_keys(
            object,
            &[
                "schema_version",
                "model",
                "account_scope",
                "position_scope",
                "settlement_scope",
                "base_currency",
                "order_type",
                "time_in_force",
                "price_basis",
                "price_scale",
                "quantity_scale",
                "money_scale",
                "price_increment",
                "quantity_increment",
                "money_increment",
                "rounding",
                "sizing_rounding",
                "fee_model",
                "slippage_model",
                "settlement_currency_source",
                "raw_price_source",
                "capacity_policy",
                "execution_timing",
                "stock_price_basis_policy",
                "corporate_actions",
                "instrument_policies",
                "stock_margin_policy",
            ],
        )?;
        let timing = object_field(object, "execution_timing")?;
        reject_unknown_keys(timing, &["mode", "reference_policy", "rebalance_ordering"])?;
        if timing.contains_key("reference_policy") || timing.contains_key("rebalance_ordering") {
            if !matches!(schema_version,"cash_quantity_execution.v4"|"cash_quantity_execution.v5") { return Err(ContractError::new("portfolio_timing_requires_v4")); }
            let reference = string_field(timing, "reference_policy")?;
            if !matches!(reference, "previous_completed_close" | "decision_completed_close") {
                return Err(ContractError::new("cash_target_reference_policy_unsupported"));
            }
            expect_string(timing, "rebalance_ordering", Some(if schema_version=="cash_quantity_execution.v5" {"reduce_then_short_then_long"}else{"sell_then_canonical_buy"}))?;
        }
        let expected_mode = if schema_version == "cash_quantity_execution.v2" {
            "strict_next_execution_open_quote"
        } else if matches!(schema_version,"cash_quantity_execution.v4"|"cash_quantity_execution.v5") {
            "scheduled_bar_proxy"
        } else {
            "next_bar_open_proxy"
        };
        expect_string(timing, "mode", Some(expected_mode))?;
    } else {
        reject_unknown_keys(
            object,
            &[
                "schema_version",
                "model",
                "account_scope",
                "position_scope",
                "settlement_scope",
                "base_currency",
                "order_type",
                "time_in_force",
                "price_basis",
                "price_scale",
                "quantity_scale",
                "money_scale",
                "price_increment",
                "quantity_increment",
                "money_increment",
                "rounding",
                "sizing_rounding",
                "fee_model",
                "slippage_model",
                "settlement_currency_source",
                "raw_price_source",
                "capacity_policy",
            ],
        )?;
    }

    if object.keys().any(|key| {
        matches!(
            key.as_str(),
            "content_hash" | "bundle_hash" | "sealed_bundle_hash"
        )
    }) {
        return Err(ContractError::new("capability_final_bundle_hash"));
    }

    corporate_actions_enabled(value)?;
    if let Some(policies) = object.get("instrument_policies") {
        if !matches!(schema_version,"cash_quantity_execution.v4"|"cash_quantity_execution.v5") { return Err(ContractError::new("instrument_policies_requires_v4")); }
        for (symbol, policy) in policies.as_object().ok_or_else(|| ContractError::new("instrument_policies_shape"))? {
            if symbol.is_empty() { return Err(ContractError::new("instrument_policy_symbol")); }
            let policy = policy.as_object().ok_or_else(|| ContractError::new("instrument_policy_shape"))?;
            reject_unknown_keys(policy, &["stock_price_basis_policy", "corporate_actions"])?;
            let mut effective = object.clone();
            effective.remove("instrument_policies");
            for (key, value) in policy { effective.insert(key.clone(), value.clone()); }
            validate_capability(&Value::Object(effective))?;
        }
    }
    if let Some(stock) = object.get("stock_price_basis_policy") {
        if !matches!(schema_version, "cash_quantity_execution.v3" | "cash_quantity_execution.v4" | "cash_quantity_execution.v5") { return Err(ContractError::new("stock_policy_requires_cash_v3")); }
        let stock = stock.as_object().ok_or_else(|| ContractError::new("stock_price_basis_policy"))?;
        let authoring=stock.get("schema_version").and_then(Value::as_str) .is_some_and(|version| matches!(version,"stock_price_basis_authoring.v1"|"stock_price_basis_authoring.v2"));
        if authoring {
            reject_unknown_keys(stock,&["schema_version","provider_quote_basis","decision_basis","execution_transform","basis_asof_policy","basis_asof_date","source_unit_policy","derived_price_normalization"])?;
            stock_basis_date(stock)?;
            let restore=stock.get("execution_transform").and_then(Value::as_str)==Some("restore_historical_share_units");
            if restore {
                expect_string(stock,"schema_version",Some("stock_price_basis_authoring.v2"))?;
                expect_string(stock,"source_unit_policy",Some("split_adjusted_prices_dividends_volume_to_asof.v1"))?;
                expect_string(stock,"derived_price_normalization",Some("simulation_price_grid_half_up.v1"))?;
            } else if stock.contains_key("source_unit_policy") || stock.contains_key("derived_price_normalization") {
                return Err(ContractError::new("stock_restoration_fields_require_opt_in"));
            }
            let quote=stock.get("provider_quote_basis").and_then(Value::as_str);
            let decision=stock.get("decision_basis").and_then(Value::as_str);
            let transform=stock.get("execution_transform").and_then(Value::as_str);
            if !matches!(decision,Some("raw"|"provider_split_dividend_adjusted")) || !matches!((quote,transform),(Some("raw_tradable"),Some("identity"))|(Some("provider_split_adjusted"),Some("identity_if_no_splits"))|(Some("provider_split_adjusted"),Some("restore_historical_share_units"))) {return Err(ContractError::new("stock_authoring_combination"));}
        } else {
        reject_unknown_keys(stock, &["schema_version","provider_quote_basis","decision_basis","execution_transform","basis_asof","source_cache_units","basis_tail","source_unit_policy","derived_price_normalization"])?;
        let v2=stock.get("schema_version").and_then(Value::as_str).is_some_and(|version|matches!(version,"stock_price_basis_policy.v2"|"stock_price_basis_policy.v3"));
        if v2 {
            let quote=stock.get("provider_quote_basis").and_then(Value::as_str);
            let decision=stock.get("decision_basis").and_then(Value::as_str);
            let transform=stock.get("execution_transform").and_then(Value::as_str);
            if !matches!(decision,Some("raw"|"provider_split_dividend_adjusted")) || !matches!((quote,transform),(Some("raw_tradable"),Some("identity"))|(Some("provider_split_adjusted"),Some("identity_if_no_splits"))|(Some("provider_split_adjusted"),Some("restore_historical_share_units"))) {return Err(ContractError::new("stock_price_basis_combination"));}
        } else {
            for (key,value) in [("schema_version","stock_basis_action_evidence.v1"),("provider_quote_basis","provider_split_adjusted"),("decision_basis","provider_split_dividend_adjusted"),("execution_transform","identity_if_no_splits")] {expect_string(stock,key,Some(value))?;}
        }
        if stock.get("execution_transform").and_then(Value::as_str)==Some("restore_historical_share_units") {
            crate::market_data_kernel::stock_share_units::validate_policy(&Value::Object(stock.clone())).map_err(|_|ContractError::new("stock_restoration_policy"))?;
        }
        nonempty_string(stock,"basis_asof")?;
        if !stock.get("source_cache_units").is_some_and(Value::is_array) || !stock.get("basis_tail").is_some_and(Value::is_object) {
            return Err(ContractError::new("stock_source_evidence_identity"));
        }
        }
    }
    let expected_schema_version = match schema_version {
        "cash_quantity_execution.v2" => "cash_quantity_execution.v2",
        "cash_quantity_execution.v3" => "cash_quantity_execution.v3",
        "cash_quantity_execution.v4" => "cash_quantity_execution.v4",
        "cash_quantity_execution.v5" => "cash_quantity_execution.v5",
        _ => "cash_quantity_execution.v1",
    };
    expect_string(object, "schema_version", Some(expected_schema_version))?;
    let margin=schema_version=="cash_quantity_execution.v5";
    if margin {crate::stock_margin::StockMarginPolicy::parse(object.get("stock_margin_policy").ok_or_else(||ContractError::new("stock_margin_policy_missing"))?).map_err(|_|ContractError::new("stock_margin_policy_invalid"))?;}
    else if object.contains_key("stock_margin_policy") {return Err(ContractError::new("stock_margin_policy_requires_v5"));}
    expect_string(object, "model", Some(if margin {"stock_margin_quantity"}else{"cash_spot_quantity"}))?;
    expect_string(object, "account_scope", Some(if margin {"margin"}else{"cash"}))?;
    expect_string(object, "position_scope", Some(if margin {"signed_netting"}else{"long_only_netting"}))?;
    expect_string(object, "settlement_scope", Some("single_currency"))?;
    nonempty_string(object, "base_currency")?;
    expect_string(object, "order_type", Some("market"))?;
    expect_string(object, "time_in_force", Some("ioc"))?;
    expect_string(object, "price_basis", Some("raw_tradable"))?;

    let price_scale = u32_field(object, "price_scale")?;
    let quantity_scale = u32_field(object, "quantity_scale")?;
    let money_scale = u32_field(object, "money_scale")?;
    let price_increment = i64_field(object, "price_increment")?;
    let quantity_increment = i64_field(object, "quantity_increment")?;
    let money_increment = i64_field(object, "money_increment")?;
    validate_scale_contract(
        price_scale,
        quantity_scale,
        money_scale,
        price_increment,
        quantity_increment,
        money_increment,
    )?;
    expect_string(object, "rounding", Some("round_half_even"))?;
    expect_string(
        object,
        "sizing_rounding",
        Some("floor_to_quantity_increment"),
    )?;

    let fee_model = object_field(object, "fee_model")?;
    reject_unknown_keys(
        fee_model,
        &["kind", "fixed_fee_atoms", "notional_bps", "fee_currency"],
    )?;
    expect_string(fee_model, "kind", Some("fixed_plus_notional_bps"))?;
    let fixed_fee = string_field(fee_model, "fixed_fee_atoms")?;
    if !is_canonical_nonnegative_integer(fixed_fee) {
        return Err(ContractError::new("unsupported_cost_contract"));
    }
    let fixed_fee_atoms = fixed_fee
        .parse::<i64>()
        .map_err(|_| ContractError::new("unsupported_cost_contract"))?;
    let notional_bps = i64_field(fee_model, "notional_bps")?;
    nonempty_string(fee_model, "fee_currency")?;

    let slippage_model = object_field(object, "slippage_model")?;
    reject_unknown_keys(slippage_model, &["kind", "bps"])?;
    expect_string(slippage_model, "kind", Some("basis_points"))?;
    let slippage_bps = i64_field(slippage_model, "bps")?;
    validate_cost_contract(notional_bps, slippage_bps, fixed_fee_atoms)?;

    let settlement = object_field(object, "settlement_currency_source")?;
    reject_unknown_keys(
        settlement,
        &[
            "provider",
            "connector",
            "canonical_source_id",
            "instrument",
            "currency_field",
            "source_identity",
        ],
    )?;
    nonempty_string(settlement, "provider")?;
    nonempty_string(settlement, "connector")?;
    nonempty_string(settlement, "canonical_source_id")?;
    nonempty_string(settlement, "source_identity")?;

    let raw_price = object_field(object, "raw_price_source")?;
    reject_unknown_keys(
        raw_price,
        &[
            "basis",
            "instrument_price_field",
            "execution_price_field",
            "provider",
            "connector",
            "canonical_source_id",
            "source_identity",
            "corporate_action_policy",
        ],
    )?;
    nonempty_string(raw_price, "provider")?;
    nonempty_string(raw_price, "connector")?;
    nonempty_string(raw_price, "canonical_source_id")?;
    nonempty_string(raw_price, "source_identity")?;

    let capacity = object_field(object, "capacity_policy")?;
    reject_unknown_keys(
        capacity,
        &[
            "kind",
            "quantity_field",
            "completed_at_field",
            "source_id_field",
            "identity_field",
            "max_fills_per_order",
        ],
    )?;
    expect_string(capacity, "kind", Some("prior_completed_bar"))?;
    nonempty_string(capacity, "quantity_field")?;
    nonempty_string(capacity, "completed_at_field")?;
    nonempty_string(capacity, "source_id_field")?;
    nonempty_string(capacity, "identity_field")?;
    if u32_field(capacity, "max_fills_per_order")? == 0 {
        return Err(ContractError::new("unsupported_capacity_contract"));
    }
    Ok(())
}

fn reject_unknown_keys(object: &Map<String, Value>, allowed: &[&str]) -> Result<(), ContractError> {
    if object
        .keys()
        .any(|key| !allowed.iter().any(|allowed_key| key == allowed_key))
    {
        return Err(ContractError::new("capability_field"));
    }
    Ok(())
}

fn power10(scale: u32) -> Result<i128, ContractError> {
    let mut value = 1_i128;
    for _ in 0..scale {
        value = value
            .checked_mul(10)
            .ok_or_else(|| ContractError::new("unsupported_precision_contract"))?;
    }
    Ok(value)
}

fn is_canonical_nonnegative_integer(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| byte.is_ascii_digit())
        && (value == "0" || !value.starts_with('0'))
}

fn string_field<'a>(
    object: &'a Map<String, Value>,
    key: &'static str,
) -> Result<&'a str, ContractError> {
    match object.get(key) {
        Some(Value::String(value)) if !value.is_empty() => Ok(value),
        _ => Err(ContractError::new("capability_field")),
    }
}

fn nonempty_string(object: &Map<String, Value>, key: &'static str) -> Result<(), ContractError> {
    string_field(object, key).map(|_| ())
}

fn expect_string(
    object: &Map<String, Value>,
    key: &'static str,
    expected: Option<&'static str>,
) -> Result<(), ContractError> {
    let value = string_field(object, key)?;
    if expected.is_some_and(|expected| value != expected) {
        return Err(ContractError::new("capability_field"));
    }
    Ok(())
}

fn object_field<'a>(
    object: &'a Map<String, Value>,
    key: &'static str,
) -> Result<&'a Map<String, Value>, ContractError> {
    object
        .get(key)
        .and_then(Value::as_object)
        .ok_or_else(|| ContractError::new("capability_field"))
}

fn i64_field(object: &Map<String, Value>, key: &'static str) -> Result<i64, ContractError> {
    object
        .get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| ContractError::new("capability_field"))
}

fn u32_field(object: &Map<String, Value>, key: &'static str) -> Result<u32, ContractError> {
    object
        .get(key)
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| ContractError::new("capability_field"))
}

/// Explicit historical reconstruction policies; no broker availability claim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DividendMode {
    NotModeled,
    SourceRequired,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitMode {
    VerifiedNone,
    SourceRequired,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CorporateActionPolicy {
    pub dividends: DividendMode,
    pub splits: SplitMode,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DividendSettlementPolicy {
    ReceivableOnly,
    SimulatedAfterExDate(u32),
}
pub fn parse_dividend_settlement_policy(
    value: &Value,
) -> Result<DividendSettlementPolicy, ContractError> {
    let object = value
        .as_object()
        .ok_or(ContractError::new("dividend_settlement_policy"))?;
    if object.get("schema_version").and_then(Value::as_str) == Some("dividend_settlement_policy.v2")
    {
        match object.get("kind").and_then(Value::as_str) {
            Some("receivable_only") => {
                reject_unknown_keys(object, &["schema_version", "kind"])?;
                Ok(DividendSettlementPolicy::ReceivableOnly)
            }
            Some("simulated_after_ex_date") => {
                reject_unknown_keys(object, &["schema_version", "kind", "delay_calendar_days"])?;
                let days = object
                    .get("delay_calendar_days")
                    .and_then(Value::as_u64)
                    .filter(|n| (1..=3660).contains(n))
                    .ok_or(ContractError::new("dividend_settlement_delay"))?;
                Ok(DividendSettlementPolicy::SimulatedAfterExDate(days as u32))
            }
            _ => Err(ContractError::new("dividend_settlement_kind")),
        }
    } else {
        reject_unknown_keys(
            object,
            &[
                "schema_version",
                "kind",
                "delay_calendar_days",
                "session_rule",
                "settlement_source",
            ],
        )?;
        for (key, expected) in [
            ("schema_version", "simulated_dividend_settlement.v1"),
            ("kind", "ex_date_calendar_delay"),
            (
                "session_rule",
                "first_available_session_open_on_or_after_due",
            ),
            (
                "settlement_source",
                "simulation_policy_not_provider_payment",
            ),
        ] {
            expect_string(object, key, Some(expected))?;
        }
        let days = object
            .get("delay_calendar_days")
            .and_then(Value::as_u64)
            .filter(|n| (1..=3660).contains(n))
            .ok_or(ContractError::new("dividend_settlement_delay"))?;
        Ok(DividendSettlementPolicy::SimulatedAfterExDate(days as u32))
    }
}
pub fn validate_dividend_settlement_policy(value: &Value) -> Result<u32, ContractError> {
    match parse_dividend_settlement_policy(value)? {
        DividendSettlementPolicy::SimulatedAfterExDate(days) => Ok(days),
        DividendSettlementPolicy::ReceivableOnly => {
            Err(ContractError::new("receivable_only_has_no_settlement"))
        }
    }
}
pub fn parse_corporate_action_policy(
    capability: &Value,
) -> Result<CorporateActionPolicy, ContractError> {
    let Some(value) = capability.get("corporate_actions") else {
        return Ok(CorporateActionPolicy {
            dividends: DividendMode::NotModeled,
            splits: SplitMode::VerifiedNone,
        });
    };
    let actions = value
        .as_object()
        .ok_or(ContractError::new("corporate_actions"))?;
    if matches!(actions.get("schema_version").and_then(Value::as_str),Some("corporate_action_policy.v2"|"corporate_action_policy.v3")) {
        reject_unknown_keys(
            actions,
            &[
                "schema_version",
                "event_clock_policy",
                "dividends",
                "splits",
            ],
        )?;
        expect_string(actions, "event_clock_policy", Some("ex_date_open_assumed"))?;
        let dividends = actions
            .get("dividends")
            .and_then(Value::as_object)
            .ok_or(ContractError::new("dividends_policy"))?;
        let mode = match dividends.get("mode").and_then(Value::as_str) {
            Some("not_modeled") => {
                reject_unknown_keys(dividends, &["mode"])?;
                DividendMode::NotModeled
            }
            Some("source_required") => {
                reject_unknown_keys(dividends, &["mode", "source"])?;
                expect_string(dividends, "source", Some("same_provider"))?;
                DividendMode::SourceRequired
            }
            _ => return Err(ContractError::new("dividends_mode")),
        };
        let splits = actions
            .get("splits")
            .and_then(Value::as_object)
            .ok_or(ContractError::new("splits_policy"))?;
        let v3=actions.get("schema_version").and_then(Value::as_str)==Some("corporate_action_policy.v3");
        reject_unknown_keys(splits, if v3 {&["mode","source","fractional_share_policy"]} else {&["mode","source"]})?;
        if v3 {
            expect_string(splits,"mode",Some("source_required"))?;
            expect_string(splits,"fractional_share_policy",Some("simulated_cash_in_lieu_at_effective_open"))?;
        }
        expect_string(splits, "source", Some("same_provider"))?;
        let split_mode = match splits.get("mode").and_then(Value::as_str) {
            Some("verified_none") => SplitMode::VerifiedNone,
            Some("source_required") => SplitMode::SourceRequired,
            _ => return Err(ContractError::new("splits_mode")),
        };
        Ok(CorporateActionPolicy {
            dividends: mode,
            splits: split_mode,
        })
    } else {
        match actions.get("mode").and_then(Value::as_str) {
            Some("disabled") => {
                reject_unknown_keys(actions, &["mode"])?;
                Ok(CorporateActionPolicy {
                    dividends: DividendMode::NotModeled,
                    splits: SplitMode::VerifiedNone,
                })
            }
            Some("source_required") => {
                reject_unknown_keys(actions, &["mode", "source"])?;
                expect_string(actions, "source", Some("same_provider"))?;
                Ok(CorporateActionPolicy {
                    dividends: DividendMode::SourceRequired,
                    splits: SplitMode::VerifiedNone,
                })
            }
            _ => Err(ContractError::new("corporate_actions_mode")),
        }
    }
}
pub fn corporate_actions_enabled(capability: &Value) -> Result<bool, ContractError> {
    let common = parse_corporate_action_policy(capability)?.dividends == DividendMode::SourceRequired;
    if let Some(policies) = capability.get("instrument_policies").and_then(Value::as_object) {
        for policy in policies.values() {
            if let Some(actions) = policy.get("corporate_actions") {
                if parse_corporate_action_policy(&serde_json::json!({"corporate_actions": actions}))?.dividends == DividendMode::SourceRequired { return Ok(true); }
            }
        }
    }
    Ok(common)
}

pub(crate) fn reinvestment_enabled(policy: Option<&serde_json::Value>) -> Result<bool,String> {
    let Some(policy) = policy else { return Ok(false); };
    let fields=policy.as_object().ok_or("dividend_reinvestment_policy must be object")?;
    if fields.len()!=2 || policy["schema_version"]!="dividend_reinvestment_policy.v1" || !matches!(policy["mode"].as_str(),Some("none"|"simulated_same_asset")) { return Err("invalid dividend_reinvestment_policy.v1".into()); }
    Ok(policy["mode"]=="simulated_same_asset")
}

#[cfg(test)]
mod dividend_pipeline_contract_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn dividend_pipeline_closed_policies() {
        let mut value = json!({"corporate_actions":{"schema_version":"corporate_action_policy.v2","event_clock_policy":"ex_date_open_assumed","dividends":{"mode":"not_modeled"},"splits":{"mode":"source_required","source":"same_provider"}}});
        assert_eq!(
            parse_corporate_action_policy(&value).unwrap().splits,
            SplitMode::SourceRequired
        );
        assert!(!corporate_actions_enabled(&value).unwrap());
        value["corporate_actions"]["dividends"] =
            json!({"mode":"source_required","source":"same_provider"});
        assert!(corporate_actions_enabled(&value).unwrap());
        assert_eq!(
            parse_dividend_settlement_policy(
                &json!({"schema_version":"dividend_settlement_policy.v2","kind":"receivable_only"})
            )
            .unwrap(),
            DividendSettlementPolicy::ReceivableOnly
        );
        assert!(parse_dividend_settlement_policy(&json!({"schema_version":"dividend_settlement_policy.v2","kind":"simulated_after_ex_date","delay_calendar_days":0})).is_err());
    }
}
