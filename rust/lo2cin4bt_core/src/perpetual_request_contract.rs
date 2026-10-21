//! Lossless canonical request binding for the existing perpetual model.
//! Public authoring/runtime/index admission remains a separate coupled gate.
use crate::config::ConfigError;
use crate::engine_request::{AccountType, BalanceMode, BookType, EngineRequestV2, PositionMode};
use crate::engine_runtime::EngineRuntimeError;
use crate::perpetual_execution_contract::{PerpetualExecutionSpec, SCHEMA};
use serde_json::{json, Value};

pub const REQUEST_SCHEMA: &str = "perpetual_execution_request.v1";
pub const REQUEST_SCHEMA_V2: &str = "perpetual_execution_request.v2";
const STRING_ATOMS: [&str; 6] = [
    "/account/initial_wallet",
    "/account/max_mark_age_ns",
    "/account/scales/money_increment",
    "/account/scales/price_increment",
    "/account/scales/quantity_increment",
    "/cost/fee/fixed_fee",
];

/// Canonical decimal strings never round through JavaScript numbers or f64.
pub fn decode(raw: &Value) -> Result<PerpetualExecutionSpec, EngineRuntimeError> {
    if !matches!(raw.get("schema_version").and_then(Value::as_str), Some(REQUEST_SCHEMA | REQUEST_SCHEMA_V2))
        || raw.get("capacity_policy").and_then(Value::as_str) != Some("known_completed_volume.v1")
        || raw.get("liquidation_policy").and_then(Value::as_str) != Some("reject_unsupported.v1")
    {
        return Err(invalid("version, capacity or liquidation policy"));
    }
    let mut value = raw.clone();
    for pointer in STRING_ATOMS {
        let text = value
            .pointer(pointer)
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("amount/duration must be a canonical integer string"))?;
        let atom: i64 = text
            .parse()
            .map_err(|_| invalid("integer string outside i64"))?;
        if atom.to_string() != text {
            return Err(invalid("noncanonical integer string"));
        }
        *value
            .pointer_mut(pointer)
            .ok_or_else(|| invalid("missing amount"))? = json!(atom);
    }
    let fields = value
        .as_object_mut()
        .ok_or_else(|| invalid("model must be an object"))?;
    fields.remove("capacity_policy");
    fields.remove("liquidation_policy");
    fields.insert("schema_version".into(), json!(if raw["schema_version"]==REQUEST_SCHEMA_V2 { crate::perpetual_execution_contract::SCHEMA_V2 } else { SCHEMA }));
    let spec: PerpetualExecutionSpec =
        serde_json::from_value(value).map_err(|error| invalid(&error.to_string()))?;
    if raw["schema_version"]==REQUEST_SCHEMA_V2 && spec.open_eligibility!=crate::engine_runtime::PerpetualOpenEligibility::ExactNextBar {return Err(invalid("v2 requires exact adjacent-bar timing"));}
    if !(0..=10000).contains(&spec.cost.fee.notional_bps) {
        return Err(invalid("public fee bps outside supported range"));
    }
    Ok(spec)
}

pub fn encode(spec: &PerpetualExecutionSpec) -> Result<Value, EngineRuntimeError> {
    let mut value = serde_json::to_value(spec).map_err(|error| invalid(&error.to_string()))?;
    value["schema_version"] = json!(if spec.schema_version==crate::perpetual_execution_contract::SCHEMA_V2 {REQUEST_SCHEMA_V2} else {REQUEST_SCHEMA});
    value["capacity_policy"] = json!("known_completed_volume.v1");
    value["liquidation_policy"] = json!("reject_unsupported.v1");
    for pointer in STRING_ATOMS {
        let atom = value
            .pointer(pointer)
            .and_then(Value::as_i64)
            .ok_or_else(|| invalid("amount"))?;
        *value
            .pointer_mut(pointer)
            .ok_or_else(|| invalid("amount"))? = json!(atom.to_string());
    }
    decode(&value)?;
    Ok(value)
}

/// The declared model comes only from the validated canonical request, not
/// a second caller-owned account/cost/timing configuration.
pub fn prepare(
    request: &EngineRequestV2,
    manifest: &crate::MarketDataBundleV3,
    root: &str,
) -> Result<crate::perpetual_execution_contract::PreparedPerpetualExecution, EngineRuntimeError> {
    prepare_with_control(request,manifest,root,None)
}
pub(crate) fn prepare_with_control(
    request:&EngineRequestV2,manifest:&crate::MarketDataBundleV3,root:&str,
    control:Option<crate::runtime_market_data_view::RuntimeReplayControl<'_>>,
)->Result<crate::perpetual_execution_contract::PreparedPerpetualExecution,EngineRuntimeError> {
    request
        .validate()
        .map_err(|error| invalid(&error.to_string()))?;
    let spec = decode(
        request
            .simulation
            .perpetual_execution_spec
            .as_ref()
            .ok_or_else(|| invalid("canonical model missing"))?,
    )?;
    crate::perpetual_execution_contract::prepare_sealed_perpetual_execution_with_control(
        request, manifest, root, &spec, control,
    )
}

pub(crate) fn validate_binding(request: &EngineRequestV2) -> Result<(), ConfigError> {
    let fail =
        |message: &str| ConfigError::InvalidEngineRequest(format!("perpetual_request: {message}"));
    let simulation = &request.simulation;
    if simulation.account.account_type != AccountType::UsdtPerpetual {
        return if simulation.perpetual_execution_spec.is_none() {
            Ok(())
        } else {
            Err(fail("model requires usdt_perpetual account"))
        };
    }
    let raw = simulation
        .perpetual_execution_spec
        .as_ref()
        .ok_or_else(|| fail("explicit model required"))?;
    let spec = decode(raw).map_err(|error| fail(&error.to_string()))?;
    spec.validate_request_context(request)
        .map_err(|error| fail(&error.to_string()))?;
    let wallet = spec.account.initial_wallet.to_string();
    if simulation.cash_quantity_capability.is_some()
        || simulation.instrument_terms.is_some()
        || simulation.account.balance_mode != BalanceMode::Cash
        || simulation.account.position_mode != PositionMode::Netting
        || simulation.venue.book_type != BookType::Bar
        || simulation.venue.settlement_days != 0
        || simulation.account.starting_balance_atoms.as_deref() != Some(wallet.as_str())
        || request
            .data_requirements
            .provider_config
            .get("market_type")
            .and_then(Value::as_str)
            != Some("usdt_perpetual")
    {
        return Err(fail(
            "account, exact wallet, venue or market identity differs",
        ));
    }
    let fill = simulation
        .fill_model
        .as_object()
        .ok_or_else(|| fail("fill model object required"))?;
    let v2 = raw["schema_version"] == REQUEST_SCHEMA_V2;
    let allowed = if v2 {vec!["execution_model", "timing", "time_in_force", "actions", "position_policy"]} else {vec!["execution_model", "timing", "time_in_force", "actions"]};
    if fill.keys().any(|key| !allowed.contains(&key.as_str()))
        || simulation
            .fill_model
            .get("execution_model")
            .and_then(Value::as_str)
            != Some(if v2 {"perpetual_ioc_bar_timeline.v2"} else {"perpetual_ioc_bar_open.v1"})
        || simulation.fill_model.get("timing").and_then(Value::as_str) != Some("timeline")
        || simulation
            .fill_model
            .get("time_in_force")
            .and_then(Value::as_str)
            != Some("ioc_market")
    {
        return Err(fail(
            "legacy fees, margin, price, liquidity or GTC must not be silently ignored",
        ));
    }
    let actions = simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| fail("explicit position decision action required"))?;
    if v2 {
        crate::engine_runtime::validate_perpetual_timeline_actions(request).map_err(|e| fail(&e.to_string()))?;
    } else if actions.len() != 1
        || actions[0].get("signal").and_then(Value::as_str) != Some("position_decision")
        || actions[0].get("action").and_then(Value::as_str) != Some("apply_position_decision")
        || actions[0].get("offset_bars").and_then(Value::as_u64) != Some(1)
        || actions[0].get("price").and_then(Value::as_str) != Some("open")
        || actions[0].as_object().is_none_or(|map| {
            map.keys()
                .any(|key| !["signal", "action", "offset_bars", "price"].contains(&key.as_str()))
        })
        || request
            .strategy
            .decision_plan
            .signals
            .get("position_decision")
            .is_none()
        || request
            .strategy
            .decision_plan
            .allocation
            .get("method")
            .and_then(Value::as_str)
            != Some("position_state")
    {
        return Err(fail("unsupported perpetual decision/execution declaration"));
    }
    let risk = simulation
        .risk
        .as_object()
        .ok_or_else(|| fail("explicit risk object required"))?;
    let gross = simulation
        .risk
        .get("max_gross_exposure")
        .and_then(Value::as_f64)
        .ok_or_else(|| fail("gross exposure bound missing"))?;
    // These comparisons validate declared ratios, never calculate account money.
    if risk.keys().any(|key| {
        ![
            "max_positions",
            "max_gross_exposure",
            "allow_short",
            "long_short",
        ]
        .contains(&key.as_str())
    }) || simulation.risk.get("max_positions").and_then(Value::as_u64) != Some(1)
        || !gross.is_finite()
        || gross <= 0.0
        || gross > simulation.account.leverage_limit
        || simulation.account.leverage_limit * spec.account.initial_margin_bps as f64 > 10000.0
    {
        return Err(fail("unsupported or inconsistent exposure/margin bound"));
    }
    for name in ["long_weight", "short_weight"] {
        if request
            .strategy
            .decision_plan
            .allocation
            .get(name)
            .and_then(Value::as_f64)
            .is_some_and(|weight| !weight.is_finite() || weight.abs() > gross)
        {
            return Err(fail("position target exceeds declared gross exposure"));
        }
    }
    Ok(())
}

fn invalid(message: &str) -> EngineRuntimeError {
    EngineRuntimeError::InvalidRequest(format!("perpetual_execution_request: {message}"))
}
