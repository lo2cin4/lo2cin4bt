//! Exact classifier for the one executable runtime route per EngineRequest.

use crate::{EngineRequestV2, OperationId};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RuntimeRoute {
    PositionDecisionSameSession,
    PositionDecisionNextOpen,
    ResetTimer,
    CalendarSameSession,
    CalendarOverlay,
    SingleAssetSignal,
    FixedAllocation,
    ExpiringFutures,
    MultivenuePerpetual,
    DailyRank,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RuntimeRouteError {
    Ambiguous(String),
    Unsupported(String),
}

pub(crate) fn classify_runtime_route(
    request: &EngineRequestV2,
) -> Result<RuntimeRoute, RuntimeRouteError> {
    let route = if crate::perpetual_portfolio::requested(request) {
        RuntimeRoute::MultivenuePerpetual
    } else if crate::expiring_futures::requested(request) {
        RuntimeRoute::ExpiringFutures
    } else { classify_shape(request)? };
    if let Some(capability) = &request.simulation.cash_quantity_capability {
        match capability["schema_version"].as_str() {
            Some("cash_quantity_execution.v4" | "cash_quantity_execution.v5") => (),
            Some("cash_quantity_execution.v3") if matches!(route, RuntimeRoute::SingleAssetSignal | RuntimeRoute::PositionDecisionNextOpen) => (),
            _ => return Err(RuntimeRouteError::Unsupported("cash_quantity_runtime_adapter_unavailable".into())),
        }
    }
    Ok(route)
}

fn classify_shape(request: &EngineRequestV2) -> Result<RuntimeRoute, RuntimeRouteError> {
    let mut specialized = Vec::new();
    if is_position_decision_same_session_request(request) {
        specialized.push(RuntimeRoute::PositionDecisionSameSession);
    }
    if is_position_decision_next_open_request(request) {
        specialized.push(RuntimeRoute::PositionDecisionNextOpen);
    }
    if is_reset_timer_request(request) {
        specialized.push(RuntimeRoute::ResetTimer);
    }
    if is_calendar_same_session_request(request) {
        specialized.push(RuntimeRoute::CalendarSameSession);
    }
    if is_calendar_overlay_request(request) {
        specialized.push(RuntimeRoute::CalendarOverlay);
    }
    if is_single_asset_signal_request(request) {
        specialized.push(RuntimeRoute::SingleAssetSignal);
    }
    if specialized.len() > 1 {
        return Err(RuntimeRouteError::Ambiguous(format!(
            "EngineRequest matches multiple runtime routes: {specialized:?}"
        )));
    }
    if let Some(route) = specialized.first() {
        return Ok(*route);
    }
    if is_daily_rank_request(request) {
        return Ok(RuntimeRoute::DailyRank);
    }

    let method = request
        .strategy
        .decision_plan
        .allocation
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    match method {
        "fixed_weights" => Ok(RuntimeRoute::FixedAllocation),
        _ => Err(RuntimeRouteError::Unsupported(format!(
            "EngineRequest does not match one executable runtime route: allocation.method={method}"
        ))),
    }
}

pub(crate) fn is_single_asset_signal_request(request: &EngineRequestV2) -> bool {
    let decision = &request.strategy.decision_plan;
    decision.allocation.get("method").and_then(Value::as_str) == Some("position_state")
        && decision.signals.get("position_decision").is_none()
        && !is_reset_timer_request(request)
        && !is_calendar_same_session_request(request)
        && decision.signals.get("entry").is_some_and(Value::is_object)
        && decision.signals.get("exit").is_some_and(Value::is_object)
}

fn is_position_decision_same_session_request(request: &EngineRequestV2) -> bool {
    has_position_decision_signal(request)
        && position_decision_actions(request).is_some_and(|actions| {
            (actions.len() == 1 || actions.len() == 2)
                && actions[0].get("action").and_then(Value::as_str)
                    == Some("apply_position_decision")
                && actions[0].get("offset_bars").and_then(Value::as_u64) == Some(0)
                && actions[0].get("price").and_then(Value::as_str) == Some("open")
                && (actions.len() == 1 || (actions[1].get("action").and_then(Value::as_str) == Some("flatten")
                && actions[1].get("offset_bars").and_then(Value::as_u64) == Some(0)
                && actions[1].get("price").and_then(Value::as_str) == Some("close")))
        })
}

fn is_position_decision_next_open_request(request: &EngineRequestV2) -> bool {
    has_position_decision_signal(request)
        && position_decision_actions(request).is_some_and(|actions| {
            actions.len() == 1
                && actions[0].get("action").and_then(Value::as_str)
                    == Some("apply_position_decision")
                && actions[0].get("offset_bars").and_then(Value::as_u64) == Some(1)
                && actions[0].get("price").and_then(Value::as_str) == Some("open")
        })
}

fn has_position_decision_signal(request: &EngineRequestV2) -> bool {
    request
        .strategy
        .decision_plan
        .signals
        .get("position_decision")
        .is_some_and(Value::is_object)
}

fn position_decision_actions(request: &EngineRequestV2) -> Option<&Vec<Value>> {
    request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
}

fn is_calendar_same_session_request(request: &EngineRequestV2) -> bool {
    !is_reset_timer_request(request)
        && !is_position_decision_same_session_request(request)
        && request
            .strategy
            .decision_plan
            .required_operations
            .contains(&OperationId::SessionSameSessionClose)
}

fn is_calendar_overlay_request(request: &EngineRequestV2) -> bool {
    let decision = &request.strategy.decision_plan;
    let allocation_method = decision.allocation.get("method").and_then(Value::as_str);
    if matches!(allocation_method,Some("inverse_volatility"|"periodic_weights"|"fixed_expiry_breakout")) {
        return request.simulation.account.balance_mode == crate::engine_request::BalanceMode::PortfolioWeightsV1;
    }
    if decision.rebalance.get("event_window").is_some() {
        return allocation_method == Some("calendar_event_overlay")
            && request.simulation.cash_quantity_capability.as_ref().is_none_or(|c| c["schema_version"]=="cash_quantity_execution.v4");
    }
    if allocation_method == Some("event_tranches") {
        return request.simulation.execution.is_some();
    }
    let is_overlay_allocation = matches!(
        allocation_method,
        Some("calendar_event_overlay" | "fixed_weights")
    );
    let has_calendar_entry = decision.signals.get("entry").is_some_and(|entry| {
        entry
            .get("op")
            .and_then(Value::as_str)
            .is_some_and(|op| op.starts_with("calendar."))
    });
    let has_complete_event_weight_schedule = request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
        .is_some_and(|actions| {
            let explicit_dates = request.simulation.cash_quantity_capability.as_ref()
                .is_some_and(|capability| capability["schema_version"] == "cash_quantity_execution.v4")
                && decision.signals["entry"]["op"] == "calendar.event_date"
                && decision.signals["exit"]["op"] == "calendar.event_date";
            if explicit_dates {
                return actions.len() == 2 && ["entry", "exit"].iter().all(|signal| {
                    actions.iter().any(|action| action["signal"].as_str() == Some(*signal)
                        && matches!(action["price"].as_str(), Some("open" | "close"))
                        && action["offset_bars"].as_u64() == Some(0)
                        && action["action"] == "set_target_weights"
                        && action["weights"].is_object())
                });
            }
            let has_open = actions.iter().any(|action| {
                action.get("signal").and_then(Value::as_str) == Some("entry")
                    && action.get("price").and_then(Value::as_str) == Some("open")
                    && action.get("weights").is_some()
            });
            let has_close = actions.iter().any(|action| {
                action.get("signal").and_then(Value::as_str)
                    == Some("entry")
                    && action.get("price").and_then(Value::as_str) == Some("close")
                    && (action.get("weights").is_some()
                        || action.get("action").and_then(Value::as_str) == Some("flatten"))
            });
            has_open && has_close
        });
    !is_reset_timer_request(request)
        && is_overlay_allocation
        && has_calendar_entry
        && has_complete_event_weight_schedule
}

fn is_reset_timer_request(request: &EngineRequestV2) -> bool {
    request
        .simulation
        .fill_model
        .get("position_policy")
        .and_then(|value| value.get("on_entry_signal_while_holding"))
        .and_then(Value::as_str)
        == Some("reset_timer")
}

fn is_daily_rank_request(request: &EngineRequestV2) -> bool {
    matches!(
        request
            .strategy
            .decision_plan
            .allocation
            .get("method")
            .and_then(Value::as_str),
        Some(method) if matches!(method, "equal_weight" | "equal_weight_long_short") || crate::cross_sectional::new_method(method)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const PROFILE_FIXTURES: &str = include_str!(
        "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
    );

    #[test]
    fn route_error_variants_remain_distinct() {
        assert_ne!(
            RuntimeRouteError::Ambiguous("x".to_string()),
            RuntimeRouteError::Unsupported("x".to_string())
        );
    }

    #[test]
    fn reset_timer_and_calendar_overlay_have_distinct_allocation_contracts() {
        let fixture: Value = serde_json::from_str(PROFILE_FIXTURES).unwrap();
        let pair_spread: EngineRequestV2 =
            serde_json::from_value(fixture["requests"][4].clone()).unwrap();
        assert_eq!(
            classify_runtime_route(&pair_spread).unwrap(),
            RuntimeRoute::CalendarOverlay
        );

        let overlay: EngineRequestV2 =
            serde_json::from_value(fixture["requests"][5].clone()).unwrap();
        assert_eq!(
            classify_runtime_route(&overlay).unwrap(),
            RuntimeRoute::CalendarOverlay
        );

        let mut reset_value = fixture["requests"][3].clone();
        reset_value["strategy"]["decision_plan"]["allocation"]["method"] =
            Value::String("fixed_weights".to_string());
        reset_value["simulation"]["fill_model"]["position_policy"] = serde_json::json!({
            "on_entry_signal_while_holding": "reset_timer"
        });
        let reset: EngineRequestV2 = serde_json::from_value(reset_value).unwrap();
        assert_eq!(
            classify_runtime_route(&reset).unwrap(),
            RuntimeRoute::ResetTimer
        );
    }

    #[test]
    fn signed_position_decision_next_open_has_a_shared_route() {
        let fixture: Value = serde_json::from_str(PROFILE_FIXTURES).unwrap();
        let mut value = fixture["requests"][0].clone();
        value["strategy"]["decision_plan"]["signals"] = serde_json::json!({
            "position_decision": {
                "kind": "long_short_flat",
                "field": "price_minus_sma",
                "positive": "long",
                "negative": "short",
                "zero": "flat",
                "missing": "no_action"
            }
        });
        value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([
            {"name": "price_minus_sma", "op": "math.subtract", "source": "close", "right_source": "sma"}
        ]);
        value["strategy"]["decision_plan"]["allocation"] = serde_json::json!({
            "method": "position_state",
            "long_weight": 1.0,
            "short_weight": -1.0,
            "flat_weight": 0.0,
            "target_weight": 1.0
        });
        value["simulation"]["fill_model"]["actions"] = serde_json::json!([
            {
                "signal": "position_decision",
                "offset_bars": 1,
                "price": "open",
                "action": "apply_position_decision"
            }
        ]);
        let request: EngineRequestV2 = serde_json::from_value(value).unwrap();

        assert_eq!(
            classify_runtime_route(&request).unwrap(),
            RuntimeRoute::PositionDecisionNextOpen
        );
    }
}
