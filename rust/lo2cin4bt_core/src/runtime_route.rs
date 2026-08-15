//! Exact classifier for the one executable runtime route per EngineRequest.

use crate::{EngineRequestV2, OperationId, TimelineActionId};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RuntimeRoute {
    PositionDecisionSameSession,
    ResetTimer,
    CalendarSameSession,
    CalendarOverlay,
    SingleAssetSignal,
    FixedAllocation,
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
    let mut specialized = Vec::new();
    if is_position_decision_same_session_request(request) {
        specialized.push(RuntimeRoute::PositionDecisionSameSession);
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
    request
        .strategy
        .decision_plan
        .required_actions
        .contains(&TimelineActionId::ApplyPositionDecision)
        && request
            .strategy
            .decision_plan
            .signals
            .get("position_decision")
            .is_some_and(Value::is_object)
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
            let has_open = actions.iter().any(|action| {
                action.get("signal").and_then(Value::as_str) == Some("entry")
                    && action.get("price").and_then(Value::as_str) == Some("open")
                    && action.get("weights").is_some()
            });
            let has_close = actions.iter().any(|action| {
                action.get("signal").and_then(Value::as_str) == Some("entry")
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
        Some("equal_weight" | "equal_weight_long_short")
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
}
