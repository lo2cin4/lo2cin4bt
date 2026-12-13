//! Semantic reproductions of the eight historical compile probes. The archive
//! records hashes, not mutated JSON. No private runs or market data are needed.
use lo2cin4bt_core::engine_service::{handle_engine_service_request, EngineServiceResponse};
use serde_json::{json, Value};

const DROP: &str = include_str!("../../../backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json");
const ROTATION: &str = include_str!("../../../backtester/contracts/strategy/examples/strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json");

fn compile(config: Value) -> EngineServiceResponse {
    handle_engine_service_request(
        serde_json::from_value(json!({
            "protocol_version":"engine_service.v1","request_id":"native-probe",
            "command":"compile_strategy_config",
            "payload":{"content":config.to_string(),"admission_intent":"new_run"}
        }))
        .unwrap(),
    )
}

fn accepted(config: Value, candidates: usize) {
    let response = compile(config);
    assert!(response.error.is_none(), "{:?}", response.error);
    let result = response.result.unwrap();
    assert_eq!(result["valid"], true);
    assert_eq!(result["candidate_count"], candidates);
    assert!(result["engine_request"].is_object());
}

fn rejected(config: Value, code: &str, reason: &str) {
    let error = compile(config).error.expect("unexpectedly admitted");
    assert_eq!(error.code, code, "{}", error.message);
    assert_eq!(error.message, reason);
    assert!(!error.retryable);
}

fn drop_matrix() -> Value {
    serde_json::from_str(DROP).unwrap()
}
fn rotation() -> Value {
    serde_json::from_str(ROTATION).unwrap()
}

// Synthetic two-symbol window from a public template, not the 018 member file.
fn window() -> Value {
    let mut c = rotation();
    c["platform"]["strategy_profile_id"] = json!("calendar_event_portfolio");
    c["risk"]["max_positions"] = json!(2);
    c["computed_fields"] =
        json!([{"name":"score","op":"return.period_to_date","source":"close","period":"month"}]);
    c["signals"] = json!({"exit":{"op":"calendar.month_end"}});
    c["selection"] = json!({});
    c["allocation"] = json!({"method":"calendar_event_overlay"});
    c["rebalance"] = json!({
        "trigger":{"op":"calendar.month_nth_trading_day","ordinal":15},
        "event_window":{"op":"target.event_window","missing":"require_all_inputs","exit_anchor":"month_end",
            "target":{"when":{"left":{"field":"score","symbol":"VOO"},"compare":"gt","right":{"field":"score","symbol":"GLD"}},
            "weights_if_true":{"GLD":1},"weights_if_false":{"VOO":1}}}
    });
    c["fill_model"] = json!({"timing":"timeline","cost":c["fill_model"]["cost"],"actions":[
        {"signal":"entry","offset_bars":1,"price":"open","action":"set_target_weights"},
        {"signal":"exit","offset_bars":0,"price":"close","action":"flatten"}
    ]});
    c
}

#[test]
fn p018_flat_control() {
    accepted(window(), 1);
}

fn restore() -> Value {
    let mut c = window();
    c["rebalance"]["event_window"]["restore"] =
        json!({"version":1,"weights":{"VOO":0.6,"GLD":0.4}});
    c["fill_model"]["actions"][1]["action"] = json!("set_target_weights");
    c
}

#[test]
fn restore_month_end_v1() {
    accepted(restore(), 1);
}

#[test]
fn restore_rejects_incomplete_unknown_or_negative_targets() {
    for target in [
        json!({"version":2,"weights":{"VOO":0.6,"GLD":0.4}}),
        json!({"version":1,"weights":{"VOO":0.6}}),
        json!({"version":1,"weights":{"VOO":0.5,"GLD":0.4}}),
        json!({"version":1,"weights":{"VOO":1.1,"GLD":-0.1}}),
        json!({"version":1,"weights":{"VOO":0.6,"ZZZ":0.4}}),
    ] {
        let mut c = restore();
        c["rebalance"]["event_window"]["restore"] = target;
        assert!(compile(c).error.is_some());
    }
}
#[test]
fn p018_legacy_exit_restore_60_40() {
    let mut c = window();
    let exit = &mut c["fill_model"]["actions"][1];
    exit["action"] = json!("set_target_weights");
    exit["weights"] = json!({"VOO":0.6,"GLD":0.4});
    rejected(
        c,
        "invalid_event_window",
        "action or weight source conflicts with schedule",
    );
}
#[test]
fn p002_reset_timer_control() {
    accepted(drop_matrix(), 2);
}
#[test]
fn p002_nonextending_entry() {
    let mut c = drop_matrix();
    c["fill_model"]["position_policy"]["on_entry_signal_while_holding"] =
        json!("ignore_new_signal");
    rejected(c,"operation_failed","invalid engine request: perpetual_request: invalid EngineRequest: perpetual sparse timeline: initial holding cannot depend on strategy signals");
}
#[test]
fn p002_four_symbol_carrier() {
    let mut c = drop_matrix();
    c["universe"]["symbols"] = json!(["BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT"]);
    rejected(
        c,
        "invalid_strategy_config",
        "perpetual_config: one instrument per account required",
    );
}
#[test]
fn p019_open_after_five_bars_perpetual_carrier() {
    let mut c = drop_matrix();
    c["fill_model"]["actions"][1]["offset_bars"] = json!(5);
    rejected(c,"operation_failed","invalid engine request: perpetual_request: invalid EngineRequest: perpetual sparse timeline: unsupported timer target/phase");
}
fn unsupported_allocator(method: &str) {
    let mut c = rotation();
    c["allocation"]["method"] = json!(method);
    rejected(
        c,
        "invalid_strategy_config",
        "strategy_run.allocation.method: unsupported value",
    );
}
#[test]
fn p060_safe_leg_allocator_token() {
    unsupported_allocator("safe_leg");
}
#[test]
fn p077_inverse_volatility_allocator_token() {
    // A valid weight-account method remains unavailable on a cash rotation.
    let mut c = rotation();
    c["allocation"]["method"] = json!("inverse_volatility");
    rejected(
        c,
        "unsupported_runtime_route",
        "EngineRequest does not match one executable runtime route: allocation.method=inverse_volatility",
    );
}
