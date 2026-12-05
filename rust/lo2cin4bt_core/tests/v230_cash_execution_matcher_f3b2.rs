use lo2cin4bt_core::{cash_quantity, cash_execution_matcher};

use cash_execution_matcher::{
    DeterministicExecutionCost, DeterministicFeeModel, DeterministicSlippageModel,
    EventKey, ExecutionMatcher, ExactWeight, ExplicitOrderIntent, MatcherError,
    MatchingEvent, PriorCompletedCapacity, ReferenceQuote, TargetSizingOutcome,
    TargetWeightIntent, TimeInForce,
};
use cash_quantity::{ReducerConfig, ReducerIdentity, ScaleSpec, Side, ValuationSnapshot};

fn identity() -> ReducerIdentity {
    ReducerIdentity {
        execution_id: "exec-1".into(), candidate_id: "candidate-1".into(),
        account_id: "account-1".into(), strategy_id: "strategy-1".into(),
        base_currency: "USD".into(), instrument: "TEST".into(),
    }
}

fn config(initial_cash: i64) -> ReducerConfig {
    ReducerConfig {
        scales: ScaleSpec {
            money_scale: 2, price_scale: 2, quantity_scale: 0,
            money_increment: 1, price_increment: 1, quantity_increment: 1,
        },
        initial_cash,
        identity: identity(),
    }
}

fn key(time: i64, sequence: u64) -> EventKey { EventKey { effective_time: time, sequence } }

fn reference(cfg: &ReducerConfig, price: i64, available_at: EventKey) -> ReferenceQuote {
    ReferenceQuote { price, available_at, identity: cfg.identity.clone() }
}

#[expect(clippy::too_many_arguments, reason = "Keep the order and reference clock inputs explicit in causality fixtures")]
fn intent(cfg: &ReducerConfig, event_id: &str, order_id: &str, side: Side, quantity: i64,
    submitted_at: EventKey, activation: EventKey, price: i64) -> ExplicitOrderIntent {
    ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
        event_id: event_id.into(), order_id: order_id.into(), side, quantity,
        submitted_at: submitted_at.clone(), activation,
        reference: reference(cfg, price, submitted_at), time_in_force: TimeInForce::IocMarket,
    }
}

fn capacity(cfg: &ReducerConfig, quantity: i64, completed_at: EventKey) -> PriorCompletedCapacity {
    PriorCompletedCapacity { quantity, completed_at, source_id: "prior-bar-1".into(), identity: cfg.identity.clone() }
}

fn matching(cfg: &ReducerConfig, event_id: &str, event_key: EventKey, price: i64, quantity: i64) -> MatchingEvent {
    MatchingEvent {
        event_id: event_id.into(), key: event_key.clone(), raw_price: price,
        capacity: Some(capacity(cfg, quantity, key(event_key.effective_time - 1, event_key.sequence))),
        identity: cfg.identity.clone(),
    }
}

fn cost(fixed_fee: i64, notional_bps: i64, slippage_bps: i64, max_fills: u32) -> DeterministicExecutionCost {
    DeterministicExecutionCost {
        fee: DeterministicFeeModel { fixed_fee, notional_bps },
        slippage: DeterministicSlippageModel { bps: slippage_bps },
        max_fills_per_order: max_fills,
    }
}

#[test]
fn f3b2_buy_uses_adverse_slippage_and_single_fill_fee_once() {
    let cfg = config(110_000); // $1,100.00
    let mut matcher = ExecutionMatcher::new_with_cost(cfg.clone(), cost(100, 100, 100, 1)).unwrap();
    matcher.admit(intent(&cfg, "submit", "buy", Side::Buy, 10, key(1, 1), key(1, 2), 10_000)).unwrap();

    let outcome = matcher.activate(matching(&cfg, "match", key(2, 1), 11_000, 10)).unwrap();
    assert_eq!(outcome.fills[0].quantity, 9);
    assert_eq!(outcome.fills[0].price, 11_110); // ceil(110.00 * 1.01)
    assert_eq!(outcome.cancellations[0].quantity, 1);
    let snapshot = matcher.snapshot().unwrap();
    assert_eq!(snapshot.reducer.cash, 8_910); // 1100.00 - (999.90 + 1.00 + 10.00)
    assert_eq!(snapshot.reducer.position.quantity, 9);
    assert_eq!(snapshot.reducer.position.gross_basis, 99_990);
    assert_eq!(snapshot.reducer.position.entry_fee_pool, 1_100);
    assert_eq!(snapshot.reserved_buy_cash, 0);
}

#[test]
fn f3b2_sell_slippage_is_floor_and_fee_may_exceed_gross_when_cash_covers_difference() {
    let cfg = config(50_000);
    let mut matcher = ExecutionMatcher::new_with_cost(cfg.clone(), cost(10_000, 100, 100, 1)).unwrap();
    matcher.admit(intent(&cfg, "buy-submit", "buy", Side::Buy, 1, key(1, 1), key(1, 2), 10_000)).unwrap();
    matcher.activate(matching(&cfg, "buy-match", key(2, 1), 10_000, 1)).unwrap();
    matcher.admit(intent(&cfg, "sell-submit", "sell", Side::Sell, 1, key(3, 1), key(3, 2), 10_000)).unwrap();

    let outcome = matcher.activate(matching(&cfg, "sell-match", key(4, 1), 10_000, 1)).unwrap();
    assert_eq!(outcome.fills[0].price, 9_900); // floor(100.00 * .99)
    assert_eq!(matcher.snapshot().unwrap().reducer.cash, 29_600); // 500.00 - 202.01 + 99.00 - 100.99
    assert_eq!(matcher.snapshot().unwrap().reducer.position.quantity, 0);
}

#[test]
fn f3b2_multislice_is_explicitly_unsupported() {
    let cfg = config(100_000);
    let mut matcher = ExecutionMatcher::new_with_cost(cfg.clone(), cost(0, 0, 0, 2)).unwrap();
    assert_eq!(matcher.activate_with_slices(matching(&cfg, "match", key(2, 1), 10_000, 1), 2), Err(MatcherError::UnsupportedMultiSlice));
}

#[test]
fn f3b2_target_weight_keeps_exact_ratio_until_quantity_tick_floor() {
    let cfg = config(1); // $0.01
    let matcher = ExecutionMatcher::new(cfg.clone()).unwrap();
    let outcome = matcher.size_target_weight(TargetWeightIntent {
        intent_id: "target".into(),
        target: ExactWeight { numerator: 3, denominator: 5 },
        submitted_at: key(1, 1), activation: key(1, 2),
        reference: reference(&cfg, 1, key(1, 1)),
        time_in_force: TimeInForce::IocMarket,
    }).unwrap();
    match outcome {
        TargetSizingOutcome::NotSubmitted { audit } => {
            assert_eq!(audit.desired_delta_numerator, 3);
            assert_eq!(audit.desired_delta_denominator, 5);
            assert_eq!(audit.derived_quantity, 0);
            assert_eq!(audit.rounded_target_market_value, 0);
        }
        TargetSizingOutcome::Order { .. } => panic!("fractional target must floor to zero quantity"),
    }
}

#[test]
fn f3b2_target_sizing_rejects_a_submitted_cursor_before_processed_events() {
    let cfg = config(10_000);
    let mut matcher = ExecutionMatcher::new(cfg.clone()).unwrap();
    matcher.apply_mark("mark", key(2, 1), None).unwrap();
    let result = matcher.size_target_weight(TargetWeightIntent {
        intent_id: "late-target".into(), target: ExactWeight { numerator: 1, denominator: 1 },
        submitted_at: key(2, 1), activation: key(3, 1),
        reference: reference(&cfg, 1_000, key(2, 1)), time_in_force: TimeInForce::IocMarket,
    });
    assert_eq!(result, Err(MatcherError::NotNextEligibleEvent));
}

#[test]
fn f3b2_target_sizing_requires_a_mark_for_an_open_position() {
    let cfg = config(10_000);
    let mut matcher = ExecutionMatcher::new(cfg.clone()).unwrap();
    matcher.admit(intent(&cfg, "buy-submit", "buy", Side::Buy, 1, key(1, 1), key(1, 2), 1_000)).unwrap();
    matcher.activate(matching(&cfg, "buy-match", key(2, 1), 1_000, 1)).unwrap();
    let result = matcher.size_target_weight(TargetWeightIntent {
        intent_id: "target".into(), target: ExactWeight { numerator: 1, denominator: 1 },
        submitted_at: key(3, 1), activation: key(3, 2),
        reference: reference(&cfg, 1_000, key(3, 1)), time_in_force: TimeInForce::IocMarket,
    });
    assert_eq!(result, Err(MatcherError::ValuationUnavailable));
}

#[test]
fn f3b2_invalid_cost_models_fail_closed() {
    let cfg = config(100_000);
    match ExecutionMatcher::new_with_cost(cfg.clone(), cost(0, 0, 10_000, 1)) {
        Err(error) => assert_eq!(error, MatcherError::InvalidSlippageModel),
        Ok(_) => panic!("invalid slippage must fail closed"),
    }
    match ExecutionMatcher::new_with_cost(cfg, cost(0, 0, 0, 0)) {
        Err(error) => assert_eq!(error, MatcherError::InvalidFeeModel),
        Ok(_) => panic!("zero max fills must fail closed"),
    }
}

#[allow(dead_code)]
fn _unused_types(_: ValuationSnapshot, _: TargetWeightIntent, _: EventKey, _: ExplicitOrderIntent) {}
