use lo2cin4bt_core::{cash_quantity, cash_execution_matcher};

use cash_execution_matcher::{
    DeterministicExecutionCost, DeterministicFeeModel, DeterministicSlippageModel,
    EventKey, ExecutionMatcher, ExplicitOrderIntent, MatcherError, MatchingEvent,
    PriorCompletedCapacity, ReferenceQuote, TimeInForce,
};
use cash_quantity::{ReducerConfig, ReducerIdentity, ScaleSpec, Side};

fn identity() -> ReducerIdentity {
    ReducerIdentity {
        execution_id: "exec-f4".into(), candidate_id: "candidate-f4".into(),
        account_id: "account-f4".into(), strategy_id: "strategy-f4".into(),
        base_currency: "USD".into(), instrument: "TEST".into(),
    }
}

fn config(initial_cash: i64) -> ReducerConfig {
    ReducerConfig {
        scales: ScaleSpec {
            money_scale: 2, price_scale: 2, quantity_scale: 0,
            money_increment: 1, price_increment: 1, quantity_increment: 1,
        },
        initial_cash, identity: identity(),
    }
}

fn config_with_price_increment(initial_cash: i64, price_increment: i64) -> ReducerConfig {
    let mut cfg = config(initial_cash);
    cfg.scales.price_increment = price_increment;
    cfg
}

fn key(time: i64, sequence: u64) -> EventKey { EventKey { effective_time: time, sequence } }

fn reference(cfg: &ReducerConfig, price: i64, available_at: EventKey) -> ReferenceQuote {
    ReferenceQuote { price, available_at, identity: cfg.identity.clone() }
}

#[expect(clippy::too_many_arguments, reason = "Keep the order and reference clock inputs explicit in causality fixtures")]
fn intent(
    cfg: &ReducerConfig, event_id: &str, order_id: &str, side: Side, quantity: i64,
    submitted_at: EventKey, activation: EventKey, price: i64,
) -> ExplicitOrderIntent {
    ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
        event_id: event_id.into(), order_id: order_id.into(), side, quantity,
        submitted_at: submitted_at.clone(), activation,
        reference: reference(cfg, price, submitted_at), time_in_force: TimeInForce::IocMarket,
    }
}

fn capacity(cfg: &ReducerConfig, quantity: i64, completed_at: EventKey) -> PriorCompletedCapacity {
    PriorCompletedCapacity {
        quantity, completed_at, source_id: "prior-bar-f4".into(), identity: cfg.identity.clone(),
    }
}

fn matching(
    cfg: &ReducerConfig, event_id: &str, event_key: EventKey, price: i64, quantity: i64,
) -> MatchingEvent {
    MatchingEvent {
        event_id: event_id.into(), key: event_key.clone(), raw_price: price,
        capacity: Some(capacity(cfg, quantity, key(event_key.effective_time - 1, event_key.sequence))),
        identity: cfg.identity.clone(),
    }
}

fn cost(fixed_fee: i64, notional_bps: i64, slippage_bps: i64) -> DeterministicExecutionCost {
    DeterministicExecutionCost {
        fee: DeterministicFeeModel { fixed_fee, notional_bps },
        slippage: DeterministicSlippageModel { bps: slippage_bps },
        max_fills_per_order: 1,
    }
}

#[test]
fn f4_buy_admission_reserves_adverse_price_and_deterministic_fee() {
    // ref gross=100,000; adverse price=10,100; fee=100+1,010; total=102,110.
    let cfg = config(101_000);
    let mut matcher = ExecutionMatcher::new_with_cost(cfg.clone(), cost(100, 100, 100)).unwrap();
    let result = matcher.admit(intent(
        &cfg, "buy-submit", "buy-1", Side::Buy, 10, key(1, 1), key(2, 1), 10_000,
    ));
    assert_eq!(result, Err(MatcherError::InsufficientAvailableCash));
}

#[test]
fn f4_activate_fill_then_later_reducer_error_is_atomic_and_retry_stable() {
    let cfg = config(1_000_000);
    let mut matcher = ExecutionMatcher::new_with_cost(cfg.clone(), cost(0, 0, 0)).unwrap();
    matcher.admit(intent(
        &cfg, "accept-a", "order-a", Side::Buy, 10, key(1, 1), key(2, 1), 10_000,
    )).unwrap();
    // This is a public event-ID collision with the deterministic second fill ID.
    // It is a reachable domain conflict, not private-state fabrication.
    matcher.admit(intent(
        &cfg, "match::fill::order-b::1", "order-b", Side::Buy, 10,
        key(1, 2), key(2, 1), 10_000,
    )).unwrap();
    let before = matcher.snapshot().unwrap();
    let result = matcher.activate(matching(&cfg, "match", key(3, 1), 10_000, 20));
    assert!(matches!(result, Err(MatcherError::Reducer(cash_quantity::ReducerError::EventConflict))));
    assert_eq!(matcher.snapshot().unwrap(), before);
    let retry = matcher.activate(matching(&cfg, "match", key(3, 1), 10_000, 20));
    assert!(matches!(retry, Err(MatcherError::Reducer(cash_quantity::ReducerError::EventConflict))));
    assert_eq!(matcher.snapshot().unwrap(), before);
}

#[test]
fn f4_receipt_reserve_includes_adverse_price_and_fee() {
    // ref gross=100,000; adverse price=10,100; fee=100+1,010; reserve=102,110.
    let cfg = config(200_000);
    let mut matcher = ExecutionMatcher::new_with_cost(cfg.clone(), cost(100, 100, 100)).unwrap();
    let receipt = matcher.admit(intent(
        &cfg, "buy-submit", "buy-1", Side::Buy, 10, key(1, 1), key(2, 1), 10_000,
    )).unwrap();
    assert_eq!(receipt.reserved_buy_cash, 102_110);
}

#[test]
fn f4_completed_sell_proceeds_can_fund_a_later_buy() {
    let cfg = config(200_000);
    let mut matcher = ExecutionMatcher::new(cfg.clone()).unwrap();
    matcher.admit(intent(
        &cfg, "buy-submit", "buy-1", Side::Buy, 10, key(1, 1), key(2, 1), 10_000,
    )).unwrap();
    matcher.activate(matching(&cfg, "buy-match", key(3, 1), 10_000, 10)).unwrap();
    matcher.admit(intent(
        &cfg, "sell-submit", "sell-1", Side::Sell, 10, key(4, 1), key(5, 1), 11_000,
    )).unwrap();
    matcher.activate(matching(&cfg, "sell-match", key(6, 1), 11_000, 10)).unwrap();
    let receipt = matcher.admit(intent(
        &cfg, "buy-submit-2", "buy-2", Side::Buy, 20, key(7, 1), key(8, 1), 10_000,
    ));
    assert!(receipt.is_ok());
}

#[test]
fn f4_typed_rejection_preserves_financial_snapshot() {
    let cfg = config(100_000);
    let mut matcher = ExecutionMatcher::new(cfg.clone()).unwrap();
    matcher.admit(intent(
        &cfg, "buy-submit", "buy-1", Side::Buy, 10, key(1, 1), key(2, 1), 10_000,
    )).unwrap();
    let before = matcher.snapshot().unwrap();
    let result = matcher.admit(intent(
        &cfg, "buy-submit-2", "buy-2", Side::Buy, 1, key(3, 1), key(4, 1), 10_000,
    ));
    assert_eq!(result, Err(MatcherError::InsufficientAvailableCash));
    assert_eq!(matcher.snapshot().unwrap(), before);
    // The current API exposes a typed error only; no persistent rejection audit
    // is asserted until that separate artifact contract is approved.
}

#[test]
fn f4_effective_price_aligns_after_adverse_slippage_to_configured_tick() {
    let cfg = config_with_price_increment(200_000, 5);
    let mut matcher = ExecutionMatcher::new_with_cost(cfg.clone(), cost(0, 0, 100)).unwrap();
    matcher.admit(intent(
        &cfg, "buy-submit", "buy-1", Side::Buy, 1, key(1, 1), key(2, 1), 10_005,
    )).unwrap();
    let outcome = matcher.activate(matching(&cfg, "match", key(3, 1), 10_005, 1));
    assert!(outcome.is_ok(), "configured price increment must permit an aligned effective price: {outcome:?}");
    let outcome = outcome.unwrap();
    assert_eq!(outcome.fills[0].price, 10_110);
    assert_eq!(outcome.fills[0].price % 5, 0);
}

#[test]
fn f4_activate_does_not_reissue_cancel_after_public_cancel_request() {
    let cfg = config(1_000_000);
    let mut matcher = ExecutionMatcher::new(cfg.clone()).unwrap();
    matcher.admit(intent(
        &cfg, "accept-a", "order-a", Side::Buy, 10, key(1, 1), key(2, 1), 10_000,
    )).unwrap();
    matcher.admit(intent(
        &cfg, "accept-b", "order-b", Side::Buy, 10, key(1, 2), key(2, 1), 10_000,
    )).unwrap();
    matcher.request_cancel("order-b", "cancel-b", key(2, 2)).unwrap();
    let outcome = matcher.activate(matching(&cfg, "match", key(3, 1), 10_000, 10));
    assert!(outcome.is_ok(), "an already requested cancel must be acknowledged once: {outcome:?}");
    let outcome = outcome.unwrap();
    assert_eq!(outcome.fills.len(), 1);
    assert_eq!(outcome.cancellations.len(), 1);
    assert_eq!(outcome.cancellations[0].order_id, "order-b");
}

#[test]
fn f4_activate_preflights_buy_basis_accumulation_overflow() {
    let max = i64::MAX;
    let cfg = config(max);
    let mut matcher = ExecutionMatcher::new(cfg.clone()).unwrap();
    let initial_price = max / 3;
    matcher.admit(intent(
        &cfg, "seed-buy", "seed", Side::Buy, 3, key(1, 1), key(2, 1), initial_price,
    )).unwrap();
    matcher.activate(matching(&cfg, "seed-match", key(3, 1), initial_price, 3)).unwrap();
    matcher.admit(intent(
        &cfg, "seed-sell", "seed-sell", Side::Sell, 1, key(4, 1), key(5, 1), max - 1,
    )).unwrap();
    matcher.activate(matching(&cfg, "seed-sell-match", key(6, 1), max - 1, 1)).unwrap();
    matcher.admit(intent(
        &cfg, "buy-a", "buy-a", Side::Buy, 1, key(7, 1), key(8, 1), 3_000_000_000_000_000_000,
    )).unwrap();
    matcher.admit(intent(
        &cfg, "buy-b", "buy-b", Side::Buy, 1, key(7, 2), key(8, 1), 3_000_000_000_000_000_000,
    )).unwrap();
    let before = matcher.snapshot().unwrap();
    let result = matcher.activate(matching(
        &cfg, "overflow-match", key(9, 1), 3_000_000_000_000_000_000, 2,
    ));
    assert_eq!(result, Err(MatcherError::Reducer(cash_quantity::ReducerError::Overflow)));
    assert_eq!(matcher.snapshot().unwrap(), before);
}
