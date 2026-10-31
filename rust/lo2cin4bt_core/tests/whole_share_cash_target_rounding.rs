use lo2cin4bt_core::cash_execution_matcher::{DeterministicExecutionCost, DeterministicFeeModel, DeterministicSlippageModel, EventKey, ExactWeight, ExecutionMatcher, ExplicitOrderIntent, MatchingEvent, PriorCompletedCapacity, ReferenceQuote, TargetSizingOutcome, TargetWeightIntent, TimeInForce};
use lo2cin4bt_core::cash_quantity::{ReducerConfig, ReducerIdentity, ScaleSpec, Side};

fn key(time: i64) -> EventKey { EventKey { effective_time: time, sequence: time as u64 } }
fn config() -> ReducerConfig {
    ReducerConfig { scales: ScaleSpec { money_scale: 2, price_scale: 2, quantity_scale: 0, money_increment: 1, price_increment: 1, quantity_increment: 1 },
        initial_cash: 210_000,
        identity: ReducerIdentity { execution_id: "exec".into(), candidate_id: "candidate".into(), account_id: "account".into(), strategy_id: "strategy".into(), base_currency: "USD".into(), instrument: "TEST".into() } }
}
fn reference(cfg: &ReducerConfig, price: i64, time: i64) -> ReferenceQuote {
    ReferenceQuote { price, available_at: key(time), identity: cfg.identity.clone() }
}
fn seeded(held: i64, fee_bps: i64) -> ExecutionMatcher {
    let cfg = config();
    let cost = DeterministicExecutionCost { fee: DeterministicFeeModel { fixed_fee: 0, notional_bps: fee_bps }, slippage: DeterministicSlippageModel { bps: 0 }, max_fills_per_order: 1 };
    let mut m = ExecutionMatcher::new_with_cost(cfg.clone(), cost).unwrap();
    m.apply_mark("initial-mark", key(1), Some(10_000)).unwrap();
    if held > 0 {
        m.admit(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None, event_id: "seed-submit".into(), order_id: "seed".into(), side: Side::Buy, quantity: held, submitted_at: key(2), activation: key(3), reference: reference(&cfg, 10_000, 2), time_in_force: TimeInForce::IocMarket }).unwrap();
        m.activate(MatchingEvent { event_id: "seed-fill".into(), key: key(10), raw_price: 10_000, capacity: Some(PriorCompletedCapacity { quantity: held, completed_at: key(9), source_id: "prior".into(), identity: cfg.identity.clone() }), identity: cfg.identity.clone() }).unwrap();
    }
    m
}
fn target(numerator: i64, denominator: i64, price: i64) -> TargetWeightIntent {
    TargetWeightIntent { intent_id: "target".into(), target: ExactWeight { numerator, denominator }, submitted_at: key(20), activation: key(21), reference: reference(&config(), price, 20), time_in_force: TimeInForce::IocMarket }
}
fn order(result: TargetSizingOutcome) -> (Side, i64) {
    match result { TargetSizingOutcome::Order { intent, .. } => (intent.side, intent.quantity), other => panic!("expected order, got {other:?}") }
}
#[test]
fn final_target_floor_reduces_eleven_to_ten() {
    assert_eq!(order(seeded(11, 0).size_target_weight(target(1, 2, 10_000)).unwrap()), (Side::Sell, 1));
}
#[test]
fn zero_target_closes_all_when_reference_differs_from_mark() {
    assert_eq!(order(seeded(11, 0).size_target_weight(target(0, 1, 5_000)).unwrap()), (Side::Sell, 11));
}
#[test]
fn increase_uses_final_whole_share_target() {
    assert_eq!(order(seeded(11, 0).size_target_weight(target(13, 20, 10_000)).unwrap()), (Side::Buy, 2));
}
#[test]
fn full_allocation_respects_fees_and_can_buy_multiple_shares() {
    assert_eq!(order(seeded(0, 100).size_target_weight(target(1, 1, 10_000)).unwrap()), (Side::Buy, 20));
}
