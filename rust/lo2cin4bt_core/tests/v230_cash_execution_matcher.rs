use lo2cin4bt_core::{cash_quantity, cash_execution_matcher};

use cash_execution_matcher::{AdmissionReceipt, EventKey, ExecutionMatcher, ExplicitOrderIntent, MatcherError, MatchingEvent, PriorCompletedCapacity, ReferenceQuote, TimeInForce};
use cash_quantity::{ReducerConfig, ReducerIdentity, ScaleSpec, Side, ValuationSnapshot};

fn config(initial_cash: i64) -> ReducerConfig {
    ReducerConfig {
        scales: ScaleSpec { money_scale: 2, price_scale: 2, quantity_scale: 0, money_increment: 1, price_increment: 1, quantity_increment: 1 },
        initial_cash,
        identity: ReducerIdentity { execution_id: "exec-1".into(), candidate_id: "candidate-1".into(), account_id: "account-1".into(), strategy_id: "strategy-1".into(), base_currency: "USD".into(), instrument: "TEST".into() },
    }
}
fn key(time: i64, sequence: u64) -> EventKey { EventKey { effective_time: time, sequence } }
fn reference(cfg: &ReducerConfig, price: i64, available_at: EventKey) -> ReferenceQuote { ReferenceQuote { price, available_at, identity: cfg.identity.clone() } }
#[expect(clippy::too_many_arguments, reason = "Keep the order and reference clock inputs explicit in causality fixtures")]
fn intent(cfg: &ReducerConfig, event_id: &str, order_id: &str, side: Side, quantity: i64, submitted_at: EventKey, activation: EventKey, price: i64) -> ExplicitOrderIntent { ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,  event_id: event_id.into(), order_id: order_id.into(), side, quantity, submitted_at: submitted_at.clone(), activation, reference: reference(cfg, price, submitted_at), time_in_force: TimeInForce::IocMarket } }
fn capacity(cfg: &ReducerConfig, quantity: i64, completed_at: EventKey) -> PriorCompletedCapacity { PriorCompletedCapacity { quantity, completed_at, source_id: "prior-bar-1".into(), identity: cfg.identity.clone() } }
fn matching(cfg: &ReducerConfig, event_id: &str, event_key: EventKey, price: i64, capacity_value: Option<i64>) -> MatchingEvent { MatchingEvent { event_id: event_id.into(), key: event_key.clone(), raw_price: price, capacity: capacity_value.map(|quantity| capacity(cfg, quantity, key(event_key.effective_time - 1, event_key.sequence))), identity: cfg.identity.clone() } }

#[test]
fn r01_buy_reservation_keeps_reducer_cash_and_equity_unchanged() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    let before = m.snapshot().unwrap();
    let receipt = m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 60, key(1, 1), key(1, 2), 10_000)).unwrap();
    assert_eq!(receipt.reserved_buy_cash, 600_000);
    let after = m.snapshot().unwrap();
    assert_eq!(after.reducer.cash, before.reducer.cash);
    assert_eq!(after.reducer.valuation, ValuationSnapshot::Available { cash: 1_000_000, market_value: 0, unrealized: 0, equity: 1_000_000 });
    assert_eq!(after.reserved_buy_cash, 600_000);
}

#[test]
fn completed_cheaper_buy_releases_unused_reservation_for_next_order() {
    let cfg = config(100_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 10, key(1, 1), key(1, 2), 10_000)).unwrap();
    m.activate(matching(&cfg, "match-a", key(2, 1), 8_000, Some(10))).unwrap();
    assert_eq!(m.snapshot().unwrap().reducer.cash, 20_000);
    assert_eq!(m.snapshot().unwrap().reserved_buy_cash, 0);
    m.admit(intent(&cfg, "b-submit", "order-b", Side::Buy, 2, key(3, 1), key(3, 2), 10_000)).unwrap();
}

#[test]
fn later_order_can_spend_reservation_released_in_same_matching_event() {
    let cfg = config(200_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 10, key(1, 1), key(1, 2), 12_000)).unwrap();
    m.admit(intent(&cfg, "b-submit", "order-b", Side::Buy, 10, key(1, 3), key(1, 4), 8_000)).unwrap();
    let outcome = m.activate(matching(&cfg, "match-both", key(2, 1), 10_000, Some(20))).unwrap();
    assert_eq!(outcome.fills.iter().map(|fill| fill.quantity).collect::<Vec<_>>(), vec![10, 10]);
    assert!(outcome.cancellations.is_empty());
    assert_eq!(m.snapshot().unwrap().reducer.cash, 0);
    assert_eq!(m.snapshot().unwrap().reserved_buy_cash, 0);
}

#[test]
fn r01_second_buy_rejects_and_cancel_ack_releases() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 60, key(1, 1), key(1, 2), 10_000)).unwrap();
    let before = m.snapshot().unwrap();
    assert_eq!(m.admit(intent(&cfg, "b-submit", "order-b", Side::Buy, 40_001, key(1, 3), key(1, 4), 10_000)), Err(MatcherError::InsufficientAvailableCash));
    assert_eq!(m.snapshot().unwrap(), before);
    m.request_cancel("order-a", "cancel-request", key(2, 1)).unwrap();
    assert_eq!(m.snapshot().unwrap().reserved_buy_cash, 600_000);
    m.acknowledge_cancel("order-a", "cancel-ack", key(3, 1)).unwrap();
    assert_eq!(m.snapshot().unwrap().reserved_buy_cash, 0);
}

#[test]
fn r02_gap_fill_affordable_nine_and_ioc_cancels_one() {
    let cfg = config(100_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 10, key(1, 1), key(1, 2), 10_000)).unwrap();
    let outcome = m.activate(matching(&cfg, "match-1", key(2, 1), 11_000, Some(10))).unwrap();
    assert_eq!(outcome.fills[0].quantity, 9);
    assert_eq!(outcome.cancellations[0].quantity, 1);
    assert_eq!(m.snapshot().unwrap().reducer.cash, 1_000);
    assert_eq!(m.snapshot().unwrap().reducer.position.quantity, 9);
}

#[test]
fn r03_sell_reservation_rejects_second_oversell_and_ack_releases() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "buy-submit", "buy", Side::Buy, 10, key(1, 1), key(1, 2), 10_000)).unwrap();
    m.activate(matching(&cfg, "match-buy", key(2, 1), 10_000, Some(10))).unwrap();
    m.admit(intent(&cfg, "sell-submit", "sell-a", Side::Sell, 7, key(3, 1), key(3, 2), 10_000)).unwrap();
    let before = m.snapshot().unwrap();
    assert_eq!(m.admit(intent(&cfg, "sell-submit-2", "sell-b", Side::Sell, 4, key(3, 3), key(3, 4), 10_000)), Err(MatcherError::SellReservationExceeded));
    assert_eq!(m.snapshot().unwrap(), before);
    m.request_cancel("sell-a", "sell-cancel", key(4, 1)).unwrap();
    assert_eq!(m.snapshot().unwrap().reserved_sell_quantity, 7);
    m.acknowledge_cancel("sell-a", "sell-ack", key(5, 1)).unwrap();
    assert_eq!(m.snapshot().unwrap().reserved_sell_quantity, 0);
    assert_eq!(m.snapshot().unwrap().reducer.position.quantity, 10);
}

#[test]
fn r04_shared_capacity10_fills_first8_then_second2() {
    let cfg = config(2_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 8, key(1, 1), key(1, 2), 10_000)).unwrap();
    m.admit(intent(&cfg, "b-submit", "order-b", Side::Buy, 8, key(1, 3), key(1, 4), 10_000)).unwrap();
    let outcome = m.activate(matching(&cfg, "match-1", key(2, 1), 10_000, Some(10))).unwrap();
    assert_eq!(outcome.fills.iter().map(|fill| fill.quantity).collect::<Vec<_>>(), vec![8, 2]);
    assert_eq!(outcome.consumed_capacity, 10);
    assert_eq!(outcome.cancellations[0].quantity, 6);
}

#[test]
fn buy_can_use_unreserved_cash_beyond_own_reservation() {
    let cfg = config(200_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 10, key(1, 1), key(1, 2), 10_000)).unwrap();
    let outcome = m.activate(matching(&cfg, "match-1", key(2, 1), 15_000, Some(10))).unwrap();
    assert_eq!(outcome.fills[0].quantity, 10);
    assert!(outcome.cancellations.is_empty());
    assert_eq!(m.snapshot().unwrap().reducer.cash, 50_000);
    assert_eq!(m.snapshot().unwrap().reducer.position.quantity, 10);
}

#[test]
fn shared_buys_use_dynamic_cash_without_eating_other_reservation() {
    let cfg = config(250_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 10, key(1, 1), key(1, 2), 10_000)).unwrap();
    m.admit(intent(&cfg, "b-submit", "order-b", Side::Buy, 10, key(1, 3), key(1, 4), 10_000)).unwrap();
    let outcome = m.activate(matching(&cfg, "match-1", key(2, 1), 20_000, Some(20))).unwrap();
    assert_eq!(outcome.fills.iter().map(|fill| fill.quantity).collect::<Vec<_>>(), vec![7, 5]);
    assert_eq!(outcome.cancellations.iter().map(|cancel| cancel.quantity).collect::<Vec<_>>(), vec![3, 5]);
    assert_eq!(m.snapshot().unwrap().reducer.cash, 10_000);
}

#[test]
fn matching_identity_mismatch_rejects_without_mutation() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 1, key(1, 1), key(1, 2), 10_000)).unwrap();
    let mut event = matching(&cfg, "match-wrong-identity", key(2, 1), 10_000, Some(1));
    event.identity.account_id = "other-account".into();
    let before = m.snapshot().unwrap();
    assert_eq!(m.activate(event), Err(MatcherError::IdentityMismatch));
    assert_eq!(m.snapshot().unwrap(), before);
}

#[test]
fn completed_capacity_at_matching_event_rejects_without_mutation() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 1, key(1, 1), key(1, 2), 10_000)).unwrap();
    let mut event = matching(&cfg, "match-late-capacity", key(2, 1), 10_000, Some(1));
    let event_key = event.key.clone();
    event.capacity.as_mut().unwrap().completed_at = event_key;
    let before = m.snapshot().unwrap();
    assert_eq!(m.activate(event), Err(MatcherError::PriorCapacityInvalid));
    assert_eq!(m.snapshot().unwrap(), before);
}

#[test]
fn next_event_must_be_strictly_after_activation() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 1, key(1, 1), key(2, 1), 10_000)).unwrap();
    let before = m.snapshot().unwrap();
    assert_eq!(m.activate(matching(&cfg, "match-too-early", key(2, 1), 10_000, Some(1))), Err(MatcherError::NotNextEligibleEvent));
    assert_eq!(m.snapshot().unwrap(), before);
}

#[test]
fn prior_completed_bar_capacity_is_required_and_provenanced() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 1, key(1, 1), key(1, 2), 10_000)).unwrap();
    let before = m.snapshot().unwrap();
    assert_eq!(m.activate(matching(&cfg, "match-missing-capacity", key(2, 1), 10_000, None)), Err(MatcherError::MissingCapacity));
    assert_eq!(m.snapshot().unwrap(), before);
}

#[test]
fn duplicate_matching_event_is_noop_and_conflict_preserves_capacity() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    m.admit(intent(&cfg, "a-submit", "order-a", Side::Buy, 1, key(1, 1), key(1, 2), 10_000)).unwrap();
    let event = matching(&cfg, "match-1", key(2, 1), 10_000, Some(1));
    m.activate(event.clone()).unwrap();
    let before = m.snapshot().unwrap();
    assert_eq!(m.activate(event.clone()).unwrap().consumed_capacity, 0);
    assert_eq!(m.snapshot().unwrap(), before);
    let mut conflict = event;
    conflict.raw_price = 10_100;
    assert_eq!(m.activate(conflict), Err(MatcherError::MatchingEventConflict));
    assert_eq!(m.snapshot().unwrap(), before);
}

#[test]
fn unsupported_time_in_force_rejects_without_reservation() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    let mut request = intent(&cfg, "a-submit", "order-a", Side::Buy, 1, key(1, 1), key(1, 2), 10_000);
    request.time_in_force = TimeInForce::Day;
    let before = m.snapshot().unwrap();
    assert_eq!(m.admit(request), Err(MatcherError::UnsupportedTimeInForce));
    assert_eq!(m.snapshot().unwrap(), before);
}

#[test]
fn reference_identity_and_availability_are_validated_before_reservation() {
    let cfg = config(1_000_000);
    let mut m = ExecutionMatcher::new(cfg.clone()).unwrap();
    let mut request = intent(&cfg, "a-submit", "order-a", Side::Buy, 1, key(1, 1), key(1, 2), 10_000);
    request.reference.available_at = key(2, 1);
    let before = m.snapshot().unwrap();
    assert_eq!(m.admit(request), Err(MatcherError::ReferenceUnavailable));
    assert_eq!(m.snapshot().unwrap(), before);
}

#[allow(dead_code)]
fn _receipt_type_anchor(_: AdmissionReceipt) {}
