use cash_execution_matcher::*;
use cash_quantity::{ReducerIdentity, ScaleSpec, Side};
use lo2cin4bt_core::{cash_execution_matcher, cash_quantity, perpetual_account};
use perpetual_account::{Config, SameTimestampPolicy};

fn config() -> Config {
    Config {
        identity: ReducerIdentity {
            execution_id: "orders".into(),
            candidate_id: "candidate".into(),
            account_id: "account".into(),
            strategy_id: "any-config".into(),
            base_currency: "USDT".into(),
            instrument: "ANYUSDT".into(),
        },
        scales: ScaleSpec {
            money_scale: 2,
            price_scale: 2,
            quantity_scale: 0,
            money_increment: 1,
            price_increment: 1,
            quantity_increment: 1,
        },
        initial_wallet: 10000,
        initial_margin_bps: 2500,
        maintenance_margin_bps: 500,
        terms_policy: "explicit-fixed-margin".into(),
        max_mark_age_ns: 1000,
        same_timestamp: SameTimestampPolicy::FundingBeforeFill,
        max_events: 1000,
    }
}
fn key(t: i64) -> EventKey {
    EventKey {
        effective_time: t,
        sequence: t as u64,
    }
}
fn matcher() -> ExecutionMatcher {
    let mut m =
        ExecutionMatcher::new_perpetual(config(), DeterministicExecutionCost::zero()).unwrap();
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    m
}
fn order(id: &str, side: Side, q: i64, t: i64, price: i64) -> ExplicitOrderIntent {
    ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
        event_id: format!("submit-{id}"),
        order_id: id.into(),
        side,
        quantity: q,
        submitted_at: key(t),
        activation: key(t + 10),
        reference: ReferenceQuote {
            price,
            available_at: key(t),
            identity: config().identity,
        },
        time_in_force: TimeInForce::IocMarket,
    }
}
fn market(id: &str, t: i64, price: i64, capacity: i64) -> MatchingEvent {
    MatchingEvent {
        event_id: id.into(),
        key: key(t),
        raw_price: price,
        capacity: Some(PriorCompletedCapacity {
            quantity: capacity,
            completed_at: key(t - 1),
            source_id: format!("prior-{id}"),
            identity: config().identity,
        }),
        identity: config().identity,
    }
}
#[test]
fn pending_orders_cannot_share_margin_and_cancel_ack_releases_it() {
    let mut m = matcher();
    m.admit(order("one", Side::Buy, 3, 2, 10000)).unwrap();
    let before = m.perpetual_snapshot().unwrap();
    assert_eq!(before.reserved_margin, 7500);
    assert!(m.admit(order("two", Side::Sell, 2, 3, 10000)).is_err());
    assert_eq!(m.perpetual_snapshot().unwrap(), before);
    m.request_cancel("one", "cancel", key(4)).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().reserved_margin, 7500);
    m.acknowledge_cancel("one", "ack", key(5)).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().reserved_margin, 0);
    m.admit(order("two", Side::Sell, 4, 6, 10000)).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().reserved_margin, 10000);
}
#[test]
fn shared_ioc_partial_fill_cancels_remainder_and_preserves_wallet() {
    let mut m = matcher();
    m.admit(order("one", Side::Sell, 3, 2, 10000)).unwrap();
    let e = market("fill", 20, 10000, 2);
    let result = m.activate(e.clone()).unwrap();
    assert_eq!(result.fills[0].quantity, 2);
    assert_eq!(result.cancellations[0].quantity, 1);
    let s = m.perpetual_snapshot().unwrap();
    assert_eq!(
        (
            s.account.wallet,
            s.account.quantity,
            s.account.initial_margin,
            s.reserved_margin
        ),
        (10000, -2, 5000, 0)
    );
    assert!(m.activate(e).unwrap().fills.is_empty());
    assert_eq!(m.perpetual_snapshot().unwrap(), s);
}
#[test]
fn reprices_margin_at_execution_and_cancels_unaffordable_gap_quantity() {
    let mut m = matcher();
    m.admit(order("one", Side::Buy, 4, 2, 10000)).unwrap();
    m.apply_mark("gap", key(15), Some(15000)).unwrap();
    let result = m.activate(market("gap-fill", 20, 15000, 10)).unwrap();
    assert_eq!(result.fills[0].quantity, 2);
    assert_eq!(result.cancellations[0].quantity, 2);
    assert_eq!(result.cancellations[0].reason, "margin_budget_exhausted");
    let s = m.perpetual_snapshot().unwrap();
    assert_eq!(
        (
            s.account.quantity,
            s.account.initial_margin,
            s.reserved_margin
        ),
        (2, 7500, 0)
    );
}
#[test]
fn funding_changes_fill_budget_without_spending_another_orders_reserve() {
    let mut m = matcher();
    m.admit(order("seed", Side::Buy, 2, 2, 10000)).unwrap();
    m.activate(market("seed-fill", 20, 10000, 10)).unwrap();
    m.admit(order("pending", Side::Buy, 2, 30, 10000)).unwrap();
    m.apply_funding("funding", key(35), "settlement", 1, 1, 10000)
        .unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().account.wallet, 8000);
    let result = m.activate(market("after-funding", 50, 10000, 10)).unwrap();
    assert_eq!(result.fills[0].quantity, 1);
    assert_eq!(result.cancellations[0].quantity, 1);
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 3);
}
#[test]
fn reduce_only_remains_available_in_deficit_and_never_reverses() {
    let mut m = matcher();
    m.admit(order("seed", Side::Buy, 3, 2, 10000)).unwrap();
    m.activate(market("seed-fill", 20, 10000, 10)).unwrap();
    m.apply_mark("crash", key(25), Some(6000)).unwrap();
    assert!(m.perpetual_snapshot().unwrap().account.liquidation_required);
    assert!(m.admit(order("increase", Side::Buy, 1, 26, 6000)).is_err());
    m.admit_reduce_only(order("reduce", Side::Sell, 3, 27, 6000))
        .unwrap();
    assert!(m
        .admit_reduce_only(order("double-close", Side::Sell, 1, 28, 6000))
        .is_err());
    let result = m.activate(market("close", 50, 6000, 10)).unwrap();
    assert_eq!(result.fills[0].quantity, 3);
    let s = m.perpetual_snapshot().unwrap();
    assert_eq!(
        (s.account.quantity, s.account.wallet, s.reserved_margin),
        (0, -2000, 0)
    );
    assert!(m
        .admit_reduce_only(order("flat-short", Side::Sell, 1, 60, 6000))
        .is_err());
}
#[test]
fn reversal_and_fifo_capacity_use_the_same_matcher_for_both_sides() {
    let mut cfg = config();
    cfg.initial_wallet = 100000;
    let mut m = ExecutionMatcher::new_perpetual(cfg, DeterministicExecutionCost::zero()).unwrap();
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    m.admit(order("long", Side::Buy, 2, 2, 10000)).unwrap();
    m.activate(market("long-fill", 20, 10000, 10)).unwrap();
    m.admit(order("reverse", Side::Sell, 3, 30, 10000)).unwrap();
    m.admit(order("later", Side::Sell, 2, 31, 10000)).unwrap();
    let result = m.activate(market("reverse-fill", 50, 10000, 4)).unwrap();
    assert_eq!(
        result
            .fills
            .iter()
            .map(|f| (f.order_id.as_str(), f.quantity))
            .collect::<Vec<_>>(),
        vec![("reverse", 3), ("later", 1)]
    );
    let s = m.perpetual_snapshot().unwrap();
    assert_eq!(
        (s.account.quantity, s.account.wallet, s.reserved_margin),
        (-2, 100000, 0)
    );
}
#[test]
fn invalid_capacity_and_stale_mark_leave_orders_and_margin_unchanged() {
    let mut m = matcher();
    m.admit(order("one", Side::Buy, 2, 2, 10000)).unwrap();
    let before = m.perpetual_snapshot().unwrap();
    let mut bad = market("bad", 20, 10000, 10);
    bad.capacity.as_mut().unwrap().completed_at = key(20);
    assert!(m.activate(bad).is_err());
    assert_eq!(m.perpetual_snapshot().unwrap(), before);
    assert!(m.activate(market("stale", 2000, 10000, 10)).is_err());
    assert_eq!(m.perpetual_snapshot().unwrap(), before);
    m.activate(market("valid", 20, 10000, 10)).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 2);
}

#[test]
fn gap_fill_respects_other_orders_reserved_margin() {
    let mut m = matcher();
    m.admit(order("first", Side::Buy, 2, 2, 10000)).unwrap();
    m.admit(order("second", Side::Buy, 2, 3, 10000)).unwrap();
    let result = m.activate(market("premium", 20, 11000, 10)).unwrap();
    assert_eq!(
        result.fills.iter().map(|f| f.quantity).collect::<Vec<_>>(),
        vec![1, 1]
    );
    let s = m.perpetual_snapshot().unwrap();
    assert_eq!(
        (
            s.account.wallet,
            s.account.quantity,
            s.account.equity,
            s.reserved_margin
        ),
        (10000, 2, 8000, 0)
    );
}
#[test]
fn fee_reservation_is_released_after_capacity_limited_execution() {
    let mut cost = DeterministicExecutionCost::zero();
    cost.fee.fixed_fee = 100;
    cost.fee.notional_bps = 50;
    let mut m = ExecutionMatcher::new_perpetual(config(), cost).unwrap();
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    let receipt = m.admit(order("one", Side::Sell, 2, 2, 10000)).unwrap();
    assert_eq!(receipt.reserved_margin, 5200);
    m.activate(market("partial", 20, 10000, 1)).unwrap();
    let s = m.perpetual_snapshot().unwrap();
    assert_eq!(
        (
            s.account.wallet,
            s.account.fees,
            s.account.quantity,
            s.reserved_margin
        ),
        (9850, 150, -1, 0)
    );
}
#[test]
fn reduce_only_is_capped_again_after_an_earlier_order_reverses_position() {
    let mut cfg = config();
    cfg.initial_wallet = 100000;
    let mut m = ExecutionMatcher::new_perpetual(cfg, DeterministicExecutionCost::zero()).unwrap();
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    m.admit(order("seed", Side::Buy, 3, 2, 10000)).unwrap();
    m.activate(market("seed-fill", 20, 10000, 10)).unwrap();
    m.admit(order("reverse", Side::Sell, 4, 30, 10000)).unwrap();
    m.admit_reduce_only(order("reduce", Side::Sell, 3, 31, 10000))
        .unwrap();
    let result = m.activate(market("both", 50, 10000, 10)).unwrap();
    assert_eq!(result.fills.len(), 1);
    assert_eq!(result.cancellations[0].reason, "reduce_only_exhausted");
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, -1);
}
#[test]
fn preflight_event_capacity_rejects_whole_partial_fill_transaction() {
    let mut cfg = config();
    cfg.max_events = 4;
    let mut m = ExecutionMatcher::new_perpetual(cfg, DeterministicExecutionCost::zero()).unwrap();
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    m.admit(order("one", Side::Buy, 3, 2, 10000)).unwrap();
    let before = m.perpetual_snapshot().unwrap();
    assert!(m.activate(market("partial", 20, 10000, 2)).is_err());
    assert_eq!(m.perpetual_snapshot().unwrap(), before);
    m.activate(market("full", 20, 10000, 3)).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 3);
}
#[test]
fn signed_target_sizing_is_strategy_independent_and_flattening_is_exact_at_reference_mark() {
    let mut m = matcher();
    let target = TargetWeightIntent {
        intent_id: "negative-target".into(),
        target: ExactWeight {
            numerator: -1,
            denominator: 1,
        },
        submitted_at: key(2),
        activation: key(12),
        reference: order("unused", Side::Buy, 1, 2, 10000).reference,
        time_in_force: TimeInForce::IocMarket,
    };
    let TargetSizingOutcome::Order { intent, .. } = m.size_target_weight(target).unwrap() else {
        panic!("expected order")
    };
    assert_eq!((intent.side, intent.quantity), (Side::Sell, 1));
    m.admit(intent).unwrap();
    m.activate(market("short", 20, 10000, 10)).unwrap();
    let target = TargetWeightIntent {
        intent_id: "flat".into(),
        target: ExactWeight {
            numerator: 0,
            denominator: 1,
        },
        submitted_at: key(30),
        activation: key(40),
        reference: order("unused", Side::Buy, 1, 30, 10000).reference,
        time_in_force: TimeInForce::IocMarket,
    };
    let TargetSizingOutcome::Order { intent, .. } = m.size_target_weight(target).unwrap() else {
        panic!("expected flatten")
    };
    assert_eq!((intent.side, intent.quantity), (Side::Buy, 1));
    m.admit_reduce_only(intent).unwrap();
    m.activate(market("flat", 50, 10000, 10)).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 0);
}

#[path = "perpetual_execution_journal.rs"]
mod perpetual_execution_journal;

#[path = "perpetual_result_receipt.rs"]
mod perpetual_result_receipt;
