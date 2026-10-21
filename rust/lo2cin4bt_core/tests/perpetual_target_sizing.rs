use lo2cin4bt_core::cash_execution_matcher::*;
use lo2cin4bt_core::cash_quantity::{ReducerIdentity, ScaleSpec, Side};
use lo2cin4bt_core::perpetual_account::{Config, SameTimestampPolicy};

fn config() -> Config {
    Config {
        identity: ReducerIdentity {
            execution_id: "target-test".into(),
            candidate_id: "generic".into(),
            account_id: "account".into(),
            strategy_id: "arbitrary-blocks".into(),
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
        initial_wallet: 100_000,
        initial_margin_bps: 1000,
        maintenance_margin_bps: 500,
        terms_policy: "explicit-fixed-margin".into(),
        max_mark_age_ns: 1000,
        same_timestamp: SameTimestampPolicy::FundingBeforeFill,
        max_events: 1000,
    }
}
fn key(time: i64) -> EventKey {
    EventKey {
        effective_time: time,
        sequence: time as u64,
    }
}
fn reference(price: i64, time: i64) -> ReferenceQuote {
    ReferenceQuote {
        price,
        available_at: key(time),
        identity: config().identity,
    }
}
fn market(price: i64, time: i64) -> MatchingEvent {
    MatchingEvent {
        event_id: format!("market-{time}"),
        key: key(time),
        raw_price: price,
        capacity: Some(PriorCompletedCapacity {
            quantity: 1000,
            completed_at: key(time - 1),
            source_id: format!("prior-{time}"),
            identity: config().identity,
        }),
        identity: config().identity,
    }
}
fn seeded(held: i64) -> ExecutionMatcher {
    seeded_with(config(), held)
}
fn seeded_with(cfg: Config, held: i64) -> ExecutionMatcher {
    let mut m = ExecutionMatcher::new_perpetual(cfg, DeterministicExecutionCost::zero()).unwrap();
    m.apply_mark("initial-mark", key(1), Some(10_000)).unwrap();
    if held != 0 {
        m.admit(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
            event_id: "seed-submit".into(),
            order_id: "seed".into(),
            side: if held > 0 { Side::Buy } else { Side::Sell },
            quantity: held.abs(),
            submitted_at: key(2),
            activation: key(3),
            reference: reference(10_000, 2),
            time_in_force: TimeInForce::IocMarket,
        })
        .unwrap();
        m.activate(market(10_000, 10)).unwrap();
    }
    m
}
fn target(numerator: i64, denominator: i64, price: i64) -> TargetWeightIntent {
    TargetWeightIntent {
        intent_id: "target".into(),
        target: ExactWeight {
            numerator,
            denominator,
        },
        submitted_at: key(20),
        activation: key(21),
        reference: reference(price, 20),
        time_in_force: TimeInForce::IocMarket,
    }
}
fn signed_order(result: TargetSizingOutcome) -> i64 {
    match result {
        TargetSizingOutcome::NotSubmitted { .. } => 0,
        TargetSizingOutcome::Order { intent, .. } => {
            intent.quantity * if intent.side == Side::Buy { 1 } else { -1 }
        }
    }
}

#[test]
fn reversal_uses_existing_contracts_not_mark_notional_divided_by_reference() {
    // Wallet/equity=1000, held=+2, mark=100, reference=60.
    // A -10% target is -1 contract after rounding; sell 3, not 5.
    let m = seeded(2);
    assert_eq!(
        signed_order(m.size_target_weight(target(-1, 10, 6000)).unwrap()),
        -3
    );
}

#[test]
fn targets_use_the_same_rounded_mark_value_as_the_account_with_coarse_money_units() {
    for held in [2, -2] {
        let mut cfg = config();
        cfg.scales.price_increment = 100;
        cfg.scales.money_increment = 5;
        let mut m = seeded_with(cfg, held);
        m.apply_mark("off-tick-mark", key(11), Some(10001)).unwrap();
        // 200.02 USDT rounds to the configured 0.05 money unit: 200.00.
        assert_eq!(m.perpetual_snapshot().unwrap().account.unrealized_pnl, 0);
        assert_eq!(
            signed_order(m.size_target_weight(target(0, 1, 10000)).unwrap()),
            -held
        );
        assert!(m.size_target_weight(target(0, 1, 10001)).is_err());
    }
}

#[test]
fn same_direction_target_can_require_buying_despite_zero_mark_notional_delta() {
    // +20% of 1000 at reference=60 is 3 contracts; already hold 2.
    let m = seeded(2);
    assert_eq!(
        signed_order(m.size_target_weight(target(1, 5, 6000)).unwrap()),
        1
    );
}

#[test]
fn smaller_target_rounds_final_position_toward_zero_not_the_close_order() {
    // +10% of 1000 at 100 is 1 contract. +11% is also 1 after lot rounding.
    let m = seeded(2);
    assert_eq!(
        signed_order(m.size_target_weight(target(11, 100, 10_000)).unwrap()),
        -1
    );
}

#[test]
fn target_below_one_contract_closes_the_existing_position() {
    let m = seeded(-2);
    assert_eq!(
        signed_order(m.size_target_weight(target(-1, 100, 14_000)).unwrap()),
        2
    );
}

#[test]
fn signed_targets_match_an_independent_integer_position_oracle() {
    // This oracle computes FINAL position, then subtracts actual contracts.
    // It does not mirror the old incremental-notional sizing formula.
    for held in [-3, -1, 0, 1, 3] {
        let m = seeded(held);
        let before = m.perpetual_snapshot().unwrap();
        for reference_price in [6000, 10_000, 14_000] {
            for numerator in [-20, -11, -10, -1, 0, 1, 10, 11, 20] {
                let final_contracts = 100_000_i64 * numerator / 100 / reference_price;
                let actual = signed_order(
                    m.size_target_weight(target(numerator, 100, reference_price))
                        .unwrap(),
                );
                assert_eq!(
                    held + actual,
                    final_contracts,
                    "held={held}, price={reference_price}, target={numerator}/100"
                );
                assert_eq!(
                    m.perpetual_snapshot().unwrap(),
                    before,
                    "sizing must be read-only"
                );
            }
        }
    }
}

#[test]
fn corrected_reversal_flows_through_the_shared_matcher_and_replays() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.sqlite");
    let source = "a".repeat(64);
    let cost = DeterministicExecutionCost::zero();
    let mut m =
        ExecutionMatcher::create_perpetual_journal(&path, config(), cost.clone(), &source).unwrap();
    m.apply_mark("mark", key(1), Some(10_000)).unwrap();
    m.admit(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
        event_id: "seed-submit".into(),
        order_id: "seed".into(),
        side: Side::Buy,
        quantity: 2,
        submitted_at: key(2),
        activation: key(3),
        reference: reference(10_000, 2),
        time_in_force: TimeInForce::IocMarket,
    })
    .unwrap();
    m.activate(market(10_000, 10)).unwrap();
    let TargetSizingOutcome::Order { intent, .. } =
        m.size_target_weight(target(-1, 10, 6000)).unwrap()
    else {
        panic!("missing reversal")
    };
    assert_eq!(intent.quantity, 3);
    m.admit(intent).unwrap();
    m.activate(market(6000, 30)).unwrap();
    let expected = m.perpetual_snapshot().unwrap();
    assert_eq!(expected.account.quantity, -1);
    assert_eq!(expected.account.wallet, 92_000);
    let head = m.journal_head().unwrap();
    drop(m);
    let replay =
        ExecutionMatcher::resume_perpetual_journal(&path, config(), cost, &source, head).unwrap();
    assert_eq!(replay.perpetual_snapshot().unwrap(), expected);
}

#[test]
fn fractional_contract_lots_round_the_final_target_and_expose_it_in_audit() {
    let mut cfg = config();
    cfg.scales.quantity_scale = 2;
    cfg.scales.quantity_increment = 5;
    cfg.scales.price_increment = 100;
    for held in [-205, 205] {
        let m = seeded_with(cfg.clone(), held);
        let sign = held.signum();
        let TargetSizingOutcome::Order { intent, audit } =
            m.size_target_weight(target(sign, 10, 6000)).unwrap()
        else {
            panic!("expected reduction")
        };
        assert_eq!(audit.rounded_target_quantity, Some(sign * 165));
        assert_eq!(intent.quantity, 40);
        assert_eq!(intent.side, if held > 0 { Side::Sell } else { Side::Buy });
        assert_eq!(audit.current_market_value, sign * 20_500);
        assert_eq!(audit.rounded_target_market_value, 2400);
    }
}

#[test]
fn target_quantity_preserves_money_and_price_scale_conversion() {
    let mut cfg = config();
    cfg.initial_wallet = 1_000_000;
    cfg.scales.money_scale = 3;
    let m = seeded_with(cfg, 2);
    let TargetSizingOutcome::Order { intent, audit } =
        m.size_target_weight(target(-1, 10, 6000)).unwrap()
    else {
        panic!("expected reversal")
    };
    assert_eq!(audit.rounded_target_quantity, Some(-1));
    assert_eq!((intent.side, intent.quantity), (Side::Sell, 3));
}

#[test]
fn deficit_account_can_flatten_but_cannot_size_a_new_risky_position() {
    let mut m = seeded(20);
    m.apply_mark("crash", key(15), Some(100)).unwrap();
    assert!(m.perpetual_snapshot().unwrap().account.equity < 0);
    assert!(matches!(
        m.size_target_weight(target(1, 1, 100)),
        Err(MatcherError::ValuationUnavailable)
    ));
    let TargetSizingOutcome::Order { intent, audit } =
        m.size_target_weight(target(0, 1, 100)).unwrap()
    else {
        panic!("expected flatten")
    };
    assert_eq!(audit.rounded_target_quantity, Some(0));
    assert_eq!(
        audit.reduction_reason.as_deref(),
        Some("exact_position_flatten")
    );
    assert_eq!((intent.side, intent.quantity), (Side::Sell, 20));
    m.admit_reduce_only(intent).unwrap();
    m.activate(market(100, 30)).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 0);
}

#[test]
fn invalid_or_future_inputs_and_overflow_leave_finances_unchanged() {
    let m = seeded(2);
    let before = m.perpetual_snapshot().unwrap();
    let mut future = target(-1, 10, 6000);
    future.reference.available_at = key(21);
    assert!(matches!(
        m.size_target_weight(future),
        Err(MatcherError::ReferenceUnavailable)
    ));
    assert!(matches!(
        m.size_target_weight(target(1, 0, 6000)),
        Err(MatcherError::TargetWeightInvalid)
    ));
    assert!(matches!(
        m.size_target_weight(target(i64::MAX, 1, 1)),
        Err(MatcherError::Reducer(_))
    ));
    assert_eq!(m.perpetual_snapshot().unwrap(), before);
}
