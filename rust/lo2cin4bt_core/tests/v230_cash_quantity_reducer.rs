use lo2cin4bt_core::cash_quantity::{
    round_half_even, ApplyOutcome, Atom, CashQuantityReducer, EventEnvelope, ReducerConfig,
    ReducerError, ReducerEvent, ReducerIdentity, ScaleSpec, Side, ValuationSnapshot,
};

fn config() -> ReducerConfig {
    ReducerConfig {
        scales: ScaleSpec { money_scale: 2, price_scale: 2, quantity_scale: 0, money_increment: 1, price_increment: 1, quantity_increment: 1 },
        initial_cash: 1_000_000,
        identity: ReducerIdentity { execution_id: "exec-1".into(), candidate_id: "candidate-1".into(), account_id: "account-1".into(), strategy_id: "strategy-1".into(), base_currency: "USD".into(), instrument: "TEST".into() },
    }
}
fn reducer() -> CashQuantityReducer { CashQuantityReducer::new(config()).unwrap() }
fn env(id: &str, time: i64, sequence: u64) -> EventEnvelope { EventEnvelope { event_id: id.into(), effective_time: time, sequence, identity: config().identity } }
fn accepted(id: &str, order: &str, time: i64, sequence: u64, side: Side, qty: Atom) -> ReducerEvent { ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,  envelope: env(id, time, sequence), order_id: order.into(), side, requested_quantity: qty } }
#[expect(clippy::too_many_arguments, reason = "Keep the independent fill identity, exchange sequence, price and fee visible in fixtures")]
fn fill(id: &str, fill_id: &str, order: &str, time: i64, sequence: u64, qty: Atom, price: Atom, fee: Atom) -> ReducerEvent { ReducerEvent::Fill { envelope: env(id, time, sequence), fill_id: fill_id.into(), order_id: order.into(), quantity: qty, price, fee } }
fn cancel_requested(id: &str, order: &str, time: i64, sequence: u64) -> ReducerEvent { ReducerEvent::CancelRequested { envelope: env(id, time, sequence), order_id: order.into() } }
fn cancel_ack(id: &str, order: &str, time: i64, sequence: u64) -> ReducerEvent { ReducerEvent::CancelAcknowledged { envelope: env(id, time, sequence), order_id: order.into() } }
fn mark(id: &str, time: i64, sequence: u64, price: Option<Atom>) -> ReducerEvent { ReducerEvent::Mark { envelope: env(id, time, sequence), price } }

#[test]
fn t30_r05_accepted_order_fill_cancel_sequence_and_final_sell() {
    let mut r = reducer();
    r.apply(accepted("e1", "order-1", 1, 1, Side::Buy, 100)).unwrap();
    r.apply(fill("e2", "fill-1", "order-1", 2, 1, 40, 10_000, 400)).unwrap();
    assert_eq!(r.cash(), 599_600);
    assert_eq!(r.position().quantity, 40);
    assert_eq!(r.order("order-1").unwrap().remaining, 60);
    r.apply(cancel_requested("e3", "order-1", 3, 1)).unwrap();
    r.apply(cancel_ack("e4", "order-1", 4, 1)).unwrap();
    assert_eq!(r.order("order-1").unwrap().canceled, 60);
    r.apply(mark("e5", 5, 1, Some(10_200))).unwrap();
    assert_eq!(r.position().quantity, 40);
    r.apply(accepted("e6", "order-2", 6, 1, Side::Sell, 40)).unwrap();
    r.apply(fill("e7", "fill-2", "order-2", 7, 1, 40, 10_500, 420)).unwrap();
    assert_eq!(r.cash(), 1_019_180);
    assert_eq!(r.position().quantity, 0);
    assert_eq!(r.position().realized, 19_180);
    assert_eq!(r.position().closed_cycles, vec![1]);
}

#[test]
fn r06_marked_equity_and_missing_mark_is_unavailable() {
    let mut r = reducer();
    r.apply(accepted("e1", "order-1", 1, 1, Side::Buy, 40)).unwrap();
    r.apply(fill("e2", "fill-1", "order-1", 2, 1, 40, 10_000, 400)).unwrap();
    assert_eq!(r.valuation(), ValuationSnapshot::Unavailable { cash: 599_600, reason: "required_mark_unavailable" });
    r.apply(mark("e3", 3, 1, Some(10_200))).unwrap();
    assert_eq!(r.valuation(), ValuationSnapshot::Available { cash: 599_600, market_value: 408_000, unrealized: 7_600, equity: 1_007_600 });
    r.apply(mark("e4", 4, 1, None)).unwrap();
    assert!(matches!(r.valuation(), ValuationSnapshot::Unavailable { .. }));
    assert_eq!(r.position().quantity, 40);
}

#[test]
fn f2_f3_cash_only_equity_is_available_without_mark() {
    let r = reducer();
    assert_eq!(r.valuation(), ValuationSnapshot::Available { cash: 1_000_000, market_value: 0, unrealized: 0, equity: 1_000_000 });
}

#[test]
fn r07_pooled_basis_entry_fee_floor_and_residual_closure() {
    let mut r = reducer();
    r.apply(accepted("e1", "order-1", 1, 1, Side::Buy, 3)).unwrap();
    r.apply(fill("e2", "fill-1", "order-1", 2, 1, 3, 10_000, 100)).unwrap();
    assert_eq!(r.cash(), 969_900);
    assert_eq!(r.position().gross_basis, 30_000);
    assert_eq!(r.position().entry_fee_pool, 100);
    r.apply(accepted("e3", "order-2", 3, 1, Side::Sell, 1)).unwrap();
    r.apply(fill("e4", "fill-2", "order-2", 4, 1, 1, 11_000, 10)).unwrap();
    let p = r.position();
    assert_eq!(r.cash(), 980_890);
    assert_eq!(p.quantity, 2);
    assert_eq!(p.gross_basis, 20_000);
    assert_eq!(p.entry_fee_pool, 67);
    assert_eq!(p.realized, 957);
    r.apply(mark("e5", 5, 1, Some(11_000))).unwrap();
    assert_eq!(r.valuation(), ValuationSnapshot::Available { cash: 980_890, market_value: 22_000, unrealized: 1_933, equity: 1_002_890 });
    r.apply(accepted("e6", "order-3", 6, 1, Side::Sell, 2)).unwrap();
    r.apply(fill("e7", "fill-3", "order-3", 7, 1, 2, 11_000, 20)).unwrap();
    let p = r.position();
    assert_eq!(r.cash(), 1_002_870);
    assert_eq!(p.quantity, 0);
    assert_eq!(p.entry_fee_pool, 0);
    assert_eq!(p.gross_basis, 0);
    assert_eq!(p.realized, 2_870);
    assert_eq!(p.closed_cycles, vec![1]);
    r.apply(accepted("e8", "order-4", 8, 1, Side::Buy, 1)).unwrap();
    r.apply(fill("e9", "fill-4", "order-4", 9, 1, 1, 11_000, 0)).unwrap();
    assert_eq!(r.position().cycle_id, Some(2));
}

#[test]
fn t31_identical_duplicate_is_noop_conflict_preserves_state() {
    let mut r = reducer();
    let first = accepted("e1", "order-1", 1, 1, Side::Buy, 10);
    r.apply(first.clone()).unwrap();
    assert_eq!(r.apply(first).unwrap(), ApplyOutcome::DuplicateNoop);
    let before = r.snapshot();
    assert_eq!(r.apply(accepted("e1", "order-1", 1, 1, Side::Buy, 11)), Err(ReducerError::EventConflict));
    assert_eq!(r.snapshot(), before);
    r.apply(fill("e2", "fill-1", "order-1", 2, 1, 2, 10_000, 0)).unwrap();
    let fill_before = r.snapshot();
    assert_eq!(r.apply(fill("e3", "fill-1", "order-1", 3, 1, 3, 10_000, 0)), Err(ReducerError::DuplicateFillConflict));
    assert_eq!(r.snapshot(), fill_before);
}

#[test]
fn t31_unknown_order_and_overfill_reject_without_mutation() {
    let mut r = reducer();
    let before = r.snapshot();
    assert_eq!(r.apply(fill("e1", "fill-1", "missing", 1, 1, 1, 10_000, 0)), Err(ReducerError::UnknownOrder));
    assert_eq!(r.snapshot(), before);
    r.apply(accepted("e2", "order-1", 2, 1, Side::Buy, 2)).unwrap();
    let before = r.snapshot();
    assert_eq!(r.apply(fill("e3", "fill-2", "order-1", 3, 1, 3, 10_000, 0)), Err(ReducerError::Overfill));
    assert_eq!(r.snapshot(), before);
}

#[test]
fn t32_cancel_pending_fill_ordering_and_terminal_rejection() {
    let mut r = reducer();
    r.apply(accepted("e1", "order-1", 1, 1, Side::Buy, 10)).unwrap();
    r.apply(cancel_requested("e2", "order-1", 2, 1)).unwrap();
    r.apply(fill("e3", "fill-1", "order-1", 3, 1, 4, 10_000, 0)).unwrap();
    assert_eq!(r.order("order-1").unwrap().remaining, 6);
    r.apply(cancel_ack("e4", "order-1", 4, 1)).unwrap();
    assert_eq!(r.order("order-1").unwrap().canceled, 6);
    let before = r.snapshot();
    assert_eq!(r.apply(fill("e5", "fill-2", "order-1", 5, 1, 1, 10_000, 0)), Err(ReducerError::Overfill));
    assert_eq!(r.snapshot(), before);
}

#[test]
fn t33_no_fill_has_no_position_and_over_sell_rejects() {
    let mut r = reducer();
    r.apply(accepted("e1", "order-1", 1, 1, Side::Buy, 10)).unwrap();
    assert_eq!(r.position().quantity, 0);
    r.apply(accepted("e2", "order-2", 2, 1, Side::Sell, 1)).unwrap();
    let before = r.snapshot();
    assert_eq!(r.apply(fill("e3", "fill-1", "order-2", 3, 1, 1, 10_000, 0)), Err(ReducerError::OverSell));
    assert_eq!(r.snapshot(), before);
}

#[test]
fn t34_event_stream_replay_matches_state_and_valuation() {
    let mut original = reducer();
    for event in [accepted("e1", "order-1", 1, 1, Side::Buy, 2), fill("e2", "fill-1", "order-1", 2, 1, 2, 10_000, 0), mark("e3", 3, 1, Some(10_100))] { r_apply(&mut original, event); }
    let stream = original.events().to_vec();
    let expected = original.snapshot();
    let mut replayed = reducer();
    for event in stream { r_apply(&mut replayed, event); }
    assert_eq!(replayed.snapshot(), expected);
    assert_eq!(replayed.valuation(), original.valuation());
}

fn r_apply(reducer: &mut CashQuantityReducer, event: ReducerEvent) { reducer.apply(event).unwrap(); }

#[test]
fn identity_scope_and_reorder_reject_without_mutation() {
    let mut r = reducer();
    let mut wrong = env("e1", 1, 1);
    wrong.identity.account_id = "other-account".into();
    let event = ReducerEvent::AcceptedOrder { cash_budget_limit_atoms: None, order_metadata: None,  envelope: wrong, order_id: "order-1".into(), side: Side::Buy, requested_quantity: 1 };
    assert_eq!(r.apply(event), Err(ReducerError::ScopeMismatch("account_id")));
    r.apply(accepted("e2", "order-1", 2, 1, Side::Buy, 1)).unwrap();
    let before = r.snapshot();
    assert_eq!(r.apply(fill("e3", "fill-1", "order-1", 1, 1, 1, 10_000, 0)), Err(ReducerError::Causality));
    assert_eq!(r.snapshot(), before);
}

#[test]
fn half_even_ties_and_invalid_precision_are_explicit() {
    assert_eq!(round_half_even(5, 2).unwrap(), 2);
    assert_eq!(round_half_even(7, 2).unwrap(), 4);
    assert_eq!(round_half_even(-5, 2).unwrap(), -2);
    assert_eq!(round_half_even(-7, 2).unwrap(), -4);
    let mut r = CashQuantityReducer::new(ReducerConfig { scales: ScaleSpec { money_scale: 0, price_scale: 0, quantity_scale: 0, money_increment: 3, price_increment: 1, quantity_increment: 1 }, initial_cash: 300, identity: config().identity }).unwrap();
    r.apply(accepted("e1", "order-1", 1, 1, Side::Buy, 1)).unwrap();
    assert_eq!(r.apply(fill("e2", "fill-1", "order-1", 2, 1, 1, 1, 0)), Err(ReducerError::Precision("consideration_precision")));
}

#[test]
fn config_rejects_price_quantity_increment_not_representable_in_money_scale() {
    let mut invalid = config();
    invalid.scales.money_scale = 0;
    invalid.scales.price_scale = 2;
    invalid.scales.quantity_scale = 0;
    invalid.scales.price_increment = 1;
    invalid.scales.quantity_increment = 1;
    assert!(matches!(CashQuantityReducer::new(invalid), Err(ReducerError::Precision("price_quantity_increment"))));
}

#[test]
fn overflow_unrepresentable_precision_and_zero_fill_are_rejected() {
    let mut r = reducer();
    r.apply(accepted("e1", "order-1", 1, 1, Side::Buy, i64::MAX)).unwrap();
    let before = r.snapshot();
    assert_eq!(r.apply(fill("e2", "fill-1", "order-1", 2, 1, i64::MAX, i64::MAX, 0)), Err(ReducerError::Overflow));
    assert_eq!(r.snapshot(), before);
    let mut zero = config();
    zero.scales.quantity_scale = 9;
    assert!(matches!(CashQuantityReducer::new(zero), Err(ReducerError::Precision("price_quantity_increment"))));
    let mut r = reducer();
    r.apply(accepted("e3", "order-2", 3, 1, Side::Buy, 1)).unwrap();
    let before = r.snapshot();
    assert_eq!(r.apply(fill("e4", "fill-2", "order-2", 4, 1, 1, 0, 0)), Err(ReducerError::InvalidValue("fill_price")));
    assert_eq!(r.snapshot(), before);
}

#[test]
fn buy_late_overflow_rejects_without_mutating_snapshot_or_event_cursor() {
    let max = i64::MAX;
    let mut c = config();
    c.scales = ScaleSpec { money_scale: 0, price_scale: 0, quantity_scale: 0, money_increment: 1, price_increment: 1, quantity_increment: 1 };
    c.initial_cash = max;
    let mut r = CashQuantityReducer::new(c).unwrap();
    r.apply(accepted("e1", "buy-large", 1, 1, Side::Buy, max - 1)).unwrap();
    r.apply(fill("e2", "fill-large", "buy-large", 2, 1, max - 1, 1, 0)).unwrap();
    r.apply(accepted("e3", "sell-one", 3, 1, Side::Sell, 1)).unwrap();
    r.apply(fill("e4", "fill-sell", "sell-one", 4, 1, 1, max - 1, 0)).unwrap();
    r.apply(accepted("e5", "buy-overflow", 5, 1, Side::Buy, 3)).unwrap();
    let before = r.snapshot();
    let events_before = r.events().to_vec();
    assert_eq!(r.apply(fill("e6", "fill-overflow", "buy-overflow", 6, 1, 3, 1, 0)), Err(ReducerError::Overflow));
    assert_eq!(r.snapshot(), before);
    assert_eq!(r.events(), events_before.as_slice());
}

#[test]
fn sell_late_overflow_rejects_without_mutating_snapshot_or_event_cursor() {
    let max = i64::MAX;
    let mut c = config();
    c.scales = ScaleSpec { money_scale: 0, price_scale: 0, quantity_scale: 0, money_increment: 1, price_increment: 1, quantity_increment: 1 };
    c.initial_cash = 1;
    let mut r = CashQuantityReducer::new(c).unwrap();
    r.apply(accepted("e1", "buy-seed", 1, 1, Side::Buy, 1)).unwrap();
    r.apply(fill("e2", "fill-seed", "buy-seed", 2, 1, 1, 1, 0)).unwrap();
    r.apply(accepted("e3", "sell-seed", 3, 1, Side::Sell, 1)).unwrap();
    r.apply(fill("e4", "fill-seed-sell", "sell-seed", 4, 1, 1, max, 0)).unwrap();
    r.apply(accepted("e5", "buy-replenish", 5, 1, Side::Buy, 3)).unwrap();
    r.apply(fill("e6", "fill-replenish", "buy-replenish", 6, 1, 3, 1, 0)).unwrap();
    r.apply(accepted("e7", "sell-overflow", 7, 1, Side::Sell, 1)).unwrap();
    let before = r.snapshot();
    let events_before = r.events().to_vec();
    assert_eq!(r.apply(fill("e8", "fill-overflow", "sell-overflow", 8, 1, 1, 3, 0)), Err(ReducerError::Overflow));
    assert_eq!(r.snapshot(), before);
    assert_eq!(r.events(), events_before.as_slice());
}

#[test]
fn f3b2_sell_fee_above_gross_is_allowed_when_final_cash_stays_nonnegative() {
    let mut c = config();
    c.initial_cash = 50_000;
    let mut r = CashQuantityReducer::new(c).unwrap();
    r.apply(accepted("e1", "buy", 1, 1, Side::Buy, 1)).unwrap();
    r.apply(fill("e2", "buy-fill", "buy", 2, 1, 1, 10_000, 0)).unwrap();
    r.apply(accepted("e3", "sell", 3, 1, Side::Sell, 1)).unwrap();
    assert_eq!(r.apply(fill("e4", "sell-fill", "sell", 4, 1, 1, 9_900, 10_099)), Ok(ApplyOutcome::Applied));
    assert_eq!(r.cash(), 39_801);
    assert_eq!(r.position().quantity, 0);
    assert_eq!(r.position().realized, -10_199);
    assert_eq!(r.position().gross_basis, 0);
    assert_eq!(r.position().entry_fee_pool, 0);
    assert_eq!(r.position().closed_cycles, vec![1]);
    assert_eq!(r.snapshot().last_effective_time, Some(4));
    assert_eq!(r.snapshot().last_sequence, Some(1));
    assert_eq!(r.events().len(), 4);
}

#[test]
fn f3b2_sell_fee_above_gross_rejects_only_when_final_cash_would_be_negative_without_mutation() {
    let mut c = config();
    c.initial_cash = 10_100;
    let mut r = CashQuantityReducer::new(c).unwrap();
    r.apply(accepted("e1", "buy", 1, 1, Side::Buy, 1)).unwrap();
    r.apply(fill("e2", "buy-fill", "buy", 2, 1, 1, 10_000, 0)).unwrap();
    r.apply(accepted("e3", "sell", 3, 1, Side::Sell, 1)).unwrap();
    let before = r.snapshot();
    let events_before = r.events().to_vec();
    assert_eq!(r.apply(fill("e4", "sell-fill", "sell", 4, 1, 1, 9_900, 10_099)), Err(ReducerError::NegativeCash));
    assert_eq!(r.snapshot(), before);
    assert_eq!(r.events(), events_before.as_slice());
    assert_eq!(r.snapshot().last_effective_time, Some(3));
    assert_eq!(r.snapshot().last_sequence, Some(1));
}
