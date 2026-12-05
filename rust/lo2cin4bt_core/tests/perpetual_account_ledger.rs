use cash_quantity::{EventEnvelope, ReducerIdentity, ScaleSpec, Side};
use lo2cin4bt_core::{cash_quantity, perpetual_account, perpetual_account_data};
use perpetual_account::*;

fn config() -> Config {
    Config {
        scales: ScaleSpec {
            money_scale: 2,
            price_scale: 2,
            quantity_scale: 0,
            money_increment: 1,
            price_increment: 1,
            quantity_increment: 1,
        },
        identity: ReducerIdentity {
            execution_id: "run".into(),
            candidate_id: "candidate".into(),
            account_id: "account".into(),
            strategy_id: "arbitrary-block-config".into(),
            base_currency: "USDT".into(),
            instrument: "ANYUSDT".into(),
        },
        initial_wallet: 100000,
        initial_margin_bps: 2500,
        maintenance_margin_bps: 500,
        terms_policy: "explicit_simulation_assumption.v1".into(),
        max_mark_age_ns: 100,
        same_timestamp: SameTimestampPolicy::FundingBeforeFill,
        max_events: 1000,
    }
}
fn event(seq: u64, time: i64, kind: EventKind) -> Event {
    Event {
        envelope: EventEnvelope {
            event_id: format!("event-{seq}"),
            effective_time: time,
            sequence: seq,
            identity: config().identity,
        },
        kind,
    }
}
fn mark(seq: u64, time: i64, price: i64) -> Event {
    event(seq, time, EventKind::Mark { price })
}
fn fill(seq: u64, time: i64, side: Side, quantity: i64, price: i64, fee: i64) -> Event {
    event(
        seq,
        time,
        EventKind::Fill {
            order_id: format!("order-{seq}"),
            fill_id: format!("fill-{seq}"),
            side,
            quantity,
            price,
            fee,
        },
    )
}
fn funding(seq: u64, time: i64, rate: i64, price: i64) -> Event {
    event(
        seq,
        time,
        EventKind::Funding {
            settlement_id: format!("settlement-{time}"),
            rate_numerator: rate,
            rate_scale: 2,
            mark_price: price,
        },
    )
}

#[test]
fn long_partial_close_reverse_short_and_funding_reconcile() {
    let mut ledger = PerpetualAccount::new(config()).unwrap();
    let events = vec![
        mark(1, 1, 10000),
        fill(2, 2, Side::Buy, 4, 10000, 40),
        funding(3, 3, 1, 10500),
        fill(4, 4, Side::Sell, 1, 11000, 11),
        fill(5, 5, Side::Sell, 5, 9000, 45),
        funding(6, 6, 1, 9000),
        funding(7, 7, -1, 9000),
        fill(8, 8, Side::Buy, 2, 8000, 16),
    ];
    let expected = [
        (100000, 0, 0),
        (99960, 4, 40000),
        (99540, 4, 40000),
        (100529, 3, 30000),
        (97484, -2, 18000),
        (97664, -2, 18000),
        (97484, -2, 18000),
        (99468, 0, 0),
    ];
    for (item, (wallet, quantity, basis)) in events.iter().cloned().zip(expected) {
        let receipt = ledger.apply(item).unwrap().unwrap();
        assert_eq!(
            (
                receipt.after.wallet,
                receipt.after.quantity,
                receipt.after.entry_basis
            ),
            (wallet, quantity, basis)
        );
        assert_eq!(
            receipt.after.wallet,
            100000 + receipt.after.realized_pnl - receipt.after.fees + receipt.after.funding_net
        );
    }
    let final_state = ledger.snapshot().unwrap();
    assert_eq!(final_state.realized_pnl, 0);
    assert_eq!(final_state.fees, 112);
    assert_eq!(final_state.funding_net, -420);
    assert_eq!(final_state.initial_margin, 0);
    assert_eq!(
        PerpetualAccount::replay(config(), &events)
            .unwrap()
            .snapshot()
            .unwrap(),
        final_state
    );
    assert!(ledger.apply(events[1].clone()).unwrap().is_none());
    assert_eq!(ledger.snapshot().unwrap(), final_state);
}

#[test]
fn entry_principal_is_not_a_cash_payment_and_mark_drives_equity() {
    let mut ledger = PerpetualAccount::new(config()).unwrap();
    ledger.apply(mark(1, 1, 10000)).unwrap();
    ledger.apply(fill(2, 2, Side::Sell, 2, 10000, 20)).unwrap();
    ledger.apply(mark(3, 3, 9000)).unwrap();
    let s = ledger.snapshot().unwrap();
    assert_eq!(
        (s.wallet, s.unrealized_pnl, s.equity),
        (99980, 2000, 101980)
    );
    assert_eq!(
        (
            s.initial_margin,
            s.maintenance_margin,
            s.available_after_position_margin
        ),
        (4500, 900, 97480)
    );
}

#[test]
fn partial_basis_rounding_releases_every_atom_on_final_close() {
    let mut ledger = PerpetualAccount::new(config()).unwrap();
    for e in [
        mark(1, 1, 10000),
        fill(2, 2, Side::Buy, 1, 10000, 0),
        fill(3, 3, Side::Buy, 2, 10100, 0),
        fill(4, 4, Side::Sell, 1, 10200, 0),
    ] {
        ledger.apply(e).unwrap();
    }
    assert_eq!(ledger.snapshot().unwrap().entry_basis, 20133);
    assert_eq!(ledger.snapshot().unwrap().realized_pnl, 133);
    ledger.apply(fill(5, 5, Side::Sell, 2, 10200, 0)).unwrap();
    assert_eq!(ledger.snapshot().unwrap().realized_pnl, 400);
    assert_eq!(ledger.snapshot().unwrap().entry_basis, 0);
}

#[test]
fn insufficient_margin_conflicts_and_bad_events_are_atomic() {
    let mut ledger = PerpetualAccount::new(config()).unwrap();
    ledger.apply(mark(1, 1, 10000)).unwrap();
    let before = ledger.snapshot().unwrap();
    assert!(ledger.apply(fill(2, 2, Side::Buy, 41, 10000, 0)).is_err());
    assert_eq!(ledger.snapshot().unwrap(), before);
    let accepted = fill(2, 2, Side::Buy, 1, 10000, 0);
    ledger.apply(accepted.clone()).unwrap();
    let before = ledger.snapshot().unwrap();
    let mut duplicate = accepted.clone();
    duplicate.envelope.event_id = "renamed".into();
    for bad in [
        duplicate,
        fill(3, 1, Side::Sell, 1, 10000, 0),
        fill(3, 103, Side::Buy, 1, 10000, 0),
        fill(3, 3, Side::Sell, 0, 10000, 0),
        mark(3, 3, 0),
    ] {
        assert!(ledger.apply(bad).is_err());
        assert_eq!(ledger.snapshot().unwrap(), before);
    }
    ledger.apply(fill(3, 3, Side::Sell, 1, 10000, 0)).unwrap();
}

#[test]
fn funding_order_at_equal_timestamp_is_explicit_and_replayable() {
    let mut first = PerpetualAccount::new(config()).unwrap();
    first.apply(mark(1, 10, 10000)).unwrap();
    first.apply(funding(2, 10, 1, 10000)).unwrap();
    first.apply(fill(3, 10, Side::Buy, 1, 10000, 0)).unwrap();
    assert_eq!(first.snapshot().unwrap().funding_net, 0);
    assert!(first.apply(funding(4, 10, 1, 10000)).is_err());
    let mut cfg = config();
    cfg.same_timestamp = SameTimestampPolicy::FillBeforeFunding;
    let mut second = PerpetualAccount::new(cfg).unwrap();
    for e in [
        mark(1, 10, 10000),
        fill(2, 10, Side::Buy, 1, 10000, 0),
        funding(3, 10, 1, 10000),
    ] {
        second.apply(e).unwrap();
    }
    assert_eq!(second.snapshot().unwrap().funding_net, -100);
}

#[test]
fn maintenance_breach_is_reported_and_reductions_do_not_hide_deficits() {
    let mut cfg = config();
    cfg.initial_wallet = 10000;
    let mut ledger = PerpetualAccount::new(cfg).unwrap();
    for e in [
        mark(1, 1, 10000),
        fill(2, 2, Side::Buy, 3, 10000, 0),
        mark(3, 3, 6000),
    ] {
        ledger.apply(e).unwrap();
    }
    assert!(ledger.snapshot().unwrap().liquidation_required);
    let before = ledger.snapshot().unwrap();
    assert!(ledger.apply(fill(4, 4, Side::Buy, 1, 6000, 0)).is_err());
    assert_eq!(ledger.snapshot().unwrap(), before);
    ledger.apply(fill(4, 4, Side::Sell, 3, 6000, 0)).unwrap();
    let s = ledger.snapshot().unwrap();
    assert_eq!((s.quantity, s.wallet, s.equity), (0, -2000, -2000));
    assert!(!s.liquidation_required);
}

#[test]
fn decimal_input_adapter_keeps_milliseconds_and_rejects_early_access() {
    use perpetual_account_data::{FundingEvent, MarkBar};
    let data = FundingEvent {
        symbol: "ANYUSDT".into(),
        funding_time_ms: 60006,
        rate: "0.010000000000000000".into(),
        settlement_mark: "100.00000000".into(),
        rate_type: None, mark_source: None,
    };
    let envelope = event(3, 60006000000, EventKind::Mark { price: 1 }).envelope;
    let e = Event::from_funding(envelope.clone(), &data, &config().scales).unwrap();
    let mut cfg = config();
    cfg.max_mark_age_ns = 100000000000;
    let mut ledger = PerpetualAccount::new(cfg).unwrap();
    ledger.apply(mark(1, 1, 10000)).unwrap();
    ledger.apply(fill(2, 2, Side::Buy, 1, 10000, 0)).unwrap();
    ledger.apply(e.clone()).unwrap();
    assert_eq!(ledger.snapshot().unwrap().funding_net, -100);
    let mut early = envelope.clone();
    early.effective_time -= 1;
    assert!(Event::from_funding(early, &data, &config().scales).is_err());
    let mut changed = data.clone();
    changed.symbol = "DIFFERENTUSDT".into();
    assert!(Event::from_funding(envelope.clone(), &changed, &config().scales).is_err());
    changed = data.clone();
    changed.settlement_mark = "100.001".into();
    assert!(Event::from_funding(envelope.clone(), &changed, &config().scales).is_err());
    changed = data.clone();
    changed.rate_type = Some("unknown-adjustment".into());
    assert!(Event::from_funding(envelope.clone(), &changed, &config().scales).is_err());
    let mut duplicate = e.clone();
    duplicate.envelope.event_id = "different-id".into();
    duplicate.envelope.sequence += 1;
    assert_eq!(ledger.apply(duplicate).unwrap_err(), Error::Conflict);
    let bar = MarkBar {
        symbol: "ANYUSDT".into(),
        open_time_ms: 0,
        close_time_ms: 59999,
        available_at_proxy_ms: 60000,
        open: "100".into(),
        high: "101".into(),
        low: "99".into(),
        close: "100.01".into(),
    };
    let mut env = envelope;
    env.effective_time = 60000000000;
    assert!(Event::from_mark_bar(env.clone(), &bar, &config().scales).is_ok());
    env.effective_time -= 1;
    assert!(Event::from_mark_bar(env, &bar, &config().scales).is_err());
}

#[test]
fn fractional_quantities_funding_rounding_and_margin_ceiling_are_exact() {
    for (side, rate, wallet_delta) in [
        (Side::Buy, 5, 0),
        (Side::Sell, 5, 0),
        (Side::Buy, 15, -2),
        (Side::Sell, 15, 2),
    ] {
        let mut cfg = config();
        cfg.scales.quantity_scale = 2;
        cfg.scales.price_increment = 100; // 1 cent quantity at whole-dollar trade ticks.
        let mut ledger = PerpetualAccount::new(cfg).unwrap();
        ledger.apply(mark(1, 1, 10000)).unwrap();
        ledger.apply(fill(2, 2, side, 1, 10000, 0)).unwrap();
        let e = event(
            3,
            3,
            EventKind::Funding {
                settlement_id: "tiny".into(),
                rate_numerator: rate,
                rate_scale: 3,
                mark_price: 10000,
            },
        );
        assert_eq!(
            ledger.apply(e).unwrap().unwrap().funding_delta,
            wallet_delta
        );
        ledger.apply(mark(4, 4, 10001)).unwrap(); // mark need not lie on trade ticks.
        assert_eq!(ledger.snapshot().unwrap().initial_margin, 26);
    }
}

#[test]
fn rejects_overflow_scope_conflicts_capacity_and_invalid_terms_without_mutation() {
    let mut cfg = config();
    cfg.max_events = 2;
    let mut ledger = PerpetualAccount::new(cfg).unwrap();
    assert_eq!(
        ledger
            .apply(fill(1, 1, Side::Buy, 1, 10000, 0))
            .unwrap_err(),
        Error::MissingMark
    );
    ledger.apply(mark(1, 1, 10000)).unwrap();
    let before = ledger.snapshot().unwrap();
    assert!(ledger
        .apply(fill(2, 2, Side::Buy, i64::MAX, i64::MAX, 0))
        .is_err());
    assert_eq!(ledger.snapshot().unwrap(), before);
    let mut wrong = fill(2, 2, Side::Buy, 1, 10000, 0);
    wrong.envelope.identity.account_id = "other".into();
    assert_eq!(ledger.apply(wrong).unwrap_err(), Error::Identity);
    assert_eq!(
        ledger.apply(mark(1, 1, 10001)).unwrap_err(),
        Error::Conflict
    );
    ledger.apply(fill(2, 2, Side::Buy, 1, 10000, -1)).unwrap();
    assert_eq!(ledger.snapshot().unwrap().wallet, 100001); // explicit rebate
    assert_eq!(
        ledger.apply(mark(3, 3, 10000)).unwrap_err(),
        Error::EventLimit
    );
    assert!(ledger.apply(mark(1, 1, 10000)).unwrap().is_none());
    for index in 0..5 {
        let mut cfg = config();
        match index {
            0 => cfg.terms_policy.clear(),
            1 => cfg.initial_margin_bps = 0,
            2 => cfg.maintenance_margin_bps = 2500,
            3 => cfg.identity.base_currency = "USD".into(),
            _ => cfg.max_mark_age_ns = -1,
        }
        assert!(PerpetualAccount::new(cfg).is_err());
    }
}

#[test]
fn independent_flat_roundtrip_oracle_covers_both_sides_and_many_prices() {
    for side in [Side::Buy, Side::Sell] {
        for entry in [10000, 12345, 20000] {
            for exit in [9000, 11111, 22000] {
                for quantity in [1, 2, 5] {
                    let mut ledger = PerpetualAccount::new(config()).unwrap();
                    let opposite = if side == Side::Buy {
                        Side::Sell
                    } else {
                        Side::Buy
                    };
                    for e in [
                        mark(1, 1, entry),
                        fill(2, 2, side, quantity, entry, 7),
                        fill(3, 3, opposite, quantity, exit, 9),
                    ] {
                        ledger.apply(e).unwrap();
                    }
                    let pnl = (exit - entry) * quantity * if side == Side::Buy { 1 } else { -1 };
                    let s = ledger.snapshot().unwrap();
                    assert_eq!(s.wallet, 100000 + pnl - 16);
                    assert_eq!(s.realized_pnl, pnl);
                    assert_eq!((s.quantity, s.entry_basis, s.initial_margin), (0, 0, 0));
                }
            }
        }
    }
}

#[test]
fn signed_cross_zero_events_match_independent_atom_oracle() {
    let rows: Vec<serde_json::Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/perpetual/signed-cross-zero-oracle.json"
    )).unwrap();
    let mut ledger = PerpetualAccount::new(config()).unwrap();
    for (i, row) in rows.iter().enumerate() {
        let seq = (i + 1) as u64;
        let time = seq as i64;
        let n = |field: &str| row[field].as_i64().unwrap();
        let amount = n("amount");
        let event = match row["action"].as_str().unwrap() {
            "mark" => mark(seq, time, n("quote")),
            "fund" => funding(seq, time, amount, n("quote")),
            "fill" => fill(seq, time, if amount > 0 { Side::Buy } else { Side::Sell },
                           amount.abs(), n("price"), n("fee")),
            other => panic!("unexpected oracle event {other}"),
        };
        let a = ledger.apply(event).unwrap().unwrap().after;
        assert_eq!([a.wallet, a.quantity, a.entry_basis, a.realized_pnl, a.fees, a.funding_net, a.equity],
                   [n("wallet"), n("quantity"), n("basis"), n("pnl"), n("fees"), n("funding"), n("equity")],
                   "journal entry {seq}");
    }
}
