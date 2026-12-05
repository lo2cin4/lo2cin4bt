use super::*;
use crate::cash_execution_matcher::DeterministicExecutionCost;
use crate::cash_quantity::{ReducerIdentity, ScaleSpec};
use perpetual_account::SameTimestampPolicy;

fn key(v: &str) -> WalletKey {
    WalletKey {
        venue_id: v.into(),
        wallet_id: "wallet".into(),
    }
}
fn term(v: &str, cash: i64) -> WalletSpec {
    WalletSpec {
        key: key(v),
        account: perpetual_account::Config {
            identity: ReducerIdentity {
                execution_id: "fixture".into(),
                candidate_id: "candidate".into(),
                account_id: "wallet".into(),
                strategy_id: "candidate".into(),
                base_currency: "USDT".into(),
                instrument: "PERP".into(),
            },
            scales: ScaleSpec {
                money_scale: 0,
                price_scale: 0,
                quantity_scale: 0,
                money_increment: 1,
                price_increment: 1,
                quantity_increment: 1,
            },
            initial_wallet: cash,
            initial_margin_bps: 1000,
            maintenance_margin_bps: 500,
            terms_policy: "fixed_fixture".into(),
            max_mark_age_ns: 1000,
            same_timestamp: SameTimestampPolicy::FundingBeforeFill,
            max_events: 1000,
        },
        cost: DeterministicExecutionCost::zero(),
    }
}
fn op(id: &str, time: i64, action: Action) -> Operation {
    Operation {
        id: id.into(),
        time_ns: time,
        sequence: 0,
        action,
    }
}
fn mark(id: &str, at: i64, venue: &str) -> Operation {
    op(
        id,
        at,
        Action::Mark {
            wallet: key(venue),
            quote: id.into(),
        },
    )
}
fn quotes(rows: &[(&str, &str, i64, i64, Option<i64>)]) -> Evidence {
    Evidence {
        quotes: rows
            .iter()
            .map(|(id, venue, time, price, capacity)| {
                (
                    (*id).into(),
                    Quote {
                        wallet: key(venue),
                        instrument: "PERP".into(),
                        source_ns: time - 2,
                        available_ns: time - 1,
                        raw_price: *price,
                        capacity: *capacity,
                    },
                )
            })
            .collect(),
        funding: BTreeMap::new(),
    }
}
fn targets(id: &str, at: i64, legs: &[(&str, i64, Option<&str>)]) -> Operation {
    op(
        id,
        at,
        Action::Target {
            legs: legs
                .iter()
                .map(|(venue, qty, q)| Leg {
                    wallet: key(venue),
                    target_quantity: *qty,
                    quote: q.map(str::to_owned),
                })
                .collect(),
        },
    )
}
fn funding(e: &mut Evidence, id: &str, at: i64, venue: &str, n: i64) -> Operation {
    e.funding.insert(
        id.into(),
        FundingInput {
            wallet: key(venue),
            settlement_id: id.into(),
            time_ns: at,
            source_ns: at - 2,
            available_ns: at - 1,
            numerator: n,
            rate_scale: 4,
        },
    );
    op(
        id,
        at,
        Action::Funding {
            wallet: key(venue),
            quote: id.into(),
            settlement_id: id.into(),
            numerator: n,
            rate_scale: 4,
        },
    )
}
fn base() -> (Plan, Evidence) {
    let mut e = quotes(&[
        ("a-mark", "A", 10, 10000, None),
        ("b-mark", "B", 15, 10000, None),
        ("a-fill", "A", 20, 10000, Some(1)),
        ("b-fill", "B", 20, 10000, Some(1)),
        ("a-fund", "A", 30, 10000, None),
        ("b-fund", "B", 40, 10000, None),
    ]);
    let p = Plan {
        wallets: vec![term("A", 2000), term("B", 4000)],
        operations: vec![
            mark("a-mark", 10, "A"),
            mark("b-mark", 15, "B"),
            targets(
                "trade",
                20,
                &[("A", 1, Some("a-fill")), ("B", -1, Some("b-fill"))],
            ),
            funding(&mut e, "a-fund", 30, "A", 1),
            funding(&mut e, "b-fund", 40, "B", 3),
        ],
    };
    (p, e)
}
fn state(row: &Value, index: usize) -> &Value {
    &row["wallets"][index]["snapshot"]["account"]
}

#[test]
fn c2_101_two_scoped_wallets_funding_by_independent_clock_and_readonly_nav() {
    let (plan, e) = base();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("portfolio.sqlite");
    let actual = execute(&plan, &e, b"two", &path, &|| false).unwrap();
    let p = &actual["terminal"];
    assert_eq!(p["gross_exposure_atoms"], "20000");
    assert_eq!(p["funding_net_atoms"], "2");
    assert_eq!(p["nav_atoms"], "6002");
    assert_eq!(state(p, 0)["funding_net"], -1);
    assert_eq!(state(p, 1)["funding_net"], 3);
    println!("notional_A=10000 notional_B=10000 funding_A=-1 funding_B=3 portfolio_funding=2");
}

#[test]
fn c2_legging_and_isolated_liquidation_with_surplus_on_peer() {
    for partial in [false, true] {
        let (mut p, mut e) = base();
        p.wallets[0].account.initial_wallet = 1100;
        p.wallets[1].account.initial_wallet = if partial { 100_000_000 } else { 1 };
        p.operations.truncate(4);
        if partial {
            let Action::Target { legs } = &mut p.operations[2].action else {
                panic!()
            };
            legs[1].target_quantity = -2;
        }
        e.quotes.insert(
            "shock".into(),
            Quote {
                wallet: key("A"),
                instrument: "PERP".into(),
                source_ns: 48,
                available_ns: 49,
                raw_price: 8500,
                capacity: None,
            },
        );
        p.operations.push(mark("shock", 50, "A"));
        let mut data = Portfolio::new(&p, &e).unwrap();
        let mut sink = ExecutionJournal::create_in_memory(b"leg").unwrap();
        for event in &p.operations {
            data.commit(event, &mut sink).unwrap();
        }
        let view = data.projection().unwrap();
        assert_eq!(state(&view, 0)["quantity"], 1);
        assert!(state(&view, 0)["liquidation_required"].as_bool().unwrap());
        assert!(!state(&view, 1)["liquidation_required"].as_bool().unwrap());
        let rows = sink.group_members("trade").unwrap();
        let second: Value = serde_json::from_slice(&rows[1]).unwrap();
        assert_eq!(
            second["leg_status"],
            if partial {
                "partial_ioc"
            } else {
                "rejected_margin_or_mark"
            }
        );
        assert_eq!(state(&view, 1)["quantity"], if partial { -1 } else { 0 });
    }
}

#[test]
fn s2_property_wallet_transit_isolation() {
    crate::invariant_property_tests::cases("wallet_transit_isolation", |_, rng| {
        let wire = 1 + rng.below(2000) as i64;
        let fee = 1 + rng.below(17) as i64;
        let peer = 4000 + rng.below(900) as i64;
        let receiver = 1 + rng.below(40) as i64;
        let evidence = quotes(&[]);
        let plan = Plan {
            wallets: vec![term("A", receiver), term("B", peer)],
            operations: vec![
                op("wire", 20, Action::TransferInitiated {
                    from: key("B"), to: key("A"), amount: wire, fee, settle_at_ns: 50,
                }),
                op("settle", 50, Action::TransferSettled { transfer_id: "wire".into() }),
            ],
        };
        let mut portfolio = Portfolio::new(&plan, &evidence).unwrap();
        let mut journal = ExecutionJournal::create_in_memory(b"wave-s2-wallet").unwrap();
        let pending = portfolio.commit(&plan.operations[0], &mut journal).unwrap();
        assert_eq!(state(&pending["portfolio"], 0)["wallet"], receiver);
        assert_eq!(state(&pending["portfolio"], 1)["wallet"], peer - wire - fee);
        assert_eq!(pending["portfolio"]["in_transit_atoms"], wire.to_string());
        assert_eq!(pending["portfolio"]["nav_atoms"], (peer + receiver - fee).to_string());
        let settled = portfolio.commit(&plan.operations[1], &mut journal).unwrap();
        assert_eq!(state(&settled["portfolio"], 0)["wallet"], receiver + wire);
        assert_eq!(settled["portfolio"]["in_transit_atoms"], "0");
        assert_eq!(settled["portfolio"]["nav_atoms"], pending["portfolio"]["nav_atoms"]);
    });
}

#[test]
fn c2_transfer_is_neither_wallets_margin_until_explicit_settlement() {
    let e = quotes(&[
        ("a-mark", "A", 10, 10000, None),
        ("during", "A", 40, 10000, Some(1)),
        ("after", "A", 60, 10000, Some(1)),
    ]);
    let plan = Plan {
        wallets: vec![term("A", 1), term("B", 4000)],
        operations: vec![
            mark("a-mark", 10, "A"),
            op(
                "wire",
                20,
                Action::TransferInitiated {
                    from: key("B"),
                    to: key("A"),
                    amount: 1500,
                    fee: 7,
                    settle_at_ns: 50,
                },
            ),
            targets("during", 40, &[("A", 1, Some("during"))]),
            op(
                "settle",
                50,
                Action::TransferSettled {
                    transfer_id: "wire".into(),
                },
            ),
            targets("after", 60, &[("A", 1, Some("after"))]),
        ],
    };
    let mut data = Portfolio::new(&plan, &e).unwrap();
    let mut sink = ExecutionJournal::create_in_memory(b"transfer").unwrap();
    data.commit(&plan.operations[0], &mut sink).unwrap();
    let in_transit = data.commit(&plan.operations[1], &mut sink).unwrap();
    let in_transit = &in_transit["portfolio"];
    assert_eq!(in_transit["in_transit_atoms"], "1500");
    assert_eq!(state(in_transit, 1)["wallet"], 2493);
    assert_eq!(state(in_transit, 0)["wallet"], 1);
    assert_eq!(in_transit["nav_atoms"], "3994");
    let blocked = data.commit(&plan.operations[2], &mut sink).unwrap();
    assert_eq!(state(&blocked["portfolio"], 0)["quantity"], 0);
    let settled = data.commit(&plan.operations[3], &mut sink).unwrap();
    assert_eq!(settled["portfolio"]["in_transit_atoms"], "0");
    assert_eq!(state(&settled["portfolio"], 0)["wallet"], 1501);
    let traded = data.commit(&plan.operations[4], &mut sink).unwrap();
    assert_eq!(state(&traded["portfolio"], 0)["quantity"], 1);
    assert_eq!(traded["portfolio"]["nav_atoms"], "3994");
    for id in ["wire", "settle"] {
        let blob = sink.postings(id).unwrap().unwrap();
        let record: Value = serde_json::from_slice(&blob).unwrap();
        let mut sums = BTreeMap::new();
        for leg in record["postings"].as_array().unwrap() {
            *sums
                .entry((
                    leg["wallet"].as_str().unwrap(),
                    leg["unit"].as_str().unwrap(),
                ))
                .or_insert(0_i128) += leg["atoms"].as_str().unwrap().parse::<i128>().unwrap();
        }
        assert_eq!(sums.len(), 2);
        assert!(sums.values().all(|v| *v == 0));
    }
    println!("transit=1500 fee=7 margin_available_before=1 margin_available_after=1501 conservation_error=0");
}

#[test]
fn c2_group_second_leg_failure_rolls_back_and_retries_same_id() {
    let (p, e) = base();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("atomic.sqlite");
    let mut sink = ExecutionJournal::create(&path, b"rollback").unwrap();
    let mut state = Portfolio::new(&p, &e).unwrap();
    for op in &p.operations[..2] {
        state.commit(op, &mut sink).unwrap();
    }
    let old = sink.head();
    let before = state.projection().unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER c2_second_member BEFORE INSERT ON journal_wallet_members
        WHEN NEW.operation_key='trade' AND NEW.member_index=1
        BEGIN SELECT RAISE(ABORT,'injected second member failure'); END;",
    )
    .unwrap();
    assert!(state.commit(&p.operations[2], &mut sink).is_err());
    assert_eq!(sink.head(), old);
    assert_eq!(state.projection().unwrap(), before);
    assert!(sink.group_members("trade").unwrap().is_empty());
    let count: i64 = db
        .query_row(
            "SELECT count(*) FROM execution_journal_rows WHERE operation_key='trade'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    db.execute_batch("DROP TRIGGER c2_second_member").unwrap();
    let ok = state.commit(&p.operations[2], &mut sink).unwrap();
    assert_eq!(sink.group_members("trade").unwrap().len(), 2);
    let committed = sink.head();
    assert_eq!(state.commit(&p.operations[2], &mut sink).unwrap(), ok);
    assert_eq!(sink.head(), committed);
    for op in &p.operations[3..] {
        state.commit(op, &mut sink).unwrap();
    }
    sink.checkpoint_export().unwrap();
    verify(&p, &e, b"rollback", &path, &sink.head(), &|| false).unwrap();
}

#[test]
fn c2_member_missing_tampered_and_orphan_rows_fail_replay() {
    let (p, e) = base();
    for sql in [
        "UPDATE journal_wallet_members SET member_index=2 WHERE operation_key='trade' AND member_index=1",
        "UPDATE journal_wallet_members SET payload=x'00' WHERE operation_key='trade' AND member_index=1",
        "INSERT INTO journal_wallet_members SELECT 'absent-operation',0,payload FROM journal_wallet_members
           WHERE operation_key='trade' AND member_index=1",
    ] {
        let dir=tempfile::tempdir().unwrap();
        let path=dir.path().join("test.sqlite");
        execute(&p,&e,b"tamper",&path,&||false).unwrap();
        let mut state=Portfolio::new(&p,&e).unwrap();
        let mut clean=ExecutionJournal::create_in_memory(b"tamper").unwrap();
        for op in &p.operations{state.commit(op,&mut clean).unwrap();}
        let db=rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(sql).unwrap();
        drop(db);
        assert!(verify(&p,&e,b"tamper",&path,&clean.head(),&||false).is_err());
    }
}

#[test]
fn c2_binding_rejects_wrong_wallet_missing_terms_same_and_late_clocks() {
    let (p, e) = base();
    for ns in [20, 21] {
        let mut e = e.clone();
        e.quotes.get_mut("a-fill").unwrap().available_ns = ns;
        assert!(p.bind(&e).is_err());
    }
    let mut e = e.clone();
    e.quotes.get_mut("b-fill").unwrap().wallet = key("A");
    assert!(p.bind(&e).is_err());
    let mut p = p;
    p.wallets.pop();
    assert!(p.prepare().is_err());
}

#[test]
fn c2_liquidation_reduces_only_the_triggered_wallet_at_its_sealed_quote() {
    let (mut p, mut e) = base();
    p.wallets[0].account.initial_wallet = 1100;
    p.wallets[1].account.initial_wallet = 100_000_000;
    let row = |price: Atom, at: i64, cap: Option<Atom>| Quote {
        wallet: key("A"),
        instrument: "PERP".into(),
        source_ns: at - 2,
        available_ns: at - 1,
        raw_price: price,
        capacity: cap,
    };
    e.quotes.insert("shock".into(), row(8_500, 50, None));
    e.quotes.insert("exit".into(), row(8_500, 60, Some(1)));
    p.operations.push(mark("shock", 50, "A"));
    p.operations.push(op(
        "liquidate",
        60,
        Action::Liquidate {
            wallet: key("A"),
            quote: "exit".into(),
        },
    ));
    let dir = tempfile::tempdir().unwrap();
    let out = execute(
        &p,
        &e,
        b"liquidation",
        &dir.path().join("liq.sqlite"),
        &|| false,
    )
    .unwrap();
    let last = &out["terminal"];
    assert_eq!(state(last, 0)["quantity"], 0);
    assert_eq!(state(last, 0)["wallet"], -401);
    assert_eq!(state(last, 1)["quantity"], -1);
    assert_eq!(state(last, 1)["wallet"], 100_000_003);
}
