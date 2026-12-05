use super::*;

fn plan() -> (FuturePlan, FutureEvidence) {
    let actions = vec![
        (
            "open",
            40,
            "2024-01-02",
            Action::Target {
                instrument: "near".into(),
                quantity: 1,
                quote: "open".into(),
            },
        ),
        (
            "settle-first",
            50,
            "2024-01-02",
            Action::Settle {
                instrument: "near".into(),
                settlement: "settle-first".into(),
            },
        ),
        (
            "mark",
            80,
            "2024-01-03",
            Action::Mark {
                instrument: "near".into(),
                quote: "mark".into(),
            },
        ),
        (
            "settle-up",
            90,
            "2024-01-03",
            Action::Settle {
                instrument: "near".into(),
                settlement: "settle-up".into(),
            },
        ),
        (
            "roll",
            100,
            "2024-01-04",
            Action::Roll {
                from: "near".into(),
                to: "far".into(),
                close_quote: "roll-old".into(),
                open_quote: "roll-new".into(),
            },
        ),
        (
            "settle-far",
            110,
            "2024-01-04",
            Action::Settle {
                instrument: "far".into(),
                settlement: "settle-far".into(),
            },
        ),
        (
            "expiry",
            200,
            "2024-01-05",
            Action::Expire {
                instrument: "far".into(),
                settlement: "expiry".into(),
                delivery_invoice: None,
            },
        ),
    ];
    let operations = actions
        .into_iter()
        .enumerate()
        .map(|(index, (id, cutoff_ns, session, action))| Operation {
            id: id.into(),
            cutoff_ns,
            sequence: index as u64,
            session: session.into(),
            action,
        })
        .collect();
    let terms = |symbol: &str, expiry_ns| FutureTerms {
        instrument: symbol.into(),
        currency: "USD".into(),
        underlying: "basket".into(),
        multiplier: 50,
        tick: 1,
        lot: 1,
        expiry_ns,
        settlement: Settlement::Cash,
    };
    let plan = FuturePlan {
        account: FutureAccount {
            wallet: "wallet".into(),
            currency: "USD".into(),
            starting_cash_atoms: 10_000,
            initial_margin_bps: 1_000,
            maintenance_margin_bps: 500,
            fee_per_contract_atoms: 3,
            max_positions: 2,
            max_gross_bps: 100_000,
            allow_short: true,
        },
        contracts: vec![terms("near", 140), terms("far", 200)],
        calendar_id: "EXPLICIT".into(),
        strategy_id: "anonymous-case".into(),
        operations,
    };
    let evidence = FutureEvidence {
        calendar_id: "EXPLICIT".into(),
        sessions: BTreeMap::from([
            ("2024-01-02".into(), 50),
            ("2024-01-03".into(), 90),
            ("2024-01-04".into(), 110),
            ("2024-01-05".into(), 200),
        ]),
        prices: [
            ("open", "near", 100, PriceKind::Execution, 0),
            ("settle-first", "near", 100, PriceKind::Settlement, 1),
            ("mark", "near", 102, PriceKind::Mark, 2),
            ("settle-up", "near", 102, PriceKind::Settlement, 3),
            ("roll-old", "near", 102, PriceKind::Execution, 4),
            ("roll-new", "far", 107, PriceKind::Execution, 4),
            ("settle-far", "far", 107, PriceKind::Settlement, 5),
            ("expiry", "far", 106, PriceKind::Settlement, 6),
        ]
        .into_iter()
        .map(|(key, instrument, price_atoms, kind, index)| {
            let op = &plan.operations[index];
            (
                key.into(),
                Price {
                    instrument: instrument.into(),
                    price_atoms,
                    kind,
                    session: op.session.clone(),
                    source_ns: op.cutoff_ns - 2,
                    available_ns: op.cutoff_ns - 1,
                },
            )
        })
        .collect(),
        strategy_nav: vec![],
        growth: BTreeMap::new(),
        deviations: BTreeMap::new(),
    };
    (plan, evidence)
}

#[test]
fn s2_property_variation_and_roll() {
    crate::invariant_property_tests::cases("futures_variation_roll", |_, rng| {
        let (mut plan, mut evidence) = plan();
        let multiplier = (1 + rng.below(100)) as i64;
        let move_near = (1 + rng.below(14)) as i64;
        let far = (100 + rng.below(300)) as i64;
        let fee = (1 + rng.below(10)) as i64;
        plan.account.fee_per_contract_atoms = fee;
        for contract in &mut plan.contracts { contract.multiplier = multiplier; }
        for key in ["mark", "settle-up", "roll-old"] {
            evidence.prices.get_mut(key).unwrap().price_atoms = 100 + move_near;
        }
        for key in ["roll-new", "settle-far"] {
            evidence.prices.get_mut(key).unwrap().price_atoms = far;
        }
        evidence.prices.get_mut("expiry").unwrap().price_atoms = far - 1;
        let mut book = FutureBook::new(bound(&plan, &evidence)).unwrap();
        let mut sink = ExecutionJournal::create_in_memory(b"wave-s2-futures").unwrap();
        for operation in &plan.operations[..4] { book.apply(operation, &mut sink).unwrap(); }
        assert_eq!(book.state.cash, i128::from(10_000 - fee + move_near * multiplier));
        let before_roll = book.state.cash;
        book.apply(&plan.operations[4], &mut sink).unwrap();
        assert_eq!(book.state.cash, before_roll - i128::from(2 * fee));
        let postings: Vec<Value> = serde_json::from_slice(&sink.postings("settle-up").unwrap().unwrap()).unwrap();
        let variation = postings.iter().find(|event| event["kind"] == "VariationMargin").unwrap();
        let atoms = |book: &str| variation["postings"].as_array().unwrap().iter()
            .find(|leg| leg["book"] == book).unwrap()["atoms"].as_str().unwrap().parse::<i64>().unwrap();
        assert_eq!(atoms("Cash"), move_near * multiplier);
        assert_eq!(atoms("MarkedAssets"), -move_near * multiplier);
    });
}

#[test]
fn c1_futures_variation_roll_and_expiry_exact() {
    let (plan, evidence) = plan();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("period.sqlite");
    let (head, end) = execute(bound(&plan, &evidence), b"c1-exact", &path, &|| false).unwrap();
    assert_eq!(end["cash_atoms"], "10041");
    assert_eq!(end["nav_atoms"], "10041");
    assert_eq!(end["positions"], json!({}));
    let sink = ExecutionJournal::open_read_only(&path, b"c1-exact", &head).unwrap();
    let posting =
        |key| serde_json::from_slice::<Vec<Value>>(&sink.postings(key).unwrap().unwrap()).unwrap();
    let variation = posting("settle-up");
    assert_eq!(variation.len(), 1);
    assert_eq!(variation[0]["kind"], "VariationMargin");
    let find = |event: &Value, book| {
        event["postings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|leg| leg["book"] == book)
            .unwrap()["atoms"]
            .as_str()
            .unwrap()
            .parse::<i128>()
            .unwrap()
    };
    assert_eq!(find(&variation[0], "Cash"), 100);
    assert_eq!(find(&variation[0], "MarkedAssets"), -100);
    let roll = posting("roll");
    assert_eq!(
        roll.iter()
            .map(|event| event["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["Fill", "Fee", "Fill", "Fee"]
    );
    assert_eq!(find(&roll[1], "Cash"), -3);
    assert_eq!(find(&roll[3], "Cash"), -3);
    for i in [0, 2] {
        assert!(!roll[i]["postings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|leg| leg["book"] == "Cash"));
    }
    assert!(posting("expiry")
        .iter()
        .any(|event| event["kind"] == "Expiry"));
    for key in ["open", "mark", "settle-up", "roll", "expiry"] {
        for event in posting(key) {
            let mut balances = BTreeMap::new();
            for leg in event["postings"].as_array().unwrap() {
                let k = (
                    leg["wallet"].as_str().unwrap(),
                    leg["unit_kind"].as_str().unwrap(),
                    leg["unit"].as_str().unwrap(),
                );
                *balances.entry(k).or_insert(0) +=
                    leg["atoms"].as_str().unwrap().parse::<i128>().unwrap();
            }
            assert!(balances.values().all(|x| *x == 0));
        }
    }
    println!(
        "variation_cash=100 variation_unrealized=-100 roll_fees=3+3 roll_spread_pnl=0 cash=10041"
    );
}

#[test]
fn c1_futures_missing_terms_calendar_settlement_and_noncausal_price_fail_closed() {
    let (plan, evidence) = plan();
    let mut bad = plan.clone();
    bad.contracts[0].multiplier = 0;
    assert!(bad.prepare().is_err());
    let mut bad = plan.clone();
    bad.contracts[0].expiry_ns = 0;
    assert!(bad.prepare().is_err());
    let mut bad = serde_json::to_value(&plan).unwrap();
    bad["contracts"][0]
        .as_object_mut()
        .unwrap()
        .remove("settlement");
    assert!(serde_json::from_value::<FuturePlan>(bad).is_err());
    for cutoff in [90, 91] {
        let mut bad = evidence.clone();
        bad.prices.get_mut("settle-up").unwrap().available_ns = cutoff;
        assert!(plan.bind(&bad, &official_sessions()).is_err());
    }
    let mut missing = evidence.clone();
    missing.prices.remove("settle-up");
    assert!(plan.bind(&missing, &official_sessions()).is_err());
    let mut missing = evidence.clone();
    missing.sessions.remove("2024-01-03");
    assert!(plan.bind(&missing, &official_sessions()).is_err());
    let mut absent_op = plan.clone();
    absent_op.operations.remove(3);
    assert!(absent_op.bind(&evidence, &official_sessions()).is_err());
    let mut absent_expiry = plan.clone();
    absent_expiry.operations.pop();
    // Closing a sample on an earlier official session is valid, whereas
    // the same plan through the expiry session needs its compulsory expiry.
    absent_expiry.operations.push(Operation {
        id: "last".into(),
        cutoff_ns: 200,
        sequence: 9,
        session: "2024-01-05".into(),
        action: Action::Mark {
            instrument: "near".into(),
            quote: "mark".into(),
        },
    });
    assert!(absent_expiry.bind(&evidence, &official_sessions()).is_err());
}

#[test]
fn c1_futures_physical_expiry_books_underlying_and_cash_once() {
    let (mut plan, mut evidence) = plan();
    plan.contracts[1].settlement = Settlement::Physical {
        underlying_units_per_contract: 2,
    };
    let Action::Expire {
        delivery_invoice, ..
    } = &mut plan.operations[6].action
    else {
        panic!()
    };
    *delivery_invoice = Some("invoice".into());
    evidence.prices.insert(
        "invoice".into(),
        Price {
            instrument: "basket".into(),
            price_atoms: 400,
            kind: PriceKind::DeliveryInvoice,
            session: "2024-01-05".into(),
            source_ns: 198,
            available_ns: 199,
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let (head, end) = execute(
        bound(&plan, &evidence),
        b"physical",
        &dir.path().join("data.sqlite"),
        &|| false,
    )
    .unwrap();
    assert_eq!(head.count, 7);
    assert_eq!(end["cash_atoms"], "9241");
    assert_eq!(end["unrealized_and_delivery_atoms"], "800");
    assert_eq!(end["nav_atoms"], "10041");
}

#[test]
fn c1_086_joint_notional_one_dividend_and_settled_interest_principal() {
    use crate::cash_quantity::cash_event_sink::CorporateActionPayloadV1;
    use crate::cash_quantity::{
        ApplyOutcome, CashQuantityReducer, EventEnvelope, ReducerConfig, ReducerEvent, Side,
    };
    let (plan, _) = plan();
    let future = &plan.contracts[0];
    assert_eq!(notional(1, 100, future.multiplier).unwrap(), 5000);
    let identity = ReducerIdentity {
        execution_id: "run".into(),
        candidate_id: "candidate".into(),
        account_id: "spot".into(),
        strategy_id: "test".into(),
        base_currency: "USD".into(),
        instrument: "basket".into(),
    };
    let scales = ScaleSpec {
        money_scale: 0,
        price_scale: 0,
        quantity_scale: 0,
        money_increment: 1,
        price_increment: 1,
        quantity_increment: 1,
    };
    let envelope = |id: &str, sequence| EventEnvelope {
        event_id: id.into(),
        effective_time: sequence as i64,
        sequence,
        identity: identity.clone(),
    };
    let mut spot = CashQuantityReducer::new(ReducerConfig {
        initial_cash: 10000,
        scales,
        identity: identity.clone(),
    })
    .unwrap();
    spot.apply(ReducerEvent::AcceptedOrder {
        envelope: envelope("accept", 1),
        order_id: "order".into(),
        side: Side::Buy,
        requested_quantity: 50,
        cash_budget_limit_atoms: None,
        order_metadata: None,
    })
    .unwrap();
    spot.apply(ReducerEvent::Fill {
        envelope: envelope("buy", 2),
        order_id: "order".into(),
        fill_id: "fill".into(),
        price: 100,
        quantity: 50,
        fee: 0,
    })
    .unwrap();
    assert_eq!(spot.position().gross_basis, 5000);
    let action: CorporateActionPayloadV1=serde_json::from_value(json!({"kind":"dividend_receivable",
        "source_action_id":"dividend","source_row_id":"published","per_share_money_atoms":"2",
        "per_share_money_scale":0,"split_numerator":1,"split_denominator":1,"eligible_quantity_atoms":"50"})).unwrap();
    let dividend = ReducerEvent::CorporateAction {
        envelope: envelope("dividend", 3),
        action,
    };
    spot.apply(dividend.clone()).unwrap();
    assert_eq!(spot.apply(dividend).unwrap(), ApplyOutcome::DuplicateNoop);
    assert_eq!(spot.receivable_atoms(), 100);
    assert_eq!(spot.wallet().interest_principal().unwrap(), 5000);
    println!(
        "futures_notional=5000 spot_notional=5000 unsettled_dividend=100 interest_principal=5000"
    );
}

#[test]
fn c1_replay_rejects_missing_tampered_and_orphan_postings() {
    let (plan, evidence) = plan();
    for mode in ["missing", "tampered", "orphan"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.sqlite");
        let (head, _) = execute(bound(&plan, &evidence), b"tamper", &path, &|| false).unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        match mode {
            "missing" => {
                // Move the valid batch off the required command, onto the no-op settlement row.
                db.execute("UPDATE unified_posting_batches SET operation_key='settle-first' WHERE operation_key='settle-up'",[]).unwrap();
            }
            "tampered" => {
                db.execute("UPDATE unified_posting_batches SET payload=x'00' WHERE operation_key='settle-up'",[]).unwrap();
            }
            "orphan" => {
                db.execute("INSERT INTO unified_posting_batches SELECT 'no-operation',payload FROM unified_posting_batches WHERE operation_key='roll'",[]).unwrap();
            }
            _ => unreachable!(),
        }
        drop(db);
        assert!(
            verify_replay(bound(&plan, &evidence), b"tamper", &path, &head, &|| false).is_err(),
            "{mode}"
        );
    }
}

#[test]
fn c1_roll_write_failure_rolls_back_both_legs_and_allows_same_operation_retry() {
    let (plan, evidence) = plan();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.sqlite");
    let mut sink = ExecutionJournal::create(&path, b"roll-retry").unwrap();
    let mut book = FutureBook::new(bound(&plan, &evidence)).unwrap();
    for op in &plan.operations[..4] {
        book.apply(op, &mut sink).unwrap();
    }
    let old = sink.head();
    let before = book.state.cash;
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER c1_write_guard BEFORE INSERT ON unified_posting_batches WHEN NEW.operation_key='roll' BEGIN SELECT RAISE(ABORT,'test rollback'); END;").unwrap();
    let roll = &plan.operations[4];
    assert!(book.apply(roll, &mut sink).is_err());
    assert_eq!(sink.head(), old);
    assert_eq!(book.state.cash, before);
    assert!(book.state.positions.contains_key("near"));
    assert!(!book.state.positions.contains_key("far"));
    assert!(sink
        .lookup("roll", &serde_json::to_vec(roll).unwrap())
        .unwrap()
        .is_none());
    db.execute_batch("DROP TRIGGER c1_write_guard").unwrap();
    book.apply(roll, &mut sink).unwrap();
    let completed = sink.head();
    book.apply(roll, &mut sink).unwrap();
    assert_eq!(sink.head(), completed);
    assert_eq!(book.state.cash, before - 6);
    assert!(book.state.positions.contains_key("far"));
    assert!(!book.state.positions.contains_key("near"));
}

#[test]
fn c1_multi_lot_allocations_commit_with_one_wallet_fill() {
    let (mut plan, mut evidence) = plan();
    plan.account.starting_cash_atoms = 1_000_000;
    plan.operations.truncate(4);
    let lot = |id: &str, quantity, expires_ns| LotTarget {
        strategy: id.into(),
        formation_period: 1,
        lot_id: id.into(),
        quantity,
        expires_ns,
    };
    plan.operations[0].action = Action::Lots {
        instrument: "near".into(),
        quote: "open".into(),
        targets: vec![lot("A", 10, 80)],
        ranking: None,
    };
    plan.operations[2].action = Action::Lots {
        instrument: "near".into(),
        quote: "mark".into(),
        targets: vec![lot("B", 100, 130), lot("C", -60, 135)],
        ranking: None,
    };
    evidence.prices.get_mut("mark").unwrap().kind = PriceKind::Execution;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lots.sqlite");
    let (head, end) = execute(bound(&plan, &evidence), b"c1-lots", &path, &|| false).unwrap();
    assert_eq!(end["positions"]["near"], 40);
    let sink = ExecutionJournal::open_read_only(&path, b"c1-lots", &head).unwrap();
    let applied: Value = serde_json::from_slice(&sink.row(3).unwrap().record).unwrap();
    let allocations = applied["lot_allocations"].as_array().unwrap();
    assert_eq!(
        allocations
            .iter()
            .map(|r| r["closing_quantity_atoms"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["0", "100", "-60"]
    );
    assert_eq!(
        allocations
            .iter()
            .map(|r| r["fee_atoms"].as_str().unwrap().parse::<i128>().unwrap())
            .sum::<i128>(),
        90
    );
    let trades: Vec<Value> =
        serde_json::from_slice(&sink.postings("mark").unwrap().unwrap()).unwrap();
    assert_eq!(trades.iter().filter(|r| r["kind"] == "Fill").count(), 1);
    assert_eq!(
        trades[0]["postings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["book"] == "Position")
            .unwrap()["atoms"],
        "30"
    );
}

#[test]
fn c1_091_hedge_persists_opposite_legs_from_sealed_sleeve_state() {
    let (mut plan, mut evidence) = plan();
    plan.operations.truncate(2);
    let original = plan.operations[1].clone();
    let mut far_settlement = original.clone();
    far_settlement.id = "far-settle".into();
    far_settlement.sequence = 2;
    far_settlement.action = Action::Settle {
        instrument: "far".into(),
        settlement: "far-settle".into(),
    };
    plan.operations.push(far_settlement);
    plan.operations[0].action = Action::Hedge {
        first: HedgeLeg {
            instrument: "near".into(),
            quote: "open".into(),
            contracts: 1,
        },
        second: HedgeLeg {
            instrument: "far".into(),
            quote: "far-open".into(),
            contracts: 1,
        },
        signal: HedgeSignal::Drift {
            book_id: "sleeves".into(),
            observation: "growth".into(),
            target_microweight: 500_000,
            tolerances: (0..26).map(|i| i * 2_000).collect(),
        },
    };
    let mut far = evidence.prices["open"].clone();
    far.instrument = "far".into();
    far.price_atoms = 105;
    evidence.prices.insert("far-open".into(), far);
    let mut far = evidence.prices["settle-first"].clone();
    far.instrument = "far".into();
    far.price_atoms = 105;
    evidence.prices.insert("far-settle".into(), far);
    evidence.growth.insert(
        "growth".into(),
        Growth {
            session: plan.operations[0].session.clone(),
            left: 103,
            right: 97,
            source_ns: 38,
            available_ns: 39,
        },
    );
    let dir = tempfile::tempdir().unwrap();
    let (_, end) = execute(
        bound(&plan, &evidence),
        b"c1-hedged",
        &dir.path().join("hedge.sqlite"),
        &|| false,
    )
    .unwrap();
    assert_eq!(end["positions"], json!({"near":-1,"far":1}));
    assert_eq!(end["cash_atoms"], "9994");
    assert_eq!(end["nav_atoms"], "9994");
}

fn official_sessions() -> BTreeMap<String, SessionWindow> {
    [
        ("2024-01-02", 30, 50),
        ("2024-01-03", 60, 90),
        ("2024-01-04", 95, 110),
        ("2024-01-05", 150, 200),
    ]
    .into_iter()
    .map(|(label, open_ns, close_ns)| (label.to_owned(), SessionWindow { open_ns, close_ns }))
    .collect()
}

fn bound<'a>(plan: &'a FuturePlan, evidence: &'a FutureEvidence) -> BoundPlan<'a> {
    plan.bind(evidence, &official_sessions()).unwrap()
}

#[test]
fn c1_session_cutoff_checks_both_official_boundaries_and_preserves_strict_quote_time() {
    let official = official_sessions();
    let day = &official["2024-01-02"];
    for (cutoff, quote_offset, expected_error) in [
        (day.open_ns - 1, -1, Some(SESSION_CUTOFF_MESSAGE)),
        (day.open_ns, -1, None),
        (day.close_ns, -1, None),
        (day.close_ns + 1, -1, Some(SESSION_CUTOFF_MESSAGE)),
        (day.open_ns, 0, Some("ineligible intent clock")),
        (day.open_ns, 1, Some("ineligible intent clock")),
    ] {
        let (mut plan, mut evidence) = plan();
        plan.operations[0].cutoff_ns = cutoff;
        if cutoff > day.close_ns {
            plan.operations.remove(1);
        }
        let quote = evidence.prices.get_mut("open").unwrap();
        quote.source_ns = cutoff - 2;
        quote.available_ns = cutoff + quote_offset;
        assert_eq!(plan.bind(&evidence, &official).err(), expected_error);
    }
}

#[test]
fn c1_session_cutoff_rejects_missing_or_reversed_official_windows() {
    let (plan, evidence) = plan();
    let mut official = official_sessions();
    official.get_mut("2024-01-02").unwrap().open_ns = 51;
    assert_eq!(
        plan.bind(&evidence, &official).err(),
        Some("invalid official sealed futures session window"),
    );
    official.remove("2024-01-02");
    assert_eq!(
        plan.bind(&evidence, &official).err(),
        Some("futures schedule differs from official sealed sessions"),
    );
}
