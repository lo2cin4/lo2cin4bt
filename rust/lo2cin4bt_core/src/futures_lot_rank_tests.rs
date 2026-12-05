use super::*;

fn id(label: &str) -> LotId {
    LotId {
        wallet: "wallet".into(),
        instrument: "underlying".into(),
        strategy: label.into(),
        formation_period: 1,
        lot_id: label.into(),
    }
}

#[test]
fn c1_three_lots_expire_first_and_trade_only_net_qty() {
    let current = BTreeMap::from([
        (
            id("A"),
            Lot {
                quantity: 10,
                expires_ns: 20,
            },
        ),
        (
            id("B"),
            Lot {
                quantity: 0,
                expires_ns: 30,
            },
        ),
        (
            id("C"),
            Lot {
                quantity: 0,
                expires_ns: 40,
            },
        ),
    ]);
    let target = BTreeMap::from([
        (
            id("B"),
            Lot {
                quantity: 100,
                expires_ns: 30,
            },
        ),
        (
            id("C"),
            Lot {
                quantity: -60,
                expires_ns: 40,
            },
        ),
    ]);
    let orders = plan_orders(20, &current, &target).unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].quantity, 30);
    let rows = orders[0].allocate(30, 7).unwrap();
    assert_eq!(
        rows.iter().map(|x| x.closing_quantity).collect::<Vec<_>>(),
        [0, 100, -60]
    );
    assert_eq!(
        rows.iter()
            .filter(|x| x.expired)
            .map(|x| x.id.lot_id.as_str())
            .collect::<Vec<_>>(),
        ["A"]
    );
    assert_eq!(rows.iter().map(|x| x.external_atoms).sum::<i128>(), 30);
    assert_eq!(rows.iter().map(|x| x.fee_atoms).sum::<i128>(), 7);
    assert!(orders[0].allocate(31, 0).is_err());
    assert!(orders[0].allocate(-30, 0).is_err());
    assert!(plan_orders(
        20,
        &current,
        &BTreeMap::from([(
            id("A"),
            Lot {
                quantity: 1,
                expires_ns: 21
            }
        )])
    )
    .is_err());
    println!("lot A=0 B=100 C=-60, net_position=40 exchange_fill=30 fee=7 atom_diff=0");
}

#[test]
fn c1_fee_tail_is_stable_and_partial_fill_does_not_overassign() {
    let targets = BTreeMap::from([
        (
            id("A"),
            Lot {
                quantity: 5,
                expires_ns: 30,
            },
        ),
        (
            id("B"),
            Lot {
                quantity: 5,
                expires_ns: 30,
            },
        ),
        (
            id("C"),
            Lot {
                quantity: -7,
                expires_ns: 30,
            },
        ),
    ]);
    let orders = plan_orders(20, &BTreeMap::new(), &targets).unwrap();
    let rows = orders[0].allocate(3, 11).unwrap();
    assert_eq!(
        rows.iter().map(|x| x.internal_atoms).collect::<Vec<_>>(),
        [4, 3, -7]
    );
    assert_eq!(
        rows.iter().map(|x| x.external_atoms).collect::<Vec<_>>(),
        [1, 2, 0]
    );
    assert_eq!(
        rows.iter().map(|x| x.fee_atoms).collect::<Vec<_>>(),
        [4, 7, 0]
    );
    assert_eq!(rows, orders[0].allocate(3, 11).unwrap());
    let partial = orders[0].allocate(1, 1).unwrap();
    assert_eq!(
        partial.iter().map(|x| x.external_atoms).collect::<Vec<_>>(),
        [0, 1, 0]
    );
    assert_eq!(partial.iter().map(|x| x.fee_atoms).sum::<i128>(), 1);
    assert!(apportion(i128::MAX, &[2, 3]).is_err());
}

#[test]
fn c1_043_nine_formations_rank_144_and_are_invariant_to_future_market_prices() {
    let universe: BTreeSet<_> = (0..144).map(|i| format!("s{i:03}")).collect();
    let schedule: Vec<i64> = (0..=9).collect();
    let observations: Vec<_> = (0..=9)
        .flat_map(|period| {
            universe
                .iter()
                .enumerate()
                .map(move |(index, id)| NavObservation {
                    strategy: id.clone(),
                    formation_period: period,
                    // 900 cash atoms plus one unit valued at the synthetic market close.
                    nav_atoms: 900 + (100 + ((index + 13 * period as usize) % 144) as i128),
                    source_ns: 100 * period + 8,
                    available_ns: 100 * period + 9,
                })
        })
        .collect();
    for formation in 1..=9 {
        let selected = rank_previous(
            &schedule,
            formation,
            100 * formation,
            &universe,
            16,
            &observations,
        )
        .unwrap();
        let mut oracle: Vec<_> = (0..144).collect();
        oracle.sort_by_key(|i| std::cmp::Reverse((i + 13 * (formation as usize - 1)) % 144));
        assert_eq!(
            selected,
            oracle[..16]
                .iter()
                .map(|i| format!("s{i:03}"))
                .collect::<Vec<_>>()
        );
        let mut shocked = observations.clone();
        for row in shocked
            .iter_mut()
            .filter(|r| r.formation_period >= formation)
        {
            let future_price_atoms = row.nav_atoms - 900;
            let shocked_future_price = future_price_atoms.checked_mul(10_000).unwrap();
            row.nav_atoms = 900 + shocked_future_price;
            row.available_ns = 1;
        }
        assert_eq!(
            selected,
            rank_previous(
                &schedule,
                formation,
                100 * formation,
                &universe,
                16,
                &shocked
            )
            .unwrap()
        );

        let held = selected
            .iter()
            .map(|name| {
                (
                    id(name),
                    Lot {
                        quantity: 10,
                        expires_ns: 100 * formation + 2,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let next = plan_orders(100 * formation + 2, &held, &BTreeMap::new()).unwrap();
        let exits = next[0].allocate(-160, 23).unwrap();
        assert!(exits
            .iter()
            .all(|lot| lot.expired && lot.closing_quantity == 0));
        assert_eq!(exits.iter().map(|lot| lot.fee_atoms).sum::<i128>(), 23);
    }
    let mut late = observations.clone();
    late[0].available_ns = 100;
    assert!(rank_previous(&schedule, 1, 100, &universe, 16, &late).is_err());
    late[0].available_ns = 101;
    assert!(rank_previous(&schedule, 1, 100, &universe, 16, &late).is_err());
    println!("strategies=144 formations=9 selected_per_formation=16 unchanged=144/144");
}

#[test]
fn c1_091_twenty_six_sleeves_preserve_independent_drift_and_opposing_legs() {
    let mut sleeves: Vec<_> = (0..26)
        .map(|i| DriftSleeve {
            target_microweight: 500_000,
            actual_microweight: 500_000,
            tolerance_microweight: 2_000 * i,
        })
        .collect();
    let observed = sleeves
        .iter_mut()
        .map(|sleeve| sleeve.observe(103, 97, 9, 10, 11).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(observed, vec![15_000; 26]);
    let aggregate: i128 = observed.iter().copied().map(i128::from).sum();
    assert_eq!(aggregate / 26, 15_000);
    assert_eq!(opposite_hedge(aggregate), (-1, 1));
    assert_eq!(sleeves[7].actual_microweight, 500_000);
    assert_eq!(sleeves[8].actual_microweight, 515_000);
    assert!(sleeves[0].observe(103, 97, 9, 11, 11).is_err());
    assert_eq!(sleeves[0].actual_microweight, 500_000);
    println!("sleeves=26 average_deviation=0.015 first=-1 second=1");
}

#[test]
fn c1_092_tail_and_first_session_use_distinct_asof_deviations() {
    let cal = crate::exchange_calendar::ExchangeCalendar::new(
        crate::exchange_calendar::ExchangeCalendarId::Xnys,
    );
    let date = |s| crate::exchange_calendar::parse_strict_iso_date(s).unwrap();
    let row = |atoms| TimedDeviation {
        atoms,
        source_ns: 1,
        available_ns: 2,
    };
    let mut data = BTreeMap::from([
        (date("2024-08-23"), row(-10)),
        (date("2024-08-26"), row(25)),
        (date("2024-08-27"), row(25)),
        (date("2024-08-28"), row(25)),
        (date("2024-08-29"), row(25)),
        (date("2024-08-30"), row(25)),
        (date("2024-09-03"), row(30_000)),
    ]);
    assert_eq!(
        calendar_deviation(&cal, date("2024-08-23"), 5, 6, 3, &data).unwrap(),
        None
    );
    for label in [
        "2024-08-26",
        "2024-08-27",
        "2024-08-28",
        "2024-08-29",
        "2024-08-30",
    ] {
        let signal = calendar_deviation(&cal, date(label), 5, 6, 3, &data)
            .unwrap()
            .unwrap();
        assert_eq!(opposite_hedge(i128::from(signal)), (-1, 1));
    }
    let signal = calendar_deviation(&cal, date("2024-09-03"), 5, 6, 3, &data)
        .unwrap()
        .unwrap();
    assert_eq!(opposite_hedge(i128::from(signal)), (1, -1));
    data.get_mut(&date("2024-08-23")).unwrap().available_ns = 3;
    assert!(calendar_deviation(&cal, date("2024-09-03"), 5, 6, 3, &data).is_err());
    assert!(calendar_deviation(&cal, date("2024-09-02"), 5, 6, 3, &data).is_err());
    println!("official_last_five=(-1,+1) official_month_first=(+1,-1)");
}
