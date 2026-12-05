use super::*;

fn wallet(cash: i128) -> OpeningBalance {
    OpeningBalance {
        cash,
        marked_assets: 0,
        currency: "USD".into(),
    }
}
fn posting(unit: Unit, book: Book, atoms: i128) -> Posting {
    Posting {
        wallet: "a".into(),
        unit,
        book,
        atoms,
    }
}
fn money(book: Book, atoms: i128) -> Posting {
    posting(Unit::Money("USD".into()), book, atoms)
}
fn event(sequence: u64, kind: EventKind, postings: Vec<Posting>) -> JournalEvent {
    JournalEvent {
        id: format!("event-{sequence}"),
        timestamp_ns: 100,
        sequence,
        kind,
        postings,
    }
}
fn evidence(cash: i128, equity: i128) -> BTreeMap<String, ClosingBalance> {
    BTreeMap::from([("a".into(), ClosingBalance { cash, equity })])
}

#[test]
fn spot_fill_fee_interest_and_marks_reconcile_without_cross_unit_arithmetic() {
    let mut journal = Journal::new(BTreeMap::from([("a".into(), wallet(10_000))]), 10).unwrap();
    let share = Unit::Quantity("A".into());
    let fill = event(
        1,
        EventKind::Fill,
        vec![
            money(Book::Cash, -6000),
            money(Book::MarkedAssets, 6000),
            posting(share.clone(), Book::Position, 60),
            posting(share, Book::Counterparty, -60),
        ],
    );
    let fee = event(
        2,
        EventKind::Fee,
        vec![money(Book::Cash, -6), money(Book::Pnl, 6)],
    );
    let interest = event(
        3,
        EventKind::Interest,
        vec![money(Book::Cash, 3), money(Book::Pnl, -3)],
    );
    let marking = event(
        4,
        EventKind::Mark,
        vec![money(Book::MarkedAssets, 120), money(Book::Pnl, -120)],
    );
    journal
        .commit(&[fill, fee, interest, marking], &evidence(3997, 10_117))
        .unwrap();
    assert_eq!(
        journal.wallet("a"),
        Some(ClosingBalance {
            cash: 3997,
            equity: 10_117
        })
    );
}

#[test]
fn bad_balances_or_replay_leave_entire_batch_unchanged() {
    let mut journal = Journal::new(BTreeMap::from([("a".into(), wallet(100))]), 5).unwrap();
    let one = event(
        1,
        EventKind::Funding,
        vec![money(Book::Cash, -3), money(Book::Pnl, 3)],
    );
    let wrong = event(
        2,
        EventKind::Fee,
        vec![money(Book::Cash, -2), money(Book::Pnl, 1)],
    );
    assert_eq!(
        journal.commit(&[one.clone(), wrong], &evidence(95, 95)),
        Err(Error::UnbalancedUnit)
    );
    assert_eq!(
        journal.wallet("a"),
        Some(ClosingBalance {
            cash: 100,
            equity: 100
        })
    );
    assert_eq!(
        journal.commit(std::slice::from_ref(&one), &evidence(96, 97)),
        Err(Error::CashBridge)
    );
    assert_eq!(
        journal.commit(std::slice::from_ref(&one), &evidence(97, 98)),
        Err(Error::EquityBridge)
    );
    assert_eq!(
        journal.commit(&[one.clone(), one.clone()], &evidence(94, 94)),
        Err(Error::Replay)
    );
    journal.commit(std::slice::from_ref(&one), &evidence(97, 97)).unwrap();
    assert_eq!(
        journal.commit(&[one], &evidence(94, 94)),
        Err(Error::Replay)
    );
    assert_eq!(
        journal.wallet("a"),
        Some(ClosingBalance {
            cash: 97,
            equity: 97
        })
    );
}

#[test]
fn invalid_account_roles_and_checked_overflow_are_rejected() {
    let mut journal = Journal::new(BTreeMap::from([("a".into(), wallet(i128::MAX))]), 3).unwrap();
    let inflow = event(
        1,
        EventKind::Transfer,
        vec![money(Book::Cash, 1), money(Book::ExternalFlow, -1)],
    );
    assert_eq!(
        journal.commit(&[inflow], &evidence(0, 0)),
        Err(Error::Overflow)
    );
    let unit = Unit::Quantity("A".into());
    let fill = event(
        1,
        EventKind::Fill,
        vec![
            posting(unit.clone(), Book::Cash, 1),
            posting(unit, Book::Counterparty, -1),
        ],
    );
    assert_eq!(
        journal.commit(&[fill], &evidence(0, 0)),
        Err(Error::InvalidPosting)
    );
}

#[test]
fn equal_and_opposite_imbalance_in_two_wallets_cannot_net() {
    let mut journal = Journal::new(
        BTreeMap::from([("a".into(), wallet(100)), ("b".into(), wallet(100))]),
        2,
    )
    .unwrap();
    let transfer = event(
        1,
        EventKind::Transfer,
        vec![
            money(Book::Cash, -10),
            Posting {
                wallet: "b".into(),
                ..money(Book::Cash, 10)
            },
        ],
    );
    let mut expected = evidence(90, 90);
    expected.insert(
        "b".into(),
        ClosingBalance {
            cash: 110,
            equity: 110,
        },
    );
    assert_eq!(
        journal.commit(&[transfer], &expected),
        Err(Error::UnbalancedUnit)
    );
}

#[test]
fn failed_durable_batch_leaves_no_postings_and_may_be_retried() {
    let mut journal = Journal::new(BTreeMap::from([("a".into(), wallet(100))]), 5).unwrap();
    let entries = [event(1, EventKind::Funding, vec![money(Book::Cash, 3),money(Book::Pnl, -3)])];
    assert_eq!(journal.commit_with(&entries,&evidence(103, 103),|batch| {
        assert_eq!(batch, &entries);
        Err(Error::DurableWriteRejected)
    }),Err(Error::DurableWriteRejected));
    assert_eq!(journal.wallet("a"),Some(ClosingBalance {cash:100,equity:100}));
    journal.commit(&entries,&evidence(103,103)).unwrap();
    assert_eq!(journal.commit(&entries,&evidence(106,106)),Err(Error::Replay));
}
