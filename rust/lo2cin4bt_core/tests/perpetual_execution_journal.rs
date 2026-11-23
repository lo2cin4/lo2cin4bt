include!("perpetual_order_lifecycle.rs");

const SOURCE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[test]
fn journal_recomputes_financial_results_even_if_file_hashes_are_rewritten() {
    use sha2::{Digest, Sha256};
    fn digest(parts: &[&[u8]]) -> String {
        let mut h = Sha256::new();
        h.update(b"execution_journal.v1");
        for p in parts {
            h.update((p.len() as u64).to_be_bytes());
            h.update(p);
        }
        format!("{:x}", h.finalize())
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    let mut head = m.journal_head().unwrap();
    drop(m);
    let db = rusqlite::Connection::open(&path).unwrap();
    let context: Vec<u8> = db
        .query_row("SELECT context FROM execution_journal_meta", [], |r| {
            r.get(0)
        })
        .unwrap();
    let (key, command, record): (String, Vec<u8>, Vec<u8>) = db
        .query_row(
            "SELECT operation_key,command,record FROM execution_journal_rows WHERE cursor=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    let mut changed: serde_json::Value = serde_json::from_slice(&record).unwrap();
    changed["after"]["financial"]["account"]["wallet"] = serde_json::json!(999999);
    let record = serde_json::to_vec(&changed).unwrap();
    let initial = digest(&[&context]);
    head.digest = digest(&[
        initial.as_bytes(),
        &1u64.to_be_bytes(),
        key.as_bytes(),
        &command,
        &record,
    ]);
    head.payload_bytes = (command.len() + record.len()) as u64;
    db.execute(
        "UPDATE execution_journal_rows SET record=?1,digest=?2 WHERE cursor=1",
        rusqlite::params![record, head.digest],
    )
    .unwrap();
    db.execute(
        "UPDATE execution_journal_meta SET digest=?1,payload_bytes=?2",
        rusqlite::params![head.digest, head.payload_bytes as i64],
    )
    .unwrap();
    drop(db);
    assert!(matches!(
        resume(&path, head),
        Err(MatcherError::Journal("replay_result_mismatch"))
    ));
}
fn durable(path: &std::path::Path) -> ExecutionMatcher {
    ExecutionMatcher::create_perpetual_journal(
        path,
        config(),
        DeterministicExecutionCost::zero(),
        SOURCE,
    )
    .unwrap()
}
fn resume(path: &std::path::Path, head: JournalHead) -> Result<ExecutionMatcher, MatcherError> {
    ExecutionMatcher::resume_perpetual_journal(
        path,
        config(),
        DeterministicExecutionCost::zero(),
        SOURCE,
        head,
    )
}

#[test]
fn journal_recovers_pending_reserves_partial_fill_funding_and_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    m.admit(order("one", Side::Sell, 3, 2, 10000)).unwrap();
    let head = m.journal_head().unwrap();
    let snapshot = m.perpetual_snapshot().unwrap();
    drop(m);
    let mut m = resume(&path, head).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap(), snapshot);
    let fill = market("partial", 20, 10000, 2);
    m.activate(fill.clone()).unwrap();
    m.apply_funding("funding", key(21), "settlement", 1, 2, 10000)
        .unwrap();
    m.admit_reduce_only(order("close", Side::Buy, 2, 22, 10000))
        .unwrap();
    m.request_cancel("close", "cancel", key(23)).unwrap();
    let head = m.journal_head().unwrap();
    let snapshot = m.perpetual_snapshot().unwrap();
    drop(m);
    let mut m = resume(&path, head.clone()).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap(), snapshot);
    assert!(m.activate(fill).unwrap().fills.is_empty());
    m.apply_funding("funding", key(21), "settlement", 1, 2, 10000)
        .unwrap();
    assert_eq!(m.journal_head().unwrap(), head);
    assert_eq!(m.perpetual_snapshot().unwrap(), snapshot);
    m.acknowledge_cancel("close", "ack", key(24)).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().reserved_margin, 0);
    assert_eq!(m.perpetual_snapshot().unwrap().account.wallet, 10200);
}

#[test]
fn journal_rejects_changed_identity_policy_source_and_trusted_head() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    let empty = m.journal_head().unwrap();
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    let head = m.journal_head().unwrap();
    drop(m);
    assert!(resume(&path, empty).is_err());
    for change in 0..3 {
        let mut cfg = config();
        match change {
            0 => cfg.initial_wallet += 1,
            1 => cfg.terms_policy = "changed".into(),
            _ => cfg.identity.instrument = "OTHERUSDT".into(),
        };
        assert!(ExecutionMatcher::resume_perpetual_journal(
            &path,
            cfg,
            DeterministicExecutionCost::zero(),
            SOURCE,
            head.clone()
        )
        .is_err());
    }
    assert!(ExecutionMatcher::resume_perpetual_journal(
        &path,
        config(),
        DeterministicExecutionCost::zero(),
        &"b".repeat(64),
        head.clone()
    )
    .is_err());
    let mut cost = DeterministicExecutionCost::zero();
    cost.fee.fixed_fee = 1;
    assert!(
        ExecutionMatcher::resume_perpetual_journal(&path, config(), cost, SOURCE, head).is_err()
    );
    assert!(ExecutionMatcher::create_perpetual_journal(
        &path,
        config(),
        DeterministicExecutionCost::zero(),
        SOURCE
    )
    .is_err());
}

#[test]
fn journal_rejects_removed_tail_modified_payload_and_extra_rows() {
    for corruption in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let mut m = durable(&path);
        m.apply_mark("mark", key(1), Some(10000)).unwrap();
        m.admit(order("one", Side::Buy, 1, 2, 10000)).unwrap();
        let head = m.journal_head().unwrap();
        drop(m);
        let db = rusqlite::Connection::open(&path).unwrap();
        match corruption {
            0 => {
                db.execute("DELETE FROM execution_journal_rows WHERE cursor=2", [])
                    .unwrap();
            }
            1 => {
                db.execute(
                    "UPDATE execution_journal_rows SET record=x'7b7d' WHERE cursor=1",
                    [],
                )
                .unwrap();
            }
            _ => {
                db.execute("INSERT INTO execution_journal_rows SELECT 3,'extra',command,record,digest FROM execution_journal_rows WHERE cursor=1",[]).unwrap();
            }
        }
        drop(db);
        assert!(resume(&path, head).is_err());
    }
}

#[test]
fn journal_failed_disk_commit_blocks_reads_and_writes_and_recovers_last_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    let head = m.journal_head().unwrap();
    let before = m.perpetual_snapshot().unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER fail_journal BEFORE INSERT ON execution_journal_rows BEGIN SELECT RAISE(ABORT,'injected disk write failure'); END;").unwrap();
    assert!(m.admit(order("one", Side::Buy, 1, 2, 10000)).is_err());
    assert!(m.perpetual_snapshot().is_err());
    assert!(m.apply_mark("later", key(3), Some(10000)).is_err());
    drop(m);
    db.execute_batch("DROP TRIGGER fail_journal;").unwrap();
    drop(db);
    let mut recovered = resume(&path, head).unwrap();
    assert_eq!(recovered.perpetual_snapshot().unwrap(), before);
    recovered
        .admit(order("one", Side::Buy, 1, 2, 10000))
        .unwrap();
}

#[test]
fn journal_conflicting_retry_invalid_command_and_concurrent_writer_are_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    let head = m.journal_head().unwrap();
    let mut stale = resume(&path, head.clone()).unwrap();
    assert!(m.apply_mark("mark", key(1), Some(11000)).is_err());
    assert_eq!(m.journal_head().unwrap(), head);
    assert!(m.admit(order("bad", Side::Buy, 100, 2, 10000)).is_err());
    assert_eq!(m.journal_head().unwrap(), head);
    m.admit(order("one", Side::Buy, 1, 2, 10000)).unwrap();
    assert!(stale.admit(order("other", Side::Buy, 1, 2, 10000)).is_err());
    assert!(stale.perpetual_snapshot().is_err());
    let head = m.journal_head().unwrap();
    drop(m);
    drop(stale);
    assert!(resume(&path, head).is_ok());
}

#[test]
fn zero_target_closes_exact_held_quantity_when_mark_and_reference_differ() {
    for side in [Side::Buy, Side::Sell] {
        for reference in [6000, 14000] {
            let mut m = matcher();
            m.admit(order("seed", side, 2, 2, 10000)).unwrap();
            m.activate(market("fill", 20, 10000, 2)).unwrap();
            let target = TargetWeightIntent {
                intent_id: "flatten".into(),
                target: ExactWeight {
                    numerator: 0,
                    denominator: 1,
                },
                submitted_at: key(21),
                activation: key(31),
                reference: ReferenceQuote {
                    price: reference,
                    available_at: key(21),
                    identity: config().identity,
                },
                time_in_force: TimeInForce::IocMarket,
            };
            let TargetSizingOutcome::Order { intent, .. } = m.size_target_weight(target).unwrap()
            else {
                panic!("missing close")
            };
            assert_eq!(intent.quantity, 2);
            m.admit_reduce_only(intent).unwrap();
            m.activate(market("close", 40, reference, 2)).unwrap();
            assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 0);
        }
    }
}

#[test]
fn journal_ioc_commit_failure_cannot_save_an_internal_cancel_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    m.admit(order("one", Side::Buy, 3, 2, 10000)).unwrap();
    let before = m.perpetual_snapshot().unwrap();
    let head = m.journal_head().unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER fail_activation BEFORE INSERT ON execution_journal_rows WHEN NEW.operation_key LIKE 'activate:%' BEGIN SELECT RAISE(ABORT,'activation write failure'); END;").unwrap();
    assert!(m.activate(market("partial", 20, 10000, 1)).is_err());
    assert!(m.perpetual_snapshot().is_err());
    drop(m);
    db.execute_batch("DROP TRIGGER fail_activation;").unwrap();
    drop(db);
    let mut m = resume(&path, head.clone()).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap(), before);
    let outcome = m.activate(market("partial", 20, 10000, 1)).unwrap();
    assert_eq!(outcome.fills[0].quantity, 1);
    assert_eq!(outcome.cancellations[0].quantity, 2);
    assert_eq!(m.journal_head().unwrap().count, head.count + 1);
}

#[test]
fn journal_preserves_nanoseconds_and_explicit_bar_open_proxy_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let m = durable(&path);
    let empty = m.journal_head().unwrap();
    drop(m);
    let mut m = resume(&path, empty).unwrap();
    let t = 1_700_000_000_000_000_001i64;
    m.apply_mark("mark", key(t), Some(10000)).unwrap();
    let intent = order("one", Side::Buy, 1, t + 1, 10000);
    let duplicate = intent.clone();
    let accepted = m.admit(intent).unwrap();
    let head = m.journal_head().unwrap();
    assert_eq!(m.admit(duplicate).unwrap(), accepted);
    assert_eq!(m.journal_head().unwrap(), head);
    m.activate_next_bar_open_proxy(market("open", t + 11, 10000, 1))
        .unwrap();
    let snapshot = m.perpetual_snapshot().unwrap();
    let head = m.journal_head().unwrap();
    drop(m);
    let mut m = resume(&path, head.clone()).unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap(), snapshot);
    // Same matching identity with different timing policy cannot be replayed.
    assert!(m.activate(market("open", t + 11, 10000, 1)).is_err());
    assert_eq!(m.journal_head().unwrap(), head);
    let db = rusqlite::Connection::open(&path).unwrap();
    let command: Vec<u8> = db
        .query_row(
            "SELECT command FROM execution_journal_rows WHERE cursor=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(String::from_utf8(command).unwrap().contains(&t.to_string()));
}

#[test]
fn journal_fill_receipts_preserve_multiple_fills_and_reversal_account_deltas() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("receipt.sqlite");
    let mut cost = DeterministicExecutionCost::zero();
    cost.fee.fixed_fee = 7;
    let mut cfg = config();
    cfg.initial_margin_bps = 1000;
    let mut matcher =
        ExecutionMatcher::create_perpetual_journal(&path, cfg.clone(), cost.clone(), SOURCE)
            .unwrap();
    matcher.apply_mark("initial", key(1), Some(10000)).unwrap();
    matcher.admit(order("a", Side::Buy, 1, 2, 10000)).unwrap();
    matcher.admit(order("b", Side::Buy, 1, 3, 10000)).unwrap();
    let open = matcher.activate(market("two-fills", 20, 10000, 3)).unwrap();
    assert_eq!(open.fills.len(), 2);
    assert_eq!(
        open.fills
            .iter()
            .map(|fill| fill.account_receipt.as_ref().unwrap().fee)
            .sum::<i64>(),
        14
    );
    assert_eq!(
        open.fills[0]
            .account_receipt
            .as_ref()
            .unwrap()
            .after
            .quantity,
        1
    );
    assert_eq!(
        open.fills[1]
            .account_receipt
            .as_ref()
            .unwrap()
            .after
            .quantity,
        2
    );
    matcher
        .admit(order("reverse", Side::Sell, 3, 25, 10000))
        .unwrap();
    let reversal = matcher
        .activate(market("reverse-fill", 40, 10000, 3))
        .unwrap();
    let receipt = reversal.fills[0].account_receipt.as_ref().unwrap();
    assert_eq!(
        (
            receipt.closed_quantity,
            receipt.opened_quantity,
            receipt.fee
        ),
        (2, 1, 7)
    );
    assert_eq!(receipt.after.quantity, -1);
    assert_eq!(receipt.after.fees, 21);
    assert_eq!(receipt.after.wallet, 9979);
    let expected = matcher.perpetual_snapshot().unwrap();
    let head = matcher.journal_head().unwrap();
    drop(matcher);
    let resumed =
        ExecutionMatcher::resume_perpetual_journal(&path, cfg, cost, SOURCE, head).unwrap();
    assert_eq!(resumed.perpetual_snapshot().unwrap(), expected);
}
