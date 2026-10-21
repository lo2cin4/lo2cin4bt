include!("perpetual_order_lifecycle.rs");

const SOURCE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const REQUEST: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn durable(path: &std::path::Path) -> ExecutionMatcher {
    ExecutionMatcher::create_perpetual_journal(
        path,
        config(),
        DeterministicExecutionCost::zero(),
        SOURCE,
    )
    .unwrap()
}

fn validate(
    path: &std::path::Path,
    receipt: &PerpetualResultReceipt,
) -> Result<PerpetualMatcherSnapshot, MatcherError> {
    validate_perpetual_result_receipt(
        path,
        config(),
        DeterministicExecutionCost::zero(),
        SOURCE,
        REQUEST,
        receipt,
    )
}

#[test]
fn result_receipt_replays_long_short_funding_and_pending_margin_without_writes() {
    for side in [Side::Buy, Side::Sell] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let mut m = durable(&path);
        m.apply_mark("mark", key(1), Some(10000)).unwrap();
        m.admit(order("one", side, 2, 2, 10000)).unwrap();
        m.activate(market("fill", 20, 10000, 1)).unwrap();
        m.apply_funding("fund", key(21), "settlement", 1, 2, 10000)
            .unwrap();
        m.admit(order("pending", side, 1, 22, 10000)).unwrap();
        let receipt = m.perpetual_result_receipt(REQUEST).unwrap();
        let expected = m.perpetual_snapshot().unwrap();
        assert_eq!(receipt.financial_snapshot["reserved_margin"], "2500");
        // One unit at 100 USDT, a 1% funding charge to longs and credit to shorts.
        let (wallet, position, funding) = match side {
            Side::Buy => ("9900", "1", "-100"),
            Side::Sell => ("10100", "-1", "100"),
        };
        assert_eq!(receipt.financial_snapshot["wallet"], wallet);
        assert_eq!(receipt.financial_snapshot["quantity"], position);
        assert_eq!(receipt.financial_snapshot["funding_net"], funding);
        let encoded = serde_json::to_vec(&receipt).unwrap();
        let receipt: PerpetualResultReceipt = serde_json::from_slice(&encoded).unwrap();
        drop(m);
        let before = std::fs::read(&path).unwrap();
        assert_eq!(validate(&path, &receipt).unwrap(), expected);
        assert_eq!(std::fs::read(&path).unwrap(), before);
        // A receipt can describe an unfinished order: it is an account checkpoint,
        // never proof that a complete backtest window was executed.
        assert_eq!(receipt.result_type, "perpetual_account_checkpoint");
    }
}

#[test]
fn result_receipt_rejects_every_financial_field_mutation_and_extra_fields() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    let receipt = m.perpetual_result_receipt(REQUEST).unwrap();
    drop(m);
    for field in receipt.financial_snapshot.as_object().unwrap().keys() {
        let mut changed = receipt.clone();
        changed.financial_snapshot[field] = serde_json::json!("incorrect");
        assert!(validate(&path, &changed).is_err(), "{field}");
    }
    let mut changed = receipt.clone();
    changed.financial_snapshot["fabricated_profit"] = serde_json::json!("100");
    assert!(validate(&path, &changed).is_err());
    let mut changed = receipt.clone();
    changed.financial_snapshot["wallet"] = serde_json::json!(10000);
    assert!(validate(&path, &changed).is_err());
}

#[test]
fn result_receipt_binds_request_source_context_head_and_schema() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    m.apply_mark("mark", key(1), Some(10000)).unwrap();
    let receipt = m.perpetual_result_receipt(REQUEST).unwrap();
    drop(m);
    for field in [
        "schema_version",
        "result_type",
        "request_hash",
        "source_binding_sha256",
        "execution_context_sha256",
    ] {
        let mut changed = serde_json::to_value(&receipt).unwrap();
        changed[field] = serde_json::json!("invalid");
        let changed = serde_json::from_value(changed).unwrap();
        assert!(validate(&path, &changed).is_err(), "{field}");
    }
    let mut changed = receipt.clone();
    changed.journal_head.count += 1;
    assert!(validate(&path, &changed).is_err());
    let mut cfg = config();
    cfg.initial_wallet += 1;
    assert!(validate_perpetual_result_receipt(
        &path,
        cfg,
        DeterministicExecutionCost::zero(),
        SOURCE,
        REQUEST,
        &receipt
    )
    .is_err());
    let mut cost = DeterministicExecutionCost::zero();
    cost.fee.fixed_fee = 1;
    assert!(
        validate_perpetual_result_receipt(&path, config(), cost, SOURCE, REQUEST, &receipt)
            .is_err()
    );
    assert!(validate_perpetual_result_receipt(
        &path,
        config(),
        DeterministicExecutionCost::zero(),
        &"c".repeat(64),
        REQUEST,
        &receipt
    )
    .is_err());
    assert!(validate_perpetual_result_receipt(
        &path,
        config(),
        DeterministicExecutionCost::zero(),
        SOURCE,
        &"d".repeat(64),
        &receipt
    )
    .is_err());
}

#[test]
fn result_receipt_preserves_large_integer_precision_and_no_trade_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut cfg = config();
    cfg.initial_wallet = 9_007_199_254_740_993;
    let m = ExecutionMatcher::create_perpetual_journal(
        &path,
        cfg.clone(),
        DeterministicExecutionCost::zero(),
        SOURCE,
    )
    .unwrap();
    let receipt = m.perpetual_result_receipt(REQUEST).unwrap();
    assert_eq!(receipt.financial_snapshot["wallet"], "9007199254740993");
    assert_eq!(receipt.financial_snapshot["quantity"], "0");
    assert_eq!(receipt.financial_snapshot["mark"], serde_json::Value::Null);
    let expected = m.perpetual_snapshot().unwrap();
    drop(m);
    assert_eq!(
        validate_perpetual_result_receipt(
            &path,
            cfg,
            DeterministicExecutionCost::zero(),
            SOURCE,
            REQUEST,
            &receipt
        )
        .unwrap(),
        expected
    );
}

#[test]
fn result_receipt_requires_durable_healthy_perpetual_journal() {
    let m = matcher();
    assert!(m.perpetual_result_receipt(REQUEST).is_err());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.sqlite");
    let mut m = durable(&path);
    assert!(m.perpetual_result_receipt("not-a-request-hash").is_err());
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER reject_receipt BEFORE INSERT ON execution_journal_rows BEGIN SELECT RAISE(FAIL,'failure'); END;").unwrap();
    assert!(m.apply_mark("uncommitted", key(1), Some(10000)).is_err());
    assert!(m.perpetual_result_receipt(REQUEST).is_err());
}

#[test]
fn result_receipt_rejects_missing_truncated_and_modified_journal() {
    for corruption in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.sqlite");
        let mut m = durable(&path);
        m.apply_mark("mark", key(1), Some(10000)).unwrap();
        let receipt = m.perpetual_result_receipt(REQUEST).unwrap();
        drop(m);
        if corruption == 0 {
            assert!(validate(&dir.path().join("missing.sqlite"), &receipt).is_err());
            assert!(!dir.path().join("missing.sqlite").exists());
        } else {
            let db = rusqlite::Connection::open(&path).unwrap();
            if corruption == 1 {
                db.execute("DELETE FROM execution_journal_rows WHERE cursor=1", [])
                    .unwrap();
            } else {
                db.execute(
                    "UPDATE execution_journal_rows SET record=?1 WHERE cursor=1",
                    [b"{}".as_slice()],
                )
                .unwrap();
            }
            drop(db);
            assert!(validate(&path, &receipt).is_err());
        }
    }
}

#[test]
#[ignore = "explicit sealed real-provider account-input acceptance"]
fn real_sealed_account_inputs_produce_verified_receipts_for_each_symbol() {
    use lo2cin4bt_core::perpetual_account_data::AccountInputDescriptor;
    let output_dir = std::path::PathBuf::from(
        std::env::var("LO2CIN4BT_RECEIPT_OUTPUT").expect("new receipt evidence directory required"),
    );
    std::fs::create_dir(&output_dir).unwrap();
    let accepted_path = std::path::PathBuf::from(
        std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE")
            .expect("real-provider acceptance JSON required"),
    );
    let accepted: serde_json::Value =
        serde_json::from_slice(&std::fs::read(accepted_path).unwrap()).unwrap();
    let manifest_path = std::path::PathBuf::from(accepted["manifest"].as_str().unwrap());
    let root = manifest_path.parent().unwrap();
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let descriptor: AccountInputDescriptor =
        serde_json::from_value(manifest["execution_stream"]["account_inputs"].clone()).unwrap();
    let symbols: Vec<String> =
        serde_json::from_value(manifest["execution_stream"]["symbols"].clone()).unwrap();
    let hash = manifest["seal"]["content_hash"].as_str().unwrap();
    for symbol in &symbols {
        let mut cfg = config();
        cfg.identity.instrument = symbol.clone();
        cfg.scales.money_scale = 8;
        cfg.scales.price_scale = 8;
        // This is a flat-account input replay, with explicit whole-unit test
        // assumptions; it does not claim historical exchange trading increments.
        cfg.scales.quantity_scale = 0;
        cfg.initial_wallet = 100_000_000_000;
        cfg.max_events = 20_000;
        let mut timeline =
            AccountInputTimeline::load(root, &descriptor, &symbols, cfg.clone(), hash).unwrap();
        let source = timeline.source_binding_hash().to_string();
        let path = output_dir.join(format!("receipt-acceptance-{symbol}.sqlite"));
        let cost = DeterministicExecutionCost::zero();
        let mut m =
            ExecutionMatcher::create_perpetual_journal(&path, cfg.clone(), cost.clone(), &source)
                .unwrap();
        m.advance_account_inputs(
            &mut timeline,
            descriptor.end_exclusive_ms * 1_000_000,
            AccountInputBoundary::AfterFill,
        )
        .unwrap();
        let receipt = m.perpetual_result_receipt(REQUEST).unwrap();
        assert_eq!(receipt.journal_head.count, 4329);
        assert_eq!(receipt.financial_snapshot["wallet"], "100000000000");
        assert_eq!(receipt.financial_snapshot["quantity"], "0");
        let expected = m.perpetual_snapshot().unwrap();
        drop(m);
        assert_eq!(
            validate_perpetual_result_receipt(&path, cfg, cost, &source, REQUEST, &receipt)
                .unwrap(),
            expected
        );
        std::fs::write(
            output_dir.join(format!("receipt-acceptance-{symbol}.json")),
            serde_json::to_vec_pretty(&receipt).unwrap(),
        )
        .unwrap();
    }
}
