//! Synthetic sealed account artifacts; not provider-download acceptance.
use lo2cin4bt_core::cash_execution_matcher::*;
use lo2cin4bt_core::cash_quantity::{ReducerIdentity, ScaleSpec, Side};
use lo2cin4bt_core::perpetual_account::{Config, SameTimestampPolicy};
use lo2cin4bt_core::perpetual_account_data::*;
use std::path::Path;

const BUNDLE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
fn ns(ms: i64) -> i64 {
    ms * 1_000_000
}
fn config(policy: SameTimestampPolicy) -> Config {
    Config {
        identity: ReducerIdentity {
            execution_id: "run".into(),
            candidate_id: "blocks".into(),
            account_id: "account".into(),
            strategy_id: "arbitrary-config".into(),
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
        terms_policy: "explicit-fixed-assumption".into(),
        max_mark_age_ns: ns(70_000),
        same_timestamp: policy,
        max_events: 100,
    }
}
fn pack() -> AccountInputPack {
    AccountInputPack {
        schema_version: "perpetual_account_inputs.v1".into(),
        provider_id: "binance".into(),
        market_type: "usdt_perpetual".into(),
        symbols: vec!["ANYUSDT".into()],
        start_ms: 0,
        end_exclusive_ms: 180_000,
        mark_interval: "1m".into(),
        retrieved_at_ms: 180_001,
        strategy_access: "forbidden".into(),
        funding_time_policy: "exchange_settlement_time".into(),
        mark_time_policy: "bar_end_proxy".into(),
        publication_time_evidence: "not_provided_by_historical_api".into(),
        source_response_hash: "b".repeat(64),
        funding: vec![FundingEvent {
            symbol: "ANYUSDT".into(),
            funding_time_ms: 120_000,
            rate: "0.01".into(),
            settlement_mark: "100".into(),
            rate_type: None, mark_source: None,
        }],
        marks: ["100", "110", "90"]
            .iter()
            .enumerate()
            .map(|(i, p)| MarkBar {
                symbol: "ANYUSDT".into(),
                open_time_ms: i as i64 * 60_000,
                close_time_ms: (i as i64 + 1) * 60_000 - 1,
                available_at_proxy_ms: (i as i64 + 1) * 60_000,
                open: (*p).into(),
                high: (*p).into(),
                low: (*p).into(),
                close: (*p).into(),
            })
            .collect(),
    }
}
fn load(root: &Path, desc: &AccountInputDescriptor, cfg: &Config) -> AccountInputTimeline {
    AccountInputTimeline::load(root, desc, &["ANYUSDT".into()], cfg.clone(), BUNDLE).unwrap()
}
fn durable(path: &Path, cfg: &Config, timeline: &AccountInputTimeline) -> ExecutionMatcher {
    ExecutionMatcher::create_perpetual_journal(
        path,
        cfg.clone(),
        DeterministicExecutionCost::zero(),
        timeline.source_binding_hash(),
    )
    .unwrap()
}
fn key(ms: i64, seq: u64) -> EventKey {
    EventKey {
        effective_time: ns(ms),
        sequence: seq,
    }
}
fn submit(m: &mut ExecutionMatcher, side: Side, cfg: &Config) {
    m.admit(ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
        event_id: "submit".into(),
        order_id: "order".into(),
        side,
        quantity: 2,
        submitted_at: key(60_001, 10),
        activation: key(120_000, 20),
        reference: ReferenceQuote {
            price: 10_000,
            available_at: key(60_000, 1),
            identity: cfg.identity.clone(),
        },
        time_in_force: TimeInForce::IocMarket,
    })
    .unwrap();
}
fn market(cfg: &Config) -> MatchingEvent {
    MatchingEvent {
        event_id: "open".into(),
        key: key(120_000, 20),
        raw_price: 10_000,
        capacity: Some(PriorCompletedCapacity {
            quantity: 10,
            completed_at: key(60_000, 1),
            source_id: "prior-completed".into(),
            identity: cfg.identity.clone(),
        }),
        identity: cfg.identity.clone(),
    }
}

#[test]
fn marks_use_availability_and_never_the_unfinished_bar_close() {
    let dir = tempfile::tempdir().unwrap();
    let desc = write_artifact(dir.path(), &pack()).unwrap();
    let cfg = config(SameTimestampPolicy::FundingBeforeFill);
    let mut timeline = load(dir.path(), &desc, &cfg);
    let mut m = durable(&dir.path().join("journal.sqlite"), &cfg, &timeline);
    assert_eq!(
        m.advance_account_inputs(&mut timeline, ns(59_999), AccountInputBoundary::BeforeFill)
            .unwrap(),
        0
    );
    assert_eq!(m.perpetual_snapshot().unwrap().account.mark, None);
    assert_eq!(
        m.advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::BeforeFill)
            .unwrap(),
        1
    );
    assert_eq!(m.perpetual_snapshot().unwrap().account.mark, Some(10_000));
    m.advance_account_inputs(&mut timeline, ns(119_999), AccountInputBoundary::AfterFill)
        .unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().account.mark, Some(10_000));
    assert_eq!(timeline.processed_count(), 1);
}

#[test]
fn both_same_timestamp_policies_apply_to_long_and_short_funding() {
    for policy in [
        SameTimestampPolicy::FundingBeforeFill,
        SameTimestampPolicy::FillBeforeFunding,
    ] {
        for side in [Side::Buy, Side::Sell] {
            let dir = tempfile::tempdir().unwrap();
            let desc = write_artifact(dir.path(), &pack()).unwrap();
            let cfg = config(policy);
            let mut timeline = load(dir.path(), &desc, &cfg);
            let mut m = durable(&dir.path().join("journal.sqlite"), &cfg, &timeline);
            m.advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::AfterFill)
                .unwrap();
            submit(&mut m, side, &cfg);
            m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::BeforeFill)
                .unwrap();
            m.activate_next_bar_open_proxy(market(&cfg)).unwrap();
            m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::AfterFill)
                .unwrap();
            let expected = if policy == SameTimestampPolicy::FundingBeforeFill {
                0
            } else if side == Side::Buy {
                -200
            } else {
                200
            };
            assert_eq!(
                m.perpetual_snapshot().unwrap().account.funding_net,
                expected
            );
            assert_eq!(
                m.perpetual_snapshot().unwrap().account.wallet,
                100_000 + expected
            );
            assert_eq!(timeline.processed_count(), 3);
            let before = m.perpetual_snapshot().unwrap();
            let head = m.journal_head().unwrap();
            assert_eq!(
                m.advance_account_inputs(
                    &mut timeline,
                    ns(120_000),
                    AccountInputBoundary::AfterFill
                )
                .unwrap(),
                0
            );
            assert_eq!(m.journal_head().unwrap(), head);
            assert_eq!(m.perpetual_snapshot().unwrap(), before);
        }
    }
}

#[test]
fn restored_journal_rebuilds_input_cursor_without_charging_again() {
    let dir = tempfile::tempdir().unwrap();
    let desc = write_artifact(dir.path(), &pack()).unwrap();
    let cfg = config(SameTimestampPolicy::FillBeforeFunding);
    let mut timeline = load(dir.path(), &desc, &cfg);
    let path = dir.path().join("journal.sqlite");
    let mut m = durable(&path, &cfg, &timeline);
    m.advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::AfterFill)
        .unwrap();
    submit(&mut m, Side::Buy, &cfg);
    m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::BeforeFill)
        .unwrap();
    m.activate_next_bar_open_proxy(market(&cfg)).unwrap();
    m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::AfterFill)
        .unwrap();
    let snapshot = m.perpetual_snapshot().unwrap();
    let head = m.journal_head().unwrap();
    drop(m);
    let mut resumed = ExecutionMatcher::resume_perpetual_journal(
        &path,
        cfg.clone(),
        DeterministicExecutionCost::zero(),
        timeline.source_binding_hash(),
        head.clone(),
    )
    .unwrap();
    let mut fresh = load(dir.path(), &desc, &cfg);
    assert!(resumed
        .advance_account_inputs(&mut fresh, ns(120_000), AccountInputBoundary::BeforeFill)
        .is_err());
    resumed
        .advance_account_inputs(&mut fresh, ns(120_000), AccountInputBoundary::AfterFill)
        .unwrap();
    assert_eq!(resumed.journal_head().unwrap(), head);
    assert_eq!(resumed.perpetual_snapshot().unwrap(), snapshot);
    resumed
        .advance_account_inputs(&mut fresh, ns(180_000), AccountInputBoundary::AfterFill)
        .unwrap();
    assert_eq!(
        resumed.perpetual_snapshot().unwrap().account.mark,
        Some(9000)
    );
    assert_eq!(
        resumed.perpetual_snapshot().unwrap().account.funding_net,
        -200
    );
}

#[test]
fn wrong_binding_backward_cut_and_outside_window_are_rejected_before_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let desc = write_artifact(dir.path(), &pack()).unwrap();
    let cfg = config(SameTimestampPolicy::FundingBeforeFill);
    let mut timeline = load(dir.path(), &desc, &cfg);
    let mut m = ExecutionMatcher::create_perpetual_journal(
        dir.path().join("wrong.sqlite"),
        cfg.clone(),
        DeterministicExecutionCost::zero(),
        BUNDLE,
    )
    .unwrap();
    assert!(m
        .advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::AfterFill)
        .is_err());
    assert_eq!(timeline.processed_count(), 0);
    assert_eq!(m.journal_head().unwrap().count, 0);
    let mut m = durable(&dir.path().join("right.sqlite"), &cfg, &timeline);
    m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::AfterFill)
        .unwrap();
    let before = m.perpetual_snapshot().unwrap();
    let head = m.journal_head().unwrap();
    for cut in [-1, ns(119_999), ns(180_001)] {
        assert!(m
            .advance_account_inputs(&mut timeline, cut, AccountInputBoundary::AfterFill)
            .is_err());
    }
    assert_eq!(m.journal_head().unwrap(), head);
    assert_eq!(m.perpetual_snapshot().unwrap(), before);
}

#[test]
fn artifact_tampering_and_future_unrepresentable_inputs_fail_before_execution() {
    let dir = tempfile::tempdir().unwrap();
    let desc = write_artifact(dir.path(), &pack()).unwrap();
    let cfg = config(SameTimestampPolicy::FundingBeforeFill);
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join(&desc.path))
        .unwrap()
        .write_all(b" ")
        .unwrap();
    assert!(AccountInputTimeline::load(
        dir.path(),
        &desc,
        &["ANYUSDT".into()],
        cfg.clone(),
        BUNDLE
    )
    .is_err());
    let bad = tempfile::tempdir().unwrap();
    let mut p = pack();
    p.marks[2].open = "90.001".into();
    p.marks[2].high = "90.001".into();
    p.marks[2].low = "90.001".into();
    p.marks[2].close = "90.001".into();
    let desc = write_artifact(bad.path(), &p).unwrap();
    assert!(AccountInputTimeline::load(bad.path(), &desc, &p.symbols, cfg, BUNDLE).is_err());
}

#[test]
fn valuation_prices_need_precision_not_order_tick_and_funding_uses_exact_source() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = pack();
    for (row, price) in p.marks.iter_mut().zip(["100.01", "110.02", "90.03"]) {
        row.open = price.into();
        row.high = price.into();
        row.low = price.into();
        row.close = price.into();
    }
    p.funding[0].settlement_mark = "100.01".into();
    let desc = write_artifact(dir.path(), &p).unwrap();
    let mut cfg = config(SameTimestampPolicy::FillBeforeFunding);
    cfg.scales.price_increment = 100;
    cfg.scales.money_increment = 5;
    let mut timeline = load(dir.path(), &desc, &cfg);
    let mut m = durable(&dir.path().join("journal.sqlite"), &cfg, &timeline);
    m.advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::BeforeFill)
        .unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().account.mark, Some(10001));
    submit(&mut m, Side::Buy, &cfg);
    m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::BeforeFill)
        .unwrap();
    m.activate_next_bar_open_proxy(market(&cfg)).unwrap();
    m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::AfterFill)
        .unwrap();
    let state = m.perpetual_snapshot().unwrap();
    assert_eq!(state.account.quantity, 2);
    assert_eq!(state.account.funding_net, -200);
    assert_eq!(state.account.wallet, 99800);
    // Funding updates valuation to its own supplied settlement mark, 100.01.
    assert_eq!(state.account.unrealized_pnl, 0);
    let head = m.journal_head().unwrap();
    let mut invalid = market(&cfg);
    invalid.event_id = "off-tick-execution".into();
    invalid.key = key(120_001, 30);
    invalid.raw_price = 10001;
    assert!(m.activate(invalid).is_err());
    assert_eq!(m.journal_head().unwrap(), head);
    assert_eq!(m.perpetual_snapshot().unwrap(), state);
}

#[test]
#[ignore = "explicit real-provider valuation precision acceptance"]
fn real_marks_preserve_fractional_precision_with_separate_order_tick_and_lot() {
    let acceptance = std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap();
    let accepted: serde_json::Value =
        serde_json::from_slice(&std::fs::read(acceptance).unwrap()).unwrap();
    let manifest_path = std::path::PathBuf::from(accepted["manifest"].as_str().unwrap());
    let root = manifest_path.parent().unwrap();
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let descriptor: AccountInputDescriptor =
        serde_json::from_value(manifest["execution_stream"]["account_inputs"].clone()).unwrap();
    let symbols: Vec<String> =
        serde_json::from_value(manifest["execution_stream"]["symbols"].clone()).unwrap();
    let hash = manifest["seal"]["content_hash"].as_str().unwrap();
    let output = std::path::PathBuf::from(std::env::var("LO2CIN4BT_VALUATION_OUTPUT").unwrap());
    std::fs::create_dir(&output).unwrap();
    let pack = load_artifact(root, &descriptor, &symbols).unwrap();
    for symbol in &symbols {
        let mut cfg = config(SameTimestampPolicy::FundingBeforeFill);
        cfg.identity.instrument = symbol.clone();
        // Explicit test assumptions, not a claim about historical exchange rules.
        cfg.terms_policy = "explicit-valuation-precision-test.v1".into();
        cfg.scales = ScaleSpec {
            money_scale: 8,
            price_scale: 8,
            quantity_scale: 3,
            money_increment: 1,
            price_increment: 10_000_000,
            quantity_increment: 1,
        };
        cfg.initial_wallet = 100_000_000_000;
        cfg.max_events = 20_000;
        cfg.max_mark_age_ns = ns(70_000);
        let rows: Vec<_> = pack.marks.iter().filter(|r| r.symbol == *symbol).collect();
        assert!(rows
            .iter()
            .any(
                |r| decimal_to_atoms(&r.close, 8, true).unwrap() % cfg.scales.price_increment != 0
            ));
        let mut timeline =
            AccountInputTimeline::load(root, &descriptor, &symbols, cfg.clone(), hash).unwrap();
        let source = timeline.source_binding_hash().to_string();
        let path = output.join(format!("{symbol}.sqlite"));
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
        assert_eq!(
            m.perpetual_snapshot().unwrap().account.mark,
            Some(decimal_to_atoms(&rows.last().unwrap().close, 8, true).unwrap())
        );
        assert_eq!(timeline.processed_count(), 4329);
        let receipt = m.perpetual_result_receipt(hash).unwrap();
        let expected = m.perpetual_snapshot().unwrap();
        drop(m);
        assert_eq!(
            validate_perpetual_result_receipt(&path, cfg, cost, &source, hash, &receipt).unwrap(),
            expected
        );
        std::fs::write(
            output.join(format!("{symbol}.json")),
            serde_json::to_vec_pretty(&receipt).unwrap(),
        )
        .unwrap();
    }
}

#[test]
fn a_consumed_cursor_cannot_be_reused_with_an_empty_or_divergent_journal() {
    let dir = tempfile::tempdir().unwrap();
    let desc = write_artifact(dir.path(), &pack()).unwrap();
    let cfg = config(SameTimestampPolicy::FundingBeforeFill);
    let mut timeline = load(dir.path(), &desc, &cfg);
    let mut first = durable(&dir.path().join("first.sqlite"), &cfg, &timeline);
    first
        .advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::AfterFill)
        .unwrap();
    let mut empty = durable(&dir.path().join("empty.sqlite"), &cfg, &timeline);
    assert!(empty
        .advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::AfterFill)
        .is_err());
    assert_eq!(empty.journal_head().unwrap().count, 0);
    let mut divergent = durable(&dir.path().join("divergent.sqlite"), &cfg, &timeline);
    divergent
        .apply_mark("different-mark", key(60_000, 1), Some(9999))
        .unwrap();
    let before = divergent.journal_head().unwrap();
    assert!(divergent
        .advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::AfterFill)
        .is_err());
    assert_eq!(divergent.journal_head().unwrap(), before);
}

#[test]
fn source_commit_failure_recovers_only_the_committed_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let desc = write_artifact(dir.path(), &pack()).unwrap();
    let cfg = config(SameTimestampPolicy::FillBeforeFunding);
    let mut timeline = load(dir.path(), &desc, &cfg);
    let path = dir.path().join("journal.sqlite");
    let mut m = durable(&path, &cfg, &timeline);
    m.advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::AfterFill)
        .unwrap();
    submit(&mut m, Side::Buy, &cfg);
    m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::BeforeFill)
        .unwrap();
    m.activate_next_bar_open_proxy(market(&cfg)).unwrap();
    let head = m.journal_head().unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER refuse_funding BEFORE INSERT ON execution_journal_rows WHEN NEW.operation_key LIKE 'funding:%' BEGIN SELECT RAISE(ABORT, 'injected write failure'); END;").unwrap();
    assert!(m
        .advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::AfterFill)
        .is_err());
    assert_eq!(timeline.processed_count(), 2);
    assert!(m.perpetual_snapshot().is_err());
    drop(m);
    db.execute_batch("DROP TRIGGER refuse_funding;").unwrap();
    drop(db);
    let mut m = ExecutionMatcher::resume_perpetual_journal(
        &path,
        cfg.clone(),
        DeterministicExecutionCost::zero(),
        timeline.source_binding_hash(),
        head,
    )
    .unwrap();
    let mut fresh = load(dir.path(), &desc, &cfg);
    m.advance_account_inputs(&mut fresh, ns(120_000), AccountInputBoundary::AfterFill)
        .unwrap();
    assert_eq!(m.perpetual_snapshot().unwrap().account.wallet, 99_800);
    let after = m.journal_head().unwrap();
    m.advance_account_inputs(&mut fresh, ns(120_000), AccountInputBoundary::AfterFill)
        .unwrap();
    assert_eq!(m.journal_head().unwrap(), after);
}

#[test]
fn account_settings_symbol_and_same_time_policy_cannot_be_swapped() {
    let dir = tempfile::tempdir().unwrap();
    let desc = write_artifact(dir.path(), &pack()).unwrap();
    let cfg = config(SameTimestampPolicy::FillBeforeFunding);
    let mut timeline = load(dir.path(), &desc, &cfg);
    let mut other = cfg.clone();
    other.same_timestamp = SameTimestampPolicy::FundingBeforeFill;
    let mut m = durable(&dir.path().join("journal.sqlite"), &other, &timeline);
    assert!(m
        .advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::AfterFill)
        .is_err());
    assert_eq!(m.journal_head().unwrap().count, 0);
    other.identity.instrument = "OTHERUSDT".into();
    assert!(
        AccountInputTimeline::load(dir.path(), &desc, &["ANYUSDT".into()], other, BUNDLE).is_err()
    );
}

#[test]
fn irregular_negative_funding_applies_at_its_exact_event_time() {
    for side in [Side::Buy, Side::Sell] {
        let dir = tempfile::tempdir().unwrap();
        let mut p = pack();
        p.funding[0].funding_time_ms = 120_007;
        p.funding[0].rate = "-0.01".into();
        let desc = write_artifact(dir.path(), &p).unwrap();
        let cfg = config(SameTimestampPolicy::FundingBeforeFill);
        let mut timeline = load(dir.path(), &desc, &cfg);
        let mut m = durable(&dir.path().join("journal.sqlite"), &cfg, &timeline);
        m.advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::AfterFill)
            .unwrap();
        submit(&mut m, side, &cfg);
        m.advance_account_inputs(&mut timeline, ns(120_000), AccountInputBoundary::BeforeFill)
            .unwrap();
        m.activate_next_bar_open_proxy(market(&cfg)).unwrap();
        m.advance_account_inputs(
            &mut timeline,
            ns(120_007) - 1,
            AccountInputBoundary::AfterFill,
        )
        .unwrap();
        assert_eq!(m.perpetual_snapshot().unwrap().account.funding_net, 0);
        m.advance_account_inputs(&mut timeline, ns(120_007), AccountInputBoundary::AfterFill)
            .unwrap();
        let expected = if side == Side::Buy { 200 } else { -200 };
        assert_eq!(
            m.perpetual_snapshot().unwrap().account.funding_net,
            expected
        );
    }
}

#[test]
fn changing_future_rows_cannot_rewrite_the_earlier_account_state() {
    let run = |changed: bool| {
        let dir = tempfile::tempdir().unwrap();
        let mut p = pack();
        if changed {
            p.funding[0].rate = "-0.5".into();
            for row in &mut p.marks[1..] {
                row.open = "9999".into();
                row.high = "9999".into();
                row.low = "9999".into();
                row.close = "9999".into();
            }
        }
        let desc = write_artifact(dir.path(), &p).unwrap();
        let cfg = config(SameTimestampPolicy::FundingBeforeFill);
        let mut timeline = load(dir.path(), &desc, &cfg);
        let mut m = durable(&dir.path().join("journal.sqlite"), &cfg, &timeline);
        m.advance_account_inputs(&mut timeline, ns(60_000), AccountInputBoundary::AfterFill)
            .unwrap();
        submit(&mut m, Side::Buy, &cfg);
        m.advance_account_inputs(
            &mut timeline,
            ns(120_000) - 1,
            AccountInputBoundary::BeforeFill,
        )
        .unwrap();
        m.perpetual_snapshot().unwrap()
    };
    assert_eq!(run(false), run(true));
}

#[test]
fn a_multi_symbol_attachment_advances_only_the_bound_account() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = pack();
    p.symbols.push("OTHERUSDT".into());
    let mut funding = p.funding[0].clone();
    funding.symbol = "OTHERUSDT".into();
    funding.rate = "-0.99".into();
    p.funding.push(funding);
    let extra = p
        .marks
        .iter()
        .cloned()
        .map(|mut row| {
            row.symbol = "OTHERUSDT".into();
            row
        })
        .collect::<Vec<_>>();
    p.marks.extend(extra);
    let desc = write_artifact(dir.path(), &p).unwrap();
    let cfg = config(SameTimestampPolicy::FundingBeforeFill);
    let mut timeline =
        AccountInputTimeline::load(dir.path(), &desc, &p.symbols, cfg.clone(), BUNDLE).unwrap();
    let mut m = durable(&dir.path().join("journal.sqlite"), &cfg, &timeline);
    m.advance_account_inputs(&mut timeline, ns(180_000), AccountInputBoundary::AfterFill)
        .unwrap();
    assert_eq!(timeline.processed_count(), 4);
    assert_eq!(m.journal_head().unwrap().count, 4);
}
