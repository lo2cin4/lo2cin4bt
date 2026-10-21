// Reuse sealed input fixtures and prior clock regression cases without adding
// another provider, strategy evaluator, matcher or financial implementation.
#[path = "perpetual_input_timeline.rs"]
mod fixture;

#[path = "position_target_bridge.rs"]
mod strategy_fixture;

use lo2cin4bt_core::cash_execution_matcher::*;
use lo2cin4bt_core::cash_quantity::{ReducerIdentity, ScaleSpec, Side};
use lo2cin4bt_core::perpetual_account::{Config, SameTimestampPolicy};
use lo2cin4bt_core::perpetual_account_data::*;

#[test]
fn unchanged_target_holds_actual_partial_position_without_daily_rebalancing() {
    let (_dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FundingBeforeFill);
    let mut first = market(&cfg, "hold-partial-open", 90_000);
    first.capacity.as_mut().unwrap().quantity = 3;
    let frames = vec![
        PerpetualPeriodFrame {
            decision_at: key(60_000, 1000),
            target: Some(target(&cfg, "hold-first", 1, 60_000, 90_000)),
            execution: first,
        },
        PerpetualPeriodFrame {
            decision_at: key(119_000, 1000),
            target: Some(target(&cfg, "hold-repeat", 1, 119_000, 120_000)),
            execution: market(&cfg, "hold-second-open", 120_000),
        },
    ];
    let result = m
        .execute_perpetual_position_period(
            &mut inputs,
            &frames,
            180_000_000_000,
            &"d".repeat(64),
            true,
        )
        .unwrap();
    assert_eq!(result.held_same_target, vec![false, true]);
    assert_eq!(result.activations[0].fills[0].quantity, 3);
    assert!(result.activations[1].fills.is_empty());
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 3);
    assert_eq!(m.perpetual_snapshot().unwrap().account.wallet, 99_700);
}

#[test]
fn unchanged_target_without_actual_holding_is_not_assumed_filled() {
    let (_dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FundingBeforeFill);
    let mut too_small = target(&cfg, "not-rounded-first", 1, 60_000, 90_000);
    too_small.reference.price = 10_000_000;
    let frames = vec![
        PerpetualPeriodFrame {
            decision_at: key(60_000, 1000),
            target: Some(too_small),
            execution: market(&cfg, "not-rounded-open", 90_000),
        },
        PerpetualPeriodFrame {
            decision_at: key(119_000, 1000),
            target: Some(target(&cfg, "real-next-order", 1, 119_000, 120_000)),
            execution: market(&cfg, "real-next-open", 120_000),
        },
    ];
    let result = m
        .execute_perpetual_position_period(
            &mut inputs,
            &frames,
            180_000_000_000,
            &"d".repeat(64),
            true,
        )
        .unwrap();
    assert_eq!(result.held_same_target, vec![false, false]);
    assert!(result.activations[0].fills.is_empty());
    assert_eq!(result.activations[1].fills[0].quantity, 10);
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 10);
}

#[test]
fn original_sma_ema_and_non_average_blocks_execute_signed_period_targets() {
    for kind in ["sma", "ema", "threshold"] {
        let (dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FundingBeforeFill);
        let mut request = strategy_fixture::request(kind);
        request.data_requirements.symbols = vec![cfg.identity.instrument.clone()];
        request.request_hash = request.computed_hash().unwrap();
        let prices = [100.0, 90.0, 110.0, 80.0, 130.0, 70.0, 140.0];
        let series = lo2cin4bt_core::engine_runtime::prepare_position_target_series(
            &request,
            &prices,
            &std::collections::BTreeMap::new(),
            2,
        )
        .unwrap();
        // Controlled, pre-bound test rows. This is not the public sealed-data
        // adapter. Alternating directions exercise hold policy without ever
        // assuming an unfilled order reached its target.
        let frames: Vec<_> = series
            .targets
            .iter()
            .enumerate()
            .map(|(i, weight)| {
                let submit = 60_000 + i as i64 * 15_000;
                let activation = submit + 5_000;
                // first_decision_row validates feature readiness; the owning
                // runtime applies the scoring window separately, as cash does.
                let intent = weight.as_ref().filter(|_| i >= 2).map(|weight| {
                    let mut intent = target(&cfg, &format!("config-{i}"), 0, submit, activation);
                    intent.target = weight.clone();
                    intent.reference.price = (prices[i] * 100.0) as i64;
                    intent
                });
                PerpetualPeriodFrame {
                    decision_at: key(submit, 1000),
                    target: intent,
                    execution: market(&cfg, &format!("open-{i}"), activation),
                }
            })
            .collect();
        let result = m
            .execute_perpetual_period(&mut inputs, &frames, 180_000_000_000, &request.request_hash)
            .unwrap();
        assert_eq!(result.activations.len(), 7);
        assert!(result.activations[0].fills.is_empty());
        assert!(result.activations[1].fills.is_empty());
        let quantities: Vec<_> = result.admissions[2..]
            .iter()
            .map(|a| match a {
                Some(PerpetualTargetAdmission::Admitted { audit, .. }) => {
                    audit.rounded_target_quantity
                }
                _ => panic!("alternating configured targets must produce orders"),
            })
            .collect();
        assert_eq!(
            quantities,
            vec![Some(4), Some(-3), Some(3), Some(-3), Some(3)]
        );
        assert_eq!(
            result.activations[2..]
                .iter()
                .map(|a| a.fills[0].quantity)
                .collect::<Vec<_>>(),
            vec![4, 7, 6, 6, 6]
        );
        let snapshot = m.perpetual_snapshot().unwrap();
        assert_eq!(snapshot.account.quantity, 3);
        assert_eq!(snapshot.account.wallet, 100_300);
        assert_eq!(snapshot.account.unrealized_pnl, -3_000);
        assert_eq!(
            validate_perpetual_result_receipt(
                &dir.path().join("clock.sqlite"),
                cfg,
                DeterministicExecutionCost::zero(),
                inputs.source_binding_hash(),
                &request.request_hash,
                &result.receipt
            )
            .unwrap(),
            snapshot
        );
    }
}

#[test]
fn full_period_short_and_no_trade_period_use_the_same_account_clock() {
    for numerator in [Some(-1), None] {
        let (_dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FundingBeforeFill);
        let frames = vec![PerpetualPeriodFrame {
            decision_at: key(60_000, 1000),
            target: numerator.map(|n| target(&cfg, "generic-target", n, 60_000, 90_000)),
            execution: market(&cfg, "generic-open", 90_000),
        }];
        let result = m
            .execute_perpetual_period(&mut inputs, &frames, 180_000_000_000, &"d".repeat(64))
            .unwrap();
        let state = m.perpetual_snapshot().unwrap();
        assert_eq!(result.processed_account_inputs, 4);
        assert_eq!(state.reserved_margin, 0);
        if numerator.is_some() {
            assert_eq!(state.account.quantity, -10);
            assert_eq!(state.account.wallet, 101_000);
            assert_eq!(state.account.unrealized_pnl, 10_000);
        } else {
            assert_eq!(state.account.quantity, 0);
            assert_eq!(state.account.wallet, 100_000);
            assert!(result.activations[0].fills.is_empty());
        }
    }
}

#[test]
fn full_period_keeps_no_action_positions_and_finishes_account_inputs() {
    let (dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FundingBeforeFill);
    let frames = vec![
        PerpetualPeriodFrame {
            decision_at: key(60_000, 1000),
            target: Some(target(&cfg, "period-long", 1, 60_000, 90_000)),
            execution: market(&cfg, "period-open-1", 90_000),
        },
        PerpetualPeriodFrame {
            decision_at: key(119_000, 1000),
            target: None,
            execution: market(&cfg, "period-open-2", 120_000),
        },
    ];
    let result = m
        .execute_perpetual_period(&mut inputs, &frames, 180_000_000_000, &"d".repeat(64))
        .unwrap();
    assert_eq!(result.activations.len(), 2);
    assert!(result.admissions[1].is_none());
    let snapshot = m.perpetual_snapshot().unwrap();
    assert_eq!(snapshot.account.quantity, 10);
    assert_eq!(snapshot.account.wallet, 99_000);
    assert_eq!(snapshot.account.unrealized_pnl, -10_000);
    assert_eq!(inputs.processed_count(), 4);
    assert_eq!(
        validate_perpetual_result_receipt(
            &dir.path().join("clock.sqlite"),
            cfg,
            DeterministicExecutionCost::zero(),
            inputs.source_binding_hash(),
            &"d".repeat(64),
            &result.receipt
        )
        .unwrap(),
        snapshot
    );
    let head = m.journal_head().unwrap();
    assert!(m
        .execute_perpetual_period(&mut inputs, &frames, 180_000_000_000, &"d".repeat(64))
        .is_err());
    assert_eq!(head, m.journal_head().unwrap());
}

#[test]
fn invalid_late_period_frame_is_rejected_before_any_account_write() {
    for problem in 0..4 {
        let (_dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FundingBeforeFill);
        let mut frames = vec![
            PerpetualPeriodFrame {
                decision_at: key(60_000, 1000),
                target: Some(target(&cfg, "first", 1, 60_000, 90_000)),
                execution: market(&cfg, "open-1", 90_000),
            },
            PerpetualPeriodFrame {
                decision_at: key(119_000, 1000),
                target: Some(target(&cfg, "second", -1, 119_000, 120_000)),
                execution: market(&cfg, "open-2", 120_000),
            },
        ];
        let mut end = 180_000_000_000;
        match problem {
            0 => frames[1].decision_at = key(80_000, 1000),
            1 => frames[1].target.as_mut().unwrap().reference.available_at = key(120_000, 1),
            2 => frames[1].execution.capacity.as_mut().unwrap().completed_at = key(120_000, 2000),
            _ => end -= 1,
        }
        assert!(m
            .execute_perpetual_period(&mut inputs, &frames, end, &"d".repeat(64))
            .is_err());
        assert_eq!(m.journal_head().unwrap().count, 0);
        assert_eq!(inputs.processed_count(), 0);
    }
}

#[test]
fn full_period_flatten_uses_actual_partial_fill_quantity() {
    let (_dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FillBeforeFunding);
    let mut first = market(&cfg, "partial-open", 90_000);
    first.capacity.as_mut().unwrap().quantity = 3;
    let frames = vec![
        PerpetualPeriodFrame {
            decision_at: key(60_000, 1000),
            target: Some(target(&cfg, "partial-long", 1, 60_000, 90_000)),
            execution: first,
        },
        PerpetualPeriodFrame {
            decision_at: key(119_000, 1000),
            target: Some(target(&cfg, "actual-flat", 0, 119_000, 120_000)),
            execution: market(&cfg, "flat-open", 120_000),
        },
    ];
    let result = m
        .execute_perpetual_period(&mut inputs, &frames, 180_000_000_000, &"d".repeat(64))
        .unwrap();
    assert_eq!(result.activations[0].consumed_capacity, 3);
    assert_eq!(result.activations[0].cancellations[0].quantity, 7);
    assert_eq!(result.activations[1].consumed_capacity, 3);
    assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 0);
    assert_eq!(m.perpetual_snapshot().unwrap().account.wallet, 100_000);
}

fn config(policy: SameTimestampPolicy) -> Config {
    Config {
        identity: ReducerIdentity {
            execution_id: "clock".into(),
            candidate_id: "generic".into(),
            account_id: "local".into(),
            strategy_id: "any-config-blocks".into(),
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
        terms_policy: "explicit-clock-test-assumptions.v1".into(),
        max_mark_age_ns: 70_000_000_000,
        same_timestamp: policy,
        max_events: 1000,
    }
}
fn key(ms: i64, sequence: u64) -> EventKey {
    EventKey {
        effective_time: ms * 1_000_000,
        sequence,
    }
}
fn target(
    cfg: &Config,
    id: &str,
    numerator: i64,
    submitted: i64,
    activation: i64,
) -> TargetWeightIntent {
    TargetWeightIntent {
        intent_id: id.into(),
        target: ExactWeight {
            numerator,
            denominator: 1,
        },
        submitted_at: key(submitted, 1000),
        activation: key(activation, 2000),
        reference: ReferenceQuote {
            price: 10_000,
            available_at: key(submitted, 1),
            identity: cfg.identity.clone(),
        },
        time_in_force: TimeInForce::IocMarket,
    }
}
fn market(cfg: &Config, id: &str, ms: i64) -> MatchingEvent {
    MatchingEvent {
        event_id: id.into(),
        key: key(ms, 2000),
        raw_price: 10_000,
        capacity: Some(PriorCompletedCapacity {
            quantity: 100,
            completed_at: key(ms - 1, 1),
            source_id: "completed-history".into(),
            identity: cfg.identity.clone(),
        }),
        identity: cfg.identity.clone(),
    }
}
fn setup(
    policy: SameTimestampPolicy,
) -> (
    tempfile::TempDir,
    Config,
    AccountInputTimeline,
    ExecutionMatcher,
) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(policy);
    let pack = AccountInputPack {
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
    };
    let descriptor = write_artifact(dir.path(), &pack).unwrap();
    let timeline = AccountInputTimeline::load(
        dir.path(),
        &descriptor,
        &["ANYUSDT".into()],
        cfg.clone(),
        &"a".repeat(64),
    )
    .unwrap();
    let matcher = ExecutionMatcher::create_perpetual_journal(
        &dir.path().join("clock.sqlite"),
        cfg.clone(),
        DeterministicExecutionCost::zero(),
        timeline.source_binding_hash(),
    )
    .unwrap();
    (dir, cfg, timeline, matcher)
}

#[test]
fn available_funding_updates_both_sides_before_target_sizing_without_future_marks() {
    for policy in [
        SameTimestampPolicy::FundingBeforeFill,
        SameTimestampPolicy::FillBeforeFunding,
    ] {
        for side in [Side::Buy, Side::Sell] {
            let (_dir, cfg, mut inputs, mut m) = setup(policy);
            let sign = if side == Side::Buy { 1 } else { -1 };
            let first = m
                .admit_perpetual_target_weight(
                    &mut inputs,
                    target(&cfg, "entry", sign, 60_001, 90_000),
                )
                .unwrap();
            assert!(matches!(first, PerpetualTargetAdmission::Admitted { .. }));
            m.activate_perpetual_next_bar_open_proxy(
                &mut inputs,
                market(&cfg, "first-open", 90_000),
            )
            .unwrap();
            assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, sign * 10);
            // Funding at 120000 changes wallet by 10 USDT. The 180000 mark
            // is not available yet and must not influence this target.
            let next = m
                .admit_perpetual_target_weight(
                    &mut inputs,
                    target(&cfg, "retarget", sign, 120_001, 150_000),
                )
                .unwrap();
            let audit = match next {
                PerpetualTargetAdmission::Admitted { audit, .. }
                | PerpetualTargetAdmission::NotSubmitted { audit } => audit,
            };
            assert_eq!(audit.equity, 100_000 - sign * 1000);
            assert_eq!(
                audit.rounded_target_quantity,
                Some(if sign > 0 { 9 } else { -10 })
            );
            assert_eq!(inputs.processed_count(), 3);
            assert_eq!(m.perpetual_snapshot().unwrap().account.mark, Some(10_000));
        }
    }
}

#[test]
fn coordinated_fill_respects_funding_phase_for_long_and_short_and_retries() {
    for policy in [
        SameTimestampPolicy::FundingBeforeFill,
        SameTimestampPolicy::FillBeforeFunding,
    ] {
        for sign in [1, -1] {
            let (dir, cfg, mut inputs, mut m) = setup(policy);
            m.admit_perpetual_target_weight(
                &mut inputs,
                target(&cfg, "entry", sign, 60_001, 120_000),
            )
            .unwrap();
            let event = market(&cfg, "open", 120_000);
            let outcome = m
                .activate_perpetual_next_bar_open_proxy(&mut inputs, event.clone())
                .unwrap();
            assert_eq!(outcome.fills.len(), 1);
            let expected = if policy == SameTimestampPolicy::FundingBeforeFill {
                0
            } else {
                -sign * 1000
            };
            assert_eq!(
                m.perpetual_snapshot().unwrap().account.funding_net,
                expected
            );
            let snapshot = m.perpetual_snapshot().unwrap();
            let head = m.journal_head().unwrap();
            let repeated = m
                .activate_perpetual_next_bar_open_proxy(&mut inputs, event)
                .unwrap();
            assert!(repeated.fills.is_empty() && repeated.cancellations.is_empty());
            assert_eq!(repeated.consumed_capacity, 0);
            assert_eq!(m.perpetual_snapshot().unwrap(), snapshot);
            assert_eq!(m.journal_head().unwrap(), head);
            let receipt = m.perpetual_result_receipt(&"c".repeat(64)).unwrap();
            validate_perpetual_result_receipt(
                &dir.path().join("clock.sqlite"),
                cfg.clone(),
                DeterministicExecutionCost::zero(),
                inputs.source_binding_hash(),
                &"c".repeat(64),
                &receipt,
            )
            .unwrap();
        }
    }
}

#[test]
fn same_bar_or_future_reference_rejects_before_consuming_account_inputs() {
    let (_dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FundingBeforeFill);
    let before = m.journal_head().unwrap();
    assert!(m
        .admit_perpetual_target_weight(&mut inputs, target(&cfg, "same-bar", 1, 60_001, 60_001))
        .is_err());
    let mut future = target(&cfg, "future-reference", 1, 60_001, 120_000);
    future.reference.available_at = key(120_000, 1);
    assert!(m
        .admit_perpetual_target_weight(&mut inputs, future)
        .is_err());
    assert_eq!(inputs.processed_count(), 0);
    assert_eq!(m.journal_head().unwrap(), before);
}

#[test]
fn zero_target_closes_and_flat_target_has_no_order_with_the_same_clock() {
    for sign in [1, -1] {
        let (_dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FillBeforeFunding);
        let flat = m
            .admit_perpetual_target_weight(
                &mut inputs,
                target(&cfg, "initial-flat", 0, 60_001, 90_000),
            )
            .unwrap();
        assert!(matches!(
            flat,
            PerpetualTargetAdmission::NotSubmitted { .. }
        ));
        m.admit_perpetual_target_weight(&mut inputs, target(&cfg, "entry", sign, 60_002, 90_000))
            .unwrap();
        m.activate_perpetual_next_bar_open_proxy(&mut inputs, market(&cfg, "entry-open", 90_000))
            .unwrap();
        let closed = m
            .admit_perpetual_target_weight(&mut inputs, target(&cfg, "close", 0, 120_001, 150_000))
            .unwrap();
        let audit = match closed {
            PerpetualTargetAdmission::Admitted { audit, receipt } => {
                assert_eq!(receipt.accepted_quantity, 10);
                audit
            }
            _ => panic!("close must submit"),
        };
        assert_eq!(audit.rounded_target_quantity, Some(0));
        m.activate_perpetual_next_bar_open_proxy(&mut inputs, market(&cfg, "close-open", 150_000))
            .unwrap();
        assert_eq!(m.perpetual_snapshot().unwrap().account.quantity, 0);
        assert_eq!(m.perpetual_snapshot().unwrap().reserved_margin, 0);
    }
}

#[test]
fn invalid_terms_or_source_fail_before_input_mutation() {
    let (dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FundingBeforeFill);
    let before = m.journal_head().unwrap();
    let mut bad = target(&cfg, "bad-denominator", 1, 60_001, 120_000);
    bad.target.denominator = 0;
    assert!(m.admit_perpetual_target_weight(&mut inputs, bad).is_err());
    let mut bad = target(&cfg, "bad-identity", 1, 60_001, 120_000);
    bad.reference.identity.instrument = "OTHERUSDT".into();
    assert!(m.admit_perpetual_target_weight(&mut inputs, bad).is_err());
    assert_eq!(m.journal_head().unwrap(), before);
    assert_eq!(inputs.processed_count(), 0);
    let mut wrong = ExecutionMatcher::create_perpetual_journal(
        &dir.path().join("wrong.sqlite"),
        cfg.clone(),
        DeterministicExecutionCost::zero(),
        &"d".repeat(64),
    )
    .unwrap();
    let before = wrong.journal_head().unwrap();
    assert!(wrong
        .admit_perpetual_target_weight(&mut inputs, target(&cfg, "bad-source", 1, 60_001, 120_000))
        .is_err());
    assert_eq!(wrong.journal_head().unwrap(), before);
    assert_eq!(inputs.processed_count(), 0);
}

#[test]
fn post_fill_commit_failure_cannot_return_a_success_or_financial_receipt() {
    let (dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FillBeforeFunding);
    m.admit_perpetual_target_weight(&mut inputs, target(&cfg, "entry", 1, 60_001, 120_000))
        .unwrap();
    let db = rusqlite::Connection::open(dir.path().join("clock.sqlite")).unwrap();
    db.execute_batch("CREATE TRIGGER refuse_funding BEFORE INSERT ON execution_journal_rows WHEN NEW.operation_key LIKE 'funding:%' BEGIN SELECT RAISE(ABORT, 'injected write failure'); END;").unwrap();
    assert!(m
        .activate_perpetual_next_bar_open_proxy(&mut inputs, market(&cfg, "open", 120_000))
        .is_err());
    assert_eq!(inputs.processed_count(), 2);
    assert!(m.perpetual_snapshot().is_err());
    assert!(m.perpetual_result_receipt(&"c".repeat(64)).is_err());
    let fills: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM execution_journal_rows WHERE operation_key LIKE 'activate:%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let funding: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM execution_journal_rows WHERE operation_key LIKE 'funding:%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fills, 1);
    assert_eq!(funding, 0);
}

#[test]
fn source_sequence_is_not_compared_to_the_account_journal_sequence() {
    let (_dir, cfg, mut inputs, mut m) = setup(SameTimestampPolicy::FillBeforeFunding);
    let mut first = target(&cfg, "at-mark-publication", 1, 60_000, 90_000);
    first.submitted_at.sequence = 1;
    first.reference.available_at.sequence = 0;
    assert!(matches!(
        m.admit_perpetual_target_weight(&mut inputs, first).unwrap(),
        PerpetualTargetAdmission::Admitted { .. }
    ));
    m.activate_perpetual_next_bar_open_proxy(&mut inputs, market(&cfg, "entry-open", 90_000))
        .unwrap();
    let mut at_funding = target(&cfg, "at-funding-publication", 1, 120_000, 150_000);
    at_funding.submitted_at.sequence = 2;
    at_funding.reference.available_at.sequence = 0;
    let audit = match m
        .admit_perpetual_target_weight(&mut inputs, at_funding)
        .unwrap()
    {
        PerpetualTargetAdmission::Admitted { audit, .. } => audit,
        _ => panic!("resize expected"),
    };
    assert_eq!(audit.equity, 99_000);
    assert_eq!(audit.rounded_target_quantity, Some(9));
    let head = m.journal_head().unwrap();
    let mut backward = target(&cfg, "past", 1, 119_999, 150_000);
    backward.submitted_at.sequence = u64::MAX;
    assert!(m
        .admit_perpetual_target_weight(&mut inputs, backward)
        .is_err());
    assert_eq!(m.journal_head().unwrap(), head);
}
