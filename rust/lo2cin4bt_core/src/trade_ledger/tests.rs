#[cfg(test)]
use crate::arrow_table::{read_parquet as read_arrow_parquet};
use super::*;
use crate::simulation::{
    execute_target_weight_orders, SimulatedAccountConfig, SimulatedAccountType,
    SimulatedVenueConfig,
};
use crate::timeline::{
    run_timeline_accounting, TimelineAccountingConfig, TimelineAccountingInput,
    TimelineActionInput, TimelineCheckpointInput,
};

fn w(rows: &[(&str, f64)]) -> Weights {
    rows.iter().map(|(a, v)| (a.to_string(), *v)).collect()
}
fn n(row: &BTreeMap<String, Value>, name: &str) -> f64 {
    row[name].as_f64().unwrap()
}
fn near(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-9, "{a} != {b}");
}
fn orders(id: &str, before: &Weights, after: &Weights) -> Vec<SimulatedOrderEvent> {
    execute_target_weight_orders(
        id,
        before,
        after,
        &SimulatedVenueConfig::default(),
        &SimulatedAccountConfig {
            account_type: SimulatedAccountType::Margin,
            leverage_limit: 10.0,
            initial_margin_ratio: 0.1,
            allow_short_borrow: true,
            ..Default::default()
        },
    )
    .unwrap()
    .orders
}
fn execute(
    l: &mut AssetTradeLedger,
    id: &str,
    before: &Weights,
    after: &Weights,
    e: f64,
    cost: f64,
) {
    l.execute(
        id,
        "close",
        e,
        e - cost,
        before,
        after,
        &orders(id, before, after),
    )
    .unwrap();
}

#[test]
fn long_flat_to_flat_matches_hand_calculated_fees_and_pnl() {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    execute(&mut l, "t1", &w(&[]), &w(&[("A", 1.0)]), 100.0, 1.0);
    l.accrue(&w(&[("A", 9.9)]), &w(&[]), None, 108.9).unwrap();
    execute(&mut l, "t2", &w(&[("A", 1.0)]), &w(&[]), 108.9, 1.089);
    let t = l.finish(107.811).unwrap();
    assert_eq!(t.cycles.len(), 1);
    near(n(&t.cycles[0], "Net_pnl"), 7.811);
    near(n(&t.cycles[0], "Net_return"), 0.07811);
    near(n(&t.summary[0], "Win_count"), 1.0);
}

#[test]
fn valuation_deltas_reconcile_same_bar_partial_close_and_deferred_short_cost() {
    let mut l = AssetTradeLedger::new(100.).unwrap();
    execute(&mut l, "t1", &w(&[]), &w(&[("A", -1.)]), 100., 1.);
    l.checkpoint("t1", 99.).unwrap();
    let owners = l.owners();
    l.accrue(&w(&[("A", 10.)]), &w(&[]), None, 109.).unwrap();
    execute(
        &mut l,
        "t2",
        &w(&[("A", -1.)]),
        &w(&[("A", -0.5)]),
        109.,
        0.5,
    );
    l.checkpoint("t2", 108.5).unwrap();
    execute(&mut l, "t2_close", &w(&[("A", -0.5)]), &w(&[]), 108.5, 0.5);
    l.accrue(&w(&[]), &w(&[("A", 0.1)]), Some(&owners), 107.9)
        .unwrap();
    // Both same-bar phases must survive, then sum to the final bar NAV.
    l.checkpoint("t2", 107.9).unwrap();
    let t = l.finish(107.9).unwrap();
    assert_eq!(t.pnl.len(), 3);
    let curve = vec![
        BTreeMap::from([
            ("Time".into(), json!("t1")),
            ("Equity_value".into(), json!(99.)),
        ]),
        BTreeMap::from([
            ("Time".into(), json!("t2")),
            ("Equity_value".into(), json!(107.9)),
        ]),
    ];
    validate_valuation_pnl(view(&t), &curve).unwrap();
    near(t.pnl.iter().map(|r| n(r, "Net_pnl")).sum(), 7.9);
    near(t.pnl.iter().map(|r| n(r, "Borrow_cost")).sum(), 0.1);
    for case in 0..4 {
        let mut rows = t.pnl.clone();
        match case {
            0 => {
                rows[0].insert("Sequence".into(), json!(5));
            }
            1 => {
                rows[1].insert("Observation_index".into(), json!(0));
            }
            2 => {
                rows[1].insert("Net_pnl".into(), json!(0));
            }
            _ => {
                rows[1].insert("Trade_id".into(), json!("other"));
            }
        }
        assert!(validate_ledger_tables(LedgerTableView {
            pnl: Some(&rows),
            ..view(&t)
        })
        .is_err());
    }
    let mut wrong_curve = curve.clone();
    wrong_curve[0].insert("Equity_value".into(), json!(100.));
    assert!(validate_valuation_pnl(view(&t), &wrong_curve).is_err());
}

#[test]
fn simultaneous_assets_get_proportional_fees_not_duplicate_batch_fees() {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    execute(
        &mut l,
        "t1",
        &w(&[]),
        &w(&[("A", 0.25), ("B", 0.75)]),
        100.0,
        2.0,
    );
    let t = l.finish(98.0).unwrap();
    near(n(&t.cycles[0], "Trade_cost"), 0.5);
    near(n(&t.cycles[1], "Trade_cost"), 1.5);
    near(t.fills.iter().map(|r| n(r, "Allocated_cost")).sum(), 2.0);
    near(n(&t.summary[0], "Closed_count"), 0.0);
    assert!(t.cycles.iter().all(|r| r["Exit_time"].is_null()));
}

#[test]
fn reductions_and_additions_keep_one_cycle_until_actual_flatten() {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    execute(&mut l, "t1", &w(&[]), &w(&[("A", 1.0)]), 100.0, 0.0);
    execute(
        &mut l,
        "t2",
        &w(&[("A", 1.0)]),
        &w(&[("A", 0.5)]),
        100.0,
        0.0,
    );
    execute(
        &mut l,
        "t3",
        &w(&[("A", 0.5)]),
        &w(&[("A", 0.8)]),
        100.0,
        0.0,
    );
    execute(&mut l, "t4", &w(&[("A", 0.8)]), &w(&[]), 100.0, 0.0);
    let t = l.finish(100.0).unwrap();
    assert_eq!(t.cycles.len(), 1);
    near(n(&t.cycles[0], "Entry_notional"), 130.0);
    near(n(&t.cycles[0], "Fill_count"), 4.0);
    near(n(&t.summary[0], "Closed_count"), 1.0);
}

#[test]
fn reversal_splits_fee_and_tracks_short_borrow_to_the_correct_cycle() {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    execute(&mut l, "t1", &w(&[]), &w(&[("A", 1.0)]), 100.0, 0.0);
    execute(
        &mut l,
        "t2",
        &w(&[("A", 1.0)]),
        &w(&[("A", -0.5)]),
        100.0,
        1.5,
    );
    l.accrue(&w(&[("A", 4.925)]), &w(&[("A", 0.25)]), None, 103.175)
        .unwrap();
    let t = l.finish(103.175).unwrap();
    near(n(&t.cycles[0], "Trade_cost"), 1.0);
    near(n(&t.cycles[1], "Trade_cost"), 0.5);
    near(n(&t.cycles[1], "Borrow_cost"), 0.25);
    assert_eq!(t.cycles[0]["Status"], "closed");
    assert_eq!(t.cycles[1]["Status"], "open");
    assert_eq!(t.fills[1]["Closed_trade_id"], "position_1");
    assert_eq!(t.fills[1]["Opened_trade_id"], "position_2");
}

#[test]
fn charge_after_close_keeps_original_short_owner() {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    execute(&mut l, "t1", &w(&[]), &w(&[("A", -1.0)]), 100.0, 0.0);
    let owners = l.owners();
    execute(
        &mut l,
        "t2",
        &w(&[("A", -1.0)]),
        &w(&[("A", 1.0)]),
        100.0,
        0.0,
    );
    l.accrue(&w(&[]), &w(&[("A", 0.1)]), Some(&owners), 99.9)
        .unwrap();
    let t = l.finish(99.9).unwrap();
    near(n(&t.cycles[0], "Borrow_cost"), 0.1);
    near(n(&t.cycles[1], "Borrow_cost"), 0.0);
}

#[test]
fn zero_trade_result_is_proved_and_open_position_is_never_force_closed() {
    let t = AssetTradeLedger::new(100.0).unwrap().finish(100.0).unwrap();
    assert!(t.cycles.is_empty());
    assert!(t.fills.is_empty());
    assert_eq!(t.summary[0]["Status"], "validated");
    near(n(&t.summary[0], "Closed_count"), 0.0);
}

#[test]
fn missing_fill_or_unowned_pnl_or_duplicate_fill_fails_closed() {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    assert!(l
        .execute("t1", "close", 100.0, 100.0, &w(&[]), &w(&[("A", 1.0)]), &[])
        .is_err());
    assert!(l.accrue(&w(&[("A", 1.0)]), &w(&[]), None, 101.0).is_err());
    execute(&mut l, "t1", &w(&[]), &w(&[("A", 1.0)]), 100.0, 0.0);
    assert!(l
        .execute(
            "t1",
            "close",
            100.0,
            100.0,
            &w(&[("A", 1.0)]),
            &w(&[]),
            &orders("t1", &w(&[("A", 1.0)]), &w(&[]))
        )
        .is_err());
}

#[test]
fn invalid_costs_nonfinite_values_and_pnl_disagreement_are_rejected() {
    assert!(AssetTradeLedger::new(f64::NAN).is_err());
    assert!(short_costs(&w(&[]), 1.0).is_err());
    assert!(short_costs(&w(&[("A", -1.0)]), -1.0).is_err());
    let l = AssetTradeLedger::new(100.0).unwrap();
    assert!(l.finish(100.01).is_err());
}

#[test]
fn actual_partial_and_rejected_orders_are_not_target_instructions() {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    let partial = execute_target_weight_orders(
        "p",
        &w(&[]),
        &w(&[("A", 1.0)]),
        &SimulatedVenueConfig {
            max_fill_fraction: 0.25,
            ..Default::default()
        },
        &SimulatedAccountConfig::default(),
    )
    .unwrap();
    l.execute(
        "t1",
        "close",
        100.0,
        100.0,
        &w(&[]),
        &partial.resulting_weights,
        &partial.orders,
    )
    .unwrap();
    let rejected = execute_target_weight_orders(
        "r",
        &partial.resulting_weights,
        &w(&[("A", -1.0)]),
        &SimulatedVenueConfig::default(),
        &SimulatedAccountConfig::default(),
    )
    .unwrap();
    l.execute(
        "t2",
        "close",
        100.0,
        100.0,
        &partial.resulting_weights,
        &rejected.resulting_weights,
        &rejected.orders,
    )
    .unwrap();
    let t = l.finish(100.0).unwrap();
    assert_eq!(t.fills.len(), 1);
    near(n(&t.cycles[0], "Entry_notional"), 25.0);
}

fn checkpoint(
    time: &str,
    phase: &str,
    returns: Weights,
    target: Option<Weights>,
) -> TimelineCheckpointInput {
    TimelineCheckpointInput {
        date: time.to_owned(),
        phase: phase.to_owned(),
        returns,
        actions: target
            .map(|target_weights| {
                vec![TimelineActionInput {
                    action: "set_target_weights".into(),
                    target_weights,
                    reason: None,
                }]
            })
            .unwrap_or_default(),
    }
}

#[test]
fn timeline_integration_reconciles_both_assets_and_existing_trade_rows() {
    let summary = run_timeline_accounting(TimelineAccountingInput {
        config: TimelineAccountingConfig {
            cost_rate: 0.01,
            ..Default::default()
        },
        checkpoints: vec![
            checkpoint(
                "2026-01-01",
                "open",
                w(&[]),
                Some(w(&[("A", 0.25), ("B", 0.75)])),
            ),
            checkpoint(
                "2026-01-02",
                "close",
                w(&[("A", 0.1), ("B", -0.1)]),
                Some(w(&[])),
            ),
        ],
    })
    .unwrap();
    let t = &summary.result_tables;
    near(summary.final_equity, 93.1095);
    near(
        t.asset_trade_ledger.iter().map(|r| n(r, "Net_pnl")).sum(),
        -6.8905,
    );
    near(
        t.rebalance_trades
            .iter()
            .map(|r| n(r, "Allocated_cost"))
            .sum(),
        1.9405,
    );
    assert_eq!(t.asset_trade_ledger.len(), 2);
    assert_eq!(t.asset_fill_ledger.len(), 4);
}

#[test]
fn accounting_integration_matches_existing_nav_exactly() {
    use crate::accounting::*;
    let summary = run_accounting(AccountingInput {
        config: AccountingConfig {
            cost_rate: 0.01,
            ..Default::default()
        },
        checkpoints: vec![
            CheckpointInput {
                time: "2026-01-01".into(),
                target_weights: w(&[("A", 1.0)]),
                ..Default::default()
            },
            CheckpointInput {
                time: "2026-01-02".into(),
                returns: w(&[("A", 0.1)]),
                ..Default::default()
            },
        ],
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .unwrap();
    near(summary.final_equity, 107.811);
    near(
        n(&summary.result_tables.asset_trade_ledger[0], "Net_pnl"),
        7.811,
    );
}

#[test]
fn long_run_reconciliation_does_not_reclassify_open_cycles() {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    let mut equity = 100.0;
    let mut before = w(&[]);
    for i in 0..5000 {
        if i > 0 {
            let delta = equity * before.get("A").copied().unwrap_or(0.0) * 0.0001;
            equity += delta;
            l.accrue(&w(&[("A", delta)]), &w(&[]), None, equity)
                .unwrap();
        }
        let after = w(&[("A", if i % 2 == 0 { 1.0 } else { -1.0 })]);
        execute(
            &mut l,
            &format!("t{i}"),
            &before,
            &after,
            equity,
            equity * 0.00001,
        );
        equity *= 0.99999;
        before = after;
    }
    let t = l.finish(equity).unwrap();
    near(n(&t.summary[0], "Closed_count"), 4999.0);
    near(n(&t.summary[0], "Open_count"), 1.0);
}

fn published_fixture() -> LedgerTables {
    let mut l = AssetTradeLedger::new(100.0).unwrap();
    execute(
        &mut l,
        "2026-01-01T01:00:00Z",
        &w(&[]),
        &w(&[("A", 1.0)]),
        100.0,
        1.0,
    );
    l.accrue(&w(&[("A", 9.9)]), &w(&[]), None, 108.9).unwrap();
    execute(
        &mut l,
        "2026-01-02T01:00:00Z",
        &w(&[("A", 1.0)]),
        &w(&[]),
        108.9,
        1.089,
    );
    let mut t = l.finish(107.811).unwrap();
    for row in t
        .cycles
        .iter_mut()
        .chain(&mut t.fills)
        .chain(&mut t.summary)
    {
        row.insert("Backtest_id".into(), json!("example:single_backtest:fixed"));
    }
    t
}
fn view(t: &LedgerTables) -> LedgerTableView<'_> {
    LedgerTableView {
        cycles: &t.cycles,
        fills: &t.fills,
        summary: &t.summary,
        pnl: Some(&t.pnl),
    }
}

#[test]
fn persisted_ledger_validator_rejects_tampered_pnl_costs_and_fill_ownership() {
    validate_ledger_tables(view(&published_fixture())).unwrap();
    let mut t = published_fixture();
    t.cycles[0].insert("Net_pnl".into(), json!(999.0));
    assert!(validate_ledger_tables(view(&t)).is_err());
    let mut t = published_fixture();
    t.fills[1].insert("Allocated_cost".into(), json!(99.0));
    assert!(validate_ledger_tables(view(&t)).is_err());
    let mut t = published_fixture();
    t.fills[1].insert("Position_trade_id".into(), json!("missing"));
    assert!(validate_ledger_tables(view(&t)).is_err());
    let mut t = published_fixture();
    t.cycles[0].insert("Entry_notional".into(), json!(10000.0));
    let altered_return = n(&t.cycles[0], "Net_pnl") / 10000.0;
    t.cycles[0].insert("Net_return".into(), json!(altered_return));
    assert!(validate_ledger_tables(view(&t)).is_err());
    let mut t = published_fixture();
    t.fills.reverse();
    assert!(validate_ledger_tables(view(&t)).is_err());
}

#[test]
fn fill_notional_uses_execution_equity_and_preserves_legacy_reads() {
    let mut ledger = published_fixture();
    validate_ledger_tables(view(&ledger)).unwrap();
    let notional = n(&ledger.fills[1], "Filled_notional");
    ledger.fills[1].insert("Filled_notional".into(), json!(notional * 10.0));
    assert!(validate_ledger_tables(view(&ledger)).unwrap_err().0.contains("fill notional"));
    ledger.fills[1].remove("Pre_fill_equity");
    assert!(validate_ledger_tables(view(&ledger)).is_err());
    ledger.summary[0].remove("Fill_notional_basis");
    ledger.fills[0].remove("Pre_fill_equity");
    ledger.fills[1].insert("Filled_notional".into(), json!(notional));
    validate_ledger_tables(view(&ledger)).unwrap();
}

#[test]
fn count_keeps_integer_precision_and_limits_legacy_floats() {
    let parse = |value| validation::count(&BTreeMap::from([("N".into(), value)]), "N");
    let n = (1u64 << 53) + 1;
    assert_eq!(parse(json!(n)).ok(), usize::try_from(n).ok());
    assert!(parse(json!(n as f64)).is_err());
    assert_eq!(parse(json!(12.0)).unwrap(), 12);
    assert!(parse(json!(1.5)).is_err());
}

#[test]
fn persisted_empty_ledger_still_requires_a_proof_summary() {
    let t = AssetTradeLedger::new(100.0).unwrap().finish(100.0).unwrap();
    validate_ledger_tables(view(&t)).unwrap();
    assert!(validate_ledger_tables(view(&LedgerTables::default())).is_err());
}

#[test]
fn shared_parquet_roundtrip_has_declared_types_even_for_empty_first_candidate() {
    use crate::artifact_tables::SharedResultTableWriter;
        use std::fs::File;
    let directory = tempfile::tempdir().unwrap();
    let t = published_fixture();
    for (name, rows) in [
        ("asset_trade_ledger", &t.cycles),
        ("asset_fill_ledger", &t.fills),
        ("asset_ledger_summary", &t.summary),
    ] {
        let path = directory.path().join(format!("{name}.parquet"));
        let mut writer = SharedResultTableWriter::create(&path, name, &[]).unwrap();
        writer.append(rows).unwrap();
        writer.finish().unwrap();
        let df = read_arrow_parquet(File::open(path).unwrap())
            .unwrap();
        assert_eq!(df.height(), rows.len());
        assert_eq!(
            df.column("Backtest_id").unwrap().str().unwrap().get(0),
            Some("example:single_backtest:fixed")
        );
        let numeric = if name == "asset_fill_ledger" {
            "Allocated_cost"
        } else {
            "Trade_cost"
        };
        near(
            df.column(numeric).unwrap().f64().unwrap().get(0).unwrap(),
            n(&rows[0], numeric),
        );
    }
}

#[test]
fn source_adapter_requires_candidate_identity_and_explicit_execution_time_resolution() {
    use crate::composition::closed_trades_from_ledger;
    let t = published_fixture();
    let resolve = |time: &str, phase: &str| {
        assert_eq!(phase, "close");
        chrono::DateTime::parse_from_rfc3339(time)
            .map(|t| t.timestamp_millis())
            .map_err(|e| e.to_string())
    };
    let trades =
        closed_trades_from_ledger("example:single_backtest:fixed", view(&t), &resolve).unwrap();
    assert_eq!(trades.len(), 1);
    near(trades[0].net_return, 0.07811);
    assert_eq!(trades[0].asset, "A");
    assert!(closed_trades_from_ledger("wrong:single_backtest:fixed", view(&t), &resolve).is_err());
    assert!(
        closed_trades_from_ledger("example:single_backtest:fixed", view(&t), &|_, _| Err(
            "missing time evidence".into()
        ))
        .is_err()
    );
}

#[test]
fn rank_kernel_reversal_and_borrow_preserve_hand_computed_capital_in_both_fill_modes() {
    use crate::accounting::AccountingConfig;
    use crate::daily_rank::{run_daily_rank_accounting, DailyRankAccountingInput};
    for next_open in [false, true] {
        let config = AccountingConfig {
            cost_rate: 0.01,
            allow_short: true,
            short_borrow_rate_annual: 0.252,
            borrow_day_count: 252,
            simulated_account: SimulatedAccountConfig {
                account_type: SimulatedAccountType::Margin,
                leverage_limit: 2.0,
                initial_margin_ratio: 0.5,
                allow_short_borrow: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let input: DailyRankAccountingInput = serde_json::from_value(json!({
            "config":config,"dates":["2026-01-01","2026-01-02","2026-01-03","2026-01-04"],
            "symbols":["A","B"],"close":vec![100.0;8],"open":vec![100.0;8],
            "execute_next_open":next_open,"rebalance":vec![true;4],
            "eligible":[true,true,true,true,false,false,false,false],
            "score":[2.0,1.0,1.0,2.0,0.0,0.0,0.0,0.0],
            "top_n":1,"short_bottom_n":1,"long_gross_exposure":0.5,
            "short_gross_exposure":0.5,"position_limit":1.0
        }))
        .unwrap();
        let summary = run_daily_rank_accounting(input).unwrap();
        // One entry + one reversal + one exit, two 0.05% borrow debits.
        let expected = 100.0 * 0.99 * 0.98 * 0.99 * 0.9995 * 0.9995;
        near(summary.final_equity, expected);
        near(
            n(
                &summary.result_tables.asset_ledger_summary[0],
                "Closed_count",
            ),
            4.0,
        );
        near(
            n(&summary.result_tables.asset_ledger_summary[0], "Open_count"),
            0.0,
        );
    }
}

#[test]
fn canonical_validator_hashes_ledger_and_checks_cost_against_independent_equity_table() {
    use crate::result_validator::{validate_result_tables, ResultTableView};
    let mut t = published_fixture();
    let equity = vec![BTreeMap::from([
        ("Time".into(), json!("2026-01-02T01:00:00Z")),
        ("Equity_value".into(), json!(107.811)),
        ("Trade_cost".into(), json!(2.089)),
        ("Borrow_cost".into(), json!(0.0)),
    ])];
    let validate = |t: &LedgerTables| {
        validate_result_tables(ResultTableView {
            result_schema_version: "rust_accounting_result_tables.v1",
            equity_curve: &equity,
            execution_equity_curve: &[],
            holdings: &[],
            rebalance_audit: &[],
            rebalance_trades: &[],
            risk_gate_events: &[],
            settlements: &[],
            asset_ledger: Some(view(t)),
        })
    };
    let original = validate(&t).unwrap();
    assert_eq!(original.table_row_counts["asset_trade_ledger"], 1);
    t.cycles[0].insert("Entry_phase".into(), json!("open"));
    t.fills[0].insert("Phase".into(), json!("open"));
    let changed = validate(&t).unwrap();
    assert_ne!(original.result_hash, changed.result_hash);
    // Forged internally balanced costs/P&L still disagree with canonical NAV fees.
    for rows in [&mut t.cycles, &mut t.summary] {
        let f = n(&rows[0], "Trade_cost");
        let g = n(&rows[0], "Gross_pnl");
        rows[0].insert("Trade_cost".into(), json!(f + 1.0));
        rows[0].insert("Gross_pnl".into(), json!(g + 1.0));
    }
    let fee = n(&t.fills[0], "Allocated_cost");
    t.fills[0].insert("Allocated_cost".into(), json!(fee + 1.0));
    assert!(validate(&t)
        .unwrap_err()
        .0
        .contains("does not match equity"));
}

#[test]
fn retained_ledger_rejects_oversized_identity_before_retaining_history() {
    let mut ledger=AssetTradeLedger::new(100.).unwrap();
    let time="x".repeat(65537);let before=w(&[]);let after=w(&[("A",1.)]);
    let result=ledger.execute(&time,"close",100.,100.,&before,&after,&orders("t1",&before,&after));
    assert!(result.is_err(),"unbounded identity was accepted into retained ledger");
    assert!(result.unwrap_err().0.contains("resource budget"));
    assert_eq!(ledger.cycles.len(),0);assert_eq!(ledger.fills.len(),0);
    assert!(ledger.finish(100.).is_err());
}

#[test]
fn retained_ledger_byte_budget_blocks_finalization_without_truncating_rows() {
    let mut ledger=AssetTradeLedger::new(100.).unwrap();ledger.retained_limit=1;
    let before=w(&[]);let after=w(&[("A",1.)]);
    let error=ledger.execute("t1","close",100.,100.,&before,&after,&orders("t1",&before,&after)).unwrap_err();
    assert!(error.0.contains("resource budget"));assert!(ledger.finish(100.).is_err());
}

#[test]
fn spill_preserves_inline_bytes_and_cleans_up_after_materialization() {
    let mut inline = AssetTradeLedger::new(100.).unwrap();
    let mut spill = AssetTradeLedger::new_spillable(100.).unwrap();
    let flat = w(&[]);
    let long = w(&[("A", 0.3), ("B", 0.7)]);
    let short = w(&[("A", -0.2)]);
    for ledger in [&mut inline, &mut spill] {
        execute(ledger, "t1", &flat, &long, 100., 0.13);
        ledger.checkpoint("t1", 99.87).unwrap();
        ledger.accrue(&w(&[("A", 0.1)]), &flat, None, 99.97).unwrap();
    }
    // Force migration during a reversal after both order IDs are registered.
    spill.retained_limit = spill.retained_bytes;
    for ledger in [&mut inline, &mut spill] {
        execute(ledger, "t2", &long, &short, 99.97, 0.23);
        ledger.checkpoint("t2", 99.74).unwrap();
        execute(ledger, "t3", &short, &flat, 99.74, 0.01);
        ledger.checkpoint("t3", 99.73).unwrap();
    }
    let stage = spill.staged.as_ref().unwrap().directory.path().to_owned();
    assert!(stage.is_dir());
    assert!(spill.fills.is_empty() && spill.marks.rows.is_empty() && spill.fill_ids.is_empty());
    let expected = inline.finish(99.73).unwrap();
    let actual = spill.finish(99.73).unwrap();
    assert!(!stage.exists());
    for (a, b) in [
        (actual.cycles, expected.cycles),
        (actual.fills, expected.fills),
        (actual.pnl, expected.pnl),
        (actual.summary, expected.summary),
    ] {
        assert_eq!(serde_json::to_vec(&a).unwrap(), serde_json::to_vec(&b).unwrap());
    }
}

#[test]
fn repeatable_disk_ledger_sources_preserve_financial_checks() {
    use crate::result_validator::{JsonLinesResultWriter, SliceResultRows};
    let tables = published_fixture();
    let directory = tempfile::tempdir().unwrap();
    let spool = |name: &str, rows: &Rows| {
        let mut writer = JsonLinesResultWriter::create(directory.path().join(name), 1024*1024).unwrap();
        for row in rows { writer.append(row).unwrap(); }
        writer.finish().unwrap()
    };
    let cycles = spool("cycles.jsonl", &tables.cycles);
    let fills = spool("fills.jsonl", &tables.fills);
    let pnl = SliceResultRows(&tables.pnl);
    validate_ledger_sources(LedgerSourceView {cycles: &cycles, fills: &fills,
        summary: &tables.summary, pnl: Some(&pnl)}).unwrap();
    let mut changed = tables.fills.clone();
    changed.last_mut().unwrap().insert("Position_trade_id".into(), json!("unknown-owner"));
    let changed = spool("bad-fills.jsonl", &changed);
    assert!(validate_ledger_sources(LedgerSourceView {cycles: &cycles, fills: &changed,
        summary: &tables.summary, pnl: Some(&pnl)}).is_err());
}

#[test]
fn staged_complete_ledger_preserves_canonical_hash_and_independent_nav_reconciliation() {
    use crate::result_validator::{JsonLinesResultWriter, ResultTableSourceView,
        validate_result_table_sources_with_ledger};
    let original = run_timeline_accounting(TimelineAccountingInput {
        config: TimelineAccountingConfig {cost_rate: 0.01, ..Default::default()},
        checkpoints: vec![
            checkpoint("2026-01-01", "open", w(&[]), Some(w(&[("A",0.25),("B",0.75)]))),
            checkpoint("2026-01-02", "close", w(&[("A",0.1),("B",-0.1)]), Some(w(&[]))),
        ],
    }).unwrap();
    let t = &original.result_tables;
    let directory = tempfile::tempdir().unwrap();
    let spool = |name: &str, rows: &Rows| {
        let mut writer = JsonLinesResultWriter::create(directory.path().join(name), 1024*1024).unwrap();
        for row in rows { writer.append(row).unwrap(); }
        writer.finish().unwrap()
    };
    let mut sources = BTreeMap::new();
    for (name, rows) in [
        ("equity_curve",&t.equity_curve), ("execution_equity_curve",&t.execution_equity_curve),
        ("holdings",&t.holdings), ("rebalance_audit",&t.rebalance_audit),
        ("rebalance_trades",&t.rebalance_trades), ("risk_gate_events",&t.risk_gate_events),
        ("settlements",&t.settlements), ("cycles",&t.asset_trade_ledger),
        ("fills",&t.asset_fill_ledger), ("pnl",&t.asset_pnl_ledger),
    ] { sources.insert(name,spool(name,rows)); }
    let validate = |execution: &dyn crate::result_validator::ResultRowSource| {
        validate_result_table_sources_with_ledger(ResultTableSourceView {
            result_schema_version:"rust_timeline_result_tables.v1",
            equity_curve:&sources["equity_curve"], execution_equity_curve:execution,
            holdings:&sources["holdings"], rebalance_audit:&sources["rebalance_audit"],
            rebalance_trades:&sources["rebalance_trades"], risk_gate_events:&sources["risk_gate_events"],
            settlements:&sources["settlements"], asset_ledger:None,
        },Some(LedgerSourceView {cycles:&sources["cycles"],fills:&sources["fills"],
            summary:&t.asset_ledger_summary,pnl:Some(&sources["pnl"])}),&|_|{})
    };
    assert_eq!(serde_json::to_value(validate(&sources["execution_equity_curve"]).unwrap()).unwrap(),
        serde_json::to_value(&original.result_validation).unwrap());
    let mut changed = t.execution_equity_curve.clone();
    let amount = n(&changed[0],"Equity_value");
    changed[0].insert("Equity_value".into(),json!(amount+1.0));
    let changed = spool("altered-nav",&changed);
    assert!(validate(&changed).unwrap_err().0.contains("valuation P&L/NAV"));
}

#[test]
fn ledger_source_failure_is_lazy_and_declared_row_counts_are_checked() {
    use crate::result_validator::{SliceResultRows, ResultRowSource, ResultValidationError};
    struct NeverRead;
    impl ResultRowSource for NeverRead {
        fn row_count(&self)->usize {0}
        fn visit(&self,_:&mut dyn FnMut(&BTreeMap<String,Value>)->Result<(),ResultValidationError>)
            ->Result<(),ResultValidationError> {panic!("invalid cycles must fail before reading fills")}
    }
    let mut tables=published_fixture();
    tables.cycles[0].insert("Net_pnl".into(),json!(999.0));
    assert!(validate_ledger_sources(LedgerSourceView {cycles:&SliceResultRows(&tables.cycles),
        fills:&NeverRead,summary:&tables.summary,pnl:None}).unwrap_err().0.contains("cycle P&L"));
    struct WrongCount<'a>(&'a Rows);
    impl ResultRowSource for WrongCount<'_> {
        fn row_count(&self)->usize {self.0.len()+1}
        fn visit(&self,visitor:&mut dyn FnMut(&BTreeMap<String,Value>)->Result<(),ResultValidationError>)
            ->Result<(),ResultValidationError> {self.0.iter().try_for_each(visitor)}
    }
    let tables=published_fixture();
    assert!(validate_ledger_sources(LedgerSourceView {cycles:&WrongCount(&tables.cycles),
        fills:&NeverRead,summary:&tables.summary,pnl:None}).unwrap_err().0.contains("missing ledger source rows"));
}

fn compare_staged_rows(source:&dyn crate::result_validator::ResultRowSource,expected:&Rows) {
    let mut position=0;
    source.visit(&mut |row| {
        assert_eq!(serde_json::to_vec(row).unwrap(),serde_json::to_vec(&expected[position]).unwrap());
        position+=1;Ok(())
    }).unwrap();
    assert_eq!(position,expected.len());assert_eq!(source.row_count(),position);
}

#[test]
fn disk_cycle_eviction_keeps_exact_rows_and_late_borrow_ownership() {
    let mut inline=AssetTradeLedger::new(100.0).unwrap();
    let mut staged=AssetTradeLedger::new_staged(100.0).unwrap();
    let mut first_owner=None;
    for i in 0..2100 {
        let entry=chrono::DateTime::from_timestamp(i*2,0).unwrap().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let exit=chrono::DateTime::from_timestamp(i*2+1,0).unwrap().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        for ledger in [&mut inline,&mut staged] {
            execute(ledger,&entry,&w(&[]),&w(&[("A",-1.0)]),100.0,0.0);
            if i==0 {first_owner=Some(ledger.owners());}
            ledger.checkpoint(&entry,100.0).unwrap();
            execute(ledger,&exit,&w(&[("A",-1.0)]),&w(&[]),100.0,0.0);
            ledger.checkpoint(&exit,100.0).unwrap();
        }
    }
    let (rows,bytes)=staged.cycles.retained_cache();
    assert!(rows<=1024);assert!(bytes<=8*1024*1024);
    assert!(staged.fills.is_empty() && staged.fill_ids.is_empty() && staged.marks.rows.is_empty());
    for ledger in [&mut inline,&mut staged] {
        ledger.accrue(&w(&[]),&w(&[("A",0.125)]),first_owner.as_ref(),99.875).unwrap();
        ledger.checkpoint("1970-01-01T02:00:00Z",99.875).unwrap();
    }
    let expected=inline.finish(99.875).unwrap();
    let LedgerOutput::Staged(actual)=staged.finish_output(99.875,&||false,&|_|{}).unwrap() else {panic!("missing staged ledger");};
    validate_ledger_sources(actual.view()).unwrap();
    compare_staged_rows(&actual.cycles,&expected.cycles);
    compare_staged_rows(&actual.fills,&expected.fills);
    compare_staged_rows(&actual.pnl,&expected.pnl);
    assert_eq!(serde_json::to_vec(&actual.summary).unwrap(),serde_json::to_vec(&expected.summary).unwrap());
    let path=actual.pnl.path.clone();drop(actual);assert!(!path.exists());
}

#[test]
fn staged_ledger_retains_all_rows_beyond_the_old_history_limits() {
    use crate::result_validator::ResultRowSource;
    const ROWS:usize=65537;
    let mut staged=AssetTradeLedger::new_staged(100.0).unwrap();
    let mut inline=AssetTradeLedger::new(100.0).unwrap();
    let before=w(&[]);let after=w(&[("A",1.0)]);
    execute(&mut staged,"1970-01-01T00:00:00Z",&before,&after,100.0,0.0);
    execute(&mut inline,"1970-01-01T00:00:00Z",&before,&after,100.0,0.0);
    let mut equity=100.0;let mut rejected=None;
    for i in 0..ROWS {
        let time=chrono::DateTime::from_timestamp(i as i64,0).unwrap().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        if i>0 {
            equity+=0.001;
            staged.accrue(&w(&[("A",0.001)]),&w(&[]),None,equity).unwrap();
            if rejected.is_none() {inline.accrue(&w(&[("A",0.001)]),&w(&[]),None,equity).unwrap();}
        }
        staged.checkpoint(&time,equity).unwrap();
        if rejected.is_none() && inline.checkpoint(&time,equity).is_err() {rejected=Some(i);}
        let (cached,bytes)=staged.cycles.retained_cache();
        assert!(cached<=1024 && bytes<=8*1024*1024);
        assert!(staged.fills.is_empty() && staged.marks.rows.is_empty() && staged.fill_ids.is_empty());
        assert_eq!(staged.retained_bytes,0);
    }
    assert!(rejected.is_some(),"regression no longer crosses the old retained-history limit");
    assert!(inline.finish(equity).is_err());
    let LedgerOutput::Staged(actual)=staged.finish_output(equity,&||false,&|_|{}).unwrap() else {panic!("missing complete staged ledger");};
    assert_eq!(actual.pnl.row_count(),ROWS);
    assert_eq!(actual.summary[0]["Pnl_row_count"],json!(ROWS));
    validate_ledger_sources(actual.view()).unwrap();
    let mut count=0;
    actual.pnl.visit(&mut |row| {
        assert_eq!(row["Sequence"],json!(count));count+=1;Ok(())
    }).unwrap();assert_eq!(count,ROWS);
    println!("STAGED_LEDGER_LONG {{\"rows\":{ROWS},\"old_rejected_at\":{},\"retained_cycle_cache_limit\":8388608}}",rejected.unwrap());
}

#[test]
fn staged_ledger_finish_cancellation_returns_no_successful_sources() {
    let mut ledger=AssetTradeLedger::new_staged(100.0).unwrap();
    execute(&mut ledger,"1970-01-01T00:00:00Z",&w(&[]),&w(&[("A",1.0)]),100.0,0.0);
    ledger.checkpoint("1970-01-01T00:00:00Z",100.0).unwrap();
    assert!(ledger.finish_output(100.0,&||true,&|_|panic!("no progress after cancellation")).unwrap_err().0.contains("canceled"));
}

#[test]
fn closed_million_capital_has_no_open_pnl_despite_cancellation() {
    let start = 1_000_000.0;
    let mut end = start;
    let mut ledger = AssetTradeLedger::new(start).unwrap();
    execute(&mut ledger, "t1", &w(&[]), &w(&[("A", 1.0)]), start, 0.0);
    for _ in 0..100 {
        end += 10.1;
        ledger.accrue(&w(&[("A", 10.1)]), &w(&[]), None, end).unwrap();
    }
    execute(&mut ledger, "t2", &w(&[("A", 1.0)]), &w(&[]), end, 0.0);
    let tables = ledger.finish(end).unwrap();
    assert!((end - start - n(&tables.summary[0], "Closed_net_pnl")).abs() > 1e-9);
    assert_eq!(n(&tables.summary[0], "Open_cycle_net_pnl"), 0.0);
    validate_ledger_tables(view(&tables)).unwrap();
    let mut bad = tables.summary.clone();
    bad[0].insert("Open_cycle_net_pnl".into(), json!(1.0));
    assert!(validate_ledger_tables(LedgerTableView { summary: &bad, ..view(&tables) }).is_err());
}
