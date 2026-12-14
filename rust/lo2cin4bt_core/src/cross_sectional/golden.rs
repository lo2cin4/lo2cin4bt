//! Unified golden suite. Exercise the native compiler, the shared daily rank
//! materializer, and the same candidate consumed by both account adapters.
use super::*;
use crate::cross_sectional::optimization::{ledoit_wolf, size};
use crate::selection::RankSelectionSummary;
use crate::strategy_compiler::{compile, AdmissionIntent};
use serde_json::json;

fn config(selection: Value, allocation: Value, trigger: &str) -> Value {
    let mut c:Value=serde_json::from_str(include_str!("../../../../backtester/contracts/strategy/examples/strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json")).unwrap();
    c["computed_fields"] = json!([]);
    c["selection"] = selection;
    c["allocation"] = allocation;
    c["rebalance"] = json!({"trigger":{"op":trigger}});
    c["risk"].as_object_mut().unwrap().remove("max_positions");
    c
}

fn compile_request(c: &Value) -> EngineRequestV2 {
    let compiled = compile(&serde_json::to_vec(c).unwrap(), AdmissionIntent::NewRun).unwrap();
    serde_json::from_value(compiled["engine_request"].clone()).unwrap()
}

fn margin(selection: Value, allocation: Value, count: usize) -> EngineRequestV2 {
    let mut c:Value=serde_json::from_str(include_str!("../../../../backtester/contracts/strategy/examples/strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json")).unwrap();
    c["computed_fields"] = json!([]);
    c["selection"] = selection;
    c["allocation"] = allocation;
    c["rebalance"] = json!({"trigger":{"op":"calendar.every_session"}});
    c["risk"]["max_positions"] = json!(count);
    c["risk"]["long_short"] = json!("long_short");
    c["risk"]
        .as_object_mut()
        .unwrap()
        .remove("target_net_exposure");
    c["universe"]["symbols"]
        .as_array_mut()
        .unwrap()
        .truncate(count);
    c["simulation"]["instrument_terms"]
        .as_array_mut()
        .unwrap()
        .truncate(count);
    compile_request(&c)
}

fn sessions(first: &str, count: usize) -> Vec<String> {
    let cal = crate::exchange_calendar::ExchangeCalendar::new(
        crate::exchange_calendar::ExchangeCalendarId::Xnys,
    );
    let date = crate::exchange_calendar::parse_strict_iso_date(first).unwrap();
    std::iter::successors(Some(date), |d| d.succ_opt())
        .filter(|d| cal.is_trading_day(*d))
        .take(count)
        .map(|d| d.to_string())
        .collect()
}

fn candidate(
    r: &EngineRequestV2,
    dates: &[String],
    close: &[f64],
    fields: BTreeMap<String, Vec<f64>>,
) -> DailyRankBatchCandidateInput {
    let mut c = daily_rank_candidate(r, r.strategy.strategy_id.clone(), dates).unwrap();
    materialize_daily_rank_candidate_for_evaluation(
        r,
        &mut c,
        dates,
        close,
        &fields,
        dates.len(),
        r.data_requirements.symbols.len(),
        0,
        dates.len(),
    )
    .unwrap();
    c
}

fn targets(
    r: &EngineRequestV2,
    close: &[f64],
    fields: BTreeMap<String, Vec<f64>>,
) -> RankSelectionSummary {
    let dates = sessions(
        "2024-01-02",
        close.len() / r.data_requirements.symbols.len(),
    );
    candidate(r, &dates, close, fields).prepared.unwrap()
}

fn near(actual: &[f64], expected: &[f64]) {
    assert_eq!(actual.len(), expected.len());
    for (a, b) in actual.iter().zip(expected) {
        assert!((a - b).abs() < 1e-8, "{actual:?} vs {expected:?}");
    }
}

#[test]
fn g21_cross_sectional_pct_subset_and_dual_rank() {
    let mut r = margin(
        json!({"rank_by":"close","eligible":{"field":"volume","op":"gt","right":0},
            "long_top_pct":0.5,"short_bottom_pct":0.5,"rounding":"ceil"}),
        json!({"method":"equal_weight_long_short","long_gross_exposure":0.5,"short_gross_exposure":0.5,"position_limit":1}),
        5,
    );
    let chosen = targets(
        &r,
        &[10.; 15],
        BTreeMap::from([(
            "volume".into(),
            vec![1., 1., 1., 1., 1., 1., 1., 1., 0., 0., 1., 1., 1., 1., 1.],
        )]),
    );
    // Equal remainders leave the middle seat vacant. Opposite ends of
    // the same tie order give disjoint sets as N falls from five to three.
    near(
        &chosen.target_weights[..10],
        &[-0.25, -0.25, 0., 0.25, 0.25, -0.5, 0., 0.5, 0., 0.],
    );
    assert_eq!(chosen.ranked_indices[0], vec![4, 3, 2, 1, 0]);
    assert_eq!(chosen.ranked_indices[1], vec![2, 1, 0]);
    r.strategy.decision_plan.selection["tie_breaker"] = json!("symbol");
    r.data_requirements.symbols.swap(1, 3);
    let by_symbol = targets(
        &r,
        &[10.; 10],
        BTreeMap::from([("volume".into(), vec![1.; 10])]),
    );
    assert_eq!(by_symbol.ranked_indices[0], vec![0, 3, 2, 1, 4]);
    near(
        &by_symbol.target_weights[..5],
        &[0.25, -0.25, 0., 0.25, -0.25],
    );

    let mut r = compile_request(&config(
        json!({"rank_by":"close","reference_subset":{"symbols":["VOO","GLD"],"quantiles":2,"long_bucket":2}}),
        json!({"method":"equal_weight"}),
        "calendar.month_start",
    ));
    r.data_requirements
        .symbols
        .extend(["C".into(), "D".into(), "E".into()]);
    r.simulation.risk["max_positions"] = json!(5);
    let dates = sessions("2024-01-31", 23);
    let mut close = [10., 30., 20., 21., 22.].repeat(dates.len());
    close[5..]
        .chunks_mut(5)
        .for_each(|v| v.copy_from_slice(&[30., 50., 1., 2., 3.]));
    let c = candidate(&r, &dates, &close, BTreeMap::new());
    let chosen = c.prepared.unwrap();
    // Reference median 20 vs full-universe median 21. C lies on the cut.
    assert_eq!(chosen.decision_evidence[0]["breakpoints"], json!([20.]));
    near(
        &chosen.target_weights[..5],
        &[0., 1. / 3., 0., 1. / 3., 1. / 3.],
    );
    assert!(c.rebalance[0] && c.rebalance[20] && !c.rebalance[1..20].iter().any(|flag| *flag));
    assert_eq!(chosen.selected_indices[20], vec![1]);

    let mut r = compile_request(&config(
        json!({"rank_by":"close","top_n":2,"second_rank":{"rank_by":"volume","rank_order":"desc","top_n":2,"share":0.5}}),
        json!({"method":"equal_weight","long_gross_exposure":0.8}),
        "calendar.every_session",
    ));
    r.data_requirements.symbols.extend(["C".into(), "D".into()]);
    r.simulation.risk["max_positions"] = json!(4);
    let dual = targets(
        &r,
        &[4., 3., 2., 1.].repeat(2),
        BTreeMap::from([("volume".into(), [1., 4., 3., 2.].repeat(2))]),
    );
    near(&dual.target_weights[..4], &[0.2, 0.4, 0.2, 0.]);
    assert_eq!(dual.selected_indices[0], vec![0, 1, 2]);
}

#[test]
fn g22_mcap_score_and_capped_ivol_sizing() {
    let r = margin(
        json!({"rank_by":"close","long_top_pct":0.5,"short_bottom_pct":0.5,"eligible":{"field":"high","op":"gt","right":0}}),
        json!({"method":"market_cap","market_cap_field":"volume","lag_sessions":1,"long_gross_exposure":0.6,"short_gross_exposure":0.4}),
        6,
    );
    let mut caps = [1., 3., 2., 4., f64::NAN, 99.].repeat(3);
    let mut listed = vec![1.; 18];
    listed[11] = 0.; // Last name delisted by decision time, despite its lagged cap.
    let run = |caps: Vec<f64>| {
        targets(
            &r,
            &[1., 2., 3., 4., 5., 6.].repeat(3),
            BTreeMap::from([("volume".into(), caps), ("high".into(), listed.clone())]),
        )
    };
    let first = run(caps.clone());
    near(&first.target_weights[..6], &[0.; 6]);
    near(
        &first.target_weights[6..12],
        &[-0.1, -0.3, 0.2, 0.4, 0., 0.],
    );
    caps[6..].fill(999.);
    assert_eq!(first.target_weights, run(caps).target_weights);

    let mut r = compile_request(&config(
        json!({"rank_by":"low","top_n":6}),
        json!({"method":"score_proportional"}),
        "calendar.every_session",
    ));
    r.data_requirements.symbols = (0..6).map(|i| i.to_string()).collect();
    let scores = targets(
        &r,
        &[10.; 12],
        BTreeMap::from([("low".into(), [1., 3., 0., -1., f64::NAN, 0.].repeat(2))]),
    );
    near(&scores.target_weights[..6], &[0.25, 0.75, 0., 0., 0., 0.]);

    let mut r = compile_request(&config(
        json!({"rank_by":"close","top_n":6}),
        json!({"method":"capped_inverse_volatility","lookback_days":504,"max_weight":0.2}),
        "calendar.every_session",
    ));
    r.data_requirements.symbols = (0..6).map(|i| i.to_string()).collect();
    // Two returns per asset. First volatility is 1/10 of the others.
    let close = [
        vec![100.; 12],
        vec![101., 110., 110., 110., 110., 110.],
        vec![100.; 6],
    ]
    .concat();
    let ivol = targets(&r, &close, BTreeMap::new());
    near(
        &ivol.target_weights[12..18],
        &[0.2, 0.16, 0.16, 0.16, 0.16, 0.16],
    );
    assert_eq!(ivol.decision_evidence[2]["cap_relaxed"], false);
    r.strategy.decision_plan.selection["top_n"] = json!(4);
    let relaxed = targets(&r, &close, BTreeMap::new());
    near(
        &relaxed.target_weights[12..18],
        &[0., 0., 0.25, 0.25, 0.25, 0.25],
    );
    assert_eq!(
        relaxed.decision_evidence[2]["cap_exception"]["effective_max_weight"],
        0.25
    );
    assert_eq!(
        relaxed.decision_evidence[2]["cap_exception"]["reason"],
        "insufficient_capacity"
    );
}

#[test]
fn g23_ledoit_wolf_max_sharpe_and_fallback() {
    let mut r = compile_request(&config(
        json!({"rank_by":"close","top_n":6}),
        json!({"method":"ledoit_wolf_max_sharpe","lookback_days":504,"max_weight":0.2,
               "min_observations":8,"min_assets":6,"risk_free_field":"volume","annualization_days":252}),
        "calendar.every_session",
    ));
    r.data_requirements.symbols = (0..6).map(|i| i.to_string()).collect();
    // Six orthogonal, centered Walsh columns. Variances are 25 and 100
    // (x 1e-6), so LW saturates at the spherical target 87.5e-6 I.
    let excess = [0.0036, 0.0015, 0.0013, 0.0012, 0.0011, 0.0009];
    let panel: Vec<Vec<_>> = (0..6)
        .map(|i| {
            (0usize..8)
                .map(|t| {
                    let sign = if (t & (i + 1)).count_ones() % 2 == 0 {
                        1.0
                    } else {
                        -1.0
                    };
                    0.0001 + excess[i] + sign * if i == 0 { 0.005 } else { 0.01 }
                })
                .collect()
        })
        .collect();
    let (cov, delta) = ledoit_wolf(&panel).unwrap();
    assert!((0.0..=1.).contains(&delta));
    near(&[delta, cov[0][0], cov[2][1]], &[1., 0.0000875, 0.]);
    let mut close = vec![100.; 6];
    for t in 0..8 {
        for i in 0..6 {
            close.push(close[t * 6 + i] * (1. + panel[i][t]));
        }
    }
    close.extend([999.; 6]);
    let run = |r: &EngineRequestV2| {
        targets(
            r,
            &close,
            BTreeMap::from([("volume".into(), vec![0.0252; 60])]),
        )
    };
    let best = run(&r);
    let w = &best.target_weights[48..54];
    // For this diagonal covariance the normalized gradient is +.16
    // on the capped name and -.04 on all five free names.
    near(w, &[0.20, 0.19, 0.17, 0.16, 0.15, 0.13]);
    near(&[w.iter().sum()], &[1.]);
    assert!(w.iter().all(|v| (0.0..=0.2).contains(v)));
    let sharpe = |v: &[f64]| {
        let mean: f64 = v.iter().zip(excess).map(|(w, m)| w * m).sum();
        mean / (0.0000875 * v.iter().map(|w| w * w).sum::<f64>()).sqrt()
    };
    let ivol = size(&panel, 1., 0.2, None);
    assert!(sharpe(w) > sharpe(&[1. / 6.; 6]) && sharpe(w) > sharpe(&ivol.weights));
    assert_eq!(best.decision_evidence[8]["shrinkage"], 1.);
    assert!(best.decision_evidence[8]["fallback_reason"].is_null());
    assert_eq!(
        best.decision_evidence[7]["fallback_reason"],
        "insufficient_observations"
    );
    let shorter: Vec<_> = panel.iter().map(|p| p[..7].to_vec()).collect();
    near(
        &best.target_weights[42..48],
        &size(&shorter, 1., 0.2, None).weights,
    );
    r.strategy.decision_plan.allocation["min_assets"] = json!(7);
    let fallback = run(&r);
    near(&fallback.target_weights[48..54], &ivol.weights);
    assert_eq!(
        fallback.decision_evidence[8]["fallback_reason"],
        "insufficient_assets"
    );
    assert_eq!(fallback.target_weights, run(&r).target_weights);
}

#[test]
fn g24_quarter_start_forced_rebalance_restore() {
    let mut cfg = config(
        json!({"rank_by":"close","top_n":2}),
        json!({"method":"equal_weight"}),
        "calendar.quarter_start",
    );
    cfg["rebalance"]["force_rebalance_on_unchanged_membership"] = json!(true);
    let r = compile_request(&cfg);
    let dates = sessions("2022-12-30", 190);
    let mut close = vec![100.; dates.len() * 2];
    for i in 2..dates.len() {
        close[i * 2] = 200.;
    }
    let mut seeded = daily_rank_candidate(&r, r.strategy.strategy_id.clone(), &dates).unwrap();
    materialize_daily_rank_candidate_for_evaluation(
        &r,
        &mut seeded,
        &dates,
        &close,
        &BTreeMap::new(),
        dates.len(),
        2,
        1,
        dates.len() - 1,
    )
    .unwrap();
    let opening = seeded.opening.unwrap();
    assert_eq!(opening.session, "2022-12-30");
    near(&opening.weights, &[0.5, 0.5]);
    let c = candidate(&r, &dates, &close, BTreeMap::new());
    let summary = run_daily_rank_accounting_batch(DailyRankBatchInput {
        config: Default::default(),
        dates: dates.clone(),
        symbols: r.data_requirements.symbols.clone(),
        open: close.clone(),
        close: close.clone(),
        market_fields: BTreeMap::new(),
        include_full_results: true,
        artifact_output_dir: None,
        artifact_run_id: None,
        candidates: vec![c],
    })
    .unwrap()
    .results
    .remove(0)
    .summary
    .unwrap();
    let events: Vec<_> = summary.events.iter().filter(|e| e.rebalance).collect();
    assert_eq!(
        events.iter().map(|e| e.date.as_str()).collect::<Vec<_>>(),
        ["2023-01-03", "2023-04-03", "2023-07-03", "2023-10-02"]
    );
    near(&events[1].before_weights, &[2. / 3., 1. / 3.]);
    near(&events[1].executed_weights, &[0.5, 0.5]);
    near(&[events[1].turnover], &[1. / 3.]);
    let audit: Value = serde_json::from_str(
        summary.result_tables.rebalance_audit[1]["Decision_evidence"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(audit["forced_restore"], true);
    assert_eq!(audit["decision_session"], "2023-03-31");
    cfg["rebalance"]["force_rebalance_on_unchanged_membership"] = json!(false);
    let skipped = candidate(&compile_request(&cfg), &dates, &close, BTreeMap::new());
    assert_eq!(skipped.rebalance.iter().filter(|b| **b).count(), 1);
}

#[test]
fn malformed_cross_sectional_policies_fail_before_acquisition() {
    for (s, a) in [
        (
            json!({"rank_by":"close","top_n":1}),
            json!({"method":"market_cap","market_cap_field":"volume","lag_sessions":-1}),
        ),
        (
            json!({"rank_by":"close","top_n":1}),
            json!({"method":"market_cap","market_cap_field":"unknown","lag_sessions":1}),
        ),
        (
            json!({"rank_by":"close","top_n":1}),
            json!({"method":"capped_inverse_volatility","max_weight":0.0,"lookback_days":3}),
        ),
        (
            json!({"rank_by":"close","reference_subset":{"symbols":["VOO"],"quantiles":2,"long_bucket":3}}),
            json!({"method":"equal_weight"}),
        ),
        (
            json!({"rank_by":"close","top_n":1,"second_rank":{"rank_by":"high","rank_order":"desc","top_n":1,"share":1}}),
            json!({"method":"equal_weight"}),
        ),
    ] {
        let cfg = config(s, a, "calendar.every_session");
        assert!(compile(&serde_json::to_vec(&cfg).unwrap(), AdmissionIntent::NewRun).is_err());
    }
}
