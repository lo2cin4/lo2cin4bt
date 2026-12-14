use super::*;
use crate::panel_pit::Panel;

fn portfolio(bars: &[Bar], margin: bool) -> Value {
    let mut c:Value=serde_json::from_str(if margin {
        include_str!(concat!(env!("CARGO_MANIFEST_DIR"),"/../../backtester/contracts/strategy/examples/strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json"))
    } else {
        include_str!(concat!(env!("CARGO_MANIFEST_DIR"),"/../../backtester/contracts/strategy/examples/strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json"))
    }).unwrap();
    for key in ["benchmark", "tradable_benchmark"] {
        c["data"].as_object_mut().unwrap().remove(key);
    }
    c["data"]["start_date"] = json!(bars[0].0);
    c["data"]["end_date"] = json!(bars.last().unwrap().0);
    c["computed_fields"] = json!([]);
    c["risk"]["max_positions"] = json!(2);
    c["simulation"]["account"]["starting_balance"] = json!(100000);
    c["fill_model"]["cost"]["slippage"] = json!(0.);
    c["simulation"]["cash_quantity_capability"]["slippage_model"]["bps"] = json!(0);
    c["selection"] = json!({"rank_by":"close","top_n":1,"tie_breaker":"symbol"});
    c["rebalance"] = json!({"trigger":{"op":"calendar.month_start"}});
    c
}

const MONTH: &[Bar] = &[
    ("2025-06-26", 100, 100),
    ("2025-06-27", 100, 110),
    ("2025-06-30", 110, 100),
    ("2025-07-01", 100, 100),
    ("2025-07-02", 100, 100),
    ("2025-07-03", 100, 100),
];

#[test]
fn g25_panel_pit_revisions_delisting_and_causality() {
    let cutoff = "2025-06-30T20:00:00Z";
    let later = "2025-06-30T20:00:00.000000001Z";
    let known = "2025-06-01T10:00:00Z";
    let row = |symbol: &str, metric: &str, value: f64, time: &str| {
        json!({
            "entity_id":format!("id-{symbol}"),"symbol":symbol,"metric_name":metric,"value":value,
            "period_end":"2025-03-31","first_known_at":time,"revision_id":time,"constituent_active":true
        })
    };
    let mut rows = vec![
        row("VOO", "eps", 3., known),
        row("VOO", "roe", 0.2, known),
        row("GLD", "eps", 1., known),
        row("VOO", "pe", 10., known),
        row("GLD", "pe", 20., known),
        row("OLD", "pe", 90., known),
    ];
    rows[5]["delisted_at"] = json!("2025-07-01T00:00:00Z");
    let bytes = |rows: &[Value]| {
        serde_json::to_vec(&json!({"schema_version":"panel_pit.v1","rows":rows})).unwrap()
    };
    let original = Panel::parse(&bytes(&rows)).unwrap();
    for r in &mut rows[..2] {
        r["superseded_at"] = json!(later);
    }
    rows.extend([
        row("VOO", "eps", -4., later),
        row("VOO", "roe", -0.5, later),
        row("GLD", "buyback", 5., later),
    ]);
    let mut delayed = row("GLD", "pe", 300., later);
    delayed["effective_at"] = json!("2025-07-02T00:00:00Z");
    rows.push(delayed);
    let input = bytes(&rows);
    let panel = Panel::parse(&input).unwrap();
    assert_eq!(
        panel.as_of(cutoff).unwrap(),
        original.as_of(cutoff).unwrap()
    );
    assert_eq!(panel.median("pe", cutoff).unwrap(), Some(20.));
    assert_eq!(
        panel.median("pe", "2025-07-01T00:00:00Z").unwrap(),
        Some(15.)
    );
    assert_eq!(
        panel.median("pe", "2025-07-02T00:00:00Z").unwrap(),
        Some(155.)
    );
    assert_eq!(panel.median("buyback", cutoff).unwrap(), None);
    assert_eq!(panel.median("buyback", later).unwrap(), Some(5.));
    assert_eq!(panel.median("roe", later).unwrap(), Some(-0.5));
    assert_eq!(panel.median("eps", later).unwrap(), Some(-1.5));
    rows[6]["value"] = json!(4000.);
    assert_eq!(
        Panel::parse(&bytes(&rows)).unwrap().as_of(cutoff).unwrap(),
        original.as_of(cutoff).unwrap()
    );
    rows.push(rows[0].clone());
    assert!(Panel::parse(&bytes(&rows)).is_err());

    let root = tempfile::tempdir().unwrap();
    let path = "workspace/datasets/observations.json";
    let file = root.path().join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, &input).unwrap();
    let mut c = portfolio(MONTH, false);
    c["data"]["panel_pit"] = json!({"path":path,"sha256":crate::strategy_sources::digest(&input),"fields":{"pit_eps":"eps"}});
    c["selection"]["rank_by"] = json!("pit_eps");
    let mut bad = c.clone();
    bad["data"]["panel_pit"]["path"] = json!("workspace/datasets/../../observations.json");
    assert!(compile_submission(bad, Some(root.path()), AdmissionIntent::NewRun).is_err());
    let sealed = seal(root.path(), &c, MONTH);
    fs::write(&file, b"{}").unwrap();
    assert!(compile_submission(c, Some(root.path()), AdmissionIntent::NewRun).is_err());
    let result = execute_engine_request_v3(sealed).unwrap();
    assert_eq!(result["cash_native_validation"]["status"], "valid");
    let audit = result["cash_runtime"]["rebalance_audit"]
        .as_array()
        .unwrap();
    let decision = audit
        .iter()
        .find(|a| a["reason"] == "rank_completed_close")
        .unwrap();
    assert_eq!(decision["target_weights"], json!({"VOO":1.0,"GLD":0.0}));
    assert_eq!(decision["session"], "2025-07-01");
}

#[test]
fn g27_overlapping_tranches_fixed_trading_day_exit() {
    let bars = [
        ("2025-06-23", 100, 100),
        ("2025-06-24", 100, 101),
        ("2025-06-25", 101, 102),
        ("2025-06-26", 104, 104),
        ("2025-06-27", 104, 105),
        ("2025-06-30", 102, 101),
        ("2025-07-01", 100, 99),
        ("2025-07-02", 99, 101),
        ("2025-07-03", 102, 110),
        ("2025-07-07", 110, 110),
    ];
    let mut c = portfolio(&bars, true);
    c["platform"]["strategy_profile_id"] = json!("allocation_portfolio");
    c["data"]["evaluation_policy"] =
        json!({"contract_version":"evaluation-policy.v1","start_mode":"prehistory"});
    c["data"]["evaluation_window"] =
        json!({"history_start":bars[0].0,"score_start":bars[1].0,"score_end":bars[8].0});
    c["universe"]["symbols"] = json!(["VOO"]);
    c["simulation"]["instrument_terms"] = json!([{"symbol":"VOO","instrument_id":"VOO",
        "settlement_currency":"USD","corporate_action_status":"stock_basis_action_evidence"}]);
    c["risk"] = json!({"max_positions":1,"max_gross_exposure":1.0,"allow_short":true,"long_short":"long_short"});
    c["fill_model"]["cost"]["short_borrow_rate_annual"] = json!(0.);
    let policy = &mut c["simulation"]["cash_quantity_capability"]["stock_margin_policy"];
    policy["short_borrow_rate_annual"] = json!(0.);
    policy["borrow_cost_status"] = json!("not_modeled_zero_input");
    c["selection"] = json!({});
    c["rebalance"] = json!({});
    c["allocation"] = json!({"method":"event_tranches"});
    c["execution"] = json!({"overlapping_tranches":{"tranche_hold_sessions":4,"events":[
        {"tranche_id":"past","available_at":"2025-06-22T00:00:00Z","symbol":"VOO","direction":"long","shares":1},
        {"tranche_id":"a","available_at":"2025-06-24T13:29:59.999999999Z","symbol":"VOO","direction":"long","shares":10},
        {"tranche_id":"b","available_at":"2025-06-25T13:30:00Z","symbol":"VOO","direction":"short","shares":6},
        {"tranche_id":"c","available_at":"2025-06-28T00:00:00Z","symbol":"VOO","direction":"long","shares":4}
    ]}});
    let root = tempfile::tempdir().unwrap();
    let result = execute_engine_request_v3(seal(root.path(), &c, &bars)).unwrap();
    assert_eq!(result["cash_native_validation"]["status"], "valid");
    let audit = result["cash_runtime"]["rebalance_audit"]
        .as_array()
        .unwrap();
    let exits: Vec<_> = audit
        .iter()
        .filter(|a| a["reason"] == "tranche_exit")
        .collect();
    assert_eq!(exits.len(), 3);
    // 10*(105-100), 6*(104-99), 4*(110-102). Fees = 10 bps each way.
    for (row, (id, i, fee, net)) in exits.iter().zip([
        ("a", 1, 2050i64, 47950i64),
        ("b", 3, 1218, 28782),
        ("c", 5, 848, 31152),
    ]) {
        assert_eq!(row["tranche_id"], id);
        assert_eq!(row["entry_session"], bars[i].0);
        assert_eq!(row["session"], bars[i + 3].0);
        assert_eq!(row["fee_atoms"], (fee * 1_000_000).to_string());
        assert_eq!(row["net_pnl_atoms"], (net * 1_000_000).to_string());
    }
    let mark = |date: &str| {
        audit
            .iter()
            .find(|a| a["reason"] == "tranche_mark" && a["session"] == date)
            .unwrap()
    };
    assert_eq!(mark(bars[3].0)["gross_exposure_atoms"], "1664000000000");
    assert_eq!(mark(bars[3].0)["net_exposure_atoms"], "416000000000");
    assert_eq!(mark(bars[8].0)["nav_atoms"], "100107884000000");
    assert_eq!(
        result["cash_ledger_result"]["cash_atoms"],
        "100107884000000"
    );
}

#[test]
fn g28_liquidity_price_impact_and_partial_rebalance() {
    let mut c = portfolio(MONTH, false);
    c["simulation"]["cash_quantity_capability"]["fee_model"]["notional_bps"] = json!(0);
    c["fill_model"]["cost"]["transaction_cost"] = json!(0.);
    c["cost_model"] = json!({"liquidity_impact":{"base_bps":1.0,"impact_coeff":1000.0,"cap_bps":100.0,"lookback_sessions":2}});
    for invalid in [
        json!({"partial_adjustment_rate":0}),
        json!({"partial_adjustment_rate":1.1}),
        json!({"partial_adjustment_rate":0.5,"adjustment_fraction":0.25}),
    ] {
        let mut bad = c.clone();
        bad["rebalance"]
            .as_object_mut()
            .unwrap()
            .extend(invalid.as_object().unwrap().clone());
        assert!(compile_submission(bad, None, AdmissionIntent::NewRun).is_err());
    }
    let mut returns = Vec::new();
    for (capital, rate) in [(100000i64, 0.5), (10000000, 0.5), (100000, 1.0)] {
        c["simulation"]["account"]["starting_balance"] = json!(capital);
        c["rebalance"]["partial_adjustment_rate"] = json!(rate);
        let root = tempfile::tempdir().unwrap();
        let result = execute_engine_request_v3(seal(root.path(), &c, MONTH)).unwrap();
        assert_eq!(result["cash_native_validation"]["status"], "valid");
        let audit = result["cash_runtime"]["rebalance_audit"]
            .as_array()
            .unwrap();
        let quote = &audit
            .iter()
            .find(|a| a["liquidity_impact"].is_object())
            .unwrap()["liquidity_impact"];
        // (110+100)*1M/2. Population sigma for +1/10 and -1/11 = 21/220.
        let traded = capital as f64 * rate;
        let expected = 1. + 1000. * (21. / 220.) * (traded / 105_000_000.).sqrt();
        assert_eq!(quote["through_session"], "2025-06-30");
        assert_eq!(quote["adv"], 105_000_000.);
        assert_eq!(quote["order_notional"], traded);
        assert!((quote["impact_bps"].as_f64().unwrap() - expected).abs() < 1e-10);
        let marks = valuations(&result, &|| false).unwrap();
        let nav = marks.last().unwrap().equity_atoms.parse::<i64>().unwrap() as f64 / 1e9;
        if rate == 0.5 {
            let loss = (expected * 10.).ceil() / 1000. * traded / 100.;
            assert!((capital as f64 - nav - loss).abs() < 1e-7);
            returns.push(nav / capital as f64 - 1.);
        }
    }
    assert!(returns[1] < returns[0] && returns[0] < 0.);
    let policy = crate::rebalance_policy::RebalancePolicy::from_contract(
        &json!({"partial_adjustment_rate":0.5}),
    )
    .unwrap();
    let held = std::collections::BTreeMap::from([("A".into(), 0.6), ("B".into(), 0.4)]);
    let mut target = std::collections::BTreeMap::from([("B".into(), 1.)]);
    policy.blend(&held, &mut target);
    assert_eq!(target["A"], 0.3);
    assert_eq!(target["B"], 0.7);
    let turnover = target.iter().map(|(s, w)| (w - held[s]).abs()).sum::<f64>();
    assert!((turnover - 0.6).abs() < 1e-12 && turnover < 1.2);
}
