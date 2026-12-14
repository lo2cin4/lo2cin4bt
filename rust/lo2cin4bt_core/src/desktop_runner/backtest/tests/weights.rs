//! Small synthetic histories exercise the public compiler, pinned ingress,
//! native batch, ledger validation, artifact index and detail projection.
use super::*;
use crate::desktop_runner::selected_replay::read_json;
use chrono::NaiveDate;
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

fn pin(root: &Path, name: &str, data: String) -> Value {
    let file = format!("workspace/datasets/{name}");
    fs::create_dir_all(root.join("workspace/datasets")).unwrap();
    fs::write(root.join(&file), &data).unwrap();
    json!({"file":file,"sha256":format!("{:x}",Sha256::digest(data.as_bytes()))})
}

fn config() -> Value {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/weight_baseline/qqq_sma_cross.json"
    ))
    .unwrap();
    let mut c = json!({
        "schema_version":"strategy_run","metadata":{"strategy_id":"weight_test"},
        "platform":{"workflow_id":"parameter_matrix","strategy_mode_id":"multi_asset_portfolio",
            "strategy_profile_id":"calendar_event_portfolio","display_label":"AAA BBB | Monthly allocation | csv"},
        "data":fixture["data"],"universe":{"symbols":["AAA","BBB"],"universe_policy":"single_asset"},
        "computed_fields":[],"signals":{},"selection":{},
        "allocation":{"method":"inverse_volatility","version":1,"lookback_sessions":{"param_ref":"length"},
            "warmup":"wait_full_window","missing":"require_all_inputs"},
        "rebalance":{"trigger":{"op":"calendar.month_end"}},
        "fill_model":{"timing":"timeline","cost":{"transaction_cost":0.001,"slippage":0.0001},
            "actions":[{"action":"set_target_weights","signal":"rebalance","price":"open","offset_bars":1}]},
        "risk":{"allow_short":false,"long_short":"long_only","max_gross_exposure":1,"max_positions":2},
        "simulation":{"account":{"balance_mode":"portfolio_weights_v1","account_type":"cash",
            "leverage_limit":1,"starting_balance":1000}},
        "parameter_domains":{"length":[3,6]},"metricstracker":fixture["metricstracker"],"outputs":fixture["outputs"]
    });
    c["outputs"]["weight_receipts"] = json!({"version":1,"calendar_years":1});
    let data = &mut c["data"];
    data["provider"] = json!("csv");
    data["bar_time"]["streams"][0]["source"]["provider_id"] = json!("csv");
    data["bar_time"]["price_model"] = json!({"price_basis":"split_dividend_adjusted","corporate_action_policy":"provider_applied"});
    data["start_date"] = json!("2023-11-16");
    data["end_date"] = json!("2024-02-07");
    data["evaluation_policy"] =
        json!({"contract_version":"evaluation-policy.v1","start_mode":"prehistory"});
    data["evaluation_window"] =
        json!({"history_start":"2023-11-16","score_start":"2023-12-01","score_end":"2024-02-06"});
    c
}

fn run_matrix(root: &Path, c: &Value, id: &str) -> Result<(Value, Value, Value), String> {
    let path = root.join(format!("{id}.json"));
    fs::write(&path, c.to_string()).unwrap();
    let result = run(
        json!({"content":c.to_string(),"repo_root":root,"run_id":id,"config_path":path,
        "admission":crate::desktop_runner::test_admission(root,c,None),
        "config_filename":format!("{id}.json"),"server_session_id":"test","owner_pid":std::process::id()}),
        &|| false,
        &|_| {},
    )?;
    assert_eq!(result["status"], "completed");
    let app = root.join("outputs/app");
    let snapshot = app.join("run_snapshots").join(id);
    let package = read_json(&app.join(format!("result_packages/{id}.json")))?;
    assert_eq!(package["status"], "committed");
    let matrix = c["platform"]["workflow_id"] == "parameter_matrix";
    assert_eq!(
        package["candidates"].as_array().unwrap().len(),
        if matrix { 2 } else { 1 }
    );
    for file in [
        "weight_evidence.sqlite",
        "allocation_decisions.json",
        "weight_receipts.json",
        "equity_curve.parquet",
    ] {
        assert!(package["artifacts"].to_string().contains(file), "{file}");
    }
    let rows = read_json(&snapshot.join("portfolio_matrix_summary.json"))?["rows"].clone();
    let audit = read_json(&snapshot.join("allocation_decisions.json"))?;
    let receipts = read_json(&snapshot.join("weight_receipts.json"))?;
    let db = rusqlite::Connection::open_with_flags(
        snapshot.join("weight_evidence.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut metrics = json!({});
    for row in rows.as_array().unwrap() {
        let key = row["strategy_id"].as_str().unwrap();
        assert_eq!(row["result_validation"]["status"], "valid");
        assert_eq!(row["result_materialization"], "full");
        let hash: String = db
            .query_row(
                "SELECT result_hash FROM candidates WHERE candidate_id=?1",
                [key],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hash, row["result_validation"]["result_hash"]);
        let count: i64 = db
            .query_row(
                "SELECT count(*) FROM decisions WHERE candidate_id=?1",
                [key],
                |r| r.get(0),
            )
            .unwrap();
        let expected = if matrix { &audit[key] } else { &audit };
        let ledger = if matrix { &receipts[key] } else { &receipts };
        assert_eq!(count, expected.as_array().unwrap().len() as i64);
        let mut statement = db
            .prepare("SELECT payload_json FROM decisions WHERE candidate_id=?1 ORDER BY ordinal")
            .unwrap();
        let records = statement
            .query_map([key], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|v| serde_json::from_str::<Value>(&v.unwrap()).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(json!(records), *expected);
        assert_eq!(ledger["position_id_scope"], "segment");
        metrics[key] = json!([row["cagr"], row["sharpe"], row["max_drawdown"]]);
    }
    Ok((metrics, audit, receipts))
}

fn inverse_config(root: &Path) -> Value {
    inverse_config_for(
        root,
        crate::static_exchange_calendars::StaticCalendarId::Xnys,
        ["AAA", "BBB"],
    )
}

fn inverse_config_for(
    root: &Path,
    calendar: crate::static_exchange_calendars::StaticCalendarId,
    symbols: [&str; 2],
) -> Value {
    use crate::static_exchange_calendars::static_is_trading_day;
    let mut c = config();
    c["universe"]["symbols"] = json!(symbols);
    c["data"]["bar_time"]["session_model"]["calendar_id"] = json!(calendar.as_str());
    c["data"]["bar_time"]["session_model"]["timezone"] = json!(calendar.timezone());
    let mut files = json!({});
    for (symbol, step) in symbols.into_iter().zip([5, 11]) {
        let mut csv = String::from("Date,Open,High,Low,Close,Adj Close,Volume\n");
        let mut d = NaiveDate::from_ymd_opt(2023, 11, 16).unwrap();
        let mut i = 0;
        while d <= NaiveDate::from_ymd_opt(2024, 2, 6).unwrap() {
            if static_is_trading_day(calendar, d).unwrap() {
                let price = 100 + (i * step) % 17;
                csv.push_str(&format!("{d},{price},120,90,{price},{price},1000\n"));
                i += 1;
            }
            d = d.succ_opt().unwrap();
        }
        files[symbol] = pin(root, &format!("{symbol}.csv"), csv);
    }
    c["data"]["adjusted_daily"] =
        json!({"version":1,"availability":"assumed_close","reader":"nearest","files":files});
    c
}

pub(super) fn golden_fixture(root: &Path) {
    run_matrix(root, &inverse_config(root), "weights-matrix").unwrap();
}

#[test]
fn xbsp_local_matrix_preflight_seal_and_month_end() {
    use crate::static_exchange_calendars::StaticCalendarId;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut c = inverse_config_for(root, StaticCalendarId::Xbsp, ["PETR3", "PETR4"]);
    c["simulation"]["account"]["base_currency"] = json!("BRL");
    let (_, audit, receipts) = run_matrix(root, &c, "xbsp").unwrap();
    assert_eq!(audit.as_object().unwrap().len(), 2);
    for (id, decisions) in audit.as_object().unwrap() {
        assert_eq!(decisions[1]["signal"], "2023-12-28");
        assert!(decisions[1]["weights"]["PETR3"].is_number());
        assert!(decisions[1]["weights"]["PETR4"].is_number());
        let days = receipts[id]["daily"].as_array().unwrap();
        assert!(days.iter().all(|row| row["date"] != "2023-12-29"));
        assert!(days.iter().any(|row| row["date"] == "2024-01-25"));
    }
    let rejected = |config: &Value| {
        strategy_compiler::compile(
            config.to_string().as_bytes(),
            crate::strategy_compiler::AdmissionIntent::NewRun,
        )
        .unwrap_err()
        .to_string()
    };
    let mut wrong = c.clone();
    wrong["data"]["bar_time"]["session_model"]["timezone"] = json!("UTC");
    assert!(rejected(&wrong).contains("America/Sao_Paulo"));
    c["universe"]["symbols"] = json!(["PETR3", "PETR3.SA"]);
    assert!(rejected(&c).contains("duplicate XBSP listing"));
}

#[test]
fn g04_weights_matrix_allocation_families() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for (mut c, name) in [
        (periodic_config(root, true), "periodic"),
        (event_config(root), "event"),
        (breakout_config(root), "breakout"),
    ] {
        let forward = run_matrix(root, &c, name).unwrap();
        c["universe"]["symbols"].as_array_mut().unwrap().reverse();
        let reverse = run_matrix(root, &c, &format!("{name}-reverse")).unwrap();
        assert_eq!(forward.0, reverse.0);
        assert_eq!(forward.1, reverse.1);
        for (id, entry) in forward.2.as_object().unwrap() {
            assert_eq!(entry["daily"], reverse.2[id]["daily"]);
            let decisions = &forward.1[id];
            match name {
                "periodic" => check_daily(entry),
                "event" => {
                    assert_eq!(decisions[1]["exit_session"], "2023-12-29");
                    assert_eq!(
                        decisions[1]["exit_target_weights"],
                        json!({"AAA":0.5,"BBB":0.5})
                    );
                }
                "breakout" => {
                    assert_eq!(decisions[0]["observed"], "2024-01-08");
                    assert_eq!(decisions[0]["decision_session"], "2024-01-09");
                    assert_eq!(decisions[0]["previous_high"], 11.0);
                    let orders = decisions
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(|r| Some((r["action"].as_str()?, r["execution"].as_str()?)))
                        .collect::<Vec<_>>();
                    let (a, b) = if id.ends_with("length_1") {
                        ("2024-01-12", "2024-01-17")
                    } else {
                        ("2024-01-13", "2024-01-18")
                    };
                    assert_eq!(
                        orders,
                        [
                            ("entry", "2024-01-11"),
                            ("expiry", a),
                            ("entry", "2024-01-16"),
                            ("expiry", b)
                        ]
                    );
                }
                _ => unreachable!(),
            }
        }
    }
    let mut c = inverse_config(root);
    let compiled = strategy_compiler::compile(c.to_string().as_bytes(), crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
    assert_eq!(compiled["candidate_count"], 2);
    assert_eq!(
        compiled["capability_summary"]["account_model"],
        "portfolio_weights_v1"
    );
    let ids = candidate_ids(&c.to_string());
    assert_eq!(ids.len(), 2);
    let full = run_matrix(root, &c, "whole").unwrap();
    // Independent sample deviations of the last 3 and 6 simple returns
    // through Nov 30, computed from the rational price changes above.
    for (id, a, b, weight) in [
        (
            &ids[0],
            0.08922677228530274,
            0.09262158454430042,
            0.5093341845870477,
        ),
        (
            &ids[1],
            0.07909615215898466,
            0.08245623882661633,
            0.510399371520076,
        ),
    ] {
        let decision = &full.1[id][0];
        assert_eq!(decision["signal"], "2023-11-30");
        assert_abs_diff_eq!(
            decision["volatility"]["AAA"].as_f64().unwrap(),
            a,
            epsilon = 1e-12
        );
        assert_abs_diff_eq!(
            decision["volatility"]["BBB"].as_f64().unwrap(),
            b,
            epsilon = 1e-12
        );
        assert_abs_diff_eq!(
            decision["weights"]["AAA"].as_f64().unwrap(),
            weight,
            epsilon = 1e-12
        );
    }
    assert_ne!(full.0[&ids[0]], full.0[&ids[1]]);
    c["universe"]["symbols"] = json!(["BBB", "AAA"]);
    let reverse = run_matrix(root, &c, "reverse").unwrap();
    assert_eq!(reverse, full);
    c["data"]["end_date"] = json!("2024-01-24");
    c["data"]["evaluation_window"]["score_end"] = json!("2024-01-23");
    let prefix = run_matrix(root, &c, "prefix").unwrap();
    for id in ids {
        let days = prefix.2[&id]["daily"].as_array().unwrap();
        assert_eq!(days.last().unwrap()["date"], "2024-01-23");
        assert_eq!(
            days,
            &full.2[&id]["daily"].as_array().unwrap()[..days.len()]
        );
        let signals = prefix.1[&id].as_array().unwrap();
        assert_eq!(signals.len(), 2);
        assert_eq!(signals, &full.1[&id].as_array().unwrap()[..2]);
        let segment = &full.2[&id]["segments"][1];
        assert_eq!(
            segment["opening_equity"],
            segment["prior_close"]["equity_after_trade"]
        );
        assert_eq!(
            segment["prior_close"]["target_weights"]
                .as_object()
                .unwrap()
                .len(),
            2
        );
    }
    fs::write(root.join("workspace/datasets/AAA.csv"), "changed").unwrap();
    assert!(run_matrix(root, &c, "tamper")
        .unwrap_err()
        .contains("SHA-256"));
}

#[test]
fn weight_matrix_rejects_invalid_domains_and_unbound_parameters() {
    let mut c = config();
    for domain in [
        json!({"length":[2,1]}),
        json!({"unused":[3,4]}),
        json!({"length":[2,3],"dummy":[1]}),
    ] {
        c["parameter_domains"] = domain;
        assert!(strategy_compiler::compile(c.to_string().as_bytes(), crate::strategy_compiler::AdmissionIntent::NewRun).is_err());
    }
}

#[test]
fn weight_matrix_preserves_cash_and_perpetual_authority() {
    for (content, model) in [(MONTHLY, "cash_spot"), (DROP_HOLD, "usdt_perpetual")] {
        let compiled = strategy_compiler::compile(content.as_bytes(), crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
        assert_eq!(compiled["capability_summary"]["account_model"], model);
        assert!(!candidate_ids(content).is_empty());
    }
}

fn breakout_config(root: &Path) -> Value {
    let mut c = config();
    let first = NaiveDate::from_ymd_opt(2024, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let mut spot = vec![];
    let mut index = vec![];
    for i in 0..20 {
        let ms = first + i * 86_400_000;
        let p = (100 + i).to_string();
        spot.push(json!([ms, p, "130", "90", p, "10", ms + 86_399_999]));
        index.push(json!([ms, 10, 30, 1, 10 + i % 5]));
    }
    let prices = pin(root, "spot.json", json!(spot).to_string());
    let reference = pin(
        root,
        "index.json",
        json!({"testnet":false,"result":{"data":index}}).to_string(),
    );
    let data = &mut c["data"];
    data["start_date"] = json!("2024-01-01");
    data["end_date"] = json!("2024-01-21");
    data["bar_time"]["price_model"] =
        json!({"price_basis":"raw","corporate_action_policy":"not_available"});
    let session = &mut data["bar_time"]["session_model"];
    session["calendar_id"] = json!("CRYPTO_24_7");
    session["timezone"] = json!("UTC");
    session["session_scope"] = json!("24x7");
    data["evaluation_policy"]["start_mode"] = json!("cold_start");
    data["evaluation_window"] =
        json!({"history_start":"2024-01-01","score_start":"2024-01-01","score_end":"2024-01-20"});
    data["daily_inputs"] = json!({"version":1,"availability":"research_assumption","series":{
        "AAA":{"kind":"spot_klines","files":[prices]},"BBB":{"kind":"index_candles","files":[reference]}}});
    c["rebalance"]["trigger"]["op"] = json!("calendar.every_session");
    c["allocation"] = json!({"version":1,"method":"fixed_expiry_breakout","asset":"AAA","reference":"BBB",
        "research_delay_bars":1,"lookback_sessions":2,"wait_bars":1,"hold_bars":{"param_ref":"length"}});
    c["parameter_domains"]["length"] = json!([1, 2]);
    c
}

#[test]
fn weight_matrix_pinned_json_keeps_flat_days_and_excludes_the_signal_leg() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let c = breakout_config(root);
    let (_, audit, receipts) = run_matrix(root, &c, "candles").unwrap();
    for id in candidate_ids(&c.to_string()) {
        let ledger = &receipts[&id];
        assert_eq!(ledger["daily"][0]["target_weights"], json!({}));
        assert!(ledger["daily"]
            .as_array()
            .unwrap()
            .iter()
            .all(|d| d["target_weights"].get("BBB").is_none()));
        assert!(audit[&id]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["action"] == "expiry" && e["weights"] == json!({})));
    }
    fs::write(root.join("workspace/datasets/index.json"), "[]").unwrap();
    assert!(run_matrix(root, &c, "modified")
        .unwrap_err()
        .contains("SHA-256"));
}

#[test]
fn formula_breakout_uses_reference_ohlc_and_obeys_delay_and_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = breakout_config(dir.path());
    c["allocation"]["signal_field"] = json!("edge");
    c["allocation"]["hold_bars"] = json!(1);
    c["computed_fields"] = json!([{"type":"formula","name":"edge","expression":"sma((open + close) / 2, length)"}]);
    let (_, audit, _) = run_matrix(dir.path(), &c, "formula").unwrap();
    let mut hits = vec![];
    for events in audit.as_object().unwrap().values() {
        let events = events.as_array().unwrap();
        let signal = events.iter().find(|e| e["signal_field"] == "edge").unwrap();
        let entry = events.iter().find(|e| e["action"] == "entry").unwrap();
        let exit = events.iter().find(|e| e["action"] == "expiry").unwrap();
        let day = |d: &Value| d.as_str().unwrap().parse::<NaiveDate>().unwrap();
        assert_eq!((day(&signal["decision_session"]) - day(&signal["observed"])).num_days(), 1);
        assert_eq!((day(&exit["execution"]) - day(&entry["execution"])).num_days(), 1);
        assert_eq!(entry["asset"], "AAA");
        hits.push(signal["value"].as_f64().unwrap());
    }
    hits.sort_by(f64::total_cmp);
    assert_eq!(hits, [11.0, 11.25]);
    for (name, expression) in [("absent", "close"), ("edge", "volume"), ("edge", "1")] {
        c["allocation"]["signal_field"] = json!(name);
        c["computed_fields"][0]["expression"] = json!(expression);
        c["allocation"]["hold_bars"] = json!({"param_ref":"length"});
        assert!(strategy_compiler::compile(c.to_string().as_bytes(), AdmissionIntent::NewRun).is_err());
    }
}

#[test]
fn act_360_proxy_can_supply_a_formula_breakout_on_adjusted_sessions() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut c = periodic_config(root, false);
    let rates = pin(root, "rate.csv", "observation_date,RATE\n2023-12-26,-3.6\n2023-12-29,3.6\n".into());
    let stock = c["data"]["daily_inputs"]["series"]["AAA"].clone();
    c["universe"]["symbols"] = json!(["AAA","RATE"]);
    c["risk"]["max_positions"] = json!(2);
    c["data"]["daily_inputs"]["series"] = json!({"AAA":stock,"RATE":{
        "kind":"simple_yield","source":rates,"field":"RATE","history_start":"2023-12-26",
        "lag_sessions":1,"initial_level":100,"day_count":"act_360","missing":"forward_fill"}});
    c["computed_fields"] = json!([{"type":"formula","name":"level","expression":"close * 2"}]);
    c["allocation"] = json!({"version":1,"method":"fixed_expiry_breakout","asset":"AAA","reference":"RATE",
        "signal_field":"level","research_delay_bars":0,"lookback_sessions":1,"wait_bars":0,"hold_bars":1});
    let (_, audit, _) = run_matrix(root, &c, "rates").unwrap();
    let events = audit.as_array().unwrap();
    let signal = events.iter().find(|e| e["signal_field"] == "level").unwrap();
    let entry = events.iter().find(|e| e["action"] == "entry").unwrap();
    assert_eq!(signal["observed"], "2024-01-02");
    assert_eq!(entry["execution"], "2024-01-03");
    assert_eq!(entry["asset"], "AAA");
    let trace = read_json(&root.join("outputs/app/run_snapshots/rates/yield_observations.json")).unwrap();
    assert_eq!(trace["RATE"][3]["days"], 4);
    assert_eq!(trace["RATE"][3]["publication_proven"], false);
    c["data"]["daily_inputs"]["series"]["AAA"]["kind"] = json!("spot_klines");
    assert!(strategy_compiler::compile(c.to_string().as_bytes(), AdmissionIntent::NewRun).is_err());
}

fn event_config(root: &Path) -> Value {
    let mut c = inverse_config(root);
    c["data"]["start_date"] = json!("2023-12-01");
    c["data"]["evaluation_policy"]["start_mode"] = json!("cold_start");
    c["data"]["evaluation_window"]["history_start"] = json!("2023-12-01");
    c["allocation"] = json!({"method":"calendar_event_overlay"});
    c["signals"] = json!({"exit":{"op":"calendar.month_end"}});
    c["rebalance"] = json!({
        "trigger":{"op":"calendar.month_nth_trading_day","ordinal":{"param_ref":"day"}},
        "event_window":{"op":"target.event_window","exit_anchor":"month_end","missing":"require_all_inputs",
            "target":{"when":{"left":{"field":"close","symbol":"AAA"},"compare":"gt","right":{"value":104}},
                "weights_if_true":{"AAA":1,"BBB":0},"weights_if_false":{"AAA":0,"BBB":1}},"restore":{"version":1,"weights":{"AAA":0.5,"BBB":0.5}}}
    });
    c["fill_model"]["actions"] = json!([
        {"signal":"entry","offset_bars":1,"price":"open","action":"set_target_weights"},
        {"signal":"exit","offset_bars":0,"price":"close","action":"set_target_weights"}
    ]);
    c["parameter_domains"] = json!({"day":{"type":"range","start":2,"end":3,"step":1}});
    c
}

#[test]
fn weight_matrix_binds_typed_event_ordinals_and_periods() {
    let temp = tempfile::tempdir().unwrap();
    let mut c = event_config(temp.path());
    c["data"].as_object_mut().unwrap().remove("adjusted_daily");
    let bind = |config: &Value| {
        let bytes = config.to_string();
        let compiled = strategy_compiler::compile(bytes.as_bytes(), crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
        let rows = candidate_parameters(&compiled, bytes.as_bytes()).unwrap();
        assert_eq!(rows.len(), 2);
        rows.iter()
            .map(|params| {
                let candidate = resolve_candidate(&compiled["engine_request"], params).unwrap();
                assert_eq!(
                    prepared_plan(&candidate, AdmissionIntent::NewRun).unwrap()["capability_summary"]["account_model"],
                    "portfolio_weights_v1"
                );
                let typed: EngineRequestV2 = serde_json::from_value(candidate).unwrap();
                crate::engine_runtime::weight_schedule::bind(&typed, false)
                    .unwrap()
                    .into_owned()
                    .strategy
                    .decision_plan
            })
            .collect::<Vec<_>>()
    };
    let days = bind(&c);
    assert_eq!(days[0].rebalance["trigger"]["ordinal"], 2);
    assert_eq!(days[1].rebalance["trigger"]["ordinal"], 3);
    c["allocation"] = json!({"version":1,"method":"periodic_weights","weights":{"AAA":0.5,"BBB":0.5},
        "period":{"param_ref":"frequency"}});
    c["signals"] = json!({});
    c["data"]["daily_inputs"] = json!({"version":1,"availability":"research_assumption",
        "series":{"AAA":{"kind":"adjusted_stock"},"BBB":{"kind":"adjusted_stock"}}});
    c["fill_model"] = config()["fill_model"].clone();
    c["rebalance"] = json!({"trigger":{"op":"calendar.every_session"}});
    c["parameter_domains"] = json!({"frequency":["month","year"]});
    let periods = bind(&c);
    assert_eq!(periods[0].allocation["period"], "month");
    assert_eq!(periods[1].allocation["period"], "year");
}

// Same five prices and exact-rational expectations as the reviewed oracle.
// Compress the flat intervals to five consecutive auctions crossing year-end.
const DATES: [&str; 5] = [
    "2023-12-27",
    "2023-12-28",
    "2023-12-29",
    "2024-01-02",
    "2024-01-03",
];
const SYMBOLS: [&str; 5] = ["AAA", "BBB", "CCC", "DDD", "EEE"];
fn oracle() -> Value {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/allocation_oracle_cases.json"
    ))
    .unwrap();
    assert_eq!(cases["cases"][0]["id"], "five_assets_nonzero_cost");
    cases["cases"][0].clone()
}

fn periodic_config(root: &Path, matrix: bool) -> Value {
    let reference = oracle();
    let mut c = config();
    let mut series = json!({});
    for (i, symbol) in SYMBOLS.iter().enumerate() {
        let mut csv = String::from("Date,Open,High,Low,Close,Adj Close,Volume\n");
        for (j, date) in DATES.iter().enumerate() {
            let p = &reference["prices"][j][i];
            csv.push_str(&format!("{date},{p},{p},{p},{p},{p},1000\n"));
        }
        let source = pin(root, &format!("golden-{symbol}.csv"), csv);
        series[*symbol] = json!({"kind":"adjusted_stock","source":source,"reader":"nearest","operation":"multiply_ratio"});
    }
    c["data"]["start_date"] = json!(DATES[0]);
    c["data"]["end_date"] = json!("2024-01-04");
    c["data"]["evaluation_policy"]["start_mode"] = json!("cold_start");
    c["data"]["evaluation_window"] =
        json!({"history_start":DATES[0],"score_start":DATES[0],"score_end":DATES[4]});
    c["data"]["daily_inputs"] =
        json!({"version":1,"availability":"research_assumption","series":series});
    c["universe"]["symbols"] = json!(SYMBOLS);
    c["risk"]["max_positions"] = json!(5);
    c["simulation"]["account"]["starting_balance"] = json!(100);
    c["fill_model"]["cost"]["slippage"] = json!(0.0005);
    c["rebalance"]["trigger"]["op"] = json!("calendar.every_session");
    c["allocation"] = json!({"version":1,"method":"periodic_weights","period":"year",
        "weights":{"AAA":0.3,"BBB":0.1,"CCC":0.2,"DDD":0.2,"EEE":0.2}});
    if matrix {
        c["allocation"]["period"] = json!({"param_ref":"period"});
        c["parameter_domains"] = json!({"period":["month","year"]});
    } else {
        c["platform"]["workflow_id"] = json!("single_backtest");
        c["parameter_domains"] = json!({});
    }
    c
}

fn check_daily(ledger: &Value) {
    let reference = oracle();
    let days = ledger["daily"].as_array().unwrap();
    assert_eq!(days.len(), 5);
    for (i, row) in days.iter().enumerate() {
        let values = &reference["rows"][i]["values"];
        assert_eq!(row["date"], DATES[i]);
        for metric in [
            "equity_after_trade",
            "turnover",
            "trade_cost",
            "cost_drag",
            "cash_weight",
        ] {
            assert_abs_diff_eq!(
                row[metric].as_f64().unwrap(),
                values[metric]["approx"].as_f64().unwrap(),
                epsilon = 1e-10
            );
        }
        for (j, symbol) in SYMBOLS.iter().enumerate() {
            assert_abs_diff_eq!(
                row["target_weights"][*symbol].as_f64().unwrap(),
                values["post_weights"][j]["approx"].as_f64().unwrap(),
                epsilon = 1e-12
            );
        }
    }
}

#[test]
fn g03_weights_periodic_single() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, audit, ledger) =
        run_matrix(root, &periodic_config(root, false), "periodic-single").unwrap();
    assert_eq!(audit.as_array().unwrap().len(), 2);
    assert_eq!(audit[1]["execution"], DATES[3]);
    check_daily(&ledger);
}

#[test]
fn g05_weights_restart_equivalence() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut c = periodic_config(root, false);
    let (_, _, split) = run_matrix(root, &c, "split").unwrap();
    c["outputs"]["weight_receipts"]["calendar_years"] = json!(5);
    let (_, _, whole) = run_matrix(root, &c, "whole").unwrap();
    assert_eq!(split["segments"].as_array().unwrap().len(), 2);
    assert_eq!(whole["segments"].as_array().unwrap().len(), 1);
    assert_eq!(split["segments"][1]["prior_close"], whole["daily"][2]);
    assert_eq!(split["daily"], whole["daily"]);
    check_daily(&split);
}

#[test]
fn g12_event_window_restore() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let c = event_config(root);
    let (_, audit, receipts) = run_matrix(root, &c, "events").unwrap();
    for (id, signal, entry) in candidate_ids(&c.to_string())
        .into_iter()
        .zip(["2023-12-04", "2023-12-05"])
        .zip(["2023-12-05", "2023-12-06"])
        .map(|((id, signal), entry)| (id, signal, entry))
    {
        let event = &audit[&id][1];
        assert_eq!(event["decision_session"], signal);
        assert_eq!(event["entry_session"], entry);
        assert_eq!(event["exit_session"], "2023-12-29");
        let expected = if signal == "2023-12-05" {
            json!({"AAA":1})
        } else {
            json!({"BBB":1})
        };
        assert_eq!(event["target_weights"], expected);
        let daily = receipts[&id]["daily"].as_array().unwrap();
        let held = |date: &str| {
            daily.iter().find(|r| r["date"] == date).unwrap()["target_weights"].clone()
        };
        assert_eq!(
            held(entry).as_object().unwrap().keys().collect::<Vec<_>>(),
            expected.as_object().unwrap().keys().collect::<Vec<_>>()
        );
        assert_eq!(held("2023-12-29"), json!({"AAA":0.5,"BBB":0.5}));
    }
}
