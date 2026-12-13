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
        "config_filename":format!("{id}.json"),"server_session_id":"test","owner_pid":std::process::id()}),
        &|| false,
        &|_| {},
    )?;
    assert_eq!(result["status"], "completed");
    let app = root.join("outputs/app");
    let snapshot = app.join("run_snapshots").join(id);
    let package = read_json(&app.join(format!("result_packages/{id}.json")))?;
    assert_eq!(package["status"], "committed");
    assert_eq!(package["candidates"].as_array().unwrap().len(), 2);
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
        assert_eq!(count, audit[key].as_array().unwrap().len() as i64);
        assert_eq!(receipts[key]["position_id_scope"], "segment");
        metrics[key] = json!([row["cagr"], row["sharpe"], row["max_drawdown"]]);
    }
    Ok((metrics, audit, receipts))
}

#[test]
fn weight_matrix_publishes_distinct_candidates_and_is_prefix_and_order_invariant() {
    use crate::static_exchange_calendars::{static_is_trading_day, StaticCalendarId};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut c = config();
    let mut files = json!({});
    for (symbol, step) in [("AAA", 5), ("BBB", 11)] {
        let mut csv = String::from("Date,Open,High,Low,Close,Adj Close,Volume\n");
        let mut d = NaiveDate::from_ymd_opt(2023, 11, 16).unwrap();
        let mut i = 0;
        while d <= NaiveDate::from_ymd_opt(2024, 2, 6).unwrap() {
            if static_is_trading_day(StaticCalendarId::parse_strict("XNYS").unwrap(), d).unwrap() {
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
    let compiled = strategy_compiler::compile(c.to_string().as_bytes(), true).unwrap();
    assert_eq!(compiled["candidate_count"], 2);
    assert_eq!(
        compiled["capability_summary"]["account_model"],
        "portfolio_weights_v1"
    );
    let ids = candidate_ids(&c.to_string());
    assert_eq!(ids.len(), 2);
    let full = run_matrix(root, &c, "whole").unwrap();
    assert_ne!(full.1[&ids[0]][0]["weights"], full.1[&ids[1]][0]["weights"]);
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
        assert!(strategy_compiler::compile(c.to_string().as_bytes(), true).is_err());
    }
}

#[test]
fn weight_matrix_preserves_cash_and_perpetual_authority() {
    for (content, model) in [(MONTHLY, "cash_spot"), (DROP_HOLD, "usdt_perpetual")] {
        let compiled = strategy_compiler::compile(content.as_bytes(), true).unwrap();
        assert_eq!(compiled["capability_summary"]["account_model"], model);
        assert!(!candidate_ids(content).is_empty());
    }
}

#[test]
fn weight_matrix_pinned_json_keeps_flat_days_and_excludes_the_signal_leg() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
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
fn weight_matrix_binds_typed_event_ordinals_and_periods() {
    let mut c = config();
    c["data"]["evaluation_policy"]["start_mode"] = json!("cold_start");
    c["data"]["evaluation_window"]["history_start"] = json!("2023-12-01");
    c["allocation"] = json!({"method":"calendar_event_overlay"});
    c["signals"] = json!({"exit":{"op":"calendar.month_end"}});
    c["rebalance"] = json!({
        "trigger":{"op":"calendar.month_nth_trading_day","ordinal":{"param_ref":"day"}},
        "event_window":{"op":"target.event_window","exit_anchor":"month_end","missing":"require_all_inputs",
            "target":{"weights":{"AAA":1,"BBB":0}},"restore":{"version":1,"weights":{"AAA":0.5,"BBB":0.5}}}
    });
    c["fill_model"]["actions"] = json!([
        {"signal":"entry","offset_bars":1,"price":"open","action":"set_target_weights"},
        {"signal":"exit","offset_bars":0,"price":"close","action":"set_target_weights"}
    ]);
    c["parameter_domains"] = json!({"day":{"type":"range","start":2,"end":3,"step":1}});
    let bind = |config: &Value| {
        let bytes = config.to_string();
        let compiled = strategy_compiler::compile(bytes.as_bytes(), true).unwrap();
        let rows = candidate_parameters(&compiled, bytes.as_bytes()).unwrap();
        assert_eq!(rows.len(), 2);
        rows.iter()
            .map(|params| {
                let candidate = resolve_candidate(&compiled["engine_request"], params).unwrap();
                assert_eq!(
                    prepared_plan(&candidate).unwrap()["capability_summary"]["account_model"],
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
