//! Synthetic daily ingress through the native compiler, seal, cash matcher,
//! independent validator and persisted financial evidence.
mod portfolio;

use super::{financial_evidence, nanos, partition_projection, valuations};
use crate::desktop_runner::backtest::{compile_submission, ingress, publication, Submission};
use crate::desktop_runner::{market_data_ingress, selected_replay::read_json, test_admission};
use crate::engine_runtime::{execute_engine_request_v3, EngineRequestExecutionV3Input};
use crate::strategy_compiler::AdmissionIntent;
use crate::yahoo_market_data_ingress::{
    YahooChartTransport, YahooChartWindow, YahooHttpError, YahooHttpResponse,
};
use serde_json::{json, Value};
use std::{fs, path::Path};

type Bar = (&'static str, i32, i32);
struct Stock<'a>(&'a [Bar]);

impl YahooChartTransport for Stock<'_> {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        assert!(matches!(symbol, "QQQ" | "VOO" | "GLD"));
        assert_eq!(interval, "1d");
        let mut times = Vec::new();
        let mut open = Vec::new();
        let mut close = Vec::new();
        for &(day, o, c) in self.0 {
            let time = chrono::DateTime::parse_from_rfc3339(&format!("{day}T13:30:00Z")).unwrap();
            if time >= window.start && time < window.end_exclusive {
                times.push(time.timestamp());
                open.push(o);
                close.push(c);
            }
        }
        let n = times.len();
        let body = json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":symbol,"currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":times,"events":{"splits":{},"dividends":{}},
            "indicators":{"quote":[{"open":open,"high":vec![120;n],"low":vec![90;n],
                "close":close,"volume":vec![1000000;n]}],"adjclose":[{"adjclose":close}]}
        }]}})
        .to_string();
        Ok(YahooHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })
    }
}

fn config(bars: &[Bar], balance: i32, bps: u32) -> Value {
    let mut c:Value=serde_json::from_str(include_str!(concat!(env!("CARGO_MANIFEST_DIR"),
        "/../../backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"))).unwrap();
    c["platform"]["workflow_id"] = json!("single_backtest");
    c["metadata"] = json!({"strategy_id":"session_test"});
    c["data"]["start_date"] = json!(bars[0].0);
    // Last row is the independent stock-basis tail, outside the score window.
    c["data"]["end_date"] = json!(bars.last().unwrap().0);
    for key in ["benchmark", "tradable_benchmark"] {
        c["data"].as_object_mut().unwrap().remove(key);
    }
    c["parameter_domains"] = json!({});
    c["combo_limits"] = json!({});
    c["simulation"]["account"]["starting_balance"] = json!(balance);
    c["fill_model"]["cost"] = json!({"slippage":0,"transaction_cost":bps as f64/10000.0});
    c["simulation"]["cash_quantity_capability"]["fee_model"]["notional_bps"] = json!(bps);
    c["simulation"]["cash_quantity_capability"]["slippage_model"]["bps"] = json!(0);
    c["computed_fields"] = json!([{"op":"indicator.rsi","source":"close","period":2,"name":"rsi","smoothing":"simple"}]);
    c["signals"] = json!({"conflict_policy":"stateful",
        "entry":{"field":"rsi","op":"le","value":55},"exit":{"field":"rsi","op":"ge","value":45}});
    c
}

fn seal(root: &Path, c: &Value, bars: &[Bar]) -> EngineRequestExecutionV3Input {
    let compiled = compile_submission(c.clone(), Some(root), AdmissionIntent::NewRun).unwrap();
    let mut request = compiled["engine_request"].clone();
    let submission: Submission = serde_json::from_value(json!({
        "repo_root":root,"config_path":root.join("sessions.json"),"config_filename":"sessions.json",
        "run_id":"sessions","server_session_id":"test","owner_pid":std::process::id(),
        "content":c.to_string(),"admission":test_admission(root,c,None)
    }))
    .unwrap();
    let plan = ingress::plan(&submission, &request)
        .unwrap()
        .materialize(root)
        .unwrap();
    let sealed =
        market_data_ingress::run_with_yahoo_transport(plan, &|| false, &|_| {}, &mut Stock(bars))
            .unwrap();
    let bundle = Path::new(sealed["bundle_root"].as_str().unwrap());
    let manifest = read_json(&bundle.join("manifest.json")).unwrap();
    let candidates = std::slice::from_mut(&mut request);
    publication::perpetual::bind_scoring_window(bundle, &manifest, candidates, &|| false).unwrap();
    publication::bind_stock_source(bundle, &manifest, candidates, &|| false).unwrap();
    if c["data"]["tradable_benchmark"].is_object() {
        super::super::benchmark::prepare(
            &submission,
            c,
            &request,
            (bundle, &manifest),
            root,
            (
                &|_, _, _| panic!("benchmark must reuse the seal"),
                &|| false,
                &|_| {},
            ),
        )
        .unwrap()
        .unwrap();
        let benchmark =
            read_json(&root.join("benchmark_accounts/bound_benchmark_request.json")).unwrap();
        assert_eq!(
            benchmark["strategy"]["stream_binding"]["decision_stream_id"],
            "execution_daily"
        );
        let plan = &benchmark["strategy"]["decision_plan"];
        assert!(plan["allocation"].get("target_exposure").is_none());
        assert_eq!(plan["signals"]["target_weight"].as_f64(), Some(1.0));
    }
    fs::create_dir(root.join("results")).unwrap();
    let input: EngineRequestExecutionV3Input = serde_json::from_value(json!({
        "engine_request":request,"market_data_bundle":manifest,"market_data_bundle_root":bundle,
        "artifact_output_dir":root.join("results"),"artifact_run_id":"sessions"
    }))
    .unwrap();
    crate::preflight::execution_guard(&input.engine_request, &input.market_data_bundle, None)
        .unwrap();
    input
}

#[test]
fn sealed_rank_quarter_open_preserves_overlap_and_optimizer_evidence() {
    let bars = [
        ("2025-06-26", 100, 100),
        ("2025-06-27", 100, 102),
        ("2025-06-30", 102, 100),
        ("2025-07-01", 100, 101),
        ("2025-07-02", 101, 102),
        ("2025-07-03", 102, 103),
    ];
    let mut c:Value = serde_json::from_str(include_str!(concat!(env!("CARGO_MANIFEST_DIR"),
        "/../../backtester/contracts/strategy/examples/strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json"))).unwrap();
    for key in ["benchmark", "tradable_benchmark"] {
        c["data"].as_object_mut().unwrap().remove(key);
    }
    c["data"]["start_date"] = json!(bars[0].0);
    c["data"]["end_date"] = json!(bars.last().unwrap().0);
    c["risk"]["max_positions"] = json!(2);
    c["computed_fields"] = json!([]);
    c["rebalance"] = json!({"trigger":{"op":"calendar.quarter_start"},
        "force_rebalance_on_unchanged_membership":true});
    for optimize in [false, true] {
        c["selection"] = json!({"rank_by":"close","top_n":2});
        if optimize {
            c["allocation"] = json!({"method":"ledoit_wolf_max_sharpe","max_weight":0.2,
                "lookback_days":504,"min_assets":5,"min_observations":20,
                "risk_free_field":"volume","annualization_days":252});
        } else {
            c["selection"]["second_rank"] = json!({"rank_by":"volume","top_n":1,"rank_order":"asc","share":0.5});
            c["allocation"] = json!({"method":"equal_weight"});
        }
        let root = tempfile::tempdir().unwrap();
        let result = execute_engine_request_v3(seal(root.path(), &c, &bars)).unwrap();
        assert_eq!(result["cash_native_validation"]["status"], "valid");
        let audit = result["cash_runtime"]["rebalance_audit"].as_array().unwrap();
        let decisions: Vec<_> = audit.iter().filter(|row| row["reason"]=="rank_completed_close").collect();
        assert_eq!(decisions.len(), 2);
        for row in decisions {
            assert_eq!(row["session"], "2025-07-01");
            assert_eq!(row["selection"]["decision_session"], "2025-06-30");
            if optimize {
                assert_eq!(row["selection"]["sizing"]["fallback_reason"], "insufficient_assets");
                assert_eq!(row["selection"]["sizing"]["cap_relaxed"], true);
                assert_eq!(row["target_weights"], json!({"VOO":0.5,"GLD":0.5}));
            } else {
                assert_eq!(row["target_weights"], json!({"VOO":0.75,"GLD":0.25}));
            }
        }
        assert_eq!(audit.iter().filter(|row| row["fill_price_field"]=="open" && row["fill_count"]==1).count(), 2);
    }
}

// Whole shares, dollars per share, fee cents and post-fill cash cents.
type Fill = (&'static str, i64, i64, i64, i64);
fn check(c: &Value, bars: &[Bar], expected: &[Fill], nav_cents: &[i64]) {
    let root = tempfile::tempdir().unwrap();
    let result = execute_engine_request_v3(seal(root.path(), c, bars)).unwrap();
    let validation = &result["cash_native_validation"];
    if c["allocation"]["target_exposure"] == 0.999 {
        assert_eq!(
            result["cash_runtime"]["sizing"]["target_exposure"],
            json!({"numerator":999,"denominator":1000})
        );
        assert_eq!(
            result["cash_runtime"]["timing"]["decision_session_label"],
            "2025-07-03"
        );
        assert_eq!(
            nanos(&result["cash_runtime"]["timing"]["decision_event_timestamp"]).unwrap(),
            nanos(&json!("2025-07-03T17:00:00Z")).unwrap()
        );
    }
    assert_eq!(validation["status"], "valid");
    assert_eq!(
        validation["result_hash"],
        result["cash_performance"]["result_hash"]
    );
    let ledger = &result["cash_ledger_result"];
    let file = |role: &str| Path::new(ledger["artifacts"][role]["path"].as_str().unwrap());
    let (cycles, mut fills) = partition_projection(
        file("execution_projection"),
        ledger["candidate_id"].as_str().unwrap(),
        &|| false,
    )
    .unwrap();
    financial_evidence(file("financial_events"), &mut fills, &|| false).unwrap();
    assert_eq!(fills.len(), expected.len(), "{fills:?}");
    assert_eq!(cycles.len(), expected.len() / 2);
    assert!(cycles.iter().all(|row| row["completed"] == true));
    for (i, (fill, &(date, qty, price, fee, cash))) in fills.iter().zip(expected).enumerate() {
        assert_eq!(fill["side"], if i % 2 == 0 { "Buy" } else { "Sell" });
        assert_eq!(
            fill["event_time_ns"],
            nanos(&json!(format!("{date}T13:30:00Z"))).unwrap()
        );
        assert_eq!(fill["price_atoms"], (price * 100).to_string());
        assert_eq!(fill["quantity_atoms"], (qty * 1_000_000).to_string());
        assert_eq!(
            fill["position_quantity_atoms"],
            (if i % 2 == 0 { qty * 1_000_000 } else { 0 }).to_string()
        );
        assert_eq!(fill["fee_atoms"], (fee * 1_000_000).to_string());
        assert_eq!(fill["cash_atoms"], (cash * 1_000_000).to_string());
    }
    let marks = valuations(&result, &|| false).unwrap();
    assert_eq!(marks.len(), bars.len());
    assert_eq!(nav_cents.len(), bars.len() - 1);
    for ((mark, bar), &nav) in marks[1..].iter().zip(bars).zip(nav_cents) {
        assert_eq!(mark.session_label, bar.0);
        assert_eq!(
            mark.equity_atoms,
            (nav * 1_000_000).to_string(),
            "{}",
            bar.0
        );
    }
    assert_eq!(ledger["cash_atoms"], marks.last().unwrap().equity_atoms);
}

const OVERLAP: &[Bar] = &[
    ("2025-06-02", 100, 100),
    ("2025-06-03", 100, 102),
    ("2025-06-04", 100, 100),
    ("2025-06-05", 98, 97),
    ("2025-06-06", 100, 100),
    ("2025-06-09", 103, 103),
    ("2025-06-10", 104, 104),
    ("2025-06-11", 105, 105),
];

#[test]
fn g18_stateful_overlapping_entry_exit_next_open() {
    let mut c = config(OVERLAP, 10_050, 10);
    // RSI(2) = 50, 0, 50 on June 4, 5, 6. Both flags at 50.
    // floor(10050/100) = 100. 10050 - 9800 - 9.80 = 240.20.
    // The entry-only day cannot add. Sale nets 10300 - 10.30.
    check(
        &c,
        OVERLAP,
        &[
            ("2025-06-05", 100, 98, 980, 24020),
            ("2025-06-09", 100, 103, 1030, 1052990),
        ],
        &[1005000, 1005000, 1005000, 994020, 1024020, 1052990, 1052990],
    );
    c["signals"]
        .as_object_mut()
        .unwrap()
        .remove("conflict_policy");
    let root = tempfile::tempdir().unwrap();
    let error = execute_engine_request_v3(seal(root.path(), &c, OVERLAP)).unwrap_err();
    assert!(
        error.to_string().contains("simultaneous entry and exit"),
        "{error:?}"
    );
}

#[test]
fn g19_entry_anchored_min_hold_exit_guard() {
    let bars = &[
        ("2025-06-02", 104, 104),
        ("2025-06-03", 102, 102),
        ("2025-06-04", 100, 100),
        ("2025-06-05", 100, 104),
        ("2025-06-06", 102, 98),
        ("2025-06-09", 101, 108),
        ("2025-06-10", 107, 109),
        ("2025-06-11", 110, 110),
    ];
    let mut c = config(bars, 10000, 0);
    c["computed_fields"].as_array_mut().unwrap().extend([
        json!({"name":"ema","op":"indicator.ema","source":"close","period":2}),
        json!({"name":"pv","op":"math.multiply","source":"close","right_source":"volume"}),
        json!({"name":"pv2","op":"rolling.sum","source":"pv","period":2}),
        json!({"name":"vol2","op":"rolling.sum","source":"volume","period":2}),
        json!({"name":"vwap","op":"math.divide","source":"pv2","right_source":"vol2"}),
    ]);
    c["signals"]["entry"] = json!({"all":[{"field":"rsi","op":"lt","value":10},
        {"field":"close","op":"lt","right_field":"ema"},{"field":"close","op":"lt","right_field":"vwap"}]});
    c["signals"]["exit"] = json!({"field":"rsi","op":"gt","value":55});
    // June 4 closes below both averages. June 5/6/9 RSI = 66 2/3, 40, 62.5.
    // Two sessions proves the suppressed trigger is discarded. Three proves
    // the inclusive boundary. Four distinguishes the signal from the fill.
    for n in [2, 3] {
        c["fill_model"]["position_policy"]["min_hold_sessions"] = json!(n);
        check(
            &c,
            bars,
            &[
                ("2025-06-05", 100, 100, 0, 0),
                ("2025-06-10", 100, 107, 0, 1070000),
            ],
            &[1000000, 1000000, 1000000, 1040000, 980000, 1080000, 1070000],
        );
    }
    c["fill_model"]["position_policy"]["min_hold_sessions"] = json!(4);
    let longer = &[&bars[..], &[("2025-06-12", 110, 110)]].concat();
    c["data"]["end_date"] = json!(longer.last().unwrap().0);
    check(
        &c,
        longer,
        &[
            ("2025-06-05", 100, 100, 0, 0),
            ("2025-06-11", 100, 110, 0, 1100000),
        ],
        &[
            1000000, 1000000, 1000000, 1040000, 980000, 1080000, 1090000, 1100000,
        ],
    );
}

const WEEKLY: &[Bar] = &[
    ("2025-06-16", 110, 110),
    ("2025-06-17", 110, 110),
    ("2025-06-18", 110, 110),
    ("2025-06-20", 110, 110),
    ("2025-06-23", 105, 105),
    ("2025-06-24", 105, 105),
    ("2025-06-25", 105, 105),
    ("2025-06-26", 105, 105),
    ("2025-06-27", 105, 105),
    ("2025-06-30", 100, 100),
    ("2025-07-01", 100, 100),
    ("2025-07-02", 100, 100),
    ("2025-07-03", 100, 100),
    ("2025-07-07", 100, 100),
    ("2025-07-08", 100, 100),
    ("2025-07-09", 100, 100),
    ("2025-07-10", 100, 100),
    ("2025-07-11", 95, 95),
    ("2025-07-14", 95, 95),
    ("2025-07-15", 101, 100),
    ("2025-07-16", 100, 100),
    ("2025-07-17", 100, 100),
    ("2025-07-18", 110, 110),
    ("2025-07-21", 110, 110),
    ("2025-07-22", 112, 112),
    ("2025-07-23", 112, 112),
];

fn weekly() -> Value {
    let mut c = config(WEEKLY, 100000, 0);
    c["allocation"] = json!({"method":"position_state","target_exposure":0.999});
    c["signals"]["entry"] = json!({"field":"rsi","op":"lt","value":10});
    c["signals"]["exit"] = json!({"op":"position.hold_sessions","sessions":6});
    c["fill_model"]["position_policy"]["on_entry_signal_while_holding"] = json!("extend_hold");
    let streams = c["data"]["bar_time"]["streams"].as_array_mut().unwrap();
    streams.push(json!({"stream_id":"weekly","role":"decision",
        "source":{"kind":"derived","parent_stream_id":"execution_daily","aggregation_engine":"shared_rust",
            "empty_bar_policy":"omit","partial_first_bar_policy":"omit","partial_final_bar_policy":"omit"},
        "bar_spec":{"aggregation":"time","step":1,"unit":"week","price_type":"last","alignment":"calendar_period_start"},
        "timestamp_semantics":streams[0]["timestamp_semantics"]}));
    c["data"]["stream_binding"]["decision_stream_id"] = json!("weekly");
    c
}

#[test]
fn g20_fractional_target_exposure_weekly_extend_no_pyramid() {
    // Weekly closes 110,105,100,95,110. RSI(2) = 0 on July 3 (early
    // close before July 4 holiday) and July 11. Buy July 7, count again
    // from July 14 without a trade, expire July 21, sell July 22.
    // 100000 * 999/1000 / 100 = 999 shares. $100 + 999 * $112 = $111988.
    let mut c = weekly();
    c["data"]["tradable_benchmark"] = json!({"kind":"buy_and_hold"});
    let mut nav = [10000000; 25];
    nav[17..19].fill(9500500);
    nav[22..24].fill(10999000);
    nav[24] = 11198800;
    check(
        &c,
        WEEKLY,
        &[
            ("2025-07-07", 999, 100, 0, 10000),
            ("2025-07-22", 999, 112, 0, 11198800),
        ],
        &nav,
    );
    // With the repeat ignored, the sixth session is July 14.
    c["fill_model"]["position_policy"]["on_entry_signal_while_holding"] =
        json!("ignore_new_signal");
    nav[19..].fill(10099900);
    check(
        &c,
        WEEKLY,
        &[
            ("2025-07-07", 999, 100, 0, 10000),
            ("2025-07-15", 999, 101, 0, 10099900),
        ],
        &nav,
    );
}

#[test]
fn fractional_cash_reentry_sizes_again_from_flat_without_using_full_weight() {
    let mut c = config(OVERLAP, 10000, 0);
    c["allocation"] = json!({"method":"position_state","target_exposure":0.5});
    c["signals"] = json!({"conflict_policy":"stateful","entry":{"field":"close","op":"le","value":100},
        "exit":{"field":"close","op":"ge","value":102}});
    c["fill_model"]["position_policy"]["min_hold_sessions"] = json!(1);
    // The first cycle breaks even. The second buy at 98 still sizes
    // at the 100 reference close. 5100 + 50 * 104 = 10300.
    check(
        &c,
        OVERLAP,
        &[
            ("2025-06-03", 50, 100, 0, 500000),
            ("2025-06-04", 50, 100, 0, 1000000),
            ("2025-06-05", 50, 98, 0, 510000),
            ("2025-06-10", 50, 104, 0, 1030000),
        ],
        &[1000000, 1010000, 1000000, 995000, 1010000, 1025000, 1030000],
    );
}

#[test]
fn cash_signal_invalid_authoring_preflight_and_sealed_execution_agree() {
    use crate::preflight;
    let root = tempfile::tempdir().unwrap();
    let mut config = weekly();
    config["fill_model"]["position_policy"]["min_hold_sessions"] = json!(1);
    let sealed = seal(root.path(), &config, WEEKLY);
    for (key, values) in [
        ("/signals/entry/field", json!(["unavailable"])),
        (
            "/fill_model/position_policy/min_hold_sessions",
            json!([0, -1, 1.5, "2", null, 7, 4294967296u64]),
        ),
        ("/signals/exit/sessions", json!([0, -2, 0.5, "5", null])),
        (
            "/allocation/target_exposure",
            json!([0, -0.1, 1.001, "0.999", null, 1e-30]),
        ),
        (
            "/signals/conflict_policy",
            json!(["entry_priority", "unknown", null]),
        ),
        (
            "/fill_model/position_policy/on_entry_signal_while_holding",
            json!(["reset_timer", "add_position", "unknown"]),
        ),
        ("/fill_model/actions/1/offset_bars", json!([0, 2])),
        (
            "/data/bar_time/streams/1/source/partial_final_bar_policy",
            json!(["emit"]),
        ),
        ("/data/bar_time/streams/1/bar_spec/step", json!([2])),
    ] {
        let path = if key.starts_with("/fill_model") {
            format!("/simulation{key}")
        } else if let Some(suffix) = key.strip_prefix("/data") {
            format!("/data_requirements{suffix}")
        } else {
            format!("/strategy/decision_plan{key}")
        };
        for value in values.as_array().unwrap() {
            let mut raw = config.clone();
            *raw.pointer_mut(key).unwrap() = value.clone();
            assert!(
                compile_submission(raw, Some(root.path()), AdmissionIntent::NewRun).is_err(),
                "{key} = {value}"
            );
            let mut input = sealed.clone();
            let mut request = serde_json::to_value(&input.engine_request).unwrap();
            *request.pointer_mut(&path).unwrap() = value.clone();
            input.engine_request = serde_json::from_value(request).unwrap();
            // Rehash so a stale identity cannot make a negative case pass.
            input.engine_request.request_hash = input.engine_request.computed_hash().unwrap();
            let err = preflight::command(
                false,
                json!({"request":input.engine_request,"rules_version":preflight::RULES_VERSION,
                "options":{"admission_intent":"compatibility_verification"}}),
                &|| false,
            )
            .unwrap_err();
            let live =
                preflight::execution_guard(&input.engine_request, &input.market_data_bundle, None)
                    .unwrap_err();
            assert_eq!(
                (&err.code, &err.message),
                (&live.code, &live.message),
                "{key} = {value}"
            );
            assert!(!err.message.contains("request_hash"));
            assert!(execute_engine_request_v3(input).is_err(), "{key} = {value}");
        }
    }
    let mut mixed = config.clone();
    mixed["risk"]["max_gross_exposure"] = json!(0.5);
    assert!(compile_submission(mixed, Some(root.path()), AdmissionIntent::NewRun).is_err());
    let mut mixed = config.clone();
    mixed["allocation"]["target_weight"] = json!(1);
    assert!(compile_submission(mixed, Some(root.path()), AdmissionIntent::NewRun).is_err());
    let mut mixed = config.clone();
    mixed["fill_model"]["position_policy"]["simultaneous_signal_policy"] = json!("entry_priority");
    assert!(compile_submission(mixed, Some(root.path()), AdmissionIntent::NewRun).is_err());
    config["signals"]["exit"] = json!({"field":"close","op":"gt","value":99});
    assert!(compile_submission(config, Some(root.path()), AdmissionIntent::NewRun).is_err());
}

#[test]
fn sub_lot_signal_remains_flat_for_a_later_affordable_entry() {
    // $196 at 50% cannot buy one $100 share. June 5 closes at $97,
    // allowing one share on June 6. Only the actual fill starts the timer.
    let mut c = config(OVERLAP, 196, 0);
    c["allocation"] = json!({"method":"position_state","target_exposure":0.5});
    c["signals"] = json!({"conflict_policy":"stateful","entry":{"field":"close","op":"le","value":100},
        "exit":{"field":"close","op":"ge","value":100}});
    c["fill_model"]["position_policy"]["min_hold_sessions"] = json!(2);
    check(
        &c,
        OVERLAP,
        &[
            ("2025-06-06", 1, 100, 0, 9600),
            ("2025-06-10", 1, 104, 0, 20000),
        ],
        &[19600, 19600, 19600, 19600, 19600, 19900, 20000],
    );
}
