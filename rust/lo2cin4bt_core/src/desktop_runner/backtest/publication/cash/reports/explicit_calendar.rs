//! Real desktop compilation, synthetic provider ingress, sealed projection and full cash replay.
use super::{financial_evidence, nanos, partition_projection, valuations};
use crate::desktop_runner::backtest::{compile_submission, ingress, publication, Submission};
use crate::desktop_runner::{market_data_ingress, selected_replay::read_json, test_admission};
use crate::engine_runtime::{
    derive_single_projection_admission, execute_engine_request_v3_with_callbacks,
    EngineRequestExecutionV3Input, ProjectionAdmissionError,
};
use crate::runtime_market_data_view::RuntimeMarketDataBundle;
use crate::strategy_compiler::AdmissionIntent;
use crate::yahoo_market_data_ingress::{
    YahooChartTransport, YahooChartWindow, YahooHttpError, YahooHttpResponse,
};
use serde_json::{json, Value};
use std::{fs, path::Path};

// XNYS closes early on July 3 and is closed on July 4.
const SESSIONS: [(&str, i32, &str); 6] = [
    ("2025-06-27", 99, "20:00"),
    ("2025-06-30", 100, "20:00"),
    ("2025-07-01", 102, "20:00"),
    ("2025-07-02", 105, "20:00"),
    ("2025-07-03", 110, "17:00"),
    ("2025-07-07", 108, "20:00"),
];

struct Stock {
    missing: Option<&'static str>,
}
impl YahooChartTransport for Stock {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        assert_eq!((symbol, interval), ("IWM", "1d"));
        let mut times = Vec::new();
        let mut close = Vec::new();
        // June 26 supplies the prior close. July 8 is in the stock-basis tail receipt.
        for (date, price, _) in [("2025-06-26", 97, "20:00")]
            .into_iter()
            .chain(SESSIONS)
            .chain([("2025-07-08", 109, "20:00")])
        {
            let time = chrono::DateTime::parse_from_rfc3339(&format!("{date}T13:30:00Z")).unwrap();
            if time >= window.start && time < window.end_exclusive && self.missing != Some(date) {
                times.push(time.timestamp());
                close.push(price);
            }
        }
        let n = times.len();
        let body = json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":symbol,"currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":times,"events":{"splits":{},"dividends":{}},
            "indicators":{"quote":[{"open":vec![98;n],"high":vec![115;n],
                "low":vec![95;n],"close":close,"volume":vec![1000000;n]}],
                "adjclose":[{"adjclose":close}]}
        }]}})
        .to_string();
        Ok(YahooHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })
    }
}

fn config() -> Value {
    let example = |bytes: &str| serde_json::from_str::<Value>(bytes).unwrap();
    let mut config = example(include_str!(concat!(env!("CARGO_MANIFEST_DIR"),
        "/../../backtester/contracts/strategy/examples/strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json")));
    let reference = example(include_str!(concat!(env!("CARGO_MANIFEST_DIR"),
        "/../../backtester/contracts/strategy/examples/strategy-run-kospi-sndk-yfinance-daily-same-session-example.json")));
    config["platform"]["strategy_profile_id"] = json!("calendar_event_portfolio");
    config["metadata"] = json!({"strategy_id":"explicit_sessions"});
    config["universe"] = json!({"symbols":["IWM"],"universe_policy":"single_asset"});
    let data = &mut config["data"];
    for key in ["benchmark", "tradable_benchmark"] {
        data.as_object_mut().unwrap().remove(key);
    }
    data["start_date"] = json!("2025-06-27");
    data["end_date"] = json!("2025-07-08");
    data["evaluation_policy"] =
        json!({"contract_version":"evaluation-policy.v1","start_mode":"cold_start"});
    data["evaluation_window"] =
        json!({"history_start":"2025-06-27","score_start":"2025-06-27","score_end":"2025-07-07"});
    let mut feature = reference["data"]["external_features"][0].clone();
    feature["feature_id"] = json!("comparison");
    feature["calendar_id"] = json!("XNYS");
    feature["timezone"] = json!("America/New_York");
    feature["source"] = json!({"kind":"local_file","path":"workspace/datasets/comparison.csv",
        "event_time_column":"event_timestamp","available_time_column":"available_timestamp"});
    feature["availability"] = json!({"model":"explicit_column","lag":"PT0S",
        "lag_semantics":"not_applicable_explicit_column","identity_component":"explicit_available_time",
        "display_value":"Official close","event_time_field":"event_timestamp",
        "available_time_field":"available_timestamp","max_age":"P5D"});
    feature["alignment"]["policy_version"] = json!("asof_available.v1");
    feature["alignment"]["session_relation"] = json!("latest_available_at_destination_cutoff");
    feature["alignment"]["carry_policy"] = json!("bounded_by_max_age");
    data["external_features"] = json!([feature]);
    config["computed_fields"] = json!([{"op":"indicator.momentum","name":"change","period":2,
        "source":"comparison","evaluation_domain":{"kind":"reference_stream","feature_id":"comparison"}}]);
    config["signals"] = json!({
        "entry":{"op":"calendar.event_date","dates":["2025-06-30"],"adjustment_policy":"skip"},
        "exit":{"op":"calendar.event_date","dates":["2025-07-03"]}
    });
    config["allocation"] =
        json!({"method":"fixed_weights","weights":{"IWM":1},"cash_policy":"keep_unallocated_cash"});
    config["rebalance"] = json!({});
    config["fill_model"]["actions"] = json!([
        {"signal":"entry","price":"close","offset_bars":0,"action":"set_target_weights","weights":{"IWM":1}},
        {"signal":"exit","price":"close","offset_bars":0,"action":"set_target_weights","weights":{"IWM":0}}
    ]);
    config["risk"]["max_positions"] = json!(1);
    config["fill_model"]["cost"] = json!({"transaction_cost":0.0005,"slippage":0});
    let sim = &mut config["simulation"];
    sim["cash_quantity_capability"]["fee_model"]["notional_bps"] = json!(5);
    sim["cash_quantity_capability"]["slippage_model"]["bps"] = json!(0);
    sim["instrument_terms"] = json!([{"symbol":"IWM","instrument_id":"IWM","settlement_currency":"USD",
        "corporate_action_status":"stock_basis_action_evidence"}]);
    config
}

fn seal_with(
    root: &Path,
    missing: Option<&'static str>,
) -> Result<EngineRequestExecutionV3Input, String> {
    let config = config();
    let compiled = compile_submission(config.clone(), Some(root), AdmissionIntent::NewRun).unwrap();
    let mut request = compiled["engine_request"].clone();
    let mut csv = String::from("event_timestamp,available_timestamp,close\n");
    for (day, value, clock) in SESSIONS {
        let time = format!("{day}T{clock}:00Z");
        csv.push_str(&format!("{time},{time},{value}\n"));
    }
    fs::create_dir_all(root.join("workspace/datasets")).unwrap();
    fs::write(root.join("workspace/datasets/comparison.csv"), csv).unwrap();
    let submission: Submission = serde_json::from_value(json!({
        "repo_root":root,"config_path":root.join("sessions.json"),"config_filename":"sessions.json",
        "run_id":"sessions","server_session_id":"test","owner_pid":std::process::id(),
        "content":config.to_string(),"admission":test_admission(root,&config,None)
    }))
    .unwrap();
    let plan = ingress::plan(&submission, &request)
        .unwrap()
        .materialize(root)
        .unwrap();
    let seal = market_data_ingress::run_with_yahoo_transport(
        plan,
        &|| false,
        &|_| {},
        &mut Stock { missing },
    )?;
    let bundle = Path::new(seal["bundle_root"].as_str().unwrap());
    let manifest = read_json(&bundle.join("manifest.json")).unwrap();
    let candidates = std::slice::from_mut(&mut request);
    publication::perpetual::bind_scoring_window(bundle, &manifest, candidates, &|| false).unwrap();
    publication::bind_stock_source(bundle, &manifest, candidates, &|| false).unwrap();
    fs::create_dir(root.join("results")).unwrap();
    let input: EngineRequestExecutionV3Input = serde_json::from_value(json!({
        "engine_request":request,"market_data_bundle":manifest,"market_data_bundle_root":bundle,
        "artifact_output_dir":root.join("results"),"artifact_run_id":"sessions"
    }))
    .unwrap();
    crate::preflight::execution_guard(&input.engine_request, &input.market_data_bundle, None)
        .unwrap();
    Ok(input)
}

#[test]
fn iwm_event_date_sealed_close_fills_and_equity() {
    let root = tempfile::tempdir().unwrap();
    let input = seal_with(root.path(), None).unwrap();
    let bundle = &input.market_data_bundle;
    let ids = bundle
        .reference_streams
        .iter()
        .map(|s| s.feature_id.clone())
        .collect();
    let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
        &input.engine_request,
        &ids,
        &bundle.bundle_id,
        &bundle.seal.content_hash,
    )
    .unwrap();
    assert_eq!(roles.comparison_only_reference_ids, ["comparison"]);
    assert!(roles.required_reference_ids.is_empty());
    assert_eq!(roles.required_execution_fields, ["close"]);
    for root in ["signals.entry", "signals.exit"] {
        let reasons = roles
            .reasons
            .iter()
            .filter(|r| r.root == root)
            .collect::<Vec<_>>();
        assert_eq!(reasons.len(), 1);
        assert_eq!(reasons[0].role, "pure_calendar");
    }
    let result = execute_engine_request_v3_with_callbacks(input, &|| false, &|_| {}).unwrap();
    assert_eq!(
        result["projection_admission"]["roles_identity_hash"],
        roles.roles_identity_hash
    );
    let validation = &result["cash_native_validation"];
    assert_eq!(validation["status"], "valid");
    assert_eq!(validation["table_row_counts"]["fill_lineage"], 2);
    // The independent reducer validates pre-trade and post-trade marks.
    assert_eq!(
        validation["table_row_counts"]["valuation_series"],
        2 * SESSIONS.len()
    );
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
    assert_eq!(cycles.len(), 1);
    assert_eq!(cycles[0]["completed"], true);
    assert_eq!(fills.len(), 2);
    for (i, side, time, price, fee) in [
        (0, "Buy", "2025-06-30T20:00:00Z", "100000", "499750000000"),
        (1, "Sell", "2025-07-03T17:00:00Z", "110000", "549725000000"),
    ] {
        let fill = &fills[i];
        assert_eq!(fill["instrument"], "IWM");
        assert_eq!(fill["side"], side);
        assert_eq!(fill["event_time_ns"], nanos(&json!(time)).unwrap());
        assert_eq!(fill["price_atoms"], price);
        assert_eq!(fill["quantity_atoms"], "9995000000");
        assert_eq!(fill["fee_atoms"], fee);
    }
    assert_eq!(fills[0]["cash_atoms"], "250000000");
    assert_eq!(fills[0]["position_quantity_atoms"], "9995000000");
    assert_eq!(fills[1]["cash_atoms"], "1098900525000000");
    assert_eq!(fills[1]["position_quantity_atoms"], "0");
    // 9,995 shares at $100 plus 5 bps leaves $0.25. Selling at $110 costs $549.725.
    let marks = valuations(&result, &|| false).unwrap();
    assert_eq!(marks.len(), SESSIONS.len() + 1);
    assert_eq!(marks[0].equity_atoms, "1000000000000000");
    for ((day, _, clock), mark) in SESSIONS.iter().zip(&marks[1..]) {
        assert_eq!(&mark.session_label, day);
        assert_eq!(
            mark.observation_time_ns,
            nanos(&json!(format!("{day}T{clock}:00Z"))).unwrap()
        );
    }
    assert_eq!(
        marks[1..]
            .iter()
            .map(|m| m.equity_atoms.as_str())
            .collect::<Vec<_>>(),
        [
            "1000000000000000",
            "999500250000000",
            "1019490250000000",
            "1049475250000000",
            "1098900525000000",
            "1098900525000000"
        ]
    );
    assert_eq!(ledger["cash_atoms"], "1098900525000000");
    assert_eq!(
        result["cash_valuation_result"]["terminal_position_open"],
        false
    );
}

#[test]
fn iwm_event_date_missing_active_session_rejected_at_ingress() {
    let root = tempfile::tempdir().unwrap();
    let error = seal_with(root.path(), Some("2025-06-30")).unwrap_err();
    assert!(
        error.contains("session coverage differs from the compiled calendar"),
        "{error}"
    );
}

#[test]
fn iwm_event_date_can_start_flat_before_a_later_close_order() {
    let root = tempfile::tempdir().unwrap();
    let input = seal_with(root.path(), Some("2025-06-26")).unwrap();
    let result = execute_engine_request_v3_with_callbacks(input, &|| false, &|_| {}).unwrap();
    let marks = valuations(&result, &|| false).unwrap();
    assert_eq!(marks[1].session_label, "2025-06-27");
    assert_eq!(marks[1].equity_atoms, marks[0].equity_atoms);
    assert_eq!(marks[2].equity_atoms, "999500250000000");
}

#[test]
fn iwm_event_date_skip_rejects_in_range_weekend_and_holiday() {
    let root = tempfile::tempdir().unwrap();
    let input = seal_with(root.path(), None).unwrap();
    for day in ["2025-06-28", "2025-07-04"] {
        let mut case = input.clone();
        case.artifact_run_id = Some(format!("sessions-{day}"));
        let request = &mut case.engine_request;
        request.strategy.decision_plan.signals["entry"]["dates"] = json!([day]);
        request.request_hash = request.computed_hash().unwrap();
        crate::preflight::execution_guard(request, &case.market_data_bundle, None).unwrap();
        let error = execute_engine_request_v3_with_callbacks(case, &|| false, &|_| {}).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("explicit target date is absent from the execution calendar"),
            "{error}"
        );
    }
}

#[test]
fn iwm_event_date_static_and_sealed_projection_parity() {
    let root = tempfile::tempdir().unwrap();
    let input = seal_with(root.path(), None).unwrap();
    let bundle = &input.market_data_bundle;
    let base = RuntimeMarketDataBundle::from_v3_base_with_counts(
        &input.engine_request,
        bundle,
        &input.market_data_bundle_root,
        &mut Default::default(),
    )
    .unwrap();
    let event = json!({"op":"calendar.event_date","dates":["2025-06-30"]});
    for key in ["entry", "exit"] {
        let mut cases = vec![
            (true, event.clone()),
            (
                true,
                json!({"op":"calendar.event_date","dates":["2024-02-29","2025-06-30"],"adjustment_policy":"skip"}),
            ),
            (false, json!({"op":"calendar.event_date"})),
            (false, json!({"op":"calendar.unknown"})),
            (false, json!({"op":"calendar.unknown","field":"close"})),
            (
                false,
                json!({"all":[{"field":"close","op":"gt","right":0},{"op":"calendar.unknown"}]}),
            ),
            (false, json!({"any":[event]})),
        ];
        for (field, value) in [
            ("path", json!("external.csv")),
            ("field", json!("close")),
            ("extra", json!(true)),
            ("dates", json!([])),
            ("dates", json!(["2025-06-30", "2025-06-30"])),
            ("dates", json!(["2025/06/01"])),
            ("dates", json!(["2025-6-1"])),
            ("dates", json!(["2025-02-30"])),
            ("dates", json!(["2025-06-30", null])),
            ("dates", json!("2025-06-30")),
            ("adjustment_policy", json!("next")),
            ("adjustment_policy", Value::Null),
            ("adjustment_policy", json!(false)),
        ] {
            let mut condition = event.clone();
            condition[field] = value;
            cases.push((false, condition));
        }
        for (expected, condition) in cases {
            let mut raw = config();
            raw["signals"][key] = condition.clone();
            let preflight = compile_submission(raw, Some(root.path()), AdmissionIntent::NewRun);
            // Independently submit the same condition to the live planner, including
            // shapes which the public compiler already rejected before preflight.
            let mut request = input.engine_request.clone();
            request.strategy.decision_plan.signals[key] = condition.clone();
            request.request_hash = request.computed_hash().unwrap();
            let projection = derive_single_projection_admission(&request, &base, bundle);
            assert_eq!(
                preflight.is_ok(),
                expected,
                "{key}: {condition}: {preflight:?}"
            );
            assert_eq!(
                projection.is_ok(),
                preflight.is_ok(),
                "{key}: {condition}: {projection:?}"
            );
            if let Err(error) = projection {
                assert!(
                    matches!(error, ProjectionAdmissionError::Unsupported(ref detail)
                    if detail.contains("roles unsupported") && detail.contains(&format!("signals.{key}"))),
                    "{error:?}"
                );
            }
        }
    }
}

#[test]
fn iwm_event_date_preflight_rejects_other_unresolved_projection_roles() {
    let mut raw = config();
    raw["selection"]["eligible"] = json!({"field":"undefined_alias","op":"gt","right":0});
    let error = compile_submission(raw, None, AdmissionIntent::NewRun).unwrap_err();
    assert!(
        error.to_string().contains("unsupported_projection_roles"),
        "{error}"
    );
    assert!(error.to_string().contains("selection.eligible"), "{error}");
}

#[test]
fn asof_projection_checks_matrix_template_and_bound_periods() {
    use crate::desktop_runner::backtest::resolve_candidate;
    let mut raw = config();
    raw["platform"]["workflow_id"] = json!("parameter_matrix");
    raw["parameter_domains"] = json!({"period":[10,20]});
    raw["computed_fields"][0]["period"] = json!({"param_ref":"period"});
    raw["signals"] = json!({"entry":{"field":"change","op":"gt","value":0}});
    raw["risk"]["requires_previous_source_session_proof"] = json!(true);
    raw["rebalance"] = json!({"trigger":{"op":"calendar.first_session"}});
    raw["fill_model"]["position_policy"] = json!({"on_entry_signal_while_holding":"reset_timer"});
    raw["fill_model"]["actions"] = json!([
        {"signal":"rebalance","price":"open","offset_bars":0,"action":"set_target_weights","weights":{"IWM":0.5}},
        {"signal":"entry","price":"open","offset_bars":0,"action":"set_target_weights","weights":{"IWM":1}},
        {"signal":"entry","price":"open","offset_bars":3,"action":"set_target_weights","weights":{"IWM":0.5}}
    ]);
    let alignment = &mut raw["data"]["external_features"][0]["alignment"];
    alignment["session_relation"] = json!("previous_source_session");
    alignment["carry_policy"] = json!("forbidden");
    let compiled = compile_submission(raw.clone(), None, AdmissionIntent::NewRun).unwrap();
    let template = &compiled["engine_request"];
    assert_eq!(template["workflow"]["resolved_parameters"], json!({}));
    for period in [10, 20] {
        let candidate = resolve_candidate(
            template,
            &std::collections::BTreeMap::from([("period".into(), json!(period))]),
        )
        .unwrap();
        crate::preflight::command(
            false,
            json!({
                "rules_version":crate::preflight::RULES_VERSION,"request":candidate,
                "options":{"admission_intent":"new_run"}
            }),
            &|| false,
        )
        .unwrap();
    }
    raw["computed_fields"][0]["period"] = json!({"param_ref":"missing"});
    assert!(compile_submission(raw, None, AdmissionIntent::NewRun).is_err());
}
