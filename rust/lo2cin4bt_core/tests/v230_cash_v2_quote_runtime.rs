include!("v230_cash_open_quote_evidence.rs");

use lo2cin4bt_core::{execute_engine_request_v3, EngineRequestExecutionV3Input, EngineRequestV2};

fn strict_v2_capability() -> Value {
    json!({
        "schema_version":"cash_quantity_execution.v2",
        "execution_timing":{"mode":"strict_next_execution_open_quote"},
        "model":"cash_spot_quantity",
        "account_scope":"cash",
        "position_scope":"long_only_netting",
        "settlement_scope":"single_currency",
        "base_currency":"USD",
        "order_type":"market",
        "time_in_force":"ioc",
        "price_basis":"raw_tradable",
        "price_scale":2,
        "quantity_scale":0,
        "money_scale":2,
        "price_increment":1,
        "quantity_increment":1,
        "money_increment":1,
        "rounding":"round_half_even",
        "sizing_rounding":"floor_to_quantity_increment",
        "fee_model":{"kind":"fixed_plus_notional_bps","fixed_fee_atoms":"0","notional_bps":0,"fee_currency":"USD"},
        "slippage_model":{"kind":"basis_points","bps":0},
        "settlement_currency_source":{"provider":"market-data","connector":"sealed-currency-v1","canonical_source_id":"instrument_currency","instrument":"SNDK","currency_field":"settlement_currency","source_identity":"resolver:synthetic:SNDK:USD"},
        "raw_price_source":{"basis":"raw_tradable","instrument_price_field":"close","execution_price_field":"open","provider":"market-data","connector":"synthetic-open-quote-v1","canonical_source_id":"cash_open_quote_evidence","source_identity":"provider:synthetic:SNDK:open-quote","corporate_action_policy":"reject_if_unresolved"},
        "capacity_policy":{"kind":"prior_completed_bar","quantity_field":"volume","completed_at_field":"close_timestamp","source_id_field":"source_id","identity_field":"source_identity","max_fills_per_order":1}
    })
}

const ENGINE_REQUEST_FIXTURES: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const EXTERNAL_FEATURE_TIME_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/external-feature-time-v1.example.json"
);

fn v2_request() -> EngineRequestV2 {
    let fixtures: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixtures");
    let mut request = fixtures["requests"][0].clone();
    request["strategy"]["strategy_profile_id"] = json!("selection_timing_portfolio");
    request["strategy"]["strategy_preset_id"] = json!("single_asset_signal");
    request["strategy"]["profile_contract"]["preset_id"] = json!("single_asset_signal");
    request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    request["strategy"]["profile_contract"]["universe_scan"] = json!(false);
    request["strategy"]["profile_contract"]["entry_signal_defined"] = json!(true);
    request["strategy"]["profile_contract"]["exit_signal_defined"] = json!(true);
    request["strategy"]["profile_contract"]["allocation_method"] = json!("position_state");
    request["strategy"]["decision_plan"]["signals"] = json!({
        "entry":{"field":"close","op":"gt","right":0.0},
        "exit":{"field":"close","op":"gt","right":1.0e20},
        "side":"long",
        "target_weight":1
    });
    request["strategy"]["decision_plan"]["allocation"] =
        json!({"method":"position_state","cash_policy":"keep_unallocated_cash"});
    request["strategy"]["decision_plan"]["required_operations"] = json!(["gt", "lt"]);
    request["strategy"]["decision_plan"]["required_actions"] = json!(["enter", "exit"]);
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["start_date"] = json!("2024-03-08");
    request["data_requirements"]["end_date"] = json!("2024-07-05");
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    let external_feature: Value =
        serde_json::from_str(EXTERNAL_FEATURE_TIME_FIXTURE).expect("typed feature contract");
    request["data_requirements"]["external_features"] = json!([external_feature]);
    request["workflow"]["window"] = json!({
        "history_start":"2024-03-08",
        "start":"2024-03-11",
        "end":"2024-07-05"
    });
    request["simulation"]["fill_model"]["timing"] = json!("timeline");
    request["simulation"]["fill_model"]["actions"] = json!([
        {"signal":"entry","offset_bars":1,"price":"open","action":"enter"},
        {"signal":"exit","offset_bars":1,"price":"open","action":"exit"}
    ]);
    request["simulation"]["cash_quantity_capability"] = strict_v2_capability();
    request["simulation"]["account"]["starting_balance"] = json!(60.0);
    request["simulation"]["account"]["starting_balance_atoms"] = json!("6000");
    if let Some(simulation) = request["simulation"].as_object_mut() {
        simulation.remove("instrument_terms");
    }
    if let Some(account) = request["simulation"]["account"].as_object_mut() {
        account.remove("dividend_settlement_policy");
        account.remove("dividend_reinvestment_policy");
    }
    request["request_hash"] = json!("");
    let mut typed: EngineRequestV2 = serde_json::from_value(request).expect("v2 cash request");
    typed.request_hash = typed.computed_hash().expect("request hash");
    typed.validate().expect("valid v2 request");
    typed
}

fn v2_request_with_cost(
    fixed_fee_atoms: &str,
    notional_bps: i64,
    slippage_bps: i64,
) -> EngineRequestV2 {
    let mut request = v2_request();
    let capability = request
        .simulation
        .cash_quantity_capability
        .as_mut()
        .expect("v2 cash capability");
    capability["fee_model"]["fixed_fee_atoms"] = json!(fixed_fee_atoms);
    capability["fee_model"]["notional_bps"] = json!(notional_bps);
    capability["slippage_model"]["bps"] = json!(slippage_bps);
    request.simulation.account.starting_balance = 100.0;
    request.simulation.account.starting_balance_atoms = Some("10000".to_string());
    request.request_hash = request.computed_hash().expect("request hash");
    request
        .validate()
        .expect("cost-bearing v2 request remains valid");
    request
}

fn historical_reference_quote() -> QuoteRow {
    let mut quote = open_quote("2024-03-11T13:30:00Z", "2024-03-11T13:30:00Z");
    quote.quote_row_id = "synthetic-sndk-reference-20240311";
    quote.execution_source_row_id = "sndk-20240311";
    quote.session_label = "2024-03-11";
    quote.external_execution_sequence = 1;
    quote.raw_price_atoms = "5100";
    quote
}

#[test]
fn strict_v2_runtime_consumes_sealed_open_quote_and_returns_a_run() {
    let historical = historical_reference_quote();
    let destination = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    let case = seal_case(&[historical.clone(), destination.clone()]);
    let sealed = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect("public atomic ingress should seal synthetic quote evidence");
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    let output = tempfile::tempdir().expect("runtime artifacts");

    let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: v2_request(),
        market_data_bundle: manifest,
        market_data_bundle_root: sealed.bundle_root,
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some("synthetic-open-quote-v2".to_string()),
    });

    let result =
        result.expect("strict v2 quote runtime should dispatch from sealed synthetic evidence");
    let runtime = &result["cash_runtime"];
    assert_eq!(runtime["status"], "filled");
    assert_eq!(
        runtime["source"]["cash_open_quote_row_id"],
        destination.quote_row_id
    );
    assert_eq!(
        runtime["source"]["cash_open_quote_raw_price_atoms"],
        destination.raw_price_atoms
    );
    assert_eq!(runtime["source"]["price_scale"], json!(2));
    assert_eq!(runtime["order"]["fill_price_atoms"], json!(6000));
    assert_eq!(
        runtime["order"]["filled_quantity"],
        runtime["order"]["accepted_quantity"]
    );
    assert!(runtime["financial_event_count"].as_u64().unwrap_or(0) > 0);
    assert_eq!(runtime["timing"]["destination_session_label"], "2024-07-03");
    assert_eq!(
        runtime["timing"]["destination_bar_open_timestamp"],
        "2024-07-03T13:30:00Z"
    );
    assert_eq!(
        runtime["timing"]["destination_external_execution_sequence"],
        json!(2)
    );
    assert_eq!(
        runtime["timing"]["cash_open_quote_external_execution_sequence"],
        json!(3)
    );
    assert_eq!(
        runtime["timing"]["cash_open_quote_reference_row_id"],
        historical.quote_row_id
    );
    assert_eq!(
        runtime["timing"]["cash_open_quote_reference_external_execution_sequence"],
        json!(1)
    );
    let submit_cutoff_ns = ns(runtime["timing"]["submit_cutoff_timestamp"]
        .as_str()
        .expect("decision submit cutoff"));
    assert!(
        runtime["timing"]["cash_open_quote_reference_available_ns"]
            .as_i64()
            .expect("historical quote availability")
            <= submit_cutoff_ns,
        "reference quote must be available by submit cutoff"
    );

    let artifact_path = PathBuf::from(
        runtime["artifact_path"]
            .as_str()
            .expect("published financial Parquet path"),
    );
    assert!(artifact_path.is_file(), "financial Parquet must exist");
    let artifact_manifest: Value = serde_json::from_slice(
        &std::fs::read(
            artifact_path
                .parent()
                .expect("artifact directory")
                .join("cash_financial_events.v1.manifest.json"),
        )
        .expect("financial manifest bytes"),
    )
    .expect("financial manifest JSON");
    let input_key = artifact_manifest["input_key"]
        .as_str()
        .expect("financial provenance input key");
    assert_eq!(input_key, runtime["source_content_hash"].as_str().unwrap());

    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&artifact_path).expect("financial Parquet file"),
    )
    .expect("financial Parquet reader builder")
    .build()
    .expect("financial Parquet reader");
    let mut decoded_rows = 0usize;
    let mut fills = Vec::new();
    for batch in reader {
        let batch = batch.expect("financial event batch");
        let stable_ids = batch
            .column_by_name("stable_event_id")
            .expect("stable event ID column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("stable event IDs are UTF-8");
        let event_kinds = batch
            .column_by_name("event_kind")
            .expect("event kind column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("event kinds are UTF-8");
        let fill_ids = batch
            .column_by_name("fill_id")
            .expect("fill ID column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("fill IDs are UTF-8");
        let payloads = batch
            .column_by_name("canonical_payload")
            .expect("canonical payload column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("canonical payloads are UTF-8");
        decoded_rows += batch.num_rows();
        for row in 0..batch.num_rows() {
            let kind = event_kinds.value(row);
            let payload: Value =
                serde_json::from_str(payloads.value(row)).expect("canonical financial event");
            assert_ne!(
                payload["side"], "Sell",
                "runtime must not manufacture an exit"
            );
            assert!(!kind.to_ascii_lowercase().contains("exit"));
            if kind == "fill" {
                assert!(!fill_ids.is_null(row), "fill row must include fill_id");
                fills.push((
                    stable_ids.value(row).to_string(),
                    fill_ids.value(row).to_string(),
                    payload,
                ));
            }
        }
    }
    assert_eq!(
        decoded_rows as u64,
        runtime["financial_event_count"].as_u64().unwrap()
    );
    assert_eq!(
        artifact_manifest["financial_event_count"].as_u64(),
        Some(decoded_rows as u64)
    );
    assert_eq!(fills.len(), 1, "exactly one entry fill must be decoded");
    let (stable_id, fill_id, payload) = &fills[0];
    assert!(stable_id.contains(destination.quote_row_id));
    assert!(fill_id.contains(destination.quote_row_id));
    assert_eq!(payload["side"], "Buy");
    assert_eq!(payload["price_decimal"], "6000");
}

fn assert_runtime_rejects_without_artifact(
    quotes: &[QuoteRow],
    request: EngineRequestV2,
    run_id: &str,
    expected_error: &str,
) {
    let case = seal_case(quotes);
    let sealed = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect("negative runtime fixture still seals valid quote table");
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    let output = tempfile::tempdir().expect("runtime artifacts");
    let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: manifest,
        market_data_bundle_root: sealed.bundle_root,
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some(run_id.to_string()),
    });
    let error = result.expect_err("invalid quote case must fail closed");
    match error {
        lo2cin4bt_core::EngineRuntimeError::InvalidBundle(message) => {
            assert_eq!(message, expected_error, "wrong quote failure branch");
        }
        other => panic!("expected typed InvalidBundle({expected_error:?}), got {other:?}"),
    }
    let run_root = output.path().join("cash-runtime-v230").join(run_id);
    assert!(
        !run_root.exists(),
        "rejected quote case must create no run root"
    );
    assert!(
        output
            .path()
            .read_dir()
            .expect("artifact output root")
            .next()
            .is_none(),
        "rejected quote case must publish no financial artifact"
    );
}

#[test]
fn strict_v2_rejects_missing_destination_open_quote_without_artifact() {
    let historical = historical_reference_quote();
    assert_runtime_rejects_without_artifact(
        &[historical],
        v2_request(),
        "missing-destination",
        "cash v2 destination open quote is missing or not strictly after activation",
    );
}

#[test]
fn strict_v2_rejects_late_only_quote_as_reference_without_artifact() {
    let late = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    assert_runtime_rejects_without_artifact(
        &[late],
        v2_request(),
        "late-reference",
        "cash v2 request has no historical open quote available by submit cutoff",
    );
}

#[test]
fn strict_v2_rejects_quote_source_identity_mismatch_without_artifact() {
    let historical = historical_reference_quote();
    let destination = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    let mut request = v2_request();
    request
        .simulation
        .cash_quantity_capability
        .as_mut()
        .expect("v2 cash capability")["raw_price_source"]["source_identity"] =
        json!("provider:synthetic:OTHER:open-quote");
    request.request_hash = request.computed_hash().expect("request hash");
    request
        .validate()
        .expect("request remains structurally valid");
    assert_runtime_rejects_without_artifact(
        &[historical, destination],
        request,
        "wrong-source",
        "cash v2 open quote raw price, timing, or source identity failed closed",
    );
}

#[test]
fn strict_v2_rejects_quote_not_strictly_after_activation_without_artifact() {
    let historical = historical_reference_quote();
    let mut destination = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    destination.external_execution_sequence = 2;
    assert_runtime_rejects_without_artifact(
        &[historical, destination],
        v2_request(),
        "quote-at-activation-key",
        "cash v2 destination open quote is missing or not strictly after activation",
    );
}

#[test]
fn strict_v2_nonzero_slippage_and_fees_reconcile_to_decoded_fill_and_cash() {
    let historical = historical_reference_quote();
    let destination = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    let case = seal_case(&[historical, destination.clone()]);
    let sealed = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect("public atomic ingress seals cost-bearing quote case");
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    let output = tempfile::tempdir().expect("runtime artifacts");
    let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: v2_request_with_cost("5", 25, 100),
        market_data_bundle: manifest,
        market_data_bundle_root: sealed.bundle_root,
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some("synthetic-open-quote-v2-costs".to_string()),
    })
    .expect("cost-bearing v2 quote execution");
    let runtime = &result["cash_runtime"];
    assert_eq!(runtime["status"], "filled");
    assert_eq!(runtime["order"]["filled_quantity"], json!(1));
    // 6000 raw atoms * 1.01 slippage = 6060; fee is 5 fixed + round-half-even(6060*25/10000)=20.
    assert_eq!(runtime["order"]["fill_price_atoms"], json!(6060));
    assert_eq!(runtime["order"]["cash_atoms"], json!(3920));

    let artifact_path = PathBuf::from(
        runtime["artifact_path"]
            .as_str()
            .expect("published financial Parquet path"),
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&artifact_path).expect("financial Parquet file"),
    )
    .expect("financial reader builder")
    .build()
    .expect("financial reader");
    let mut fills = Vec::new();
    for batch in reader {
        let batch = batch.expect("financial event batch");
        let kinds = batch
            .column_by_name("event_kind")
            .expect("event kind column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("event kind UTF-8");
        let payloads = batch
            .column_by_name("canonical_payload")
            .expect("canonical payload column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("canonical payload UTF-8");
        for row in 0..batch.num_rows() {
            if kinds.value(row) == "fill" {
                fills.push(
                    serde_json::from_str::<Value>(payloads.value(row))
                        .expect("canonical fill payload"),
                );
            }
        }
    }
    assert_eq!(
        fills.len(),
        1,
        "one cost-bearing Buy fill must be persisted"
    );
    assert_eq!(fills[0]["side"], "Buy");
    assert_eq!(fills[0]["quantity_decimal"], "1");
    assert_eq!(fills[0]["price_decimal"], "6060");
    assert_eq!(fills[0]["fee_decimal"], "20");
}

#[test]
fn strict_cash_summary_matches_full_account_and_digest_without_detail() {
    use lo2cin4bt_core::engine_runtime::{
        execute_engine_request_v3_retained_with_callbacks, ResultMaterializationV1,
    };
    let case = seal_case(&[
        historical_reference_quote(),
        open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z"),
    ]);
    let sealed = seal_market_data_bundle_v3_atomic_ingress(case.input).unwrap();
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json")).unwrap(),
    )
    .unwrap();
    let request = v2_request_with_cost("5", 25, 100);
    let output = tempfile::tempdir().unwrap();
    let input = |root: &std::path::Path| EngineRequestExecutionV3Input {
        engine_request: request.clone(),
        market_data_bundle: manifest.clone(),
        market_data_bundle_root: sealed.bundle_root.clone(),
        artifact_output_dir: Some(root.to_string_lossy().into_owned()),
        artifact_run_id: Some("same_cash_identity".into()),
    };
    let full_root = output.path().join("full");
    let summary_root = output.path().join("summary");
    std::fs::create_dir(&full_root).unwrap();
    std::fs::create_dir(&summary_root).unwrap();
    let source_events = std::cell::RefCell::new(Vec::new());
    let full = execute_engine_request_v3_retained_with_callbacks(
        input(&full_root),
        ResultMaterializationV1::Full,
        &|| false,
        &|event| source_events.borrow_mut().push(event),
    ).unwrap();
    assert!(source_events.borrow().iter().any(|event|
        event["phase"] == "source_replay" && event["rows_processed"].as_u64().unwrap_or(0) > 0
    ), "single cash execution must forward actual validated source rows");
    let summary = execute_engine_request_v3_retained_with_callbacks(
        input(&summary_root),
        ResultMaterializationV1::SummaryOnly,
        &|| false,
        &|_| {},
    )
    .unwrap();
    let summary = &summary["cash_summary_result"];
    assert_eq!(
        summary["financial_event_count"],
        full["cash_runtime"]["financial_event_count"]
    );
    assert_eq!(
        summary["financial_digest"],
        full["cash_runtime"]["financial_digest"]
    );
    assert_eq!(
        summary["terminal"]["cash_atoms"],
        full["cash_runtime"]["order"]["cash_atoms"]
            .as_i64()
            .unwrap()
            .to_string()
    );
    assert_eq!(
        summary["terminal"]["position_quantity_atoms"],
        full["cash_runtime"]["order"]["filled_quantity"]
            .as_i64()
            .unwrap()
            .to_string()
    );
    assert_eq!(summary["request_hash"], request.request_hash);
    assert_eq!(summary["detail_available"], false);
    let run_root = summary_root.join("cash-runtime-v230/same_cash_identity");
    assert!(!run_root.join("cash_financial_events.sqlite3").exists());
    assert!(!run_root
        .join("published/cash_financial_events.v1.parquet")
        .exists());
    assert!(run_root
        .join("published/cash_financial_events.v1.manifest.json")
        .exists());

    let cancel_root = output.path().join("cancel-during-source");
    std::fs::create_dir(&cancel_root).unwrap();
    let cancel = std::cell::Cell::new(false);
    let error = execute_engine_request_v3_retained_with_callbacks(
        input(&cancel_root),
        ResultMaterializationV1::Full,
        &|| cancel.get(),
        &|event| {
            if event["phase"] == "source_replay" {
                cancel.set(true);
            }
        },
    ).unwrap_err();
    assert!(matches!(error, lo2cin4bt_core::engine_runtime::EngineRuntimeError::Canceled));
    assert_eq!(std::fs::read_dir(&cancel_root).unwrap().count(), 0,
        "cancellation during verified source replay must precede financial artifacts");
}

#[test]
fn cash_summary_zero_event_early_returns_keep_account_without_full_artifacts() {
    use lo2cin4bt_core::engine_runtime::{
        execute_engine_request_v3_retained_with_callbacks, ResultMaterializationV1,
    };
    let case = seal_case(&[
        historical_reference_quote(),
        open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z"),
    ]);
    let sealed = seal_market_data_bundle_v3_atomic_ingress(case.input).unwrap();
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json")).unwrap(),
    )
    .unwrap();
    let output = tempfile::tempdir().unwrap();
    for reason in ["no_entry_signal", "quantity_tick_floor"] {
        let mut request = v2_request_with_cost("0", 0, 0);
        if reason == "no_entry_signal" {
            request
                .strategy
                .decision_plan
                .signals
                .as_object_mut().unwrap()
                .insert("target_weight".into(), json!(0));
        } else {
            request.simulation.account.starting_balance = 0.01;
            request.simulation.account.starting_balance_atoms = Some("1".into());
        }
        request.request_hash = request.computed_hash().unwrap();
        request.validate().unwrap();
        let full_root = output.path().join(format!("full_{reason}"));
        let summary_root = output.path().join(format!("summary_{reason}"));
        std::fs::create_dir(&full_root).unwrap();
        std::fs::create_dir(&summary_root).unwrap();
        let input = |root: &std::path::Path| EngineRequestExecutionV3Input {
            engine_request: request.clone(),
            market_data_bundle: manifest.clone(),
            market_data_bundle_root: sealed.bundle_root.clone(),
            artifact_output_dir: Some(root.to_string_lossy().into_owned()),
            artifact_run_id: Some(reason.into()),
        };
        let full = execute_engine_request_v3(input(&full_root)).unwrap();
        let retained = execute_engine_request_v3_retained_with_callbacks(
            input(&summary_root),
            ResultMaterializationV1::SummaryOnly,
            &|| false,
            &|_| {},
        )
        .unwrap();
        let summary = &retained["cash_summary_result"];
        assert_eq!(summary["reason"], reason);
        assert_eq!(
            summary["financial_event_count"],
            full["cash_runtime"]["financial_event_count"]
        );
        if reason == "quantity_tick_floor" {
            assert_eq!(
                summary["financial_digest"],
                full["cash_runtime"]["financial_digest"]
            );
        }
        if full.get("cash_valuation_result").is_some() {
            assert_eq!(
                summary["observed_mark_count"].to_string().trim_matches('"'),
                full["cash_valuation_result"]["observed_mark_count"]
                    .as_str()
                    .unwrap()
            );
            assert_eq!(
                summary["final_nav_atoms"],
                full["cash_valuation_result"]["final_nav_atoms"]
            );
        }
        assert_eq!(
            summary["terminal"]["cash_atoms"],
            full["cash_ledger_result"]["cash_atoms"]
        );
        assert_eq!(summary["terminal"]["position_quantity_atoms"], "0");
        assert_eq!(summary["detail_available"], false);
        assert_eq!(
            summary["financial_digest"],
            summary["financial_artifact"]["manifest"]["financial_digest"]
        );
        assert_eq!(summary["request_hash"], request.request_hash);
        let root = summary_root.join("cash-runtime-v230").join(reason);
        assert!(!root.join("cash_financial_events.sqlite3").exists());
        assert!(!root
            .join("published/cash_financial_events.v1.parquet")
            .exists());
        assert!(root
            .join("published/cash_financial_events.v1.manifest.json")
            .is_file());
    }
}
