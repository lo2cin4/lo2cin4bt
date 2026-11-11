include!("v230_cash_v3_bar_open_proxy_causality.rs");

fn scheduled_request() -> EngineRequestV2 {
    let mut raw = serde_json::to_value(v3_request()).unwrap();
    raw["simulation"]["cash_quantity_capability"]["schema_version"] = json!("cash_quantity_execution.v4");
    raw["simulation"]["cash_quantity_capability"]["execution_timing"]["mode"] = json!("scheduled_bar_proxy");
    raw["strategy"]["decision_plan"]["signals"] = json!({
        "entry":{"op":"calendar.nth_weekday_of_month","ordinal":2,"weekday":"monday","months":[3]},
        "exit":{"op":"session.same_session_close"},"side":"long","target_weight":1
    });
    raw["strategy"]["decision_plan"]["required_operations"] = json!(["calendar.nth_weekday_of_month","session.same_session_close"]);
    raw["simulation"]["fill_model"]["actions"] = json!([
        {"signal":"entry","offset_bars":0,"price":"open","action":"enter"},
        {"signal":"entry","offset_bars":0,"price":"close","action":"exit"}
    ]);
    let mut request: EngineRequestV2 = serde_json::from_value(raw).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

fn fixed_portfolio_observer_request() -> EngineRequestV2 {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES_V3).unwrap();
    let template = &fixture["requests"][1];
    let mut raw = serde_json::to_value(scheduled_request()).unwrap();
    raw["strategy"] = template["strategy"].clone();
    raw["request_id"] = raw["strategy"]["strategy_id"].clone();
    raw["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    raw["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    raw["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    raw["strategy"]["profile_contract"]["weight_keys"] = json!(["SNDK"]);
    raw["strategy"]["decision_plan"]["allocation"]["weights"] = json!({"SNDK": 1.0});
    raw["strategy"]["decision_plan"]["rebalance"]["trigger"]["op"] = json!("calendar.every_session");
    raw["strategy"]["decision_plan"]["required_operations"] = json!(["calendar.every_session"]);
    raw["data_requirements"]["benchmark"] = json!({});
    raw["simulation"]["fill_model"] = template["simulation"]["fill_model"].clone();
    raw["simulation"]["risk"]["max_positions"] = json!(1);
    raw["simulation"]["cash_quantity_capability"]["execution_timing"] = json!({
        "mode":"scheduled_bar_proxy", "reference_policy":"previous_completed_close",
        "rebalance_ordering":"sell_then_canonical_buy"
    });
    raw["simulation"]["cash_quantity_capability"]["raw_price_source"]["execution_price_field"] = json!("close");
    let mut request: EngineRequestV2 = serde_json::from_value(raw).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request
}

#[test]
fn portfolio_replay_observer_reports_real_work_and_preserves_results() {
    let fixture = seal_scheduled_fixture_with_role(BASE_DESTINATION, false, true, None, None);
    let request = fixed_portfolio_observer_request();
    let events = std::cell::RefCell::new(Vec::new());
    let run = |output: &TempDir, id: &str, progress: &dyn Fn(Value)| {
        lo2cin4bt_core::engine_runtime::execute_engine_request_v3_with_callbacks(
            EngineRequestExecutionV3Input { engine_request: request.clone(),
                market_data_bundle: fixture.bundle.clone(), market_data_bundle_root: fixture.root.clone(),
                artifact_output_dir: Some(output.path().to_string_lossy().into_owned()), artifact_run_id: Some(id.into()) },
            &|| false, progress)
    };
    let original = run(&TempDir::new().unwrap(), "portfolio-plain", &|_| {}).unwrap();
    let observed = run(&TempDir::new().unwrap(), "portfolio-observed", &|event| events.borrow_mut().push(event)).unwrap();
    assert_eq!(original["cash_valuation_result"]["final_nav_atoms"], observed["cash_valuation_result"]["final_nav_atoms"]);
    assert_eq!(original["cash_ledger_result"]["cash_atoms"], observed["cash_ledger_result"]["cash_atoms"]);
    let events = events.borrow();
    assert!(events.iter().any(|e| e["phase"] == "source_replay" && e["operation_phase"] == "portfolio_symbol_replay:SNDK" && e["rows_processed"].as_u64().is_some_and(|n| n > 0)));
    for operation in ["prepare_runtime_streams", "symbol_replay:SNDK", "target_intents_prepare"] {
        assert!(events.iter().any(|e| e["operation"] == operation && e["state"] == "started"));
        assert!(events.iter().any(|e| e["operation"] == operation && e["state"] == "completed"));
    }
}

#[test]
fn portfolio_replay_observer_cancels_at_real_batch_boundary() {
    let fixture = seal_scheduled_fixture_with_role(BASE_DESTINATION, false, true, None, None);
    let output = TempDir::new().unwrap();
    let canceled = std::cell::Cell::new(false);
    let result = lo2cin4bt_core::engine_runtime::execute_engine_request_v3_with_callbacks(
        EngineRequestExecutionV3Input { engine_request: fixed_portfolio_observer_request(),
            market_data_bundle: fixture.bundle, market_data_bundle_root: fixture.root,
            artifact_output_dir: Some(output.path().to_string_lossy().into_owned()), artifact_run_id: Some("portfolio-cancel".into()) },
        &|| canceled.get(), &|event| {
            if event["phase"] == "source_replay" && event["operation_phase"] == "portfolio_symbol_replay:SNDK" { canceled.set(true); }
        });
    assert!(matches!(result, Err(lo2cin4bt_core::EngineRuntimeError::Canceled)), "{result:?}");
}

#[test]
fn scheduled_calendar_enters_and_closes_original_session_on_real_matcher() {
    let output = TempDir::new().unwrap();
    let result = execute_v3(scheduled_request(), seal_scheduled_fixture_with_role(BASE_DESTINATION, false, true, None, None), &output, "scheduled").unwrap();
    assert_eq!(result["cash_runtime"]["execution_timing"]["mode"], "scheduled_bar_proxy");
    assert_eq!(result["cash_ledger_result"]["status"], "filled");
    assert_eq!(result["cash_ledger_result"]["position_quantity_atoms"], "0");
    assert_eq!(result["cash_valuation_result"]["final_nav_atoms"], result["cash_ledger_result"]["cash_atoms"]);
    assert_eq!(result["cash_ledger_result"]["artifacts"]["fill_lineage"]["row_count"], 2);
}

#[test]
fn scheduled_bootstrap_has_no_fill_but_later_session_trades() {
    let output = TempDir::new().unwrap();
    let mut raw = serde_json::to_value(scheduled_request()).unwrap();
    raw["strategy"]["decision_plan"]["signals"]["entry"]["ordinal"] = json!(1);
    raw["strategy"]["decision_plan"]["signals"]["entry"]["weekday"] = json!("friday");
    raw["strategy"]["decision_plan"]["signals"]["entry"]["months"] = json!([3, 7]);
    raw["data_requirements"]["start_date"] = json!("2024-03-01");
    raw["workflow"]["window"]["history_start"] = json!("2024-03-01");
    raw["workflow"]["window"]["start"] = json!("2024-03-01");
    let mut request: EngineRequestV2 = serde_json::from_value(raw).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    let fixture = seal_scheduled_bootstrap_fixture();
    let events = std::cell::RefCell::new(Vec::new());
    let result = lo2cin4bt_core::engine_runtime::execute_engine_request_v3_with_callbacks(
        EngineRequestExecutionV3Input {
            engine_request: request, market_data_bundle: fixture.bundle,
            market_data_bundle_root: fixture.root,
            artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
            artifact_run_id: Some("bootstrap".into()),
        }, &|| false, &|event| events.borrow_mut().push(event),
    ).unwrap();
    assert_eq!(result["cash_ledger_result"]["status"], "filled");
    assert_eq!(result["cash_ledger_result"]["artifacts"]["fill_lineage"]["row_count"], 2);
    assert_eq!(result["cash_valuation_result"]["observed_mark_count"], "4");
    let series_path = result["cash_valuation_result"]["artifacts"]["valuation_series"]["path"].as_str().unwrap();
    let series = ParquetRecordBatchReaderBuilder::try_new(File::open(series_path).unwrap()).unwrap().build().unwrap();
    let mut mark_index = 0;
    for batch in series {
        let batch = batch.unwrap();
        let nav = batch.column_by_name("nav_atoms").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        for row in 0..batch.num_rows() {
            if mark_index == 0 {
                assert_eq!(nav.value(row), result["cash_ledger_result"]["starting_cash_atoms"].as_str().unwrap());
            }
            mark_index += 1;
        }
    }
    assert_eq!(mark_index, 4);
    let events = events.borrow();
    for operation in ["request_validation", "sealed_source_replay", "source_field_materialization", "pre_session_proof"] {
        for state in ["started", "completed"] {
            assert!(events.iter().any(|event| event["operation"] == operation && event["state"] == state), "missing {operation}/{state}");
        }
    }
}

#[test]
fn scheduled_validation_window_excludes_outside_sessions() {
    let output = TempDir::new().unwrap();
    let mut raw = serde_json::to_value(scheduled_request()).unwrap();
    raw["strategy"]["decision_plan"]["signals"]["entry"]["ordinal"] = json!(1);
    raw["strategy"]["decision_plan"]["signals"]["entry"]["weekday"] = json!("friday");
    raw["strategy"]["decision_plan"]["signals"]["entry"]["months"] = json!([3, 7]);
    raw["data_requirements"]["start_date"] = json!("2024-03-01");
    raw["workflow"]["workflow_id"] = json!("walk_forward_analysis");
    raw["workflow"]["run_scope"] = json!("validation_test_window");
    raw["workflow"]["window"] = json!({"history_start":"2024-03-01", "start":"2024-07-03", "end":"2024-07-05"});
    let candidate = raw["strategy"]["strategy_id"].as_str().unwrap().replace(":single_backtest:", ":walk_forward_analysis:");
    raw["strategy"]["strategy_id"] = json!(candidate);
    let mut request: EngineRequestV2 = serde_json::from_value(raw).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    let result = execute_v3(request, seal_scheduled_bootstrap_fixture(), &output, "window").unwrap();
    assert_eq!(result["cash_ledger_result"]["artifacts"]["fill_lineage"]["row_count"], 2);
    assert_eq!(result["cash_valuation_result"]["observed_mark_count"], "2");
}

#[test]
fn cash_validation_batch_rejects_mixed_scopes_and_windows() {
    use lo2cin4bt_core::engine_runtime::{execute_engine_request_batch_v3, EngineRequestBatchExecutionV3Input, ResultMaterializationV1};
    let mut raw = serde_json::to_value(scheduled_request()).unwrap();
    raw["workflow"]["workflow_id"] = json!("walk_forward_analysis");
    raw["workflow"]["run_scope"] = json!("validation_train_window");
    let candidate = raw["strategy"]["strategy_id"].as_str().unwrap().replace(":single_backtest:", ":walk_forward_analysis:");
    raw["strategy"]["strategy_id"] = json!(candidate);
    let mut other = raw.clone();
    let base = format!("{}_other", raw["strategy"]["base_strategy_id"].as_str().unwrap());
    other["strategy"]["strategy_id"] = json!(candidate.replacen(raw["strategy"]["base_strategy_id"].as_str().unwrap(), &base, 1));
    other["strategy"]["base_strategy_id"] = json!(base);
    let fixture = seal_scheduled_fixture_with_role(BASE_DESTINATION, false, true, None, None);
    for mismatch in ["scope", "window"] {
        let mut second = other.clone();
        if mismatch == "scope" { second["workflow"]["run_scope"] = json!("validation_test_window"); }
        else { second["workflow"]["window"]["start"] = json!("2024-03-12"); }
        let mut first: EngineRequestV2 = serde_json::from_value(raw.clone()).unwrap();
        let mut second: EngineRequestV2 = serde_json::from_value(second).unwrap();
        first.request_hash = first.computed_hash().unwrap();
        second.request_hash = second.computed_hash().unwrap();
        first.validate().unwrap(); second.validate().unwrap();
        let storage = [(first.strategy.strategy_id.clone(), "first".into()), (second.strategy.strategy_id.clone(), "second".into())].into_iter().collect();
        let result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            engine_requests: vec![first, second], market_data_bundle: fixture.bundle.clone(), market_data_bundle_root: fixture.root.clone(),
            artifact_output_dir: None, artifact_run_id: None, result_materialization: ResultMaterializationV1::Full,
            workload_plan: None, candidate_artifact_run_ids: Some(storage),
        });
        assert!(format!("{result:?}").contains("compatible validation-window"), "{result:?}");
    }
}

#[test]
fn cash_v3_validation_window_maps_scoped_bars_against_full_sealed_source() {
    let mut raw = serde_json::to_value(v3_request()).unwrap();
    raw["data_requirements"]["benchmark"] = json!({});
    raw["workflow"]["workflow_id"] = json!("walk_forward_analysis");
    raw["workflow"]["run_scope"] = json!("validation_train_window");
    raw["workflow"]["window"]["end"] = json!("2024-07-03");
    let candidate = raw["strategy"]["strategy_id"].as_str().unwrap().replace(":single_backtest:", ":walk_forward_analysis:");
    raw["strategy"]["strategy_id"] = json!(candidate);
    let mut request: EngineRequestV2 = serde_json::from_value(raw).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request.validate().unwrap();
    let output = TempDir::new().unwrap();
    let result = execute_v3(request, seal_v3_fixture(BASE_DESTINATION, false), &output, "v3-window").unwrap();
    assert_eq!(result["cash_ledger_result"]["status"], "filled");
    assert_eq!(result["cash_valuation_result"]["observed_mark_count"], "2");
}

#[test]
fn scheduled_rejects_positive_self_capacity_even_at_first_bar() {
    let error = match seal_scheduled_fixture_inner(BASE_DESTINATION, false, true, None, None, true, true) {
        Ok(_) => panic!("positive self-capacity must not seal"),
        Err(error) => error,
    };
    assert!(error.contains("self-capacity row is invalid"), "{error}");
}

fn seal_scheduled_fixture_with_role(
    destination: DestinationBar,
    equal_cutoff: bool,
    dual_price: bool,
    final_close_override: Option<f64>,
    prior_capacity_override: Option<f64>,
) -> SealedV3Fixture {
    seal_scheduled_fixture_inner(destination, equal_cutoff, dual_price, final_close_override, prior_capacity_override, false, false).expect("valid scheduled fixture")
}

fn seal_scheduled_bootstrap_fixture() -> SealedV3Fixture {
    seal_scheduled_fixture_inner(BASE_DESTINATION, false, true, None, None, true, false).expect("valid bootstrap fixture")
}

fn seal_scheduled_fixture_inner(
    destination: DestinationBar, equal_cutoff: bool, dual_price: bool,
    final_close_override: Option<f64>, prior_capacity_override: Option<f64>, bootstrap: bool, corrupt_bootstrap: bool,
) -> Result<SealedV3Fixture, String> {
    let mut case = seal_case(&[]);
    mutate_v3_bar_tables(
        &mut case,
        destination,
        equal_cutoff,
        final_close_override,
        prior_capacity_override,
    );
    let execution_path = PathBuf::from(&case.input.request.execution_artifact.artifact_root)
        .join(&case.input.request.execution_artifact.artifact_relative_path);
    rewrite_parquet(&execution_path, |batch| {
        let mut columns = batch.columns().to_vec();
        let available = batch.schema().index_of("available_timestamp").unwrap();
        let event = batch.schema().index_of("event_timestamp").unwrap();
        columns[available] = Arc::clone(&columns[event]);
        if bootstrap {
            for name in ["event_timestamp", "available_timestamp"] {
                let i = batch.schema().index_of(name).unwrap();
                let values = columns[i].as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
                let mut shifted = values.values().to_vec();
                shifted[0] -= 7 * 24 * 60 * 60 * 1_000_000_000_i64;
                columns[i] = Arc::new(TimestampNanosecondArray::from(shifted).with_timezone("UTC")) as ArrayRef;
            }
            let i = batch.schema().index_of("session_label").unwrap();
            let labels = columns[i].as_any().downcast_ref::<StringArray>().unwrap();
            let mut values = labels.iter().map(|x| x.unwrap().to_owned()).collect::<Vec<_>>();
            values[0] = "2024-03-01".into();
            columns[i] = Arc::new(StringArray::from(values)) as ArrayRef;
        }
        columns
    });
    let mut descriptor = serde_json::to_value(&case.input.request.execution_artifact).unwrap();
    update_artifact_hash(&mut descriptor, &execution_path);
    if bootstrap {
        descriptor["session_windows"][0] = json!({"session_label":"2024-03-01",
            "open_timestamp":"2024-03-01T14:30:00Z", "close_timestamp":"2024-03-01T21:00:00Z"});
    }
    case.input.request.execution_artifact = serde_json::from_value(descriptor).unwrap();
    let execution_descriptor = &case.input.request.execution_artifact;
    let execution_path = PathBuf::from(&execution_descriptor.artifact_root)
        .join(&execution_descriptor.artifact_relative_path);
    let cash_descriptor = case
        .input
        .request
        .cash_evidence_artifact
        .as_mut()
        .expect("cash evidence descriptor");
    let cash_path =
        PathBuf::from(&cash_descriptor.artifact_root).join(&cash_descriptor.artifact_relative_path);
    if dual_price {
        rewrite_cash_evidence_as_v2(&cash_path, &execution_path);
        rewrite_parquet(&cash_path, |batch| {
            let mut columns = batch.columns().to_vec();
            let available = batch.schema().index_of("available_timestamp").unwrap();
            let event = batch.schema().index_of("event_timestamp").unwrap();
            columns[available] = Arc::clone(&columns[event]);
            if bootstrap {
                for name in ["event_timestamp", "available_timestamp", "capacity_completed_at"] {
                    let i = batch.schema().index_of(name).unwrap();
                    let values = columns[i].as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
                    let mut shifted = values.values().to_vec();
                    for value in &mut shifted {
                        if *value == ns("2024-03-08T21:00:00Z") {
                            *value = ns("2024-03-01T21:00:00Z");
                        }
                    }
                    columns[i] = Arc::new(TimestampNanosecondArray::from(shifted).with_timezone("UTC")) as ArrayRef;
                }
                let i = batch.schema().index_of("session_label").unwrap();
                let labels = columns[i].as_any().downcast_ref::<StringArray>().unwrap();
                let mut values = labels.iter().map(|x| x.unwrap().to_owned()).collect::<Vec<_>>();
                values[0] = "2024-03-01".into();
                columns[i] = Arc::new(StringArray::from(values)) as ArrayRef;
                if corrupt_bootstrap {
                    let i = batch.schema().index_of("capacity_atoms").unwrap();
                    let amounts = columns[i].as_any().downcast_ref::<StringArray>().unwrap();
                    let mut values = amounts.iter().map(|x| x.unwrap().to_owned()).collect::<Vec<_>>();
                    values[0] = "1".into();
                    columns[i] = Arc::new(StringArray::from(values)) as ArrayRef;
                }
            }
            columns
        });
        let mut descriptor =
            serde_json::to_value(&*cash_descriptor).expect("cash evidence descriptor JSON");
        update_artifact_hash(&mut descriptor, &cash_path);
        descriptor["evidence_schema_version"] = json!("cash_execution_evidence.v2");
        if bootstrap { descriptor["session_windows"][0]["session_label"] = json!("2024-03-01"); }
        *cash_descriptor = serde_json::from_value(descriptor).expect("v2 cash evidence descriptor");
    }
    if bootstrap {
        let reference = &case.input.request.reference_artifacts[0];
        let reference_path = PathBuf::from(&reference.artifact_root).join(&reference.artifact_relative_path);
        rewrite_parquet(&reference_path, |batch| {
            let mut columns = batch.columns().to_vec();
            for name in ["event_timestamp", "available_timestamp"] {
                let i = batch.schema().index_of(name).unwrap();
                let timestamps = columns[i].as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
                let mut values = timestamps.values().to_vec();
                values[0] -= 7 * 24 * 60 * 60 * 1_000_000_000_i64;
                columns[i] = Arc::new(TimestampNanosecondArray::from(values).with_timezone("UTC")) as ArrayRef;
            }
            let i = batch.schema().index_of("source_session_label").unwrap();
            let labels = columns[i].as_any().downcast_ref::<StringArray>().unwrap();
            let mut values = labels.iter().map(|x| x.unwrap().to_owned()).collect::<Vec<_>>();
            values[0] = "2024-03-01".into();
            columns[i] = Arc::new(StringArray::from(values)) as ArrayRef;
            columns
        });
        let mut descriptor = serde_json::to_value(reference).unwrap();
        update_artifact_hash(&mut descriptor, &reference_path);
        descriptor["session_windows"][0] = json!({"session_label":"2024-03-01",
            "open_timestamp":"2024-03-01T00:00:00Z", "close_timestamp":"2024-03-01T06:30:00Z"});
        case.input.request.reference_artifacts[0] = serde_json::from_value(descriptor).unwrap();
    }
    case.input.request.cash_open_quote_artifact = None;
    case.input.request.aggregate_metadata.reserved_rows = 9;
    case.input.request.aggregate_metadata.reserved_encoded_bytes = 12_288;
    let mut draft =
        serde_json::to_value(&case.input.draft_manifest).expect("draft bundle manifest json");
    draft["execution_stream"]["price_basis"] = json!("raw");
    if dual_price {
        draft["tables"]["cash_execution_evidence"]["role"] = json!("cash_execution_evidence_v2");
        v2_ordered_fields(&mut draft["tables"]["cash_execution_evidence"]["ordered_fields"]);
    }
    draft["tables"]
        .as_object_mut()
        .expect("manifest tables object")
        .remove("cash_open_quote_evidence");
    draft["lineage"]["source_units"]
        .as_object_mut()
        .expect("lineage source units object")
        .remove("cash_open_quote_evidence");
    case.input.draft_manifest =
        serde_json::from_value(draft).expect("raw synthetic execution bars");
    let SealCase {
        _allocator,
        _output,
        input,
    } = case;
    let sealed = seal_market_data_bundle_v3_atomic_ingress(input).map_err(|error| error.to_string())?;
    let bundle = serde_json::from_slice::<MarketDataBundleV3>(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed synthetic OHLC bundle");
    Ok(SealedV3Fixture {
        _allocator,
        _output,
        bundle,
        root: sealed.bundle_root,
    })
}

#[test]
fn scheduled_calendar_rejects_close_price_published_after_close() {
    let output = TempDir::new().unwrap();
    let error = execute_v3(scheduled_request(), seal_v3_fixture(BASE_DESTINATION, false), &output, "late-close").unwrap_err();
    assert!(error.to_string().contains("close price is unavailable"));
}

#[test]
fn scheduled_calendar_costs_and_deep_full_output() {
    let output = TempDir::new().unwrap();
    let deep = output.path().join("nested-".repeat(14)).join("nested-".repeat(14)).join("nested-".repeat(14));
    std::fs::create_dir_all(&deep).unwrap();
    let mut raw = serde_json::to_value(scheduled_request()).unwrap();
    raw["simulation"]["cash_quantity_capability"]["fee_model"]["notional_bps"] = json!(10);
    raw["simulation"]["cash_quantity_capability"]["slippage_model"]["bps"] = json!(5);
    let mut request: EngineRequestV2 = serde_json::from_value(raw).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    let fixture = seal_scheduled_fixture_with_role(BASE_DESTINATION, false, true, None, None);
    let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request, market_data_bundle: fixture.bundle, market_data_bundle_root: fixture.root,
        artifact_output_dir: Some(deep.to_string_lossy().into_owned()), artifact_run_id: Some("scheduled-costs-deep".into()) });
    assert!(result.is_ok(), "{result:?}");
}
