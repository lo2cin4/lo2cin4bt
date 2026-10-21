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

fn seal_scheduled_fixture_with_role(
    destination: DestinationBar,
    equal_cutoff: bool,
    dual_price: bool,
    final_close_override: Option<f64>,
    prior_capacity_override: Option<f64>,
) -> SealedV3Fixture {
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
        columns
    });
    let mut descriptor = serde_json::to_value(&case.input.request.execution_artifact).unwrap();
    update_artifact_hash(&mut descriptor, &execution_path);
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
            columns
        });
        let mut descriptor =
            serde_json::to_value(&*cash_descriptor).expect("cash evidence descriptor JSON");
        update_artifact_hash(&mut descriptor, &cash_path);
        descriptor["evidence_schema_version"] = json!("cash_execution_evidence.v2");
        *cash_descriptor = serde_json::from_value(descriptor).expect("v2 cash evidence descriptor");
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
    let sealed = seal_market_data_bundle_v3_atomic_ingress(input)
        .expect("atomic ingress seals OHLC plus exact close/open sidecar rows");
    let bundle = serde_json::from_slice::<MarketDataBundleV3>(
        &std::fs::read(PathBuf::from(&sealed.bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed synthetic OHLC bundle");
    SealedV3Fixture {
        _allocator,
        _output,
        bundle,
        root: sealed.bundle_root,
    }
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
