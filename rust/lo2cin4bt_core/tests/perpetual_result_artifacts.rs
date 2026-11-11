use lo2cin4bt_core::perpetual_result_artifacts::{produce, validate};
use lo2cin4bt_core::{EngineRequestV2, MarketDataBundleV3};
use serde_json::Value;
use std::path::PathBuf;

fn package4_request(raw: &Value, workflow: &str, scope: &str, index: usize) -> EngineRequestV2 {
    let mut value = raw.clone();
    let base = format!(
        "{}_scope_{index}",
        value["strategy"]["base_strategy_id"].as_str().unwrap()
    );
    let identity = format!("{base}:{workflow}:fixed");
    value["strategy"]["base_strategy_id"] = Value::from(base);
    value["request_id"] = Value::from(identity.clone());
    value["strategy"]["strategy_id"] = Value::from(identity.clone());
    for key in ["execution_id", "candidate_id", "strategy_id"] {
        value["simulation"]["perpetual_execution_spec"]["account"]["identity"][key] =
            Value::from(identity.clone());
    }
    value["workflow"]["workflow_id"] = Value::from(workflow);
    value["workflow"]["run_scope"] = Value::from(scope);
    let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
    request.request_hash = request.computed_hash().unwrap();
    request.validate().unwrap();
    request
}

#[test]
#[ignore = "requires existing real sealed daily fixture and fresh evidence root"]
fn package4_short_fold_uses_only_bound_account_period() {
    use arrow_array::{Array, StringArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let raw: Vec<Value> = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PACKAGE4_REQUESTS").unwrap()).unwrap(),
    )
    .unwrap();
    let path = PathBuf::from(std::env::var("LO2CIN4BT_PACKAGE4_MANIFEST").unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_PACKAGE4_OUTPUT").unwrap());
    assert!(!root.exists());
    std::fs::create_dir_all(&root).unwrap();
    let start = chrono::DateTime::parse_from_rfc3339("2025-04-01T00:00:00Z")
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let end = chrono::DateTime::parse_from_rfc3339("2025-04-11T00:00:00Z")
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    for mode in ["cold_start", "prehistory"] {
        let mut value = raw[0].clone();
        value["workflow"]["window"]["start"] = Value::from("2025-04-01");
        value["workflow"]["window"]["end"] = Value::from("2025-04-10");
        value["data_requirements"]["evaluation_policy"]["start_mode"] = Value::from(mode);
        value["data_requirements"]["provider_config"]["evaluation_policy"]["start_mode"] =
            Value::from(mode);
        let request =
            package4_request(&value, "walk_forward_analysis", "validation_test_window", 0);
        let output = root.join(mode);
        let result = produce(
            &request,
            &manifest,
            path.parent().unwrap().to_str().unwrap(),
            &output,
            mode,
        )
        .unwrap();
        validate(
            &request,
            &manifest,
            path.parent().unwrap().to_str().unwrap(),
            &output,
            mode,
            &result,
        )
        .unwrap();
        assert_eq!(
            result["artifacts"]["execution_equity_curve"]["row_count"],
            11
        );
        let file = std::fs::File::open(output.join("perpetual_account_history.parquet")).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let mut terminal_mark = false;
        for batch in reader {
            let batch = batch.unwrap();
            let kinds = batch
                .column_by_name("event_kind")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let times = batch
                .column_by_name("event_time_ns")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for index in 0..times.len() {
                let time: i64 = times.value(index).parse().unwrap();
                assert!(start <= time && time <= end);
                if kinds.value(index) == "funding" {
                    assert!(time < end);
                }
                terminal_mark |= kinds.value(index) == "mark" && time == end;
            }
        }
        assert!(terminal_mark, "terminal mark belongs to this fold");
    }
    let mut value = raw[0].clone();
    value["workflow"]["window"]["start"] = Value::from("2026-01-01");
    value["workflow"]["window"]["end"] = Value::from("2026-01-10");
    let request = package4_request(&value, "walk_forward_analysis", "validation_test_window", 0);
    let output = root.join("outside_source");
    assert!(produce(
        &request,
        &manifest,
        path.parent().unwrap().to_str().unwrap(),
        &output,
        "outside"
    )
    .is_err());
    assert!(!output.exists());
}

#[test]
#[ignore = "requires existing real sealed daily fixture and fresh evidence root"]
fn package4_full_validation_scopes_preserve_native_guards() {
    use lo2cin4bt_core::engine_runtime::{
        execute_engine_request_batch_v3, EngineRequestBatchExecutionV3Input,
        ResultMaterializationV1,
    };
    let raw: Vec<Value> = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PACKAGE4_REQUESTS").unwrap()).unwrap(),
    )
    .unwrap();
    let manifest_path = PathBuf::from(std::env::var("LO2CIN4BT_PACKAGE4_MANIFEST").unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let output = PathBuf::from(std::env::var("LO2CIN4BT_PACKAGE4_OUTPUT").unwrap());
    assert!(!output.exists());
    std::fs::create_dir_all(&output).unwrap();
    let request = |workflow: &str, scope: &str, index: usize| {
        package4_request(&raw[0], workflow, scope, index)
    };
    let input =
        |requests, root: &std::path::Path, materialization| EngineRequestBatchExecutionV3Input {
            engine_requests: requests,
            market_data_bundle: manifest.clone(),
            market_data_bundle_root: manifest_path
                .parent()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            artifact_output_dir: Some(root.to_string_lossy().into_owned()),
            artifact_run_id: Some("scope_test".into()),
            candidate_artifact_run_ids: None,
            result_materialization: materialization,
            workload_plan: None,
        };
    for workflow in ["walk_forward_analysis", "rolling_validation"] {
        for scope in ["validation_train_window", "validation_test_window"] {
            let root = output.join(format!("{workflow}_{scope}"));
            std::fs::create_dir(&root).unwrap();
            let result = execute_engine_request_batch_v3(input(
                vec![request(workflow, scope, 0)],
                &root,
                ResultMaterializationV1::Full,
            ))
            .unwrap();
            assert_eq!(result["accounting_backend"], "rust_perpetual_account");
            assert_eq!(result["candidate_count"], 1);
            assert_eq!(result["results"][0]["result_validation"]["status"], "valid");
            assert_eq!(
                result["results"][0]["result_validation"]["checks"]
                    .as_array()
                    .unwrap()
                    .len(),
                6
            );
        }
    }
    let rejected = output.join("rejected");
    std::fs::create_dir(&rejected).unwrap();
    for invalid in [
        request("single_backtest", "validation_train_window", 0),
        request("walk_forward_analysis", "single", 0),
    ] {
        let path = rejected.join("invalid_pair");
        assert!(produce(
            &invalid,
            &manifest,
            manifest_path.parent().unwrap().to_str().unwrap(),
            &path,
            "invalid_pair",
        )
        .is_err());
        assert!(!path.exists());
    }
    let base = request("walk_forward_analysis", "validation_train_window", 0);
    let mut different_window = request("walk_forward_analysis", "validation_train_window", 1);
    different_window.workflow.window.as_mut().unwrap().end = "2025-04-09".into();
    different_window.request_hash = different_window.computed_hash().unwrap();
    for requests in [
        vec![request("single_backtest", "validation_train_window", 0)],
        vec![request("walk_forward_analysis", "single", 0)],
        vec![
            base.clone(),
            request("walk_forward_analysis", "validation_test_window", 1),
        ],
        vec![
            base.clone(),
            request("rolling_validation", "validation_train_window", 1),
        ],
        vec![base.clone(), different_window],
        vec![base.clone(), base.clone()],
    ] {
        assert!(execute_engine_request_batch_v3(input(
            requests,
            &rejected,
            ResultMaterializationV1::Full
        ),)
        .is_err());
        assert_eq!(std::fs::read_dir(&rejected).unwrap().count(), 0);
    }
    let summary = execute_engine_request_batch_v3(input(
        vec![base],
        &rejected,
        ResultMaterializationV1::SummaryOnly,
    ))
    .unwrap();
    assert_eq!(
        summary["results"][0]["perpetual_backtest_result"]["detail_available"],
        false
    );
}

#[test]
#[ignore = "requires existing real sealed daily fixture and fresh evidence root"]
fn summary_retention_preserves_full_financial_execution_without_detail() {
    use lo2cin4bt_core::engine_runtime::{
        execute_engine_request_batch_v3, execute_engine_request_batch_v3_with_callbacks,
        EngineRequestBatchExecutionV3Input, ResultMaterializationV1,
    };
    let raw: Vec<Value> = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PACKAGE4_REQUESTS").unwrap()).unwrap(),
    )
    .unwrap();
    let path = PathBuf::from(std::env::var("LO2CIN4BT_PACKAGE4_MANIFEST").unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_PACKAGE4_OUTPUT").unwrap());
    assert!(!root.exists());
    std::fs::create_dir_all(&root).unwrap();
    let mut value = raw[0].clone();
    value["workflow"]["window"]["start"] = Value::from("2025-04-12");
    value["workflow"]["window"]["end"] = Value::from("2025-04-20");
    value["data_requirements"]["evaluation_policy"]["start_mode"] = Value::from("prehistory");
    value["data_requirements"]["provider_config"]["evaluation_policy"]["start_mode"] = Value::from("prehistory");
    let request = package4_request(
        &value,
        "walk_forward_analysis",
        "validation_train_window",
        0,
    );
    let input = |output: &std::path::Path, mode| EngineRequestBatchExecutionV3Input {
        engine_requests: vec![request.clone()],
        market_data_bundle: manifest.clone(),
        market_data_bundle_root: path.parent().unwrap().to_string_lossy().into_owned(),
        artifact_output_dir: Some(output.to_string_lossy().into_owned()),
        artifact_run_id: Some("same_identity".into()),
        candidate_artifact_run_ids: None,
        result_materialization: mode,
        workload_plan: None,
    };
    let mut results = Vec::new();
    for (name, mode) in [
        ("full", ResultMaterializationV1::Full),
        ("summary", ResultMaterializationV1::SummaryOnly),
    ] {
        let output = root.join(name);
        std::fs::create_dir(&output).unwrap();
        let envelope = execute_engine_request_batch_v3(input(&output, mode)).unwrap();
        let result = &envelope["results"][0];
        assert_eq!(result["result_validation"]["status"], "valid");
        assert_eq!(
            result["result_validation"]["checks"]
                .as_array()
                .unwrap()
                .len(),
            6
        );
        results.push(result.clone());
    }
    let full = &results[0]["perpetual_backtest_result"];
    let summary = &results[1]["perpetual_backtest_result"];
    assert_eq!(full["summary"]["valuation_boundary_contract"], "source_cut_before_later_open.v1");
    assert_eq!(full["summary"]["wfa_viability"]["scored_session_count"], 9);
    assert!(full["summary"]["wfa_viability"]["active_executed_session_count"].as_u64().unwrap() > 0);
    let full_output = root.join("full/perpetual_batch_same_identity/perpetual_same_identity_candidate_000000");
    let mut tampered = full.clone();
    tampered["summary"]["wfa_viability"]["active_executed_session_count"] = Value::from(999);
    assert!(validate(&request, &manifest, path.parent().unwrap().to_str().unwrap(), &full_output, "same_identity_candidate_000000", &tampered).is_err());
    let mut missing_marker = full.clone();
    missing_marker["summary"].as_object_mut().unwrap().remove("valuation_boundary_contract");
    assert!(validate(&request, &manifest, path.parent().unwrap().to_str().unwrap(), &full_output, "same_identity_candidate_000000", &missing_marker).is_err());
    let legacy_path = PathBuf::from(std::env::var("LO2CIN4BT_LEGACY_RESULT").unwrap());
    let mut legacy: Value = serde_json::from_slice(&std::fs::read(&legacy_path).unwrap()).unwrap();
    assert_eq!(legacy["receipt"], full["receipt"]);
    legacy["summary"].as_object_mut().unwrap().remove("wfa_viability");
    validate(&request, &manifest, path.parent().unwrap().to_str().unwrap(), legacy_path.parent().unwrap(), "same_identity_candidate_000000", &legacy).unwrap();
    {
        use arrow_array::{Array, StringArray, UInt64Array};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let file = std::fs::File::open(full_output.join("perpetual_valuation_series.parquet")).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap().build().unwrap();
        let mut found = false;
        for batch in reader {
            let batch = batch.unwrap();
            let labels = batch.column_by_name("session_label").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
            let quantity = batch.column_by_name("position_quantity_atoms").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
            let cursor = batch.column_by_name("journal_cursor").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
            for index in 0..batch.num_rows() {
                if labels.value(index) == "2025-04-13" {
                    assert_eq!(quantity.value(index), "0");
                    assert_eq!(cursor.value(index), 56);
                    found = true;
                }
            }
        }
        assert!(found);
    }
    for field in [
        "request_hash",
        "candidate_id",
        "execution_spec",
        "receipt",
        "summary",
        "source_content_hash",
    ] {
        assert_eq!(full[field], summary[field], "retention changes {field}");
    }
    assert_eq!(
        results[0]["result_validation"]["table_row_counts"],
        results[1]["result_validation"]["table_row_counts"]
    );
    assert_eq!(summary["detail_available"], false);
    assert_eq!(summary["artifacts"], serde_json::json!({}));
    assert!(summary.get("journal_path").is_none());
    let output =
        root.join("summary/perpetual_batch_same_identity/perpetual_same_identity_candidate_000000");
    let mut files = std::fs::read_dir(&output)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    files.sort();
    assert_eq!(
        files,
        vec![
            "candidate_detail_locator.json",
            "normal_execution_result.json",
            "perpetual_backtest_result.v1.json"
        ]
    );
    let canceled = root.join("canceled");
    std::fs::create_dir(&canceled).unwrap();
    assert!(execute_engine_request_batch_v3_with_callbacks(
        input(&canceled, ResultMaterializationV1::SummaryOnly),
        "canceled",
        &|| true,
        &|_| {}
    )
    .is_err());
    assert_eq!(std::fs::read_dir(&canceled).unwrap().count(), 0);
}

fn preserve(path: &std::path::Path) -> PathBuf {
    let company = PathBuf::from("C:/Company").canonicalize().unwrap();
    let source = path.canonicalize().unwrap();
    let relative = source.strip_prefix(&company).unwrap();
    let destination = company
        .join(".trash")
        .join(chrono::Utc::now().format("%Y%m%d-%H%M%S%3f").to_string())
        .join(relative);
    assert!(!destination.exists());
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    std::fs::rename(source, &destination).unwrap();
    destination
}

#[test]
#[ignore = "requires real sealed source and a fresh caller-owned output"]
fn real_perpetual_result_tables_are_source_verified_and_mutations_are_rejected() {
    let acceptance: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap()).unwrap(),
    )
    .unwrap();
    let manifest_path = PathBuf::from(acceptance["manifest"].as_str().unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let request: EngineRequestV2 = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PERPETUAL_CANONICAL_REQUEST").unwrap()).unwrap(),
    )
    .unwrap();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_PERPETUAL_RESULT_OUTPUT").unwrap());
    assert!(!root.exists());
    let bundle_root = manifest_path.parent().unwrap().to_str().unwrap();
    let result = produce(&request, &manifest, bundle_root, &root, "formal_acceptance").unwrap();
    assert_eq!(result["schema_version"], "perpetual_backtest_result.v1");
    validate(
        &request,
        &manifest,
        bundle_root,
        &root,
        "formal_acceptance",
        &result,
    )
    .unwrap();
    assert!(
        result["artifacts"]["execution_equity_curve"]["row_count"]
            .as_u64()
            .unwrap()
            > 1
    );
    for field in [
        "candidate_id",
        "request_hash",
        "source_content_hash",
        "run_id",
    ] {
        let mut changed = result.clone();
        changed[field] = Value::from("wrong");
        assert!(
            validate(
                &request,
                &manifest,
                bundle_root,
                &root,
                "formal_acceptance",
                &changed
            )
            .is_err(),
            "{field}"
        );
    }
    let mut changed = result.clone();
    changed["summary"]["terminal"]["wallet"] = Value::from("1");
    assert!(validate(
        &request,
        &manifest,
        bundle_root,
        &root,
        "formal_acceptance",
        &changed
    )
    .is_err());
    let mut changed = result.clone();
    changed["artifacts"]["perpetual_account_history"]["row_count"] = Value::from(0);
    assert!(validate(
        &request,
        &manifest,
        bundle_root,
        &root,
        "formal_acceptance",
        &changed
    )
    .is_err());
    // Existing output is never overwritten, even on an otherwise valid retry.
    assert!(produce(&request, &manifest, bundle_root, &root, "formal_acceptance").is_err());
    let table = root.join("perpetual_account_history.parquet");
    let before = preserve(&table);
    // A valid Parquet with a changed financial value and a freshly matching
    // content hash must fail source verification, not just a file hash check.
    use arrow_array::{Array, RecordBatch, StringArray};
    use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
    let batches = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&before).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .map(|batch| batch.unwrap())
        .collect::<Vec<_>>();
    let schema = batches[0].schema();
    let column = schema.index_of("wallet_atoms").unwrap();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&table).unwrap(),
        schema.clone(),
        Some(
            parquet::file::properties::WriterProperties::builder()
                .set_max_row_group_row_count(Some(8192))
                .build(),
        ),
    )
    .unwrap();
    for (index, batch) in batches.into_iter().enumerate() {
        if index == 0 {
            let original = batch
                .column(column)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let values = (0..original.len())
                .map(|row| {
                    if row == 0 {
                        Some("1".to_owned())
                    } else if original.is_null(row) {
                        None
                    } else {
                        Some(original.value(row).to_owned())
                    }
                })
                .collect::<Vec<_>>();
            let mut columns = batch.columns().to_vec();
            columns[column] = std::sync::Arc::new(StringArray::from(values));
            writer
                .write(&RecordBatch::try_new(schema.clone(), columns).unwrap())
                .unwrap();
        } else {
            writer.write(&batch).unwrap();
        }
    }
    writer.close().unwrap();
    use sha2::{Digest, Sha256};
    let mut forged = result.clone();
    forged["artifacts"]["perpetual_account_history"]["sha256"] = Value::from(format!(
        "sha256:{:x}",
        Sha256::digest(std::fs::read(&table).unwrap())
    ));
    let error = validate(
        &request,
        &manifest,
        bundle_root,
        &root,
        "formal_acceptance",
        &forged,
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("result value differs"),
        "{error}"
    );
    let corrupted = preserve(&table);
    std::fs::copy(&before, &table).unwrap();
    std::fs::write(
        root.join("tamper-recovery.json"),
        serde_json::to_vec_pretty(&serde_json::json!([
        {"original":table,"recovery":before},{"original":table,"recovery":corrupted}]))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        root.join("result.json"),
        serde_json::to_vec_pretty(&result).unwrap(),
    )
    .unwrap();
    println!(
        "{}",
        serde_json::json!({"formal_perpetual_artifacts":"pass", "actual_fills":result["summary"]["actual_fills"], "candidate_id":request.strategy.strategy_id, "output":root})
    );
}

#[test]
#[ignore = "run after the existing Python canonical index writer/reader roundtrip"]
fn canonical_index_migration_preserves_rust_financial_verification() {
    let acceptance: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap()).unwrap(),
    )
    .unwrap();
    let manifest_path = PathBuf::from(acceptance["manifest"].as_str().unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let request: EngineRequestV2 = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PERPETUAL_CANONICAL_REQUEST").unwrap()).unwrap(),
    )
    .unwrap();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_PERPETUAL_RESULT_OUTPUT").unwrap());
    assert!(!root.join("candidate_detail_locator.json").exists());
    assert!(root.join("candidate_detail_index.parquet").is_file());
    let result: Value =
        serde_json::from_slice(&std::fs::read(root.join("result.json")).unwrap()).unwrap();
    validate(
        &request,
        &manifest,
        manifest_path.parent().unwrap().to_str().unwrap(),
        &root,
        result["run_id"].as_str().unwrap(),
        &result,
    )
    .unwrap();
    println!(
        "{}",
        serde_json::json!({"financial_verification_after_canonical_index":"pass","candidate_id":request.strategy.strategy_id})
    );
}

#[test]
fn persisted_performance_numbers_roundtrip_without_changing_bits() {
    for number in [
        0.11486899448756249_f64,
        0.11478602193999987,
        -0.3045269017556381,
        0.04,
    ] {
        let original = serde_json::json!({"performance": number});
        let serialized = serde_json::to_vec_pretty(&original).unwrap();
        let decoded: serde_json::Value = serde_json::from_slice(&serialized).unwrap();
        assert_eq!(original, decoded, "persisted summary changes {number}");
        assert_eq!(
            number.to_bits(),
            decoded["performance"].as_f64().unwrap().to_bits()
        );
    }
}

#[test]
#[ignore = "requires real prehistory source, canonical request and fresh output"]
fn real_prehistory_valuation_uses_scoring_start_for_anchor_and_annualization() {
    let source: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap()).unwrap(),
    )
    .unwrap();
    let path = PathBuf::from(source["manifest"].as_str().unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let request: EngineRequestV2 = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PERPETUAL_CANONICAL_REQUEST").unwrap()).unwrap(),
    )
    .unwrap();
    let window = request.workflow.window.as_ref().unwrap();
    assert!(
        window.history_start < window.start,
        "must exercise genuine prehistory"
    );
    let start = chrono::NaiveDate::parse_from_str(&window.start, "%Y-%m-%d")
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc();
    let end = chrono::NaiveDate::parse_from_str(&window.end, "%Y-%m-%d")
        .unwrap()
        .succ_opt()
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_PERPETUAL_RESULT_OUTPUT").unwrap());
    assert!(!root.exists());
    let bundle_root = path.parent().unwrap().to_str().unwrap();
    let result = produce(
        &request,
        &manifest,
        bundle_root,
        &root,
        "prehistory_score_acceptance",
    )
    .unwrap();
    validate(
        &request,
        &manifest,
        bundle_root,
        &root,
        "prehistory_score_acceptance",
        &result,
    )
    .unwrap();
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let file = std::fs::File::open(root.join("perpetual_valuation_series.parquet")).unwrap();
    let batch = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let times = batch
        .column_by_name("observation_time_ns")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .unwrap();
    assert_eq!(
        times.value(0),
        start.timestamp_nanos_opt().unwrap().to_string()
    );
    let terminal = result["summary"]["terminal"]["equity"]
        .as_str()
        .unwrap()
        .parse::<f64>()
        .unwrap();
    let wallet = result["execution_spec"]["account"]["initial_wallet"]
        .as_str()
        .unwrap()
        .parse::<f64>()
        .unwrap();
    let years = (end - start).num_seconds() as f64 / (365.25 * 86400.0);
    let expected = (terminal / wallet).powf(1.0 / years) - 1.0;
    let actual = result["summary"]["performance"]["Annualized_return (CAGR)"]
        .as_f64()
        .unwrap();
    assert!(
        (actual - expected).abs() < 1e-12,
        "CAGR must exclude warmup duration"
    );
}

#[test]
#[ignore = "requires original real sealed source and a fresh owned output"]
fn real_perpetual_artifact_cancel_preserves_journal_and_never_publishes_complete() {
    let acceptance: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_ACCOUNT_INPUT_ACCEPTANCE").unwrap()).unwrap(),
    )
    .unwrap();
    let manifest_path = PathBuf::from(acceptance["manifest"].as_str().unwrap());
    let manifest: MarketDataBundleV3 =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let request: EngineRequestV2 = serde_json::from_slice(
        &std::fs::read(std::env::var("LO2CIN4BT_PERPETUAL_CANONICAL_REQUEST").unwrap()).unwrap(),
    )
    .unwrap();
    let root = PathBuf::from(std::env::var("LO2CIN4BT_PERPETUAL_RESULT_OUTPUT").unwrap());
    assert!(!root.exists());
    let stop = std::cell::Cell::new(false);
    let seen = std::cell::Cell::new(0);
    let error = lo2cin4bt_core::perpetual_result_artifacts::produce_with_control(
        &request,
        &manifest,
        manifest_path.parent().unwrap().to_str().unwrap(),
        &root,
        "cancel_artifact_acceptance",
        &|| stop.get(),
        &|rows| {
            seen.set(rows);
            stop.set(true);
        },
    )
    .unwrap_err();
    assert!(matches!(
        error,
        lo2cin4bt_core::engine_runtime::EngineRuntimeError::Canceled
    ));
    assert_eq!(seen.get(), 1024);
    assert!(root.join("period.sqlite").is_file());
    assert!(!root.join("perpetual_backtest_result.v1.json").exists());
    assert!(!root.join("candidate_detail_locator.json").exists());
}
