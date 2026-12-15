use super::*;
use crate::desktop_runner::selected_replay::record_path;

fn pinned(root: &Path, source: &str, config: &str) -> Value {
    let mut c = read_json(&root.join(format!("{config}.json"))).unwrap();
    let reference = read_json(&root.join(format!(
        "outputs/app/run_snapshots/{source}/market_data_bundle_ref.json"
    )))
    .unwrap();
    c["data"]["sealed_bundle_reuse"] = json!({"source_run_id":source,
        "bundle_id":reference["bundle_id"],"content_hash":reference["content_hash"]});
    c
}

fn offline(root: &Path, config: &Value, id: &str) -> Result<Value, String> {
    let path = root.join("offline.json");
    fs::write(&path, config.to_string()).unwrap();
    run_with_ingress(
        AdmissionIntent::NewRun,
        json!({"content":config.to_string(),"repo_root":root,"run_id":id,
            "admission":test_admission(root,config,None),"config_path":path,
            "config_filename":"offline.json","server_session_id":"test","owner_pid":std::process::id()}),
        &|| false,
        &|_| {},
        &|_, _, _| panic!("Offline reuse attempted provider ingress"),
    )
}

#[test]
fn sealed_bundle_reuse_verifies_perpetual_account_inputs_offline() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    binance_fixture(root);
    let config = pinned(root, "perp-single", "test");
    offline(root, &config, "offline-perp").unwrap();
    let bundle = root
        .join("outputs/app/run_snapshots/perp-single/market_data_bundle")
        .join(
            config["data"]["sealed_bundle_reuse"]["bundle_id"]
                .as_str()
                .unwrap(),
        );
    let manifest = read_json(&bundle.join("manifest.json")).unwrap();
    let account = &manifest["execution_stream"]["account_inputs"];
    fs::write(bundle.join(account["path"].as_str().unwrap()), b"bad").unwrap();
    assert!(offline(root, &config, "corrupt-perp")
        .unwrap_err()
        .contains("SHA-256"));
}

#[test]
fn sealed_bundle_reuse_commits_relocatable_native_cash_results() {
    let root = tempfile::tempdir().unwrap();
    let original = root.path().join("original");
    let moved = root.path().join("moved");
    fs::create_dir(&original).unwrap();
    cash_fixture(&original);
    fs::rename(original, &moved).unwrap();
    let config = pinned(&moved, "cash-single", "cash-matrix");
    let pin = &config["data"]["sealed_bundle_reuse"];
    let result = offline(&moved, &config, "offline-matrix").unwrap();
    assert_eq!(result["status"], "completed");
    let app = moved.join("outputs/app");
    let snapshot = app.join("run_snapshots/offline-matrix");
    let lineage = read_json(&snapshot.join("data_lineage_manifest.json")).unwrap();
    assert_eq!(
        lineage["transformations"][0]["details"]["sealed_bundle_reuse"],
        *pin
    );
    let validation = read_json(&snapshot.join("result_validation_report.json")).unwrap();
    assert_eq!(validation["status"], "valid");
    assert_eq!(validation["validated_results"], 2);
    let package = read_json(&app.join("result_packages/offline-matrix.json")).unwrap();
    assert_eq!(package["status"], "committed");
    let mut count = 0;
    for record in package["artifacts"].as_array().unwrap() {
        let file = record_path(&app, record, &|| false).unwrap();
        if file.extension().is_some_and(|ext| ext == "parquet") {
            assert!(file.starts_with(&snapshot));
            let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                fs::File::open(&file).unwrap(),
            )
            .unwrap();
            assert_eq!(
                record["row_count"],
                builder.metadata().file_metadata().num_rows()
            );
            count += 1;
        }
    }
    assert!(count > 4);
    // A second reuse cannot depend on the original workspace or its files.
    let bundle = app.join("run_snapshots/cash-single/market_data_bundle");
    let original_bundle = bundle.join(pin["bundle_id"].as_str().unwrap());
    let manifest = crate::market_data_kernel::read_sealed_manifest(&original_bundle).unwrap();
    fs::write(
        original_bundle.join(manifest.tables.execution_rows.path),
        b"bad",
    )
    .unwrap();
    fs::rename(bundle, moved.join("detached")).unwrap();
    let mut single = pinned(&moved, "offline-matrix", "cash-single");
    single["data"]["end_date"] = json!("2024-03-16");
    offline(&moved, &single, "narrow").unwrap();
    let bound = read_json(&app.join("run_snapshots/narrow/bound_engine_request.json")).unwrap();
    assert_eq!(bound["workflow"]["window"]["end"], "2024-03-15");
    let mut again = pinned(&moved, "narrow", "cash-single");
    again["data"]["end_date"] = json!("2024-03-16");
    offline(&moved, &again, "narrow-again").unwrap();
    let repeated =
        read_json(&app.join("run_snapshots/narrow-again/bound_engine_request.json")).unwrap();
    assert_eq!(repeated["workflow"]["window"], bound["workflow"]["window"]);
}

#[test]
fn sealed_bundle_reuse_rejects_invalid_pins_incompatible_requests_and_uncommitted_sources() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    cash_fixture(root);
    let original = pinned(root, "cash-single", "cash-single");
    let app = root.join("outputs/app");
    let reject = |c: &Value, expected: &str| {
        let error = offline(root, c, "rejected").unwrap_err();
        assert!(error.contains(expected), "expected {expected}, got {error}");
        assert!(!app.join("run_snapshots/rejected").exists());
        assert!(!app.join("result_packages/rejected.json").exists());
    };
    for (path, value, expected) in [
        (
            "/data/sealed_bundle_reuse/source_run_id",
            json!("../cash-single"),
            "source_run_id",
        ),
        (
            "/data/sealed_bundle_reuse/source_run_id",
            json!("absent"),
            "committed source package",
        ),
        (
            "/data/sealed_bundle_reuse/content_hash",
            json!("0".repeat(64)),
            "bundle_id suffix",
        ),
        ("/data/start_date", json!("2024-03-08"), "outside"),
        ("/data/end_date", json!("2024-03-20"), "outside"),
        ("/universe/symbols", json!(["SPY"]), "symbols"),
        (
            "/data/bar_time/session_model/calendar_id",
            json!("XNAS"),
            "calendar",
        ),
    ] {
        let mut c = original.clone();
        *c.pointer_mut(path).unwrap() = value;
        reject(&c, expected);
    }
    let package = app.join("result_packages/cash-single.json");
    let mut value = read_json(&package).unwrap();
    value["status"] = json!("staged");
    fs::write(&package, value.to_string()).unwrap();
    reject(&original, "committed source package");
}

#[test]
fn sealed_bundle_reuse_verifies_every_byte_and_rejects_missing_or_extra_files() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    cash_fixture(root);
    let config = pinned(root, "cash-single", "cash-single");
    let snapshot = root.join("outputs/app/run_snapshots/cash-single");
    let market = snapshot.join("market_data_bundle");
    let bundle = market.join(
        config["data"]["sealed_bundle_reuse"]["bundle_id"]
            .as_str()
            .unwrap(),
    );
    let mut files = vec![
        snapshot.join("market_data_bundle_ref.json"),
        snapshot.join("data_lineage_manifest.json"),
        market.join("provider_receipts/yahoo_execution_0.json"),
    ];
    let manifest = crate::market_data_kernel::read_sealed_manifest(&bundle).unwrap();
    files.push(bundle.join("manifest.json"));
    files.extend(
        manifest
            .sealed_inputs()
            .into_iter()
            .map(|key| bundle.join(key)),
    );
    assert!(files.len() >= 8);
    for file in files {
        let mut bytes = fs::read(&file).unwrap();
        // Change even a single footer/manifest byte, including non-logical metadata.
        let index = bytes.len() - 1;
        bytes[index] ^= 1;
        fs::write(&file, &bytes).unwrap();
        let reason = offline(root, &config, "corrupt").unwrap_err();
        assert!(reason.contains("SHA-256"), "{file:?}: {reason}");
        bytes[index] ^= 1;
        fs::write(&file, bytes).unwrap();
    }
    let extra = bundle.join("unexpected.parquet");
    fs::write(&extra, b"x").unwrap();
    assert!(offline(root, &config, "extra")
        .unwrap_err()
        .contains("Unexpected sealed"));
    fs::remove_file(extra).unwrap();
    fs::remove_file(bundle.join(manifest.tables.execution_rows.path)).unwrap();
    assert!(offline(root, &config, "missing")
        .unwrap_err()
        .contains("Missing sealed bundle file"));
}
