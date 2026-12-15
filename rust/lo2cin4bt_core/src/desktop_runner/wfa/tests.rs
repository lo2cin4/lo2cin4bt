use std::cell::Cell;
use std::fs;
use std::path::Path;

use serde_json::json;

use super::*;

fn grid() -> Value {
    json!({"schema_version":"wfa_run","strategy_run_path":"workspace/runs/test.json",
        "platform":{"workflow_id":"walk_forward_analysis"},
        "windowing":{"mode":"rolling","size_mode":"fixed","train_size":4,"test_size":2},
        "optimizer":{"type":"grid","objectives":["sharpe"]}})
}

fn submission(root: &Path, config: &Value, strategy: &Value) -> Value {
    let wrapper = root.join("workspace/wfa/test.json");
    let source = root.join("workspace/runs/test.json");
    for (path, value) in [(&wrapper, config), (&source, strategy)] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, value.to_string()).unwrap();
    }
    json!({"admission":crate::desktop_runner::test_admission(root,config,Some(strategy)),"content":config.to_string(),"repo_root":root,"config_path":wrapper,
        "config_filename":"test.json","run_id":"wfa-test","server_session_id":"test",
        "owner_pid":std::process::id(),"owner_process_started_at":null})
}

#[test]
fn standard_rolling_grid_passes_wrapper_admission() {
    assert_eq!(
        wrapper_boundary(&grid()).unwrap(),
        "workspace/runs/test.json"
    );
}

#[test]
fn all_bundled_wrappers_admit_native_candidates() {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap();
    let examples = repo.join("backtester/contracts/strategy/examples");
    let mut count = 0;
    for entry in fs::read_dir(examples).unwrap() {
        let wrapper = entry.unwrap().path();
        let name = wrapper.file_name().unwrap().to_str().unwrap();
        if !name.starts_with("wfa-run-") || !name.ends_with(".json") {
            continue;
        }
        count += 1;
        let content = fs::read_to_string(&wrapper).unwrap();
        let config: Value = serde_json::from_str(&content).unwrap();
        let reference = wrapper_boundary(&config).unwrap_or_else(|reason| panic!("{name}: {reason}"));
        let strategy_path = crate::strategy_sources::strategy_source(&repo, &repo, &wrapper, reference).unwrap();
        let bytes = wfa_planner::read_config_bytes(&strategy_path).unwrap();
        let raw: Value = serde_json::from_slice(&bytes).unwrap();
        let submission = Submission {
            admission: crate::desktop_runner::test_admission(&repo, &config, Some(&raw)),
            repo_root: repo.clone(),
            product_root: None,
            config_path: strategy_path,
            config_filename: name.to_owned(),
            content,
            run_id: "admission-test".into(),
            server_session_id: "test".into(),
            owner_pid: std::process::id(),
            owner_process_started_at: None,
        };
        let admitted = admit(&config, &submission, &raw, &bytes, AdmissionIntent::NewRun, &|| false).unwrap()
            .unwrap_or_else(|reason| panic!("{name}: {reason}"));
        assert!(!admitted.candidates.is_empty(), "{name}");
        assert!(admitted.options.retain_windows, "{name}");
    }
    assert_eq!(count, 11);
}

#[test]
fn unsupported_search_is_rejected_before_file_access() {
    let mut optuna = grid();
    optuna["optimizer"]["type"] = json!("optuna");
    let mut kmeans = grid();
    kmeans["optimizer"]["selection_method"] = json!("dense_kmeans");
    for (config, code) in [
        (optuna, "optuna_search"),
        (kmeans, "robust_selection"),
        (json!({"schema_version":"wfa_run.v1"}), "legacy_wfa_config"),
    ] {
        let result = run(json!({"content":config.to_string()}), &|| false, &|_| {}).unwrap();
        assert_eq!(result["status"], "rejected");
        assert_eq!(result["code"], code);
        assert!(result["reason"].is_string());
    }
}

#[test]
fn retired_indicators_are_rejected_without_outputs() {
    let root = tempfile::tempdir().unwrap();
    let mut strategy: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/perpetual/strategy-run-config-binding.json"
    ))
    .unwrap();
    strategy["computed_fields"][0]["op"] = json!("extension.test_indicator");
    let result = run(
        submission(root.path(), &grid(), &strategy),
        &|| false,
        &|_| {},
    )
    .unwrap();
    assert_eq!(result["status"], "rejected");
    assert_eq!(result["code"], "unsupported_extension");
    assert!(!root.path().join("outputs/app").exists());
}

#[test]
fn cancellation_during_admission_leaves_no_app_writes() {
    let root = tempfile::tempdir().unwrap();
    let payload = submission(root.path(), &grid(), &Value::Null);
    let checks = Cell::new(0);
    let canceled = || {
        checks.set(checks.get() + 1);
        checks.get() == 2
    };
    assert_eq!(
        run(payload, &canceled, &|_| {}).unwrap_err(),
        "WFA canceled"
    );
    assert!(!root.path().join("outputs/app").exists());
}

#[test]
fn running_wfa_cancellation_discards_every_uncommitted_artifact() {
    let root = tempfile::tempdir().unwrap();
    let (wrapper, strategy) = local_strategy(root.path());
    let payload = submission(root.path(), &wrapper, &strategy);
    let app = root.path().join("outputs/app");
    let canceled = Cell::new(false);
    let outcome = run_with_intent(|_, _| AdmissionIntent::CompatibilityVerification, payload, &|| canceled.get(), &|event| {
        if event["phase"] == "train" {
            assert!(app
                .join("run_snapshots/wfa-test/market_data_bundle")
                .is_dir());
            canceled.set(true);
        }
    });
    assert!(canceled.get(), "{outcome:?}");
    assert_eq!(outcome.unwrap_err(), "WFA canceled");
    for directory in [
        "run_registry",
        "result_packages",
        "chart_payloads",
        "run_snapshots",
        "stage_status",
        "artifact_manifests",
        "read_side/wfa",
    ] {
        assert_eq!(
            fs::read_dir(app.join(directory))
                .map(|rows| rows.count())
                .unwrap_or(0),
            0,
            "uncommitted output in {directory}"
        );
    }
}

fn local_strategy(root: &Path) -> (Value, Value) {
    let mut strategy: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/weight_baseline/qqq_sma_cross.json"
    ))
    .unwrap();
    strategy["universe"]["symbols"] = json!(["AAA"]);
    strategy["parameter_domains"] = json!({
        "short_ma":{"type":"set","values":[1,2]},
        "long_ma":{"type":"set","values":[3]}
    });
    strategy["combo_limits"] = json!({});
    strategy["simulation"]["account"]["balance_mode"] = json!("normalized_equity");
    let data = &mut strategy["data"];
    data.as_object_mut().unwrap().remove("benchmark");
    data["provider"] = json!("csv");
    data["start_date"] = json!("2024-03-08");
    data["end_date"] = json!("2024-07-06");
    data["bar_time"]["streams"][0]["source"] = json!({"kind":"external","provider_id":"csv"});
    let calendar = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(
            "../../tests/fixtures/v230/cross-market-replay-v1/tables/session_windows_xnys.parquet",
        )
        .canonicalize()
        .unwrap();
    fs::copy(&calendar,root.join("sessions.parquet")).unwrap();
    data["session_window_authority"] = json!({
        "calendar_id":"XNYS","rules_version":"fixture-2024-v1",
        "logical_rows_hash":"5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4",
        "table_path":"sessions.parquet"
    });
    for (name, value) in [
        ("open", 100),
        ("high", 102),
        ("low", 98),
        ("close", 101),
        ("volume", 1000),
    ] {
        let path = root.join(format!("{name}.csv"));
        let rows = ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
            .map(|date| format!("{date},{value}\n"))
            .join("");
        fs::write(&path, format!("Time,AAA\n{rows}")).unwrap();
        data[name] = json!({"path":path});
    }
    let mut wrapper = grid();
    wrapper["windowing"]["train_size"] = json!(2);
    wrapper["windowing"]["test_size"] = json!(1);
    wrapper["optimizer"]["objectives"] = json!(["total_return"]);
    (wrapper, strategy)
}

#[test]
fn sealed_bundle_reuse_wfa_runs_from_a_committed_parent_without_raw_files() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let (wrapper, mut strategy) = local_strategy(root);
    let execute = |strategy: &Value, id: &str| {
        let mut payload = submission(root, &wrapper, strategy);
        payload["run_id"] = json!(id);
        let result = run_with_intent(
            |_, _| AdmissionIntent::CompatibilityVerification, payload, &|| false, &|_| {},
        ).unwrap();
        assert_eq!(result["status"], "completed", "{result}");
    };
    execute(&strategy, "first");
    let snapshots = root.join("outputs/app/run_snapshots");
    let read = crate::desktop_runner::selected_replay::read_json;
    let reference = read(&snapshots.join("first/market_data_bundle_ref.json")).unwrap();
    strategy["data"]["sealed_bundle_reuse"] = json!({"source_run_id":"first",
        "bundle_id":reference["bundle_id"],"content_hash":reference["content_hash"]});
    fs::remove_file(root.join("sessions.parquet")).unwrap();
    fs::remove_file(root.join("open.csv")).unwrap();
    execute(&strategy, "second");
    let lineage = read(&snapshots.join("second/data_lineage_manifest.json")).unwrap();
    assert_eq!(lineage["transformations"][0]["details"]["sealed_bundle_reuse"], strategy["data"]["sealed_bundle_reuse"]);
}

#[test]
fn g13_wfa_frozen_dependencies() {
    for late in [false, true] {
        for formula in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let (wrapper, mut strategy) = local_strategy(root.path());
            let definition = root.path().join("workspace/indicators/custom/fast.json");
            fs::create_dir_all(definition.parent().unwrap()).unwrap();
            fs::write(&definition,r#"{"expression":"sma(CLOSE, short_ma)"}"#).unwrap();
            let field = &mut strategy["computed_fields"][0];
            *field = json!({"name":field["name"],"type":"formula","definition":"fast"});
            let payload = submission(root.path(), &wrapper, &strategy);
            let target = if formula {definition} else {root.path().join("workspace/runs/test.json")};
            let mutate = || {
                let mut bytes = fs::read(&target).unwrap();
                bytes.push(b' ');
                fs::write(&target, bytes).unwrap();
            };
            if !late { mutate(); }
            let started = Cell::new(false);
            let result = run_with_intent(|_, _| AdmissionIntent::CompatibilityVerification, payload,&|| false,&|event| {
                if !late { panic!("ingress reached after mutation: {event}"); }
                if event["phase"]=="train" && !started.replace(true) { mutate(); }
            });
            let message = result.unwrap_err();
            assert!(message.contains(if formula {"frozen_formula_mismatch"} else {"wfa_frozen_config_mismatch"}), "{message}");
            assert_eq!(started.get(),late);
            let app = root.path().join("outputs/app");
            for dir in ["run_snapshots","result_packages","run_registry","read_side/wfa"] {
                assert_eq!(fs::read_dir(app.join(dir)).map(|rows| rows.count()).unwrap_or(0),0);
            }
        }
    }
}

pub(crate) fn relocation_fixture(root:&Path) {
    let (wrapper,strategy)=local_strategy(root);
    let result=run_with_intent(|_, _| AdmissionIntent::CompatibilityVerification, submission(root,&wrapper,&strategy),&||false,&|_|{}).unwrap();
    assert_eq!(result["status"],"completed","{result}");
}
