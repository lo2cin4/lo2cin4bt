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
    json!({"content":config.to_string(),"repo_root":root,"config_path":wrapper,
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
fn worker_features_return_typed_fallback_before_file_access() {
    let mut optuna = grid();
    optuna["optimizer"]["type"] = json!("optuna");
    let mut kmeans = grid();
    kmeans["optimizer"]["selection_method"] = json!("dense_kmeans");
    for (config, code) in [
        (optuna, "optuna_search"),
        (kmeans, "robust_selection"),
        (json!({"schema_version":"wfa_run.v1"}), "legacy_wfa_config"),
    ] {
        let result = run(json!({"content":config.to_string()}), &|| false).unwrap();
        assert_eq!(result["status"], "fallback_required");
        assert_eq!(result["code"], code);
        assert!(result["reason"].is_string());
    }
}

#[test]
fn worker_strategy_features_return_typed_fallback_without_outputs() {
    let root = tempfile::tempdir().unwrap();
    let mut strategy: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/perpetual/strategy-run-config-binding.json"
    ))
    .unwrap();
    strategy["data"]["provider"] = json!("futu");
    let result = run(submission(root.path(), &grid(), &strategy), &|| false).unwrap();
    assert_eq!(result["code"], "broker_sdk");

    strategy = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/perpetual/strategy-run-config-binding.json"
    ))
    .unwrap();
    strategy["computed_fields"][0]["op"] = json!("extension.test_indicator");
    let result = run(submission(root.path(), &grid(), &strategy), &|| false).unwrap();
    assert_eq!(result["code"], "python_extension");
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
    assert_eq!(run(payload, &canceled).unwrap_err(), "WFA canceled");
    assert!(!root.path().join("outputs/app").exists());
}
