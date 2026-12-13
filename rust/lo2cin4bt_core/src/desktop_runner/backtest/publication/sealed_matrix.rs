//! Opt-in migration regression. Inputs are an authoring CONFIG and a sealed market bundle only.
use super::super::{admit_strategy, candidate_parameters, resolve_candidate};
use super::{cash, perpetual};
use crate::engine_service::handle_engine_service_request;
use serde_json::{json, Value};
use std::{collections::BTreeSet, fs, io::Write, path::PathBuf, time::Instant};

#[test]
#[ignore = "requires LO2CIN4BT_CONFIG, LO2CIN4BT_REPLAY_TEST_MANIFEST and new LO2CIN4BT_BATCH_OUT"]
fn sealed_cash_matrix() {
    let env = |name| PathBuf::from(std::env::var_os(name).expect(name));
    let raw = fs::read(env("LO2CIN4BT_CONFIG")).unwrap();
    let path = env("LO2CIN4BT_REPLAY_TEST_MANIFEST");
    let root = path.parent().unwrap();
    let out = env("LO2CIN4BT_BATCH_OUT");
    let manifest: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    // This fixture already has a seal. It exercises the service's execution_guard,
    // including reference identity checks, independently of provider acquisition.
    let compiled = crate::strategy_compiler::compile(&raw, crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
    let rows = candidate_parameters(&compiled, &raw).unwrap();
    assert_eq!(compiled["candidate_count"], rows.len());
    assert!(!rows.is_empty());
    let mut requests: Vec<_> = rows
        .iter()
        .map(|r| resolve_candidate(&compiled["engine_request"], r).unwrap())
        .collect();
    perpetual::bind_scoring_window(root, &manifest, &mut requests, &|| false).unwrap();
    cash::bind_stock_source(root, &manifest, &mut requests, &|| false).unwrap();
    let mut ids = BTreeSet::new();
    let mut paths = BTreeSet::new();
    let seal = serde_json::from_value(manifest.clone()).unwrap();
    for r in &requests {
        assert!(cash::is_cash(r));
        let typed = serde_json::from_value(r.clone()).unwrap();
        crate::preflight::execution_guard(&typed, &seal, None).unwrap();
        let id = r["request_id"].as_str().unwrap();
        assert!(ids.insert(id));
        assert!(paths.insert(perpetual::storage_id(id)));
    }
    fs::create_dir(&out).unwrap();
    let managed = out.join("managed");
    fs::create_dir(&managed).unwrap();
    for (i, r) in requests.iter().enumerate() {
        let id = r["request_id"].as_str().unwrap();
        let storage = perpetual::storage_id(id);
        let start = Instant::now();
        eprintln!("starting {i} {id}");
        let service=handle_engine_service_request(serde_json::from_value(json!({
            "request_id":format!("segment_{i}"),"protocol_version":"engine_service.v1",
            "resource_budget":{"max_operation_ms":120000},"command":"execute_engine_request_batch",
            "payload":{"engine_requests":[r],"market_data_bundle":manifest,
                "market_data_bundle_root":root,"artifact_output_dir":managed,
                "artifact_run_id":storage,"candidate_artifact_run_ids":{(id):storage},
                "result_materialization":"full","workload_plan":{"recommended_chunk_size":1}}
        })).unwrap());
        eprintln!("segment {i} {:?} {:?}", start.elapsed(), service.error);
        assert!(service.error.is_none());
        let result = service.result.unwrap();
        assert_eq!(result["executed_count"], 1);
        assert_eq!(
            result["source_content_hash"],
            manifest["seal"]["content_hash"]
        );
        assert_eq!(result["cash_results"].as_array().unwrap().len(), 1);
        for key in [
            "cash_performance",
            "cash_ledger_result",
            "cash_valuation_result",
        ] {
            let section = &result["cash_results"][0][key];
            assert_eq!(section["candidate_id"], id);
            assert_eq!(section["request_hash"], r["request_hash"]);
            assert_eq!(
                section["source_content_hash"],
                result["source_content_hash"]
            );
        }
        let row = &result["cash_results"][0];
        assert_eq!(row["cash_native_validation"]["status"], "valid");
        assert_eq!(row["cash_valuation_result"]["series_complete"], true);
        assert_eq!(
            row["cash_performance"]["result_hash"],
            row["cash_native_validation"]["result_hash"]
        );
        let receipt =
            json!({"request_hash":r["request_hash"],"id":id,"storage_id":storage,"result":result});
        fs::File::create_new(out.join(format!("segment_{i}.json")))
            .unwrap()
            .write_all(&serde_json::to_vec(&receipt).unwrap())
            .unwrap();
    }
}

#[test]
#[ignore = "requires LO2CIN4BT_CONFIG and its desktop sources"]
fn desktop_source_admission() {
    let raw = fs::read(std::env::var_os("LO2CIN4BT_CONFIG").unwrap()).unwrap();
    admit_strategy(serde_json::from_slice(&raw).unwrap(), None, crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
}

#[test]
#[ignore = "requires a sealed perpetual source, an authoring CONFIG and a new output folder"]
fn sealed_perpetual_matrix() {
    let env = |name| PathBuf::from(std::env::var_os(name).expect(name));
    let raw = fs::read(env("LO2CIN4BT_CONFIG")).unwrap();
    let path = env("LO2CIN4BT_REPLAY_TEST_MANIFEST");
    let root = path.parent().unwrap();
    let out = env("LO2CIN4BT_BATCH_OUT");
    let manifest: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let compiled = admit_strategy(serde_json::from_slice(&raw).unwrap(), None, crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
    let params = candidate_parameters(&compiled, &raw).unwrap();
    assert_eq!(compiled["candidate_count"], params.len());
    assert!(!params.is_empty());
    let mut requests: Vec<_> = params
        .iter()
        .map(|r| resolve_candidate(&compiled["engine_request"], r).unwrap())
        .collect();
    assert!(requests.iter().all(super::super::binance_perpetual));
    perpetual::bind_scoring_window(root, &manifest, &mut requests, &|| false).unwrap();
    fs::create_dir(&out).unwrap();
    let managed = out.join("managed");
    fs::create_dir(&managed).unwrap();
    let mut seen = BTreeSet::new();
    let mut children = Vec::new();
    for (i, r) in requests.iter().enumerate() {
        let id = r["strategy"]["strategy_id"].as_str().unwrap();
        assert!(seen.insert(id));
        let storage = perpetual::storage_id(id);
        let start = Instant::now();
        let message = json!({
            "protocol_version":"engine_service.v1","request_id":"matrix","command":"execute_engine_request_batch",
            "resource_budget":{"max_operation_ms":120000},
            "payload":{"engine_requests":[r],"market_data_bundle":manifest,
              "market_data_bundle_root":root,"artifact_output_dir":managed,"artifact_run_id":storage,
              "result_materialization":"full","workload_plan":{"recommended_chunk_size":1}}
        });
        let answer = handle_engine_service_request(serde_json::from_value(message).unwrap());
        eprintln!("segment {i} {:?} {:?}", start.elapsed(), answer.error);
        assert!(answer.error.is_none(), "{:?}", answer.error);
        let result = answer.result.unwrap();
        let rows = result["results"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        let child = &rows[0];
        assert_eq!(child["result_validation"]["status"], "valid");
        assert_eq!(child["perpetual_backtest_result"]["candidate_id"], id);
        let receipt = json!({"id":id,"storage_id":storage,"request_hash":r["request_hash"],
            "source":manifest["seal"]["content_hash"],"result":result});
        fs::File::create_new(out.join(format!("segment_{i}.json")))
            .unwrap()
            .write_all(&serde_json::to_vec(&receipt).unwrap())
            .unwrap();
        children.push(child.clone());
    }
    let result = json!({"candidate_count": requests.len(), "results":children});
    fs::File::create_new(out.join("result.json"))
        .unwrap()
        .write_all(&serde_json::to_vec(&result).unwrap())
        .unwrap();
}
