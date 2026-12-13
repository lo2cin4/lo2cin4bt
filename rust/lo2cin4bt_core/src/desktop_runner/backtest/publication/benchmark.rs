//! Execute the declared same-source initial-hold account before the App commit.
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde_json::{json, Value};

use super::super::super::selected_replay::{artifact, measure, relative};
use super::{
    charts::string, checkpoint, error, execute_engine_request_v3_with_callbacks, perpetual,
    write_json, EngineRequestExecutionV3Input, PublishInput,
};
use crate::strategy_compiler::{compile, hash};

pub(in crate::desktop_runner) const ACCOUNT_FILE: &str = "tradable_benchmark_account_file.v1";
const RESULT: &str = "perpetual_backtest_result.v1.json";
const STRATEGY_FILL_FIELDS: &[&str] = &[
    "entry_price",
    "entry_time",
    "exit_price",
    "exit_time",
    "session_scope",
    "same_session_exit",
    "hold_bars",
    "reset_timer",
    "timer",
];

fn remove(value: &mut Value, keys: &[&str]) {
    if let Some(object) = value.as_object_mut() {
        for key in keys {
            object.remove(*key);
        }
    }
}

fn economic_account(sim: &mut Value, source_independent: bool) {
    let identity = &mut sim["perpetual_execution_spec"]["account"]["identity"];
    remove(identity, &["candidate_id", "execution_id", "strategy_id"]);
    if source_independent {
        remove(identity, &["instrument"]);
    }
}

pub(in crate::desktop_runner) fn comparison_terms(request: &Value) -> Value {
    let mut sim = request["simulation"].clone();
    let mut fill = sim.as_object_mut().unwrap().remove("fill_model").unwrap();
    remove(&mut fill, STRATEGY_FILL_FIELDS);
    remove(
        &mut fill,
        &[
            "actions",
            "timing",
            "position_policy",
            "baseline_weights",
            "price",
            "execution_model",
        ],
    );
    sim["fill_execution_terms"] = fill;
    remove(&mut sim, &["instrument_terms"]);
    remove(
        &mut sim["risk"],
        &[
            "allow_short",
            "long_short",
            "target_net_exposure",
            "max_positions",
            "requires_previous_source_session_proof",
        ],
    );
    economic_account(&mut sim, true);
    sim
}

pub(super) fn hold_config(config: &Value, primary: &Value, declaration: &Value) -> Result<Value, String> {
    let mut config = config.clone();
    let window = &primary["workflow"]["window"];
    let history = string(&window["history_start"])?;
    let start = string(&window["start"])?;
    remove(
        &mut config,
        &[
            "selection",
            "ranking",
            "filters",
            "filter",
            "overlay",
            "legs",
            "events",
            "strategy_preset_id",
        ],
    );
    config["computed_fields"] = json!([]);
    config["signals"] = json!({});
    config["parameter_domains"] = json!({});
    config["platform"]["strategy_profile_id"] = json!("calendar_event_portfolio");
    config["platform"]["strategy_mode_id"] = json!("multi_asset_portfolio");
    config["platform"]["workflow_id"] = json!("single_backtest");
    remove(&mut config["platform"], &["strategy_preset_id"]);
    if let Some(limits) = config.get_mut("combo_limits") {
        remove(limits, &["execution_selection"]);
    }
    remove(&mut config["data"], &["tradable_benchmark"]);
    config["data"]["evaluation_policy"] = json!({"contract_version":"evaluation-policy.v1",
        "start_mode": if history < start { "prehistory" } else { "cold_start" }});
    config["data"]["evaluation_window"] =
        json!({"history_start":history,"score_start":start,"score_end":window["end"]});
    let first = string(&config["data"]["start_date"])?
        .split('T')
        .next()
        .unwrap();
    config["data"]["start_date"] = json!(first.min(history));
    let last = string(&config["data"]["end_date"])?
        .split('T')
        .next()
        .unwrap();
    config["data"]["end_date"] = json!(last);
    let weights = &declaration["weights"];
    config["rebalance"] = json!({"trigger":{"op":"calendar.first_session"}});
    config["allocation"] =
        json!({"method":"fixed_weights","weights":weights,"cash_policy":"keep_unallocated_cash"});
    config["risk"] = primary["simulation"]["risk"].clone();
    config["risk"]["allow_short"] = json!(false);
    config["risk"]["long_short"] = json!("long_only");
    remove(
        &mut config["risk"],
        &[
            "target_net_exposure",
            "requires_previous_source_session_proof",
        ],
    );
    let fill = &mut config["fill_model"];
    remove(fill, STRATEGY_FILL_FIELDS);
    fill["timing"] = json!("timeline");
    fill["actions"] = json!([{"signal":"rebalance","action":"set_target_weights","offset_bars":0,"price":"open","weights":weights}]);
    fill["position_policy"] = json!({"on_entry_signal_while_holding":"ignore_new_signal"});
    Ok(config)
}

fn hold_request(config: &mut Value, primary: &Value, id: &str) -> Result<Value, String> {
    config["metadata"]["strategy_id"] = json!(id);
    let compiled = compile(&serde_json::to_vec(config).map_err(error)?, crate::strategy_compiler::AdmissionIntent::NewRun).map_err(error)?;
    let mut request = compiled["engine_request"].clone();
    request["request_id"] = json!(id);
    request["simulation"]["perpetual_execution_spec"]["account"]["identity"]["execution_id"] =
        json!(id);
    request["data_requirements"] = primary["data_requirements"].clone();
    request["strategy"]["stream_binding"] = primary["strategy"]["stream_binding"].clone();
    request["workflow"]["window"] = primary["workflow"]["window"].clone();
    remove(&mut request, &["request_hash"]);
    request["request_hash"] = json!(hash(&request, false));
    Ok(request)
}

struct HoldAccount {
    binding: Value,
    files: Vec<Value>,
}

fn execute(
    request: Value,
    dir: &Path,
    input: &PublishInput<'_>,
    manifest: &Value,
    records: &mut Vec<Value>,
    canceled: &dyn Fn() -> bool,
) -> Result<HoldAccount, String> {
    let id = string(&request["strategy"]["strategy_id"])?;
    let storage = perpetual::storage_id(id);
    fs::create_dir_all(dir).map_err(error)?;
    let envelope = execute_engine_request_v3_with_callbacks(
        serde_json::from_value::<EngineRequestExecutionV3Input>(json!({
            "engine_request":request,"market_data_bundle":manifest,
            "market_data_bundle_root":input.manifest_path.parent().ok_or("No market bundle directory")?,
            "artifact_output_dir":dir,"artifact_run_id":storage,
        })).map_err(error)?,
        canceled,
        &|_| {},
    )
    .map_err(error)?;
    let result = &envelope["perpetual_backtest_result"];
    let validation = &envelope["result_validation"];
    let owner = dir.join(format!("perpetual_{storage}"));
    if validation["status"] != "valid"
        || result["candidate_id"] != id
        || result["request_hash"] != request["request_hash"]
        || result["result_materialization"].as_str().unwrap_or("full") != "full"
        || !result["artifacts"]["perpetual_valuation_series"].is_object()
        || result["source_bundle_id"] != manifest["bundle_id"]
        || result["source_content_hash"] != manifest["seal"]["content_hash"]
        || result["execution_spec"] != request["simulation"]["perpetual_execution_spec"]
        || !crate::native_paths::matches(&result["locator_path"],&owner.join("candidate_detail_locator.json"))
    {
        return Err("Initial-hold benchmark result binding differs".into());
    }
    let evidence = owner.join("bound_benchmark_request.json");
    write_json(&evidence, &request)?;
    write_json(&owner.join("mandatory_validation.json"), validation)?;
    write_json(&dir.join("benchmark_execution_envelope.json"), &envelope)?;
    let mut files = Vec::new();
    let mut paths = fs::read_dir(&owner)
        .map_err(error)?
        .map(|entry| entry.map(|entry| entry.path()).map_err(error))
        .collect::<Result<Vec<_>, _>>()?;
    paths.push(dir.join("benchmark_execution_envelope.json"));
    paths.sort();
    for path in paths.into_iter().filter(|path| {
        path.file_name().is_some_and(|name| {
            let name = name.to_string_lossy();
            !name.ends_with("-wal") && !name.ends_with("-shm")
        })
    }) {
        let record = artifact(input.app, &path, ACCOUNT_FILE, None, canceled)?;
        files.push(json!({"path":record["relative_path"],"sha256":record["content_hash"]}));
        records.push(record);
    }
    let native_path = owner.join(RESULT);
    let binding = json!({"run_id":input.submission.run_id,"candidate_id":id,
        "request_hash":result["request_hash"],"result_hash":validation["result_hash"],
        "native_result_path":relative(input.app, &native_path)?});
    Ok(HoldAccount { binding, files })
}

pub(super) fn publish(
    input: &PublishInput<'_>,
    managed: &Path,
    manifest: &Value,
    records: &mut Vec<Value>,
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    let raw = input.submission.content.as_bytes();
    let config: Value =
        serde_json::from_slice(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(raw)).map_err(error)?;
    let Some(declaration) = config["data"].get("tradable_benchmark") else {
        return Ok(());
    };
    let root = managed.join("benchmark_accounts");
    let (_, engine_hash) = measure(&std::env::current_exe().map_err(error)?, canceled)?;
    let source = json!({"source_bundle_id":manifest["bundle_id"],"source_content_hash":manifest["seal"]["content_hash"]});
    let source_contract = json!({"schema_version":"independently_sealed_accounts.v1","primary":source,"benchmark":source});
    let mut benchmarks = BTreeMap::new();
    for (primary, child) in input
        .requests
        .iter()
        .zip(perpetual::children(input.envelope))
    {
        checkpoint(canceled)?;
        let native = &child["perpetual_backtest_result"];
        let window = &primary["workflow"]["window"];
        let terms = comparison_terms(primary);
        let mut derived = hold_config(&config, primary, declaration)?;
        let mut provisional = hold_request(&mut derived, primary, "benchmark_initial_hold")?;
        if comparison_terms(&provisional) != terms {
            return Err("Initial-hold benchmark comparison economics differ".into());
        }
        economic_account(&mut provisional["simulation"], false);
        let signature = hash(
            &json!({"declaration":declaration,"source_bundle_id":manifest["bundle_id"],
            "source_content_hash":manifest["seal"]["content_hash"],"window":window,
            "simulation":provisional["simulation"],"data_requirements":provisional["data_requirements"],
            "source_config_hash":provisional["lineage"]["source_config_hash"],"engine_sha256":engine_hash}),
            true,
        );
        let account = match benchmarks.entry(signature.clone()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let id = format!("benchmark_hold_{}", &signature[..24]);
                let request = hold_request(&mut derived, primary, &id)?;
                let dest = root.join(format!("benchmark_{signature}"));
                entry.insert(execute(request, &dest, input, manifest, records, canceled)?)
            }
        };
        let id = string(&native["candidate_id"])?;
        let primary_record = records
            .iter()
            .find(|entry| {
                entry["candidate_id"] == id
                    && entry["artifact_type"] == "perpetual_backtest_result.v1"
            })
            .ok_or("Missing primary benchmark binding")?;
        let relation = json!({"schema_version":"tradable_benchmark_relation.v1","kind":"buy_and_hold",
            "signature":signature,"status":"validated_account_saved","source_run_id":input.submission.run_id,
            "declaration":declaration,"comparison_terms":terms,"source_contract":source_contract,
            "source_bundle_id":manifest["bundle_id"],"source_content_hash":manifest["seal"]["content_hash"],
            "window":window,"benchmark":account.binding,"files":account.files,
            "primary":{"run_id":input.submission.run_id,"candidate_id":id,"request_hash":native["request_hash"],
                "result_hash":child["result_validation"]["result_hash"],"native_result_path":primary_record["relative_path"],
                "native_file_sha256":primary_record["content_hash"]}});
        let path = root.join(format!(
            "relation_{}/parent_relation.json",
            hash(&json!(id), true)
        ));
        fs::create_dir_all(path.parent().unwrap()).map_err(error)?;
        write_json(&path, &relation)?;
        records.push(artifact(
            input.app,
            &path,
            ACCOUNT_FILE,
            Some(id),
            canceled,
        )?);
    }
    Ok(())
}
