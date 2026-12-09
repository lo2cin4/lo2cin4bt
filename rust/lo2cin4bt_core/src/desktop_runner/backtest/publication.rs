use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::super::{market_data_ingress, selected_replay};
use super::Submission;
use crate::engine_runtime::{
    execute_engine_request_batch_v3_with_callbacks, EngineRequestBatchExecutionV3Input,
};
use selected_replay::{display, read_json, write_json};

mod charts;

pub(super) fn error(value: impl std::fmt::Display) -> String {
    value.to_string()
}

struct Transaction {
    owned: Vec<PathBuf>,
    committed: bool,
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if !self.committed {
            for path in self.owned.iter().rev() {
                let _ = if path.is_dir() {
                    fs::remove_dir_all(path)
                } else {
                    fs::remove_file(path)
                };
            }
        }
    }
}

impl Transaction {
    fn directory(&mut self, path: PathBuf) -> Result<PathBuf, String> {
        fs::create_dir(&path).map_err(error)?;
        self.owned.push(path.clone());
        Ok(path)
    }

    fn json(&mut self, path: &Path, value: &Value) -> Result<(), String> {
        staged_file(path, &serde_json::to_vec(value).map_err(error)?)?
            .persist_noclobber(path)
            .map_err(error)?;
        self.owned.push(path.to_owned());
        Ok(())
    }
}

fn staged_file(path: &Path, bytes: &[u8]) -> Result<NamedTempFile, String> {
    let mut file =
        NamedTempFile::new_in(path.parent().ok_or("Missing output directory")?).map_err(error)?;
    file.write_all(bytes).map_err(error)?;
    file.as_file().sync_all().map_err(error)?;
    Ok(file)
}

fn run_path(app: &Path, directory: &str, name: &str) -> Result<PathBuf, String> {
    let parent = selected_replay::fenced(app, Path::new(directory))?;
    fs::create_dir_all(&parent).map_err(error)?;
    Ok(parent.join(name))
}

fn json_path(app: &Path, directory: &str, id: &str) -> Result<PathBuf, String> {
    run_path(app, directory, &format!("{id}.json"))
}

fn valid_run_id(id: &str) -> bool {
    id.len() <= 64
        && id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
}

fn checkpoint(canceled: &dyn Fn() -> bool) -> Result<(), String> {
    if canceled() {
        Err("Backtest canceled".into())
    } else {
        Ok(())
    }
}

pub(super) fn execute(
    submission: &Submission,
    config: &Value,
    candidate: Value,
    mut ingress: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    checkpoint(canceled)?;
    let created_at = chrono::Utc::now().to_rfc3339();
    let run = &submission.run_id;
    if !valid_run_id(run) {
        return Err("Invalid desktop backtest run ID".into());
    }
    let repo = submission.repo_root.canonicalize().map_err(error)?;
    let config_path = submission.config_path.canonicalize().map_err(error)?;
    if !config_path.starts_with(&repo)
        || config_path.file_name().and_then(|part| part.to_str())
            != Some(&submission.config_filename)
    {
        return Err("Invalid desktop backtest config path".into());
    }
    let app = selected_replay::fenced(&repo, Path::new("outputs/app"))?;
    let snapshots = selected_replay::fenced(&app, Path::new("run_snapshots"))?;
    fs::create_dir_all(&snapshots).map_err(error)?;
    let mut transaction = Transaction {
        owned: Vec::new(),
        committed: false,
    };
    let snapshot = transaction.directory(snapshots.join(run))?;
    let raw = snapshot.join("run_config.json");
    staged_file(&raw, submission.content.as_bytes())?
        .persist_noclobber(&raw)
        .map_err(error)?;
    selected_replay::write_json(&snapshot.join("strategy_run.json"), config)?;
    ingress["output_dir"] = json!(snapshot.join("market_data_bundle"));
    let sealed = market_data_ingress::run(ingress, canceled, progress)?;
    let bundle = PathBuf::from(
        sealed["bundle_root"]
            .as_str()
            .ok_or("No sealed bundle root")?,
    );
    let manifest_path = bundle.join("manifest.json");
    let manifest = selected_replay::read_json(&manifest_path)?;
    let managed = snapshot.join("managed_artifacts/portfolio");
    fs::create_dir_all(&managed).map_err(error)?;
    let dataloader = json!({"source":"multi_asset","start_date":candidate["data_requirements"]["start_date"],
        "asset_symbols":candidate["data_requirements"]["symbols"],"bar_time":candidate["data_requirements"]["bar_time"],
        "stream_binding":candidate["strategy"]["stream_binding"],"__config_file_path":display(&config_path)});
    let backtester = json!({"Backtest_id":candidate["strategy"]["base_strategy_id"],
        "export_config":{"export_parquet":true,"export_csv":false,"output_dir":display(&managed)},
        "__config_file_path":display(&config_path)});
    for (name, value) in [
        ("dataloader_config.json", &dataloader),
        ("backtester_config.json", &backtester),
    ] {
        write_json(&snapshot.join(name), value)?;
    }
    write_json(
        &snapshot.join("run_snapshot.json"),
        &json!({
            "schema_version":"1.0","contract_id":"lo2cin4bt-app-run-snapshot-v1","run_id":run,
            "resolved_configs":{"run_config":{"config_path":display(&config_path)},
                "strategy_run":{"config_path":display(&snapshot.join("strategy_run.json")),"schema_version":"strategy_run"},
                "dataloader_config":dataloader,"backtester_config":backtester,"wfa_run":null},
            "contract_refs":{},"execution_plan":{},"app_runtime":{"module":"autorunner","entrypoint":"app-run-center"}
        }),
    )?;
    let input: EngineRequestBatchExecutionV3Input = serde_json::from_value(json!({
        "engine_requests":[candidate],"market_data_bundle":manifest,"market_data_bundle_root":bundle,
        "artifact_output_dir":managed,"artifact_run_id":run,
    })).map_err(error)?;
    crate::preflight::execution_guard(&input.engine_requests[0], &input.market_data_bundle, None)
        .map_err(|diagnostic| format!("{}: {}", diagnostic.code, diagnostic.message))?;
    progress(json!({"step":"backtester","message":"Running single backtest"}));
    let envelope = execute_engine_request_batch_v3_with_callbacks(input, run, canceled, progress)
        .map_err(error)?;
    checkpoint(canceled)?;
    progress(json!({"step":"app_export","message":"Publishing the verified result package"}));
    publish(
        &mut transaction,
        PublishInput {
            submission,
            app: &app,
            snapshot: &snapshot,
            config,
            request: &candidate,
            sealed: &sealed,
            manifest_path: &manifest_path,
            envelope: &envelope,
            created_at: &created_at,
        },
        canceled,
    )
}

struct PublishInput<'a> {
    submission: &'a Submission,
    app: &'a Path,
    snapshot: &'a Path,
    config: &'a Value,
    request: &'a Value,
    sealed: &'a Value,
    manifest_path: &'a Path,
    envelope: &'a Value,
    created_at: &'a str,
}

fn publish(
    transaction: &mut Transaction,
    input: PublishInput<'_>,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let PublishInput {
        submission,
        app,
        snapshot,
        config,
        request,
        sealed,
        manifest_path,
        envelope,
        created_at,
    } = input;
    let run = &submission.run_id;
    let now = chrono::Utc::now().to_rfc3339();
    let id = charts::string(&request["strategy"]["strategy_id"])?;
    let result = &envelope["result"];
    let [candidate] = result["results"]
        .as_array()
        .ok_or("No executable single-candidate result")?
        .as_slice()
    else {
        return Err("Expected exactly one engine result".into());
    };
    let report = &candidate["result_validation"];
    if candidate["candidate_id"] != id || report["status"] != "valid" {
        return Err("The engine did not validate the selected candidate".into());
    }
    let hash = charts::string(&report["result_hash"])?;
    let hashes = json!([hash]);
    let bundle = &result["artifact_bundle"];
    let paths = &bundle["bundle_paths"];
    let mut records = Vec::new();
    let mut tables = serde_json::Map::new();
    let managed = snapshot.join("managed_artifacts");
    let mut artifacts = Vec::new();
    for (role, path) in paths
        .as_object()
        .ok_or("No managed engine artifact paths")?
    {
        let single = vec![path.clone()];
        let parts = bundle["bundle_parts"][role].as_array().unwrap_or(&single);
        let mut refs = Vec::new();
        for part in parts {
            let path = Path::new(charts::string(part)?);
            if !path.canonicalize().map_err(error)?.starts_with(&managed) {
                return Err("Engine artifact escapes the managed run".into());
            }
            let kind = match role.as_str() {
                "equity_curve" => "portfolio_equity_curve_parquet",
                "execution_equity_curve" => "portfolio_execution_equity_curve_parquet",
                "holdings" => "portfolio_holdings_parquet",
                "rebalance_audit" => "portfolio_rebalance_audit_parquet",
                "rebalance_trades" => "portfolio_rebalance_trades_parquet",
                _ => "managed_artifact",
            };
            let record = selected_replay::artifact(app, path, kind, None, canceled)?;
            refs.push(json!({"path":display(path),"content_hash":record["content_hash"],
                "byte_count":record["size_bytes"],"total_row_count":record["row_count"],"row_count":record["row_count"]}));
            records.push(record);
            artifacts.push(display(path));
        }
        tables.insert(role.clone(), json!(refs));
    }
    if let Some(locator) = bundle["locator_path"].as_str() {
        let path = Path::new(locator);
        if !path.canonicalize().map_err(error)?.starts_with(&managed) {
            return Err("Engine locator escapes the managed run".into());
        }
        records.push(selected_replay::artifact(
            app,
            path,
            "managed_artifact",
            None,
            canceled,
        )?);
        artifacts.push(display(path));
    }
    let params = &request["workflow"]["resolved_parameters"];
    let row = json!({"backtest_id":id,"strategy_id":id,"label":id,"label_source":"canonical_matrix_summary",
        "semantic_combo":params,"semantic_fields":[],"result_type":"portfolio","result_materialization":"full",
        "artifact_available":true,"metric_source":"rust_engine_request_artifact_bundle",
        "result_validation":report,"final_equity":candidate["final_equity"],"total_return":candidate["total_return"],
        "cagr":candidate["cagr"],"sharpe":candidate["sharpe"],"max_drawdown":candidate["max_drawdown"],
        "intraday_max_drawdown":candidate["intraday_max_drawdown"],"trade_count":candidate["active_rebalances"],
        "rebalance_count":candidate["active_rebalances"],"avg_turnover":candidate["average_turnover"],
        "avg_gross_exposure":candidate["average_gross_exposure"],"days":candidate["days"],
        "exposure_ratio":candidate["exposure_ratio"],"nonzero_return_days":candidate["nonzero_return_days"]});
    let mut canonical = json!({"run_id":run,"artifact_type":"multi_asset_portfolio_matrix_bundle",
        "candidate_count":1,"result_hashes":hashes,"result_table_kernel":"rust_arrow_parquet_bundle.v1",
        "artifact_paths":artifacts,"bundle_paths":paths,
        "candidates":[{"schema_version":"multi_asset_portfolio_export.v1","artifact_type":"multi_asset_portfolio_backtest",
            "strategy_id":id,"run_id":id,"table_paths":paths,"row_counts":report["table_row_counts"],
            "summary":row,"run_validation":{"status":"valid","result_validation":report},
            "result_materialization":"full"}]});
    canonical["bundle_hash"] = json!(crate::strategy_compiler::hash(&canonical, false));
    canonical["schema_version"] = json!("canonical_result_bundle.v1");
    canonical["contract_id"] = json!("lo2cin4bt.canonical_result_bundle.v1");
    canonical["generated_at"] = json!(now);
    canonical["validation"] = json!({"schema_version":"canonical_result_validation.v1","status":"valid",
        "validated_candidates":1});
    let bundle_dir = manifest_path
        .parent()
        .ok_or("Sealed bundle has no directory")?;
    let ingress_dir = bundle_dir.parent().ok_or("Ingress has no directory")?;
    for name in ["dataloader_health.json", "data_lineage_manifest.json"] {
        fs::rename(ingress_dir.join(name), snapshot.join(name)).map_err(error)?;
    }
    let health_path = snapshot.join("dataloader_health.json");
    let lineage_path = snapshot.join("data_lineage_manifest.json");
    let mut lineage = read_json(&lineage_path)?;
    for link in lineage["linked_artifacts"]
        .as_array_mut()
        .ok_or("Missing lineage links")?
    {
        if link["artifact_type"] == "dataloader_health" {
            link["path"] = json!(display(&health_path));
        }
    }
    fs::remove_file(&lineage_path).map_err(error)?;
    write_json(&lineage_path, &lineage)?;
    let manifest = read_json(manifest_path)?;
    let market_ref = json!({"schema_version":"market_data_bundle.v3","bundle_id":sealed["bundle_id"],
        "content_hash":sealed["content_hash"],"manifest_path":display(manifest_path)});
    let validation = json!({"schema_version":"result_validation_batch.v1","status":"valid",
        "validated_results":1,"result_hashes":hashes,"reports":[report]});
    let index = json!({"schema_version":"1.0","contract_id":"lo2cin4bt-app-backtest-result-index-v1",
        "run_id":run,"requested_engine_mode":"engine_request.v2","resolved_engine_mode":"unified_vector_hybrid",
        "strategy_mode":config["platform"]["strategy_mode_id"],"execution_plan_path":null,"field_symbol_table":[],
        "backtests":[{"backtest_id":id,"strategy_id":id,"strategy_display_label":id,"result_type":"portfolio",
            "semantic_combo":params,"semantic_fields":[],"execution_backend":"portfolio_accounting"}]});
    let matrix = json!({"schema_version":"portfolio_matrix_summary.v1","execution_model":"unified_timeline_v1",
        "summary_source":"runner","variant_count":1,"candidate_count":1,"row_count":1,
        "retained_result_count":1,"compact_result_count":0,"coverage":"all_candidates","rows":[row]});
    for (name, kind, value) in [
        (
            "canonical_result_bundle.json",
            "canonical_result_bundle_json",
            &canonical,
        ),
        (
            "backtest_result_index.json",
            "backtest_result_index_json",
            &index,
        ),
        (
            "result_validation_report.json",
            "result_validation_json",
            &validation,
        ),
        (
            "portfolio_matrix_summary.json",
            "portfolio_matrix_summary_json",
            &matrix,
        ),
        (
            "market_data_bundle_ref.json",
            "managed_artifact",
            &market_ref,
        ),
        ("bound_engine_request.json", "managed_artifact", request),
    ] {
        let path = snapshot.join(name);
        write_json(&path, value)?;
        records.push(selected_replay::artifact(app, &path, kind, None, canceled)?);
    }
    for (path, kind) in [
        (health_path.clone(), "dataloader_health_json"),
        (lineage_path.clone(), "data_lineage_manifest_json"),
        (manifest_path.to_owned(), "managed_artifact"),
    ] {
        records.push(selected_replay::artifact(app, &path, kind, None, canceled)?);
    }
    let mut inputs = vec![&manifest["tables"]["execution_rows"]];
    inputs.extend(
        manifest["tables"]["session_windows"]
            .as_object()
            .ok_or("No sealed sessions")?
            .values(),
    );
    for table in inputs {
        let path = selected_replay::fenced(bundle_dir, Path::new(charts::string(&table["path"])?))?;
        records.push(selected_replay::artifact(
            app,
            &path,
            "managed_artifact",
            None,
            canceled,
        )?);
    }
    let label = config["platform"]["display_label"]
        .as_str()
        .unwrap_or(&submission.config_filename);
    let symbols = request["data_requirements"]["symbols"]
        .as_array()
        .ok_or("Missing symbols")?;
    let asset = symbols
        .iter()
        .map(charts::string)
        .collect::<Result<Vec<_>, _>>()?
        .join(", ");
    let summary = json!({"display_label":label,"asset_label":asset,
        "strategy_profile_id":request["strategy"]["strategy_profile_id"],"workflow_id":"single_backtest",
        "workflow_label":"Single backtest","parameter_domains":config["parameter_domains"]});
    let chart = transaction.directory(run_path(app, "chart_payloads", run)?)?;
    charts::Charts {
        app,
        chart: &chart,
        snapshot,
        run,
        candidate: id,
        now: &now,
        canceled,
        records: &mut records,
    }
    .publish(config, request, &row, &summary, &tables, paths, &hashes)?;
    checkpoint(canceled)?;
    let semantic = format!("backtest_{run}");
    let stage_path = json_path(app, "stage_status", run)?;
    let artifact_path = json_path(app, "artifact_manifests", run)?;
    let registry_path = json_path(app, "run_registry", run)?;
    let stream = &manifest["execution_stream"];
    let registry = json!({"schema_version":"1.0","contract_id":"lo2cin4bt-app-run-registry-v1",
        "run_id":run,"entrypoint":"app-run-center","owner_type":"app_server","server_session_id":submission.server_session_id,
        "module":"autorunner","status":"completed","created_at":created_at,"completed_at":now,
        "symbol":"X","execution_stream_id":stream["stream_id"],
        "decision_stream_id":request["strategy"]["stream_binding"]["decision_stream_id"],
        "execution_bar_spec":stream["bar_spec"],"strategy_mode":"auto","config_filename":submission.config_filename,
        "semantic_label":semantic,"display_label":label,"run_type":config["platform"]["run_type"],
        "is_default":config["platform"]["is_default"] == true,
        "config_snapshot_dir":display(snapshot),"artifact_manifest_path":display(&artifact_path),
        "stage_status_path":display(&stage_path),"dataloader_health_path":display(&health_path),
        "data_lineage_manifest_path":display(&lineage_path),"lineage_status":lineage["lineage_status"],
        "warning_count":0,"error_count":0,"warnings":[],"errors":[],"current_stage":"app_export",
        "current_stage_message":"Registry and manifests written","owner_pid":submission.owner_pid,
        "owner_process_started_at":submission.owner_process_started_at,"market_data_bundle_id":sealed["bundle_id"],
        "market_data_bundle_hash":sealed["content_hash"],"market_data_bundle_manifest":display(manifest_path),
        "artifacts_ready":records.len(),"artifacts_total":records.len()});
    let stages: Vec<_> = [
        "config_validation",
        "dataloader",
        "backtester",
        "valid",
        "metricstracker",
        "statanalyser",
        "app_export",
    ]
    .into_iter()
    .map(|stage| {
        json!({"stage":stage,"status":if stage=="statanalyser" {"skipped"} else {"completed"},
        "optional":stage=="statanalyser","message":match stage {
            "config_validation" => "Config valid",
            "dataloader" => "Sealed local OHLCV data verified",
            "backtester" => "Single candidate executed",
            "valid" => "Canonical Rust result verified",
            "metricstracker" => "Metrics written",
            "app_export" => "Registry and manifests written",
            _ => "Statistics disabled"
        }})
    })
    .collect();
    let stage = json!({"run_id":run,"module":"autorunner","status":"completed","current_stage":"app_export","stages":stages});
    let artifacts: Vec<_> = records.iter().map(|record| {
        let full = app.join(record["relative_path"].as_str().unwrap());
        let kind = record["artifact_type"].as_str().unwrap();
        let source_stage = match kind {
            "dataloader_health_json" | "data_lineage_manifest_json" => "dataloader",
            "metricstracker_parquet" | "metricstracker_metadata" => "metricstracker",
            "metrics_overview_payload_json" | "chart_shared_series_json" | "backtest_detail_bundle_json" => "app_export",
            _ => "backtester",
        };
        json!({"artifact_type":kind,"path":display(&full),"required_by_pages":["metrics_explorer","results_library"],
            "status":"ready","generated_at":now,"content_contract":kind,"source_stage":source_stage,
            "optional":false,"notes":null})
    }).collect();
    let manifest = json!({"schema_version":"1.0","contract_id":"lo2cin4bt-app-artifact-manifest-v1",
        "run_id":run,"artifacts":artifacts});
    let review = transaction
        .directory(run_path(app, "ai_review", run)?)?
        .join("ai_review_pack.json");
    write_json(
        &review,
        &json!({"schema_version":"1.0","contract_id":"lo2cin4bt-app-ai-readable-output-v1",
        "run_id":run,"module":"autorunner","generated_at":now,"run_registry":registry,"stage_status":stage,
        "artifact_manifest":manifest,"artifact_summary":{"count":records.len()},"artifact_index":records,
        "payload_index":[],"snapshot_index":[],"source_payloads":{"portfolio_matrix_summary":matrix},
        "snapshot_payloads":{"strategy_run":config,"result_validation_report":validation,"data_lineage_manifest":lineage},
        "metric_field_catalog":{},"artifact_table_profiles":[],"artifact_json_profiles":[]}),
    )?;
    records.push(selected_replay::artifact(
        app,
        &review,
        "ai_readable_output_json",
        None,
        canceled,
    )?);
    let display_label = format!(
        "{} | {label} | Single Backtest | run {}",
        &now[..10],
        run.split_once('_')
            .map_or(run.as_str(), |(_, id)| id)
            .chars()
            .take(6)
            .collect::<String>()
    );
    let mut decorated = registry.clone();
    decorated["registry_path"] = json!(display(&registry_path));
    decorated["display_label"] = json!(display_label);
    decorated["strategy_summary"] = summary.clone();
    let mut identity = config.clone();
    for (section, fields) in [
        (
            "platform",
            &["created_at", "display_label", "is_default", "run_type"][..],
        ),
        ("metadata", &["example", "local_research_only", "notes"][..]),
    ] {
        if let Some(object) = identity[section].as_object_mut() {
            for field in fields {
                object.remove(*field);
            }
        }
    }
    let selector = json!({"run_id":run,"created_at":created_at,"completed_at":now,"status":"completed",
        "display_label":display_label,"config_filename":submission.config_filename,"strategy_summary":summary,
        "candidate_count":1,"single_candidate_parameters":params,
        "series_id":format!("strategy-run-sha256:{}",crate::strategy_compiler::hash(&identity,false)),
        "series_status":"verified"});
    for (kind, value) in [("metrics", selector), ("decorated", decorated)] {
        let path = json_path(app, &format!("read_side/{kind}"), run)?;
        transaction.json(
            &path,
            &json!({"schema_version":"desktop_run_projection.v1",
            "kind":kind,"run_id":run,"evidence":"result_package","value":value}),
        )?;
        records.push(selected_replay::artifact(
            app,
            &path,
            "desktop_run_projection_json",
            None,
            canceled,
        )?);
    }
    transaction.json(&stage_path, &stage)?;
    transaction.json(&artifact_path, &manifest)?;
    let registry_bytes = serde_json::to_vec(&registry).map_err(error)?;
    let refs: Vec<_> = records
        .iter()
        .filter(|record| record["candidate_id"] == id)
        .map(|record| &record["relative_path"])
        .collect();
    let commit = json!({"schema_version":"result_package_manifest.v1","contract_id":"lo2cin4bt.result_package.v1",
        "status":"committed","run_id":run,"workflow":"single_backtest",
        "registry_commit_hash":format!("sha256:{:x}",Sha256::digest(&registry_bytes)),
        "candidates":[{"candidate_id":id,"artifact_refs":refs}],"artifacts":records});
    transaction.json(&json_path(app, "result_packages", run)?, &commit)?;
    let final_registry = staged_file(&registry_path, &registry_bytes)?;
    checkpoint(canceled)?;
    final_registry
        .persist_noclobber(&registry_path)
        .map_err(error)?;
    transaction.committed = true;
    Ok(json!({"status":"completed","run_id":run,"semantic_label":semantic}))
}
