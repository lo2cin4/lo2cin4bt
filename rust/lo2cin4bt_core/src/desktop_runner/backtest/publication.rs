use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::super::selected_replay;
use super::{IngressRunner, Submission};
use crate::engine_runtime::{
    execute_engine_request_batch_v3_with_callbacks, execute_engine_request_v3_with_callbacks,
    EngineRequestBatchExecutionV3Input, EngineRequestExecutionV3Input,
};
use selected_replay::{display, read_json, relative, write_json};

mod charts;
mod cash;
mod detail_index;
mod matrix;
mod weights;
#[cfg(test)]
mod sealed_matrix;
mod benchmark;
mod perpetual;
pub(in crate::desktop_runner) use benchmark::{comparison_terms, ACCOUNT_FILE};
pub(in crate::desktop_runner) use cash::bind_stock_source;
pub(in crate::desktop_runner) use cash::reports::{nanos, table};

pub(in crate::desktop_runner) fn register_receipts(
    app:&Path, bundle:&Path, manifest:&Value, records:&mut Vec<Value>, canceled:&dyn Fn()->bool
) -> Result<(),String> {
    use crate::market_data_kernel::stock_receipts::{location,receipts};
    let policy=&manifest["tables"]["stock_basis_action_evidence"]["stock_price_basis_policy"];
    if policy.is_null() {return Ok(());}
    let root=bundle.parent().ok_or("Missing receipt owner")?;
    let mut seen=std::collections::HashSet::new();
    for receipt in receipts(policy)? {
        let path=selected_replay::fenced(root,&location(receipt,root)?)?;
        let record=selected_replay::artifact(app,&path,"stock_source_receipt",None,canceled)?;
        if record["content_hash"]!=format!("sha256:{}",charts::string(&receipt["sha256"])?) || !seen.insert(path) {
            return Err("Duplicate or modified provider receipt".into());
        }
        records.push(record);
    }
    Ok(())
}
pub(in crate::desktop_runner) use perpetual::storage_id;

pub(super) fn error(value: impl std::fmt::Display) -> String {
    value.to_string()
}

#[derive(Default)]
pub(in crate::desktop_runner) struct Transaction {
    owned: Vec<PathBuf>,
    registries: Vec<(PathBuf, NamedTempFile)>,
    pub(in crate::desktop_runner) committed: bool,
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
    pub(in crate::desktop_runner) fn directory(
        &mut self,
        path: PathBuf,
    ) -> Result<PathBuf, String> {
        fs::create_dir(&path).map_err(error)?;
        self.owned.push(path.clone());
        Ok(path)
    }

    pub(in crate::desktop_runner) fn json(
        &mut self,
        path: &Path,
        value: &Value,
    ) -> Result<(), String> {
        staged_file(path, &serde_json::to_vec(value).map_err(error)?)?
            .persist_noclobber(path)
            .map_err(error)?;
        self.owned.push(path.to_owned());
        Ok(())
    }

    pub(in crate::desktop_runner) fn registry(&mut self, path: PathBuf, bytes: &[u8]) -> Result<(), String> {
        let staged = staged_file(&path, bytes)?;
        self.registries.push((path, staged));
        Ok(())
    }

    pub(in crate::desktop_runner) fn commit(&mut self) -> Result<(), String> {
        for (path, staged) in self.registries.drain(..) {
            staged.persist_noclobber(&path).map_err(error)?;
            self.owned.push(path);
        }
        self.committed = true;
        Ok(())
    }
}

pub(in crate::desktop_runner) fn staged_file(
    path: &Path,
    bytes: &[u8],
) -> Result<NamedTempFile, String> {
    let mut file =
        NamedTempFile::new_in(path.parent().ok_or("Missing output directory")?).map_err(error)?;
    file.write_all(bytes).map_err(error)?;
    file.as_file().sync_all().map_err(error)?;
    Ok(file)
}

pub(in crate::desktop_runner) fn run_path(
    app: &Path,
    directory: &str,
    name: &str,
) -> Result<PathBuf, String> {
    let parent = selected_replay::fenced(app, Path::new(directory))?;
    fs::create_dir_all(&parent).map_err(error)?;
    Ok(parent.join(name))
}

pub(in crate::desktop_runner) fn json_path(
    app: &Path,
    directory: &str,
    id: &str,
) -> Result<PathBuf, String> {
    run_path(app, directory, &format!("{id}.json"))
}

pub(in crate::desktop_runner) fn valid_run_id(id: &str) -> bool {
    id.len() <= 64
        && id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
}

pub(in crate::desktop_runner) fn attach_ingress_evidence(
    bundle_dir: &Path,
    snapshot: &Path,
) -> Result<(PathBuf, PathBuf, Value), String> {
    let ingress_dir = bundle_dir.parent().ok_or("Ingress has no directory")?;
    for name in ["dataloader_health.json", "data_lineage_manifest.json"] {
        let source = ingress_dir.join(name);
        let dest = snapshot.join(name);
        if source != dest {
            fs::copy(source, dest).map_err(error)?;
        }
    }
    let health_path = snapshot.join("dataloader_health.json");
    let lineage_path = snapshot.join("data_lineage_manifest.json");
    let mut lineage = read_json(&lineage_path)?;
    for link in lineage["linked_artifacts"]
        .as_array_mut()
        .ok_or("Missing lineage links")?
    {
        if link["artifact_type"] == "dataloader_health" {
            link["path"] = json!("dataloader_health.json");
        } else {
            link["path"] = json!(format!("market_data_bundle/{}",charts::string(&link["path"])?));
        }
    }
    let consumed = &mut lineage["consumed_data_snapshot"]["path"];
    *consumed = json!(format!("market_data_bundle/{}", charts::string(consumed)?));
    fs::remove_file(&lineage_path).map_err(error)?;
    write_json(&lineage_path, &lineage)?;
    Ok((health_path, lineage_path, lineage))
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
    compiled: &Value,
    mut candidates: Vec<Value>,
    ingress: super::ingress::Plan,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    acquire: &IngressRunner<'_>,
) -> Result<Value, String> {
    checkpoint(canceled)?;
    let config = &compiled["normalized_config"];
    let materialization = charts::string(&compiled["result_materialization"])?;
    let created_at = chrono::Utc::now().to_rfc3339();
    let run = &submission.run_id;
    if !valid_run_id(run) {
        return Err("Invalid desktop backtest run ID".into());
    }
    let repo = submission.repo_root.canonicalize().map_err(error)?;
    let config_path = submission.config_path.canonicalize().map_err(error)?;
    if !submission.contains_config(&repo, &config_path)?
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
        registries: Vec::new(),
        committed: false,
    };
    let snapshot = transaction.directory(snapshots.join(run))?;
    let raw = snapshot.join("run_config.json");
    staged_file(&raw, submission.content.as_bytes())?
        .persist_noclobber(&raw)
        .map_err(error)?;
    selected_replay::write_json(&snapshot.join("strategy_run.json"), config)?;
    let ingress = ingress.materialize(&snapshot)?;
    let staged_calendars: Vec<_> = ingress["reference_calendar_authorities"]
        .as_array().into_iter().flatten()
        .map(|authority| charts::string(&authority["table_path"]).map(PathBuf::from))
        .collect::<Result<_, _>>()?;
    submission.verify_sources(None)?;
    checkpoint(canceled)?;
    let sealed = acquire(ingress, canceled, progress)?;
    for path in staged_calendars {
        fs::remove_file(path).map_err(error)?;
    }
    let temporary_calendar = snapshot.join("ingress_session_windows.parquet");
    if temporary_calendar.is_file() {
        fs::remove_file(temporary_calendar).map_err(error)?;
    }
    let bundle = PathBuf::from(
        sealed["bundle_root"]
            .as_str()
            .ok_or("No sealed bundle root")?,
    );
    let manifest_path = bundle.join("manifest.json");
    let manifest = selected_replay::read_json(&manifest_path)?;
    let native_perpetual = super::binance_perpetual(&candidates[0]);
    let native_cash = cash::is_cash(&candidates[0]);
    if native_perpetual || native_cash {
        perpetual::bind_scoring_window(&bundle, &manifest, &mut candidates, canceled)?;
    }
    if native_cash {
        cash::bind_stock_source(&bundle, &manifest, &mut candidates, canceled)?;
    }
    let candidate = &candidates[0];
    let matrix = candidate["workflow"]["workflow_id"] == "parameter_matrix";
    let managed = snapshot.join(if native_perpetual || native_cash {
        "managed_artifacts"
    } else {
        "managed_artifacts/portfolio"
    });
    fs::create_dir_all(&managed).map_err(error)?;
    let dataloader = json!({"source":"multi_asset","start_date":candidate["data_requirements"]["start_date"],
        "asset_symbols":candidate["data_requirements"]["symbols"],"bar_time":candidate["data_requirements"]["bar_time"],
        "stream_binding":candidate["strategy"]["stream_binding"],"__config_file_path":relative(&app, &raw)?});
    let backtester = json!({"Backtest_id":candidate["strategy"]["base_strategy_id"],
        "export_config":{"export_parquet":true,"export_csv":false,"output_dir":relative(&app, &managed)?},
        "__config_file_path":relative(&app, &raw)?});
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
            "admission":submission.admission,"resolved_configs":{"run_config":{"config_path":relative(&app, &raw)?},
                "strategy_run":{"config_path":relative(&app, &snapshot.join("strategy_run.json"))?,"schema_version":"strategy_run"},
                "dataloader_config":dataloader,"backtester_config":backtester,"wfa_run":null},
            "contract_refs":{},"execution_plan":{},"app_runtime":{"module":"autorunner","entrypoint":"app-run-center"}
        }),
    )?;
    let storage_id = if native_perpetual {
        let id = if matrix {
            format!(
                "{}:parameter_matrix:fixed",
                charts::string(&candidate["strategy"]["base_strategy_id"])?
            )
        } else {
            charts::string(&candidate["strategy"]["strategy_id"])?.to_owned()
        };
        perpetual::storage_id(&id)
    } else if native_cash {
        perpetual::storage_id(charts::string(&candidate["request_id"])?)
    } else {
        run.clone()
    };
    let mut body = json!({
        "engine_requests":candidates,"market_data_bundle":manifest,"market_data_bundle_root":bundle,
        "artifact_output_dir":managed,"artifact_run_id":storage_id,"result_materialization":materialization,
        "workload_plan":{"recommended_chunk_size":1},
    });
    if native_cash {
        body["candidate_artifact_run_ids"] = Value::Object(candidates.iter()
            .map(|candidate| charts::string(&candidate["request_id"])
                .map(|id| (id.to_owned(), json!(perpetual::storage_id(id)))))
            .collect::<Result<_, _>>()?);
    }
    let mut input: EngineRequestBatchExecutionV3Input = serde_json::from_value(body).map_err(error)?;
    for request in &input.engine_requests {
        crate::preflight::execution_guard(request, &input.market_data_bundle, None)
            .map_err(|diagnostic| format!("{}: {}", diagnostic.code, diagnostic.message))?;
    }
    progress(
        json!({"step":"backtester","message":"Running backtest candidates","candidate_total":candidates.len()}),
    );
    let envelope = if (native_perpetual || native_cash) && !matrix {
        execute_engine_request_v3_with_callbacks(
            EngineRequestExecutionV3Input {
                engine_request: input.engine_requests.remove(0),
                market_data_bundle: input.market_data_bundle,
                market_data_bundle_root: input.market_data_bundle_root,
                artifact_output_dir: input.artifact_output_dir,
                artifact_run_id: input.artifact_run_id,
            },
            canceled,
            progress,
        )
    } else {
        execute_engine_request_batch_v3_with_callbacks(input, run, canceled, progress)
    }
    .map_err(error)?;
    checkpoint(canceled)?;
    progress(json!({"step":"app_export","message":"Publishing the verified result package"}));
    let cash_benchmark = if native_cash {
        let original: Value = serde_json::from_str(submission.content.trim_start_matches('\u{feff}')).map_err(error)?;
        cash::prepare_benchmark(
            submission, &original, &candidates[0], (&bundle, &manifest), &managed,
            (acquire, canceled, progress),
        )?
    } else {
        None
    };
    let result = publish(
        &mut transaction,
        PublishInput {
            submission,
            app: &app,
            snapshot: &snapshot,
            config,
            requests: &candidates,
            sealed: &sealed,
            manifest_path: &manifest_path,
            envelope: &envelope,
            created_at: &created_at,
            materialization,
            cash_benchmark: cash_benchmark.as_ref(),
            parent: None,
        },
        canceled,
    )?;
    checkpoint(canceled)?;
    submission.verify_sources(None)?;
    checkpoint(canceled)?;
    transaction.commit()?;
    Ok(result)
}

pub(in crate::desktop_runner) struct WfaWindow<'a> {
    pub transaction: &'a mut Transaction,
    pub submission: &'a Submission,
    pub config: &'a Value,
    pub app: &'a Path,
    pub sealed: &'a Value,
    pub manifest_path: &'a Path,
    pub manifest: &'a Value,
    pub source_snapshot: &'a Path,
}

impl WfaWindow<'_> {
    pub(in crate::desktop_runner) fn stage(&mut self, run: &str) -> Result<PathBuf, String> {
        let snapshot = self.transaction.directory(run_path(self.app, "run_snapshots", run)?)?;
        fs::create_dir(snapshot.join("managed_artifacts")).map_err(error)?;
        Ok(snapshot)
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::desktop_runner) fn publish(
        &mut self,
        run: String,
        snapshot: &Path,
        request: &Value,
        envelope: &Value,
        benchmark: bool,
        canceled: &dyn Fn() -> bool,
        progress: &dyn Fn(Value),
    ) -> Result<(), String> {
        let mut child = self.submission.clone();
        let parent = child.run_id.clone();
        child.run_id = run;
        let mut config = self.config.clone();
        config["platform"]["is_default"] = json!(false);
        config["metadata"]["parent_run_id"] = json!(parent);
        if request["workflow"]["resolved_parameters"]["allocation_profile"].is_string() {
            config["allocation"] = request["strategy"]["decision_plan"]["allocation"].clone();
            config["fill_model"] = request["simulation"]["fill_model"].clone();
        }
        write_json(&snapshot.join("strategy_run.json"), &config)?;
        let relative = self.manifest_path.strip_prefix(self.source_snapshot).map_err(error)?;
        write_json(&snapshot.join("wfa_parent_source.json"), &json!({
            "schema_version":"wfa_parent_source.v1","parent_run_id":parent,
            "bundle_id":self.sealed["bundle_id"],"content_hash":self.sealed["content_hash"],
            "manifest_relative_path":relative.to_string_lossy().replace('\\', "/"),
        }))?;
        let cash_benchmark = if benchmark && cash::is_cash(request) {
            cash::prepare_benchmark(
                &child, &config, request,
                (self.manifest_path.parent().ok_or("Missing WFA sealed bundle")?, self.manifest),
                &snapshot.join("managed_artifacts"),
                (&super::super::market_data_ingress::run, canceled, progress),
            )?
        } else {
            None
        };
        publish(
            self.transaction,
            PublishInput {
                submission: &child,
                app: self.app,
                snapshot,
                config: &config,
                requests: std::slice::from_ref(request),
                sealed: self.sealed,
                manifest_path: self.manifest_path,
                envelope,
                created_at: &chrono::Utc::now().to_rfc3339(),
                materialization: if benchmark { "full" } else { "window_train" },
                cash_benchmark: cash_benchmark.as_ref(),
                parent: Some((&parent, self.source_snapshot)),
            },
            canceled,
        )?;
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct PublishInput<'a> {
    submission: &'a Submission,
    app: &'a Path,
    snapshot: &'a Path,
    config: &'a Value,
    requests: &'a [Value],
    sealed: &'a Value,
    manifest_path: &'a Path,
    envelope: &'a Value,
    created_at: &'a str,
    materialization: &'a str,
    cash_benchmark: Option<&'a cash::Benchmark>,
    parent: Option<(&'a str, &'a Path)>,
}

struct PublishedCandidates<'a> {
    rows: Vec<Value>,
    canonical_candidates: Vec<Value>,
    index_rows: Vec<Value>,
    reports: Vec<&'a Value>,
    hashes: Vec<&'a str>,
    paths: Value,
    artifacts: Vec<String>,
    metadata: Value,
    candidate_tables: serde_json::Map<String, Value>,
}

fn collect_portfolio<'a>(
    input: &PublishInput<'a>,
    managed: &Path,
    records: &mut Vec<Value>,
    canceled: &dyn Fn() -> bool,
) -> Result<PublishedCandidates<'a>, String> {
    let PublishInput {
        submission,
        app,
        config,
        requests,
        envelope,
        materialization,
        ..
    } = *input;
    let run = &submission.run_id;
    let count = requests.len();
    let workflow = charts::string(&requests[0]["workflow"]["workflow_id"])?;
    let result = &envelope["result"];
    let results = result["results"]
        .as_array()
        .filter(|results| results.len() == count)
        .ok_or("Engine did not return the requested candidate count")?;
    let mut by_id = std::collections::BTreeMap::new();
    for result in results {
        let id = charts::string(&result["candidate_id"])?;
        if by_id.insert(id, result).is_some() || result["result_validation"]["status"] != "valid" {
            return Err("Engine returned duplicate or invalid candidates".into());
        }
    }
    let mut rows = Vec::with_capacity(count);
    let mut canonical_candidates = Vec::with_capacity(count);
    let mut index_rows = Vec::with_capacity(count);
    let mut reports = Vec::with_capacity(count);
    let mut hashes = Vec::with_capacity(count);
    let bundle = &result["artifact_bundle"];
    let paths = &bundle["bundle_paths"];
    let mut saved_paths = json!({});
    let mut saved_parts = json!({});
    let mut tables = serde_json::Map::new();
    let mut artifacts = Vec::new();
    for (role, path) in paths
        .as_object()
        .ok_or("No managed engine artifact paths")?
    {
        let single = vec![path.clone()];
        let parts = bundle["bundle_parts"][role].as_array().unwrap_or(&single);
        let mut refs = Vec::new();
        let mut part_keys = Vec::new();
        for part in parts {
            let path = Path::new(charts::string(part)?);
            if !path.canonicalize().map_err(error)?.starts_with(managed) {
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
            let key = charts::string(&record["relative_path"])?;
            artifacts.push(key.to_owned());
            if part == &paths[role] {
                saved_paths[role] = json!(key);
            }
            part_keys.push(key.to_owned());
            records.push(record);
        }
        if saved_paths[role].is_null() {
            return Err("Primary table is not a committed part".into());
        }
        if bundle["bundle_parts"][role].is_array() {
            saved_parts[role] = json!(part_keys);
        }
        tables.insert(role.clone(), json!(refs));
    }
    let locator = Path::new(charts::string(&bundle["locator_path"])?);
    if !locator.canonicalize().map_err(error)?.starts_with(managed) {
        return Err("Engine locator escapes the managed run".into());
    }
    let detail_index::DetailIndex {
        metadata,
        record,
        tables: candidate_tables,
        indices,
    } = detail_index::write(
        app,
        locator,
        charts::string(&bundle["run_id"])?,
        count,
        &tables,
        canceled,
    )?;
    fs::remove_file(locator).map_err(error)?;
    artifacts.push(charts::string(&metadata["index_path"])?.to_owned());
    records.push(record);
    let mut bundle = bundle.clone();
    bundle
        .as_object_mut()
        .ok_or("Invalid engine bundle")?
        .remove("locator_path");
    bundle["candidate_index_path"] = metadata["index_path"].clone();
    bundle["bundle_paths"] = saved_paths.clone();
    if bundle["bundle_parts"].is_object() {
        bundle["bundle_parts"] = saved_parts;
    }
    bundle["candidate_index_content_hash"] = metadata["index_content_hash"].clone();
    bundle["candidate_index_schema"] = metadata["index_schema"].clone();
    for request in requests {
        checkpoint(canceled)?;
        let id = charts::string(&request["strategy"]["strategy_id"])?;
        let candidate = by_id.get(id).ok_or("Engine candidate identity differs")?;
        let report = &candidate["result_validation"];
        hashes.push(charts::string(&report["result_hash"])?);
        reports.push(report);
        let params = &request["workflow"]["resolved_parameters"];
        let candidate_index = indices.get(id).ok_or("Engine detail candidate differs")?;
        let fields: Vec<_> = params
            .as_object()
            .ok_or("Invalid parameters")?
            .keys()
            .collect();
        let mut row = json!({"backtest_id":id,"strategy_id":id,"label":id,
        "semantic_combo":params,"semantic_fields":fields,"result_type":"portfolio","result_materialization":materialization,
        "candidate_detail_artifact":{"schema_version":"candidate_artifact_descriptor.v1",
            "contract_id":"lo2cin4bt.candidate_detail_artifact.v1","artifact_type":"backtest_candidate_detail",
            "storage_mode":"shared_columnar","run_id":run,"storage_run_id":metadata["storage_run_id"],"candidate_id":id,
            "candidate_index":candidate_index,"request_id":request["request_id"],"request_hash":request["request_hash"],
            "index_schema":"candidate_detail_index.v1","index_ref":{"candidate_id":id,"candidate_index":candidate_index},
            "result_table_kernel":"rust_arrow_parquet_bundle.v1"},
        "candidate_detail_locator":{"schema_version":"candidate_detail_locator.v1","contract_id":"lo2cin4bt.candidate_detail_locator.v1",
            "run_id":run,"candidate_id":id,"reader":"shared_backtest_detail_reader.v1",
            "source":"managed_rust_result_tables","status":"source_tables_ready"},
        "artifact_available":true,"metric_source":if workflow == "parameter_matrix" {"rust_engine_request_compact_batch"} else {"rust_engine_request_artifact_bundle"},
        "result_validation":report,"final_equity":candidate["final_equity"],"total_return":candidate["total_return"],
        "cagr":candidate["cagr"],"sharpe":candidate["sharpe"],"max_drawdown":candidate["max_drawdown"],
        "intraday_max_drawdown":candidate["intraday_max_drawdown"],"trade_count":candidate["active_rebalances"],
        "rebalance_count":candidate["active_rebalances"],"avg_turnover":candidate["average_turnover"],
        "avg_gross_exposure":candidate["average_gross_exposure"],"days":candidate["days"],
        "exposure_ratio":candidate["exposure_ratio"],"nonzero_return_days":candidate["nonzero_return_days"]});
        if workflow == "parameter_matrix" {
            if envelope["shape"] == "signal_timeline" {
                row["accounting_fast_path"] = json!("signal_rust_engine_request_batch");
            }
            if envelope["derived_bar_cache"].is_object() {
                row["derived_bar_cache"] = envelope["derived_bar_cache"].clone();
            }
        } else {
            row["label_source"] = json!("canonical_matrix_summary");
        }
        index_rows.push(
            json!({"backtest_id":id,"strategy_id":id,"strategy_display_label":id,
            "result_type":"portfolio","semantic_combo":params,"semantic_fields":fields,
            "execution_backend":"portfolio_accounting"}),
        );
        let mut candidate_config = config.clone();
        candidate_config["resolved_params"] = params.clone();
        canonical_candidates.push(json!({"schema_version":"multi_asset_portfolio_export.v1",
            "artifact_type":"multi_asset_portfolio_backtest","strategy_id":id,"run_id":id,
            "config":candidate_config,"table_paths":saved_paths,"row_counts":report["table_row_counts"],"summary":row,
            "run_validation":{"status":"valid","result_validation":report,"rust_artifact_bundle":bundle},"result_materialization":materialization}));
        rows.push(row);
    }
    if workflow == "parameter_matrix" {
        rows.sort_by(matrix::summary_order);
        if let Some(retained) = config["fill_model"]["matrix_result_retention"].as_u64()
            .filter(|_| requests[0]["simulation"]["account"]["balance_mode"] != "portfolio_weights_v1")
        {
            let mut modes = std::collections::BTreeMap::new();
            for (index, row) in rows.iter_mut().enumerate() {
                let mode = if (index as u64) < retained {
                    "full"
                } else {
                    "summary_only"
                };
                row["result_materialization"] = json!(mode);
                modes.insert(charts::string(&row["backtest_id"])?, mode);
            }
            for candidate in &mut canonical_candidates {
                let mode = modes[charts::string(&candidate["strategy_id"])?];
                candidate["result_materialization"] = json!(mode);
                candidate["summary"]["result_materialization"] = json!(mode);
            }
        }
    }
    Ok(PublishedCandidates {
        rows,
        canonical_candidates,
        index_rows,
        reports,
        hashes,
        paths: saved_paths,
        artifacts,
        metadata,
        candidate_tables,
    })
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
        requests,
        sealed,
        manifest_path,
        envelope,
        created_at,
        ..
    } = input;
    let run = &submission.run_id;
    let now = chrono::Utc::now().to_rfc3339();
    let request = &requests[0];
    let workflow = charts::string(&request["workflow"]["workflow_id"])?;
    let count = requests.len();
    let native_perpetual = super::binance_perpetual(request);
    let native_cash = cash::is_cash(request);
    let mut records = Vec::new();
    if input.parent.is_some() {
        records.push(selected_replay::artifact(
            app, &snapshot.join("wfa_parent_source.json"), "managed_artifact", None, canceled,
        )?);
    }
    let managed = snapshot.join("managed_artifacts");
    let PublishedCandidates {
        rows,
        canonical_candidates,
        index_rows,
        reports,
        hashes,
        paths,
        artifacts,
        metadata,
        candidate_tables,
    } = if native_perpetual {
        perpetual::collect(&input, &managed, &mut records, canceled)?
    } else if native_cash {
        cash::collect(&input, &managed, &mut records, canceled)?
    } else {
        collect_portfolio(&input, &managed, &mut records, canceled)?
    };
    let hashes = json!(hashes);
    let artifact_type = if native_perpetual {
        "perpetual_backtest_bundle"
    } else if native_cash {
        "cash_spot_bundle"
    } else {
        "multi_asset_portfolio_matrix_bundle"
    };
    let mut canonical = json!({"run_id":run,"artifact_type":artifact_type,
        "candidate_count":count,"result_hashes":hashes,"result_table_kernel":if native_cash {
            "rust_cash_nav_performance.v1"
        } else { "rust_arrow_parquet_bundle.v1" },
        "artifact_paths":artifacts,"bundle_paths":paths,"candidates":canonical_candidates});
    canonical["bundle_hash"] = json!(crate::strategy_compiler::hash(&canonical, false));
    canonical["schema_version"] = json!("canonical_result_bundle.v1");
    canonical["contract_id"] = json!("lo2cin4bt.canonical_result_bundle.v1");
    canonical["generated_at"] = json!(now);
    canonical["validation"] = json!({"schema_version":"canonical_result_validation.v1","status":"valid",
        "validated_candidates":count});
    let bundle_dir = manifest_path
        .parent()
        .ok_or("Sealed bundle has no directory")?;
    let (health_path, lineage_path, lineage) = attach_ingress_evidence(bundle_dir, snapshot)?;
    let manifest = read_json(manifest_path)?;
    if native_perpetual && input.materialization == "full" {
        benchmark::publish(&input, &managed, &manifest, &mut records, canceled)?;
    }
    let market_ref = json!({"schema_version":"market_data_bundle.v3","bundle_id":sealed["bundle_id"],
        "content_hash":sealed["content_hash"],"manifest_path":relative(app, manifest_path)?});
    let validation = json!({"schema_version":"result_validation_batch.v1","status":"valid",
        "validated_results":count,"result_hashes":hashes,"reports":reports});
    let index = json!({"schema_version":"1.0","contract_id":"lo2cin4bt-app-backtest-result-index-v1",
        "run_id":run,"requested_engine_mode":"engine_request.v2","resolved_engine_mode":if native_cash {
            "rust_cash_ledger_v230"
        } else { "unified_vector_hybrid" },
        "strategy_mode":if native_cash { json!("cash_ledger_only") } else { config["platform"]["strategy_mode_id"].clone() },
        "execution_plan_path":null,"field_symbol_table":[],
        "backtests":index_rows});
    let compact = if native_perpetual || workflow == "parameter_matrix" {
        count
    } else {
        0
    };
    let matrix = json!({"schema_version":"portfolio_matrix_summary.v1","execution_model":"unified_timeline_v1",
        "summary_source":"runner","variant_count":count,"candidate_count":count,"row_count":count,
        "retained_result_count":count-compact,"compact_result_count":compact,"coverage":"all_candidates","rows":rows,
        "run_id":run,"generated_at":now,"shared_artifact_metadata":metadata,
        "candidate_detail_contract":{"schema_version":"candidate_detail_locator.v1",
            "reader":"shared_backtest_detail_reader.v1","materialization":"on_demand_atomic_cache"}});
    let bound_requests = if workflow == "single_backtest" {
        request.clone()
    } else {
        json!(requests)
    };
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
        (
            "bound_engine_request.json",
            "managed_artifact",
            &bound_requests,
        ),
    ] {
        let path = snapshot.join(name);
        write_json(&path, value)?;
        records.push(selected_replay::artifact(app, &path, kind, None, canceled)?);
    }
    let result = &envelope["result"];
    let audit = result.get("allocation_decisions").or_else(|| result.get("event_window_snapshots"));
    if request["simulation"]["account"]["balance_mode"] == "portfolio_weights_v1" {
        let path = snapshot.join("weight_evidence.sqlite");
        weights::write(&path, &matrix, audit.ok_or("Missing allocation decisions")?,
            workflow == "parameter_matrix", canceled)?;
        records.push(selected_replay::artifact(app, &path, "managed_artifact", None, canceled)?);
    }
    if let Some(audit) = audit {
        let path = snapshot.join("allocation_decisions.json");
        write_json(&path, audit)?;
        records.push(selected_replay::artifact(app, &path, "managed_artifact", None, canceled)?);
    }
    let sources = snapshot.join("adjusted_daily_source.json");
    let yield_rows = snapshot.join("yield_observations.json");
    if yield_rows.is_file() {
        records.push(selected_replay::artifact(app, &yield_rows, "managed_artifact", None, canceled)?);
    }
    if result["weight_receipts_file"] == "weight_receipts.json" {
        let source = Path::new(charts::string(&result["artifact_bundle"]["locator_path"])?)
            .with_file_name("weight_receipts.json");
        if !source.canonicalize().map_err(error)?.starts_with(&managed) {
            return Err("Weight receipts escape the managed run".into());
        }
        let path = snapshot.join("weight_receipts.json");
        fs::rename(source, &path).map_err(error)?;
        records.push(selected_replay::artifact(app, &path, "managed_artifact", None, canceled)?);
    } else if let Some(receipts) = result.get("weight_receipts").filter(|v| v.is_object()) {
        let path = snapshot.join("weight_receipts.json");
        write_json(&path, receipts)?;
        records.push(selected_replay::artifact(app, &path, "managed_artifact", None, canceled)?);
    }
    if sources.is_file() {
        records.push(selected_replay::artifact(app, &sources, "managed_artifact", None, canceled)?);
    }
    for (path, kind) in [
        (health_path.clone(), "dataloader_health_json"),
        (lineage_path.clone(), "data_lineage_manifest_json"),
        (manifest_path.to_owned(), "managed_artifact"),
    ] {
        records.push(selected_replay::artifact(app, &path, kind, None, canceled)?);
    }
    if input.parent.is_none() { register_receipts(app,bundle_dir,&manifest,&mut records,canceled)?; }
    let mut inputs = vec![&manifest["tables"]["execution_rows"]];
    inputs.extend(
        manifest["tables"]["session_windows"]
            .as_object()
            .ok_or("No sealed sessions")?
            .values(),
    );
    if native_perpetual || native_cash {
        inputs.extend(
            manifest["tables"]["reference_rows"]
                .as_object()
                .ok_or("Invalid reference tables")?
                .values(),
        );
        inputs.extend(
            manifest["tables"]
                .get("eligibility_mapping")
                .filter(|table| table.is_object()),
        );
        if native_perpetual {
            inputs.push(&manifest["execution_stream"]["account_inputs"]);
        }
        if native_cash {
            for role in ["cash_execution_evidence", "stock_basis_action_evidence"] {
                inputs.extend(manifest["tables"].get(role).filter(|table| table.is_object()));
            }
            inputs.extend(
                manifest["tables"]["cash_execution_evidence"]
                    .get("source_derivation_input")
                    .filter(|source| source.is_object()),
            );
        }
    }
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
    if native_cash {
        cash::publish_views(&input, &managed, &manifest, &mut records, canceled)?;
    }
    let replay = if native_perpetual || native_cash {
        perpetual::replay_evidence(
            app,
            snapshot,
            manifest_path,
            requests,
            sealed,
            &mut records,
            canceled,
        )?
    } else {
        Value::Null
    };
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
    let workflow_label = if workflow == "parameter_matrix" {
        "Parameter Matrix"
    } else {
        "Single Backtest"
    };
    let mut summary = json!({"display_label":label,"asset_label":asset,
        "strategy_profile_id":request["strategy"]["strategy_profile_id"],"workflow_id":workflow,
        "workflow_label":if workflow == "parameter_matrix" { "Parameter matrix" } else { "Single backtest" },"parameter_domains":config["parameter_domains"]});
    if request["simulation"]["account"]["balance_mode"] == "portfolio_weights_v1" {
        summary["account_model"] = json!("portfolio_weights_v1");
    }
    let chart = transaction.directory(run_path(app, "chart_payloads", run)?)?;
    let mut charts = charts::Charts {
        app,
        chart: &chart,
        snapshot,
        run,
        now: &now,
        canceled,
        records: &mut records,
    };
    if native_perpetual {
        charts.publish_perpetual(requests, envelope, &matrix, &summary, &hashes)?;
    } else if native_cash {
        charts.publish_cash(requests, envelope, &matrix, &summary, &hashes)?;
    } else {
        charts.publish(
            config,
            requests,
            &matrix,
            &summary,
            &candidate_tables,
            &paths,
            &hashes,
        )?;
    }
    checkpoint(canceled)?;
    let semantic = format!("backtest_{run}");
    let stage_path = json_path(app, "stage_status", run)?;
    let artifact_path = json_path(app, "artifact_manifests", run)?;
    let registry_path = json_path(app, "run_registry", run)?;
    let stream = &manifest["execution_stream"];
    let mut registry = json!({"schema_version":"1.0","contract_id":"lo2cin4bt-app-run-registry-v1",
        "run_id":run,"entrypoint":"app-run-center","owner_type":"app_server","server_session_id":submission.server_session_id,
        "module":"autorunner","status":"completed","created_at":created_at,"completed_at":now,
        "symbol":"X","execution_stream_id":stream["stream_id"],
        "decision_stream_id":request["strategy"]["stream_binding"]["decision_stream_id"],
        "execution_bar_spec":stream["bar_spec"],"strategy_mode":"auto","config_filename":submission.config_filename,
        "semantic_label":semantic,"display_label":label,"run_type":config["platform"]["run_type"],
        "is_default":config["platform"]["is_default"] == true,
        "config_snapshot_dir":relative(app, snapshot)?,"artifact_manifest_path":relative(app, &artifact_path)?,
        "stage_status_path":relative(app, &stage_path)?,"dataloader_health_path":relative(app, &health_path)?,
        "data_lineage_manifest_path":relative(app, &lineage_path)?,"lineage_status":lineage["lineage_status"],
        "warning_count":0,"error_count":0,"warnings":[],"errors":[],"current_stage":"app_export",
        "current_stage_message":"Registry and manifests written","owner_pid":submission.owner_pid,
        "owner_process_started_at":submission.owner_process_started_at,"market_data_bundle_id":sealed["bundle_id"],
        "market_data_bundle_hash":sealed["content_hash"],"market_data_bundle_manifest":relative(app, manifest_path)?,
        "artifacts_ready":records.len(),"artifacts_total":records.len()});
    if let Some(replay) = replay.as_object() {
        registry.as_object_mut().unwrap().extend(replay.clone());
        registry["execution_backend"] = json!(if native_cash { "rust_cash_ledger" } else { "rust_perpetual_account" });
        registry["strategy_mode"] = json!(if native_cash { "cash_ledger_only" } else { "perpetual_account" });
        registry["symbol"] = stream["symbols"][0].clone();
    }
    if let Some((parent, _)) = input.parent {
        registry["parent_run_id"] = json!(parent);
        registry["source_workflow"] = json!(workflow);
    }
    let stages: Vec<_> = [
        "config_validation",
        "dataloader",
        "backtester",
        "valid",
        "metricstracker",
        "app_export",
    ]
    .into_iter()
    .map(|stage| {
        json!({"stage":stage,"status":"completed","optional":false,"message":match stage {
            "config_validation" => "Config valid",
            "dataloader" => "Sealed market data verified",
            "backtester" => "Backtest candidates executed",
            "valid" => "Canonical Rust result verified",
            "metricstracker" => "Metrics written",
            "app_export" => "Registry and manifests written",
            _ => unreachable!()
        }})
    })
    .collect();
    let stage = json!({"run_id":run,"module":"autorunner","status":"completed","current_stage":"app_export","stages":stages});
    let artifacts: Vec<_> = records.iter().map(|record| {
        let kind = record["artifact_type"].as_str().unwrap();
        let source_stage = match kind {
            "dataloader_health_json" | "data_lineage_manifest_json" => "dataloader",
            "metricstracker_parquet" | "metricstracker_metadata" => "metricstracker",
            "metrics_overview_payload_json" | "chart_shared_series_json" | "backtest_detail_bundle_json" => "app_export",
            _ => "backtester",
        };
        json!({"artifact_type":kind,"path":record["relative_path"],"required_by_pages":["metrics_explorer","results_library"],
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
        "{} | {label} | {workflow_label} | run {}",
        &now[..10],
        run.split_once('_')
            .map_or(run.as_str(), |(_, id)| id)
            .chars()
            .take(6)
            .collect::<String>()
    );
    let mut decorated = registry.clone();
    decorated["registry_path"] = json!(relative(app, &registry_path)?);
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
    let mut selector = json!({"run_id":run,"created_at":created_at,"completed_at":now,"status":"completed",
        "display_label":display_label,"config_filename":submission.config_filename,"strategy_summary":summary,
        "candidate_count":count,
        "series_id":format!("strategy-run-sha256:{}",crate::strategy_compiler::hash(&identity,false)),
        "series_status":"verified"});
    if count == 1 {
        selector["single_candidate_parameters"] =
            request["workflow"]["resolved_parameters"].clone();
    }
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
    let package_candidates: Vec<_> = requests
        .iter()
        .map(|request| {
            let id = &request["strategy"]["strategy_id"];
            let refs: Vec<_> = records
                .iter()
                .filter(|record| record["candidate_id"] == *id)
                .map(|record| &record["relative_path"])
                .collect();
            json!({"candidate_id":id,"artifact_refs":refs})
        })
        .collect();
    let commit = json!({"schema_version":"result_package_manifest.v1","contract_id":"lo2cin4bt.result_package.v1",
        "status":"committed","run_id":run,"workflow":workflow,
        "registry_commit_hash":format!("sha256:{:x}",Sha256::digest(&registry_bytes)),
        "candidates":package_candidates,"artifacts":records});
    transaction.json(&json_path(app, "result_packages", run)?, &commit)?;
    checkpoint(canceled)?;
    transaction.registry(registry_path, &registry_bytes)?;
    Ok(json!({"status":"completed","run_id":run,"semantic_label":semantic}))
}
