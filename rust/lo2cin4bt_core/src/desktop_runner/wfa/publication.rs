use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::checkpoint;
use super::execution::{self, Options, Results, Workload};
use crate::desktop_runner::backtest::{
    ingress,
    publication::{
        attach_ingress_evidence, json_path, run_path, staged_file, valid_run_id, Transaction,
        WfaWindow,
    },
    Submission,
};
use crate::desktop_runner::{
    market_data_ingress,
    selected_replay::{artifact, fenced, read_json, relative, write_json},
};

const MODULE: &str = "validation_workflow";

pub(super) struct Input<'a> {
    pub submission: &'a Submission,
    pub config: &'a Value,
    pub wrapper_source: &'a Path,
    pub strategy: &'a Value,
    pub source_strategy: &'a Value,
    pub strategy_bytes: &'a [u8],
    pub ingress: ingress::Plan,
    pub candidates: Vec<Value>,
    pub options: Options,
}

pub(super) fn execute(
    mut input: Input<'_>,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    checkpoint(canceled)?;
    let created = chrono::Utc::now().to_rfc3339();
    let run = &input.submission.run_id;
    if !valid_run_id(run) {
        return Err("Invalid desktop WFA run ID".into());
    }
    let app = fenced(&input.submission.repo_root, Path::new("outputs/app"))?;
    let mut transaction = Transaction::default();
    let snapshot = transaction.directory(run_path(&app, "run_snapshots", run)?)?;
    let wrapper = snapshot.join("wfa_run.json");
    let source_wrapper = snapshot.join("run_config.json");
    let strategy = snapshot.join("strategy_run.json");
    let normalized_wrapper = input.options.snapshot_wrapper(input.config);
    write_json(&wrapper, &normalized_wrapper)?;
    for (path, bytes) in [
        (&source_wrapper, input.submission.content.as_bytes()),
        (&strategy, input.strategy_bytes),
    ] {
        staged_file(path, bytes)?
            .persist_noclobber(path)
            .map_err(error)?;
    }
    let snapshot_manifest = snapshot.join("run_snapshot.json");
    write_json(
        &snapshot_manifest,
        &json!({
            "schema_version":"1.0", "contract_id":"lo2cin4bt-app-run-snapshot-v1", "run_id":run,
            "admission":input.submission.admission,"resolved_configs":{"run_config":{"config_path":relative(&app, &source_wrapper)?},
                "strategy_run":{"config_path":relative(&app, &strategy)?,"schema_version":"strategy_run"},
                "wfa_run":{"config_path":relative(&app, &wrapper)?,"schema_version":"wfa_run"},
                "wfa_config":normalized_wrapper,"dataloader_config":{},"backtester_config":{}},
            "contract_refs":{},"execution_plan":{},"app_runtime":{"module":MODULE,"entrypoint":"app-run-center"}
        }),
    )?;
    let mut ingress = input.ingress.materialize(&snapshot)?;
    ingress["module"] = json!(MODULE);
    let calendars: Vec<_> = ingress["reference_calendar_authorities"]
        .as_array().into_iter().flatten()
        .filter_map(|authority| authority["table_path"].as_str().map(PathBuf::from))
        .collect();
    input.submission.verify_sources(Some(input.wrapper_source))?;
    checkpoint(canceled)?;
    let sealed = market_data_ingress::run(ingress, canceled, progress)?;
    for path in calendars {
        fs::remove_file(path).map_err(error)?;
    }
    let temporary_calendar = snapshot.join("ingress_session_windows.parquet");
    if temporary_calendar.is_file() {
        fs::remove_file(temporary_calendar).map_err(error)?;
    }
    let bundle_root = PathBuf::from(
        sealed["bundle_root"]
            .as_str()
            .ok_or("No sealed WFA bundle root")?,
    );
    let manifest_path = bundle_root.join("manifest.json");
    let manifest = read_json(&manifest_path)?;
    if input.candidates[0]["simulation"]["cash_quantity_capability"].is_object() {
        crate::desktop_runner::backtest::publication::bind_stock_source(
            &bundle_root, &manifest, &mut input.candidates, canceled,
        )?;
    }
    let bundle_ref = snapshot.join("market_data_bundle_ref.json");
    write_json(
        &bundle_ref,
        &json!({"schema_version":"market_data_bundle.v3",
        "bundle_id":sealed["bundle_id"],"content_hash":sealed["content_hash"],"manifest_path":relative(&app, &manifest_path)?}),
    )?;
    let mut records = Vec::new();
    crate::desktop_runner::backtest::publication::register_receipts(&app,&bundle_root,&manifest,&mut records,canceled)?;
    for (path, kind) in [
        (&wrapper, "managed_artifact"),
        (&source_wrapper, "managed_artifact"),
        (&strategy, "managed_artifact"),
        (&snapshot_manifest, "managed_artifact"),
        (&manifest_path, "managed_artifact"),
        (&bundle_ref, "managed_artifact"),
    ] {
        records.push(artifact(&app, path, kind, None, canceled)?);
    }
    let (health, lineage, lineage_manifest) = attach_ingress_evidence(&bundle_root, &snapshot)?;
    records.push(artifact(
        &app,
        &health,
        "dataloader_health_json",
        None,
        canceled,
    )?);
    records.push(artifact(
        &app,
        &lineage,
        "data_lineage_manifest_json",
        None,
        canceled,
    )?);
    let tables = &manifest["tables"];
    let mut source_tables = vec![&tables["execution_rows"]];
    for role in ["session_windows", "reference_rows"] {
        source_tables.extend(tables[role].as_object().into_iter().flat_map(|map| map.values()));
    }
    for table in [&tables["eligibility_mapping"], &tables["cash_execution_evidence"],
        &tables["stock_basis_action_evidence"], &manifest["execution_stream"]["account_inputs"],
        &tables["cash_execution_evidence"]["source_derivation_input"]] {
        source_tables.extend(table.as_object().map(|_| table));
    }
    for table in source_tables {
        let relative = table["path"].as_str().ok_or("Missing sealed table path")?;
        records.push(artifact(
            &app,
            &fenced(&bundle_root, Path::new(relative))?,
            "managed_artifact",
            None,
            canceled,
        )?);
    }
    let mut window_submission = input.submission.clone();
    window_submission.content = String::from_utf8(input.strategy_bytes.to_vec()).map_err(error)?;
    let windows = input.options.retain_windows.then_some(WfaWindow {
        transaction: &mut transaction,
        submission: &window_submission,
        config: input.strategy,
        app: &app,
        sealed: &sealed,
        manifest_path: &manifest_path,
        manifest: &manifest,
        source_snapshot: &snapshot,
    });
    let results = execution::execute(
        Workload {
            config: &normalized_wrapper,
            strategy: input.strategy,
            options: &input.options,
            candidates: &input.candidates,
            bundle_root: &bundle_root,
            scratch: &snapshot,
            manifest: manifest.clone(),
        },
        windows,
        canceled,
        progress,
    )?;
    checkpoint(canceled)?;
    progress(json!({"step":"app_export","message":"Publishing the verified WFA result package"}));
    let completed = chrono::Utc::now().to_rfc3339();
    let managed = snapshot.join("managed_artifacts").join(MODULE);
    fs::create_dir_all(&managed).map_err(error)?;
    let diagnostics_path = managed.join(format!("{run}_candidate_diagnostics.parquet"));
    let metadata_path = managed.join(format!("{run}_metadata.json"));
    let primary = normalized_wrapper["optimizer"]["primary_objective"]
        .as_str()
        .ok_or("Missing primary objective")?;
    let mut primary_rows = Vec::new();
    let mut source_refs = Vec::new();
    let mut source_records = Vec::new();
    let mut primary_name = None;
    for objective in normalized_wrapper["optimizer"]["objectives"]
        .as_array()
        .unwrap()
    {
        let name = objective.as_str().ok_or("Invalid WFA objective")?;
        let selected: Vec<_> = results
            .rows
            .iter()
            .filter(|row| &row["objective"] == objective)
            .cloned()
            .collect();
        if selected.is_empty() && name != primary {
            continue;
        }
        let filename = format!("{run}_selected_optimum_{name}.parquet");
        let path = managed.join(&filename);
        write_parquet(&path, &selected, canceled)?;
        source_records.push(artifact(&app, &path, "wfa_parquet", None, canceled)?);
        if name == primary {
            primary_name = Some(filename);
            primary_rows = selected;
            source_refs.push(relative(&app, &path)?);
        }
    }
    let mut metadata = results.metadata.clone();
    metadata["selected_optimum_artifact"] = json!(primary_name);
    metadata["candidate_diagnostics_artifact"] =
        json!(diagnostics_path.file_name().and_then(|name| name.to_str()));
    metadata["stitched_oos"] = results.stitched.clone();
    write_json(&metadata_path, &metadata)?;
    let diagnostics = write_parquet(&diagnostics_path, &results.diagnostics, canceled)?;
    if diagnostics {
        source_refs.push(relative(&app, &diagnostics_path)?);
        source_records.push(artifact(
            &app,
            &diagnostics_path,
            "wfa_candidate_diagnostics_parquet",
            None,
            canceled,
        )?);
    }
    source_records.push(artifact(
        &app,
        &metadata_path,
        "audit_sidecar",
        None,
        canceled,
    )?);
    let source_hashes = source_records
        .iter()
        .map(|record| {
            (
                record["relative_path"].as_str().unwrap(),
                &record["content_hash"],
            )
        })
        .collect::<BTreeMap<_, _>>();
    let chart = transaction.directory(run_path(&app, "chart_payloads", run)?)?;
    let label = input.config["platform"]["display_label"]
        .as_str()
        .or_else(|| input.strategy["platform"]["display_label"].as_str())
        .unwrap_or(&input.submission.config_filename);
    let summary = strategy_summary(input.strategy, label, &results.annualization);
    let payload = dashboard(
        run,
        &completed,
        &summary,
        &results,
        &primary_rows,
        &source_refs,
    );
    let payload_bytes = serde_json::to_vec(&payload).map_err(error)?;
    let summary_projection = json!({"schema_version":"wfa_dashboard_summary.v2","run_id":run,
        "dashboard_hash":digest(&payload_bytes), "response_hash":digest(&payload_bytes),
        "config_hash":digest(&fs::read(&wrapper).map_err(error)?),"source_hashes":source_hashes,"source_refs":source_refs});
    records.extend(source_records);
    for (name, kind, value) in [
        (
            "wfa_dashboard_payload.json",
            "wfa_dashboard_payload_json",
            &payload,
        ),
        (
            "wfa_dashboard_response.json",
            "wfa_dashboard_response_json",
            &payload,
        ),
        (
            "wfa_dashboard_summary.json",
            "wfa_dashboard_summary_json",
            &summary_projection,
        ),
    ] {
        let path = chart.join(name);
        write_json(&path, value)?;
        records.push(artifact(&app, &path, kind, None, canceled)?);
    }
    let stage_path = json_path(&app, "stage_status", run)?;
    let artifact_path = json_path(&app, "artifact_manifests", run)?;
    let registry_path = json_path(&app, "run_registry", run)?;
    let projection_path = json_path(&app, "read_side/wfa", run)?;
    let semantic = format!("wfa_{run}");
    let lineage_status = &lineage_manifest["lineage_status"];
    let registry = json!({"schema_version":"1.0","contract_id":"lo2cin4bt-app-run-registry-v1",
        "run_id":run,"entrypoint":"app-run-center","owner_type":"app_server","server_session_id":input.submission.server_session_id,
        "module":MODULE,"status":"completed","created_at":created,"completed_at":completed,
        "symbol":summary["asset_label"],"execution_stream_id":summary["time_context"]["execution"]["stream_id"],
        "decision_stream_id":summary["time_context"]["decision"]["stream_id"],
        "execution_bar_spec":summary["time_context"]["execution"]["bar_spec"],
        "strategy_mode":input.strategy["platform"]["strategy_mode_id"],"config_filename":input.submission.config_filename,
        "semantic_label":semantic,"display_label":label,"run_type":input.config["platform"]["run_type"],
        "is_default":input.config["platform"]["is_default"] == true,
        "config_snapshot_dir":relative(&app, &snapshot)?,"artifact_manifest_path":relative(&app, &artifact_path)?,
        "stage_status_path":relative(&app, &stage_path)?,"dataloader_health_path":relative(&app, &health)?,
        "data_lineage_manifest_path":relative(&app, &lineage)?,"lineage_status":lineage_status,
        "warning_count":0,"error_count":0,"warnings":[],"errors":[],"current_stage":"app_export",
        "current_stage_message":"Registry and manifests written","owner_pid":input.submission.owner_pid,
        "owner_process_started_at":input.submission.owner_process_started_at,"market_data_bundle_id":sealed["bundle_id"],
        "market_data_bundle_hash":sealed["content_hash"],"market_data_bundle_manifest":relative(&app, &manifest_path)?,
        "artifacts_ready":records.len(),"artifacts_total":records.len()});
    let mut selector = registry.clone();
    selector["registry_path"] = json!(relative(&app, &registry_path)?);
    selector["strategy_summary"] = summary;
    selector["wfa_config"] = normalized_wrapper;
    selector["backtester_config"] = json!({"strategy_run_config":input.source_strategy});
    transaction.json(
        &projection_path,
        &json!({"schema_version":"desktop_run_projection.v1",
        "kind":"wfa","run_id":run,"evidence":"result_package","value":selector}),
    )?;
    records.push(artifact(
        &app,
        &projection_path,
        "desktop_run_projection_json",
        None,
        canceled,
    )?);
    let stages: Vec<_> = ["config_validation","dataloader",MODULE,"app_export"].into_iter()
        .map(|stage| json!({"stage":stage,"status":"completed","optional":false,"message":"Completed"})).collect();
    transaction.json(&stage_path, &json!({"run_id":run,"module":MODULE,"status":"completed","current_stage":"app_export","stages":stages}))?;
    let artifacts: Vec<_> = records.iter().map(|record| {
        let mut row = record.clone();
        let kind = record["artifact_type"].as_str().unwrap();
        row.as_object_mut().unwrap().extend(json!({
            "path":record["relative_path"],"required_by_pages":["wfa"],"status":"ready","generated_at":completed,
            "content_contract":kind,"source_stage":if kind.starts_with("dataloader") || kind.starts_with("data_lineage") {"dataloader"} else {MODULE},
            "optional":false,"notes":null
        }).as_object().unwrap().clone());
        row
    }).collect();
    transaction.json(
        &artifact_path,
        &json!({"schema_version":"1.0","contract_id":"lo2cin4bt-app-artifact-manifest-v1",
        "run_id":run,"artifacts":artifacts}),
    )?;
    for (path, kind) in [
        (&stage_path, "stage_status_json"),
        (&artifact_path, "artifact_manifest_json"),
    ] {
        records.push(artifact(&app, path, kind, None, canceled)?);
    }
    let registry_bytes = serde_json::to_vec(&registry).map_err(error)?;
    let candidates: Vec<_> = input
        .candidates
        .iter()
        .map(|request| {
            json!({
                "candidate_id":request["strategy"]["strategy_id"],"artifact_refs":[]
            })
        })
        .collect();
    transaction.json(&json_path(&app, "result_packages", run)?, &json!({
        "schema_version":"result_package_manifest.v1","contract_id":"lo2cin4bt.result_package.v1",
        "status":"committed","run_id":run,"workflow":input.strategy["platform"]["workflow_id"],
        "registry_commit_hash":format!("sha256:{}", digest(&registry_bytes)),
        "candidates":candidates,"artifacts":records
    }))?;
    transaction.registry(registry_path, &registry_bytes)?;
    checkpoint(canceled)?;
    if crate::wfa_planner::read_config_bytes(input.wrapper_source)?
        != input.submission.content.as_bytes()
        || crate::wfa_planner::read_config_bytes(&input.submission.config_path)?
            != input.strategy_bytes
    {
        return Err("wfa_frozen_config_mismatch: source changed during execution".into());
    }
    checkpoint(canceled)?;
    input.submission.verify_sources(Some(input.wrapper_source))?;
    checkpoint(canceled)?;
    transaction.commit()?;
    Ok(json!({"status":"completed","run_id":run,"semantic_label":semantic}))
}

fn error(value: impl std::fmt::Display) -> String {
    value.to_string()
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn write_parquet(path: &Path, rows: &[Value], canceled: &dyn Fn() -> bool) -> Result<bool, String> {
    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        checkpoint(canceled)?;
        let mut record = BTreeMap::new();
        for (key, value) in row.as_object().ok_or("Invalid WFA export row")? {
            match key.as_str() {
                "oos_equity_curve" | "is_metrics" | "oos_metrics" => {}
                "oos_portfolio" | "oos_risk_gate_summary" => {
                    record.insert(format!("{key}_json"), json!(value.to_string()));
                }
                _ => {
                    let value = if value.is_object() || value.is_array() {
                        json!(value.to_string())
                    } else {
                        value.clone()
                    };
                    record.insert(key.clone(), value);
                }
            }
        }
        records.push(record);
    }
    if records.is_empty() {
        // Preserve the selected-optimum schema for a diagnostic-only run.
        let schema =
            std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "wfa_row_type",
                arrow_schema::DataType::Utf8,
                true,
            )]));
        parquet::arrow::ArrowWriter::try_new(
            fs::File::create_new(path).map_err(error)?,
            schema,
            None,
        )
        .map_err(error)?
        .close()
        .map_err(error)?;
        return Ok(false);
    }
    crate::artifact_tables::write_result_source_parquet(
        path,
        &crate::result_validator::SliceResultRows(&records),
        "wfa_window_rows",
        canceled,
        &|_| {},
    )?;
    Ok(true)
}

fn strategy_summary(strategy: &Value, label: &str, annualization: &Value) -> Value {
    let data = &strategy["data"];
    let streams = data["bar_time"]["streams"].as_array();
    let stream = |role: &str| {
        let key = format!("{role}_stream_id");
        let id = &data["stream_binding"][key];
        streams
            .into_iter()
            .flatten()
            .find(|stream| &stream["stream_id"] == id)
            .cloned()
            .unwrap_or_default()
    };
    let assets = strategy["universe"]["symbols"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    json!({"display_label":label,"asset_label":assets,"strategy_profile_id":strategy["platform"]["strategy_profile_id"],
        "workflow_id":strategy["platform"]["workflow_id"],"parameter_domains":strategy["parameter_domains"],
        "annualization":annualization,"time_context":{"execution":stream("execution"),"decision":stream("decision"),
            "session_model":data["bar_time"]["session_model"]}})
}

fn dashboard(
    run: &str,
    completed: &str,
    summary: &Value,
    results: &Results,
    rows: &[Value],
    sources: &[String],
) -> Value {
    let workflow = &results.metadata["workflow"];
    let fixed = workflow == "rolling_validation";
    let mut combo_groups: Vec<(String, Vec<&Value>)> = Vec::new();
    let mut timeline = BTreeMap::<u64, Vec<&Value>>::new();
    for row in rows {
        let key = row["semantic_combo"].to_string();
        if let Some((_, group)) = combo_groups.iter_mut().find(|(combo, _)| combo == &key) {
            group.push(row);
        } else {
            combo_groups.push((key, vec![row]));
        }
        timeline
            .entry(row["window_id"].as_u64().unwrap())
            .or_default()
            .push(row);
    }
    let keys = [
        "oos_sharpe",
        "oos_calmar",
        "oos_total_return",
        "is_sharpe",
        "is_calmar",
    ];
    let objective = keys
        .iter()
        .find(|key| rows.iter().any(|row| row[**key].is_number()))
        .copied()
        .unwrap_or("is_sharpe");
    let timeline: Vec<_> = timeline
        .into_iter()
        .map(|(window, rows)| {
            let mut row = json!({"window_id":window});
            for key in [
                "train_start_date",
                "train_end_date",
                "test_start_date",
                "test_end_date",
            ] {
                row[key] = rows[0][key].clone();
            }
            for key in keys {
                if let Some(value) = mean(&rows, key) {
                    row[key] = json!(value);
                }
            }
            row
        })
        .collect();
    let acceptance = &results.metadata["acceptance_config"];
    let groups: Vec<_> = combo_groups.iter().map(|(key, rows)| {
        let mut seen = BTreeSet::new();
        let unique: Vec<_> = rows.iter().copied().filter(|row| seen.insert(row["window_id"].as_u64().unwrap())).collect();
        let mean_is = mean(&unique, "is_sharpe");
        let mean_oos = mean(&unique, "oos_sharpe");
        let values: Vec<_> = unique.iter().filter_map(|row| row["oos_sharpe"].as_f64()).collect();
        let std = mean_oos.map(|avg| (values.iter().map(|v| (v-avg).powi(2)).sum::<f64>() / values.len() as f64).sqrt());
        let drawdown = mean(&unique, "oos_max_drawdown");
        let ratio = mean_is.zip(mean_oos).filter(|(is,oos)| *is > 0.0 && *oos > 0.0).map(|(is,oos)| oos/is);
        let score = mean_oos.zip(std).zip(drawdown).map(|((oos,std),dd)| {
            oos + ratio.unwrap_or(0.0) - std * acceptance["stability_penalty_weight"].as_f64().unwrap()
                - dd.min(0.0).abs() * acceptance["drawdown_penalty_weight"].as_f64().unwrap()
        });
        let review_windows: BTreeSet<_> = rows.iter().filter(|row| row["accepted"] == false)
            .filter_map(|row| row["window_id"].as_u64()).collect();
        let reasons: BTreeSet<_> = rows.iter().filter_map(|row| row["acceptance_reasons"].as_str()).collect();
        let params = &rows[0]["semantic_combo"];
        let label = params.as_object().into_iter().flatten().map(|(name,value)| {
            format!("{name}={}", value.as_str().map(str::to_owned).unwrap_or_else(|| value.to_string()))
        }).collect::<Vec<_>>().join(" | ");
        json!({"combo_key":key,"candidate_key":key,"rows":rows,"label":label,"params":params,
            "mean_is_sharpe":mean_is,"mean_oos_sharpe":mean_oos,"mean_is_calmar":mean(&unique,"is_calmar"),
            "mean_oos_calmar":mean(&unique,"oos_calmar"),"oos_std":std,"max_drawdown":drawdown,
            "oos_is_ratio":ratio,"robust_score":score,"diagnostic_scope":"mean_of_distinct_window_accounts",
            "selected_window_count":unique.len(),"trade_count":null,"profit_factor":null,"win_rate":null,
            "accepted":review_windows.is_empty(),"review_status":if review_windows.is_empty() {"Pass"} else {"Review"},
            "selected_window_review_count":review_windows.len(),"acceptance_reasons":reasons,
            "selection_evidence":rows[0]["selection_evidence"],"wfa_pack_inclusion_reason":rows[0]["selection_evidence"],
            "representative_type":if fixed {"Fixed policy"} else {"IS Window Optimum"},
            "source":if fixed {"Configured policy"} else {"Walk-Forward IS optimization"}})
    }).collect();
    let portfolio = portfolio_summary(rows);
    let count = results.metadata["candidate_count"]
        .as_u64()
        .unwrap_or_default();
    let linked: BTreeSet<_> = rows.iter()
        .filter_map(|row| row["linked_backtest"]["run_id"].as_str()).collect();
    json!({"schema_version":"3.9","projection_revision":"saved_window_verdict.v4",
        "contract_id":"lo2cin4bt-app-wfa-dashboard-payload-v1","run_id":run,"objective":objective,
        "strategy_summary":summary,"rows":rows,"combo_groups":groups,
        "cluster_summary":{"clusters":[],"representatives":[]},"timeline":timeline,
        "portfolio_window_summary":portfolio,"stitched_oos":results.stitched,
        "batch_metadata":{"workflow":if fixed {"rolling_validation"} else {"window_is_optimization"},
            "source_workflows":[workflow],"row_contract":"selected_optimum_per_window",
            "source_run_id":if linked.len() == 1 {linked.first().copied()} else {None},
            "linked_backtest_run_ids":linked,"review_mode":"run_center_wfa","pack_strategy":null,
            "candidate_count":groups.len(),"search_candidate_count":count,"selected_parameter_set_count":groups.len(),
            "research_mode":if fixed {"fixed_policy_validation"} else if count == 1 {"fixed_parameter_validation"} else {"is_optimization"},
            "source_row_count":rows.len(),"selected_row_count":rows.len(),
            "diagnostic_row_count":results.diagnostics.len().min(500),"diagnostic_artifacts":sources.get(1..).unwrap_or_default(),
            "legacy_grid_detected":false,"actual_window_count":results.metadata["window_count"],
            "windowing":results.metadata["windowing"],"selection_outcomes":results.metadata["selection_outcomes"],
            "selection_constraints":results.metadata["selection_constraints"],"acceptance_config":acceptance,
            "selected_optimum_available":!rows.is_empty()},
        "diagnostic_rows":results.diagnostics.iter().take(500).collect::<Vec<_>>(),
        "truth_source_policy":{"schema_version":"truth_source_policy.v1","mode":"artifact_only",
            "source_refs_required":true,"silent_recompute_allowed":false,"warning_propagation":"required"},
        "truth_warnings":[],"generated_at":completed,"artifact_source_refs":sources})
}

#[derive(Default)]
struct AssetWindows {
    weights: Vec<f64>,
    last_weights: Vec<f64>,
    contribution: f64,
}

fn portfolio_summary(rows: &[Value]) -> Value {
    let mut allocation_by_window = Vec::new();
    let mut contribution_by_window = Vec::new();
    let mut assets = BTreeMap::<&str, AssetWindows>::new();
    for row in rows {
        let portfolio = &row["oos_portfolio"];
        let allocation = portfolio["allocation"].as_array().unwrap();
        let contribution = portfolio["contribution"].as_array().unwrap();
        let base = json!({"window_id":row["window_id"],"semantic_combo":row["semantic_combo"],
            "test_start_date":row["test_start_date"],"test_end_date":row["test_end_date"]});
        if !allocation.is_empty() {
            let mut item = base.clone();
            item.as_object_mut().unwrap().extend(json!({"avg_exposure":row["oos_avg_exposure"],
                "avg_holdings":row["oos_avg_holdings"],"active_rebalance_count":row["oos_rebalance_count"],
                "risk_gate_event_count":row["oos_risk_gate_event_count"],"weights":allocation}).as_object().unwrap().clone());
            allocation_by_window.push(item);
        }
        if !contribution.is_empty() {
            let mut item = base;
            item["contributions"] = json!(contribution);
            contribution_by_window.push(item);
        }
        for item in allocation {
            let asset = assets.entry(item["asset"].as_str().unwrap()).or_default();
            asset.weights.push(item["avg_weight"].as_f64().unwrap());
            asset
                .last_weights
                .push(item["last_weight"].as_f64().unwrap());
        }
        for item in contribution {
            assets
                .entry(item["asset"].as_str().unwrap())
                .or_default()
                .contribution += item["return_contribution"].as_f64().unwrap();
        }
    }
    let average = |values: &[f64]| {
        (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
    };
    let mut assets: Vec<_> = assets.into_iter().collect();
    assets.sort_by(|(_, a), (_, b)| b.contribution.abs().total_cmp(&a.contribution.abs()));
    let assets: Vec<_> = assets.into_iter().map(|(name, asset)| json!({
        "asset":name,"mean_avg_weight":average(&asset.weights),"mean_last_weight":average(&asset.last_weights),
        "active_windows":asset.weights.iter().filter(|weight| weight.abs() > 1e-12).count(),
        "return_contribution":asset.contribution,
    })).collect();
    json!({"is_portfolio_wfa":allocation_by_window.iter().any(|row| row["weights"].as_array().unwrap().len() > 1),
        "allocation_by_window":allocation_by_window,"contribution_by_window":contribution_by_window,"asset_summary":assets})
}

fn mean(rows: &[&Value], key: &str) -> Option<f64> {
    let mut count = 0;
    let sum = rows
        .iter()
        .filter_map(|row| row[key].as_f64())
        .inspect(|_| count += 1)
        .sum::<f64>();
    (count > 0).then(|| sum / f64::from(count))
}
