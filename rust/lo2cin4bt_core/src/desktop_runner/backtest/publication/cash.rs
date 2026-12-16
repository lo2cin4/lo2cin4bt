//! Verify the native cash result and publish its candidate-scoped artifacts.

use std::fs;
use std::path::{Path, PathBuf};

use arrow_array::{Float64Array, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Map, Value};

use super::super::super::selected_replay::{artifact, display, fenced, measure, relative};
use super::{
    charts::string, checkpoint, error, read_json, write_json, PublishInput, PublishedCandidates,
};

mod benchmark;
pub(in crate::desktop_runner) mod reports;
pub(super) use benchmark::{prepare as prepare_benchmark, Benchmark};

pub(super) fn is_cash(request: &Value) -> bool {
    request["simulation"]["cash_quantity_capability"].is_object()
}

pub(super) fn children(envelope: &Value) -> &[Value] {
    envelope["cash_results"]
        .as_array()
        .map_or_else(|| std::slice::from_ref(envelope), Vec::as_slice)
}

pub(super) fn publish_views(
    input: &PublishInput<'_>,
    managed: &Path,
    manifest: &Value,
    records: &mut Vec<Value>,
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    let mut paths = Vec::new();
    for (request, result) in input.requests.iter().zip(children(input.envelope)) {
        let id = string(&request["strategy"]["strategy_id"])?;
        let mut saved = CandidateArtifacts {
            app: input.app,
            root: managed,
            id,
            records,
            paths: &mut paths,
            canceled,
        };
        reports::publish_analysis(&mut saved, input.snapshot, &input.submission.run_id, result)?;
        reports::publish_market_views(&mut saved, input, manifest, request, result)?;
        benchmark::publish(&mut saved, input, request, result)?;
    }
    Ok(())
}

pub(in crate::desktop_runner) fn bind_stock_source(
    bundle: &Path,
    manifest: &Value,
    requests: &mut [Value],
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    let binding = &manifest["tables"]["stock_basis_action_evidence"]["stock_price_basis_policy"];
    for request in requests {
        let capability = &mut request["simulation"]["cash_quantity_capability"];
        let authoring = capability["stock_price_basis_policy"].clone();
        if authoring.is_null() && binding.is_null() {
            continue;
        }
        if let Some(mode) = authoring.get("basis_asof_policy") {
            let historical = crate::market_data_kernel::stock_receipts::historical(binding);
            if (mode == "historical_cutoff") != historical
                || (historical && authoring["basis_asof_date"] != binding["basis_asof"])
            {
                return Err("Requested basis_asof_policy or basis_asof_date differs from the sealed stock source".into());
            }
        } else if (crate::market_data_kernel::stock_receipts::historical(binding)
            || crate::market_data_kernel::stock_receipts::historical(&authoring)) && authoring != *binding
        {
            return Err("Bound historical stock policy differs from the sealed source".into());
        }
        if !binding.is_object()
            || !authoring.is_object()
            || [
                "provider_quote_basis",
                "decision_basis",
                "execution_transform",
                "source_unit_policy",
                "derived_price_normalization",
            ]
            .iter()
            .any(|key| authoring[key] != binding[key])
        {
            return Err("Cash stock policy differs from the sealed source".into());
        }
        // Receipts live alongside the sealed bundle and are committed with the run.
        let root = bundle.parent().ok_or("Missing source receipt root")?;
        use crate::market_data_kernel::stock_receipts::{location, receipts};
        for receipt in receipts(binding)? {
            let relative = location(receipt, root)?;
            let (_, hash) = measure(&fenced(root, &relative)?, canceled)?;
            if hash.trim_start_matches("sha256:") != string(&receipt["sha256"])? {
                return Err("Stock source receipt hash differs".into());
            }
        }
        capability["stock_price_basis_policy"] = binding.clone();
        if matches!(
            capability["schema_version"].as_str(),
            Some("cash_quantity_execution.v4" | "cash_quantity_execution.v5")
        ) {
            let mut policies = Map::new();
            for item in request["data_requirements"]["symbols"]
                .as_array()
                .ok_or("Missing stock instruments")?
            {
                let symbol = string(item)?;
                let cap = &request["simulation"]["cash_quantity_capability"];
                let overrides = &cap["instrument_policies"][symbol];
                if !overrides["stock_price_basis_policy"].is_null()
                    && overrides["stock_price_basis_policy"] != authoring
                {
                    return Err(
                        "Instrument stock policy requires an independent source binding".into(),
                    );
                }
                policies.insert(symbol.to_owned(), json!({"stock_price_basis_policy":binding,
                    "corporate_actions":overrides.get("corporate_actions").unwrap_or(&cap["corporate_actions"])}));
            }
            request["simulation"]["cash_quantity_capability"]["instrument_policies"] =
                Value::Object(policies);
        }
        request.as_object_mut().unwrap().remove("request_hash");
        request["request_hash"] = json!(crate::strategy_compiler::hash(request, false));
    }
    Ok(())
}

pub(super) fn collect<'a>(
    input: &PublishInput<'a>,
    managed: &Path,
    records: &mut Vec<Value>,
    canceled: &dyn Fn() -> bool,
) -> Result<PublishedCandidates<'a>, String> {
    let results = children(input.envelope);
    if results.len() != input.requests.len() {
        return Err("Cash result candidate count differs".into());
    }
    let output = managed.join("metricstracker");
    fs::create_dir(&output).map_err(error)?;
    let mut collected = PublishedCandidates {
        rows: Vec::new(),
        canonical_candidates: Vec::new(),
        index_rows: Vec::new(),
        reports: Vec::new(),
        hashes: Vec::new(),
        paths: json!({}),
        artifacts: Vec::new(),
        metadata: Value::Null,
        candidate_tables: Map::new(),
    };
    let mut validations = Map::new();
    for (request, result) in input.requests.iter().zip(results) {
        checkpoint(canceled)?;
        let id = string(&request["strategy"]["strategy_id"])?;
        let report = &result["cash_native_validation"];
        let ledger = &result["cash_ledger_result"];
        let valuation = &result["cash_valuation_result"];
        let performance = &result["cash_performance"];
        for section in [ledger, valuation, performance] {
            if section["candidate_id"] != id
                || section["request_hash"] != request["request_hash"]
                || section["source_bundle_id"] != input.sealed["bundle_id"]
                || section["source_content_hash"] != input.sealed["content_hash"]
            {
                return Err("Cash result differs from its request or sealed source".into());
            }
        }
        let series = &valuation["artifacts"]["valuation_series"];
        if report["status"] != "valid"
            || performance["result_hash"] != report["result_hash"]
            || performance["nav_source_sha256"] != series["sha256"]
            || valuation["series_complete"] != true
            || ledger["request_id"] != request["request_id"]
            || valuation["request_id"] != request["request_id"]
        {
            return Err("Cash native validation or valuation binding differs".into());
        }
        let mut saved = CandidateArtifacts {
            app: input.app,
            root: managed,
            id,
            records,
            paths: &mut collected.artifacts,
            canceled,
        };
        let metrics = &performance["metrics"];
        let native = saved.path(&metrics["Native_result_path"])?;
        if read_json(&native)? != crate::native_paths::cash_performance(performance) {
            return Err("Saved cash performance differs from the engine response".into());
        }
        saved.record(&native, "cash_performance.v1")?;
        let curve = saved.reference(&performance["equity_curve"], "cash_equity_curve.v1")?;
        let valuations = saved.reference(series, "cash_valuation_series.v1")?;
        let mark_count = string(&valuation["observed_mark_count"])?
            .parse::<usize>()
            .map_err(error)?;
        let (x, y, _) = nav(&curve, canceled)?;
        if x.len() != mark_count + 1 {
            return Err("Cash NAV projection lacks its opening cash anchor".into());
        }
        let financial = ledger["artifacts"]
            .as_object()
            .ok_or("Missing cash ledger artifacts")?;
        let first_financial = saved.records.len();
        for (role, reference) in financial {
            let kind = match role.as_str() {
                "financial_events" => "cash_financial_events.v1",
                "fill_lineage" => "cash_fill_lineage.v1",
                "execution_projection" => "cash_execution_projection.v1",
                _ => return Err(format!("Unexpected cash ledger artifact {role}")),
            };
            saved.reference(reference, kind)?;
        }
        let artifact_refs = saved.records[first_financial..].iter().map(|record| {
            json!({"artifact_type":record["artifact_type"],"path":record["relative_path"],
                "sha256":record["content_hash"].as_str().unwrap().trim_start_matches("sha256:"),"row_count":record["row_count"]})
        }).collect::<Vec<_>>();
        let stem = super::perpetual::storage_id(id);
        let path = output.join(format!("{stem}_metrics.parquet"));
        super::staged_file(&path, &fs::read(&curve).map_err(error)?)?
            .persist_noclobber(&path)
            .map_err(error)?;
        saved.record(&path, "metricstracker_parquet")?;
        let mut metadata = crate::native_paths::cash_performance(performance)["metrics"]
            .as_object()
            .ok_or("Missing native cash metrics")?
            .clone();
        metadata.extend(json!({"result_type":"cash_spot","Currency":performance["currency"],"Money_scale":performance["money_scale"],
            "Projection_policy":performance["projection_policy"]}).as_object().unwrap().clone());
        let path = output.join(format!("{stem}_metadata.json"));
        write_json(&path, &json!([metadata]))?;
        saved.record(&path, "metricstracker_metadata")?;

        let mut summary = valuation.clone();
        summary.as_object_mut().unwrap().remove("account_scope");
        for name in ["path", "manifest_path"] {
            summary["artifacts"]["valuation_series"]
                .as_object_mut()
                .unwrap()
                .remove(name);
        }
        if let Some(value) = ledger.get("realized_pnl_atoms") {
            summary["realized_pnl_atoms"] = value.clone();
        }
        let summary_path = native.with_file_name("cash_valuation_result.v1.json");
        write_json(&summary_path, &summary)?;
        let receipt = saved.record(&summary_path, "cash_valuation_result.v1")?;
        let mut manifest = summary.clone();
        for field in [
            "result_type",
            "artifacts",
            "terminal_position_open",
            "realized_pnl_atoms",
        ] {
            manifest.as_object_mut().unwrap().remove(field);
        }
        manifest["schema_version"] = json!("cash_valuation_result_manifest.v1");
        manifest["run_id"] = json!(input.submission.run_id);
        manifest["summary_sha256"] = receipt["content_hash"].clone();
        manifest["summary_size_bytes"] = receipt["size_bytes"].clone();
        manifest["valuation_series_sha256"] = series["sha256"].clone();
        manifest["valuation_series_manifest_sha256"] = series["manifest_sha256"].clone();
        let path = summary_path.with_file_name("cash_valuation_result.v1.manifest.json");
        write_json(&path, &manifest)?;
        saved.record(&path, "cash_valuation_result_manifest.v1")?;
        let tables =
            json!({"equity_curve":relative(input.app, &curve)?,"cash_valuation_series":relative(input.app, &valuations)?});
        let mut config = input.config.clone();
        config["resolved_params"] = request["workflow"]["resolved_parameters"].clone();
        collected.canonical_candidates.push(json!({"strategy_id":id,
            "request_id":request["request_id"],"request_hash":request["request_hash"],
            "source_bundle_id":input.sealed["bundle_id"],"source_content_hash":input.sealed["content_hash"],
            "config":config,"result_type":"cash_spot","table_paths":tables,"run_validation":{"result_validation":report}}));
        if results.len() == 1 {
            collected.paths = tables;
        }
        let mut header = valuation.clone();
        header.as_object_mut().unwrap().remove("artifacts");
        header.as_object_mut().unwrap().remove("account_scope");
        let ledger_validation = json!({"schema_version":"cash_ledger_validation.v1","status":"valid","run_id":input.submission.run_id,
            "candidate_id":id,"cash_ledger_status":ledger["status"],"realized_pnl_atoms":ledger["realized_pnl_atoms"],
            "source_bundle_id":ledger["source_bundle_id"],"source_content_hash":ledger["source_content_hash"],"performance_claims":false,
            "metrics_status":{"status":"unavailable","reason":"cash_ledger_only_no_performance"},"artifacts":artifact_refs});
        validations.insert(
            id.to_owned(),
            json!({"ledger":ledger_validation,"valuation":header,"native":report}),
        );
        let parameters = &request["workflow"]["resolved_parameters"];
        collected.index_rows.push(json!({"backtest_id":id,"strategy_id":id,"strategy_display_label":id,
            "result_type":"cash_ledger_only","performance_claims":false,"execution_backend":"rust_cash_ledger",
            "semantic_fields":[],"semantic_combo":{},"cash_valuation":header}));
        let mut row = Value::Object(metadata);
        row.as_object_mut().unwrap().extend(json!({
            "strategy_id":id,"backtest_id":id,"label":id,"result_type":"cash_spot","detail_available":true,
            "result_materialization":"full","semantic_combo":parameters,"final_equity":y.last(),
            "date_range_start":x.first(),"date_range_end":x.last(),
        }).as_object().unwrap().clone());
        for (field, metric) in [
            ("total_return", "Total_return"),
            ("cagr", "Annualized_return (CAGR)"),
            ("sharpe", "Sharpe"),
            ("sortino", "Sortino"),
            ("calmar", "Calmar"),
            ("max_drawdown", "Max_drawdown"),
            ("std", "Std"),
            ("annualized_std", "Annualized_std"),
            ("information_ratio", "Information_ratio"),
            ("excess_return", "Excess_return"),
            ("fill_count", "Fill_count"),
        ] {
            row[field] = metrics[metric].clone();
        }
        collected.rows.push(row);
        collected.hashes.push(string(&report["result_hash"])?);
        collected.reports.push(report);
    }
    let matrix = input.requests[0]["workflow"]["workflow_id"] == "parameter_matrix";
    let validations = Value::Object(validations);
    let validation = if matrix {
        json!({"schema_version":"cash_matrix_validation.v1","status":"valid","run_id":input.submission.run_id,
            "source_bundle_id":input.sealed["bundle_id"],"source_content_hash":input.sealed["content_hash"],
            "execution_counts":{"domain_count":input.requests[0]["workflow"]["combo_guard"]["domain_count"],
                "selected_count":results.len(),"executed_count":results.len()},"candidates":validations})
    } else {
        validations[string(&input.requests[0]["strategy"]["strategy_id"])?]["ledger"].clone()
    };
    let name = if matrix {
        "cash_matrix_validation"
    } else {
        "cash_ledger_validation"
    };
    let path = input.snapshot.join(format!("{name}.json"));
    write_json(&path, &validation)?;
    records.push(artifact(
        input.app,
        &path,
        &format!("{name}_json"),
        None,
        canceled,
    )?);
    Ok(collected)
}

struct CandidateArtifacts<'a> {
    app: &'a Path,
    root: &'a Path,
    id: &'a str,
    records: &'a mut Vec<Value>,
    paths: &'a mut Vec<String>,
    canceled: &'a dyn Fn() -> bool,
}

impl CandidateArtifacts<'_> {
    fn path(&self, value: &Value) -> Result<PathBuf, String> {
        let path = Path::new(string(value)?).canonicalize().map_err(error)?;
        fenced(self.root, path.strip_prefix(self.root).map_err(error)?)
    }

    fn record(&mut self, path: &Path, kind: &str) -> Result<Value, String> {
        let record = artifact(self.app, path, kind, Some(self.id), self.canceled)?;
        self.paths.push(string(&record["relative_path"])?.to_owned());
        self.records.push(record.clone());
        Ok(record)
    }

    fn reference(&mut self, reference: &Value, kind: &str) -> Result<PathBuf, String> {
        let path = self.path(&reference["path"])?;
        let record = self.record(&path, kind)?;
        compare_digest(&reference["sha256"], &record["content_hash"])?;
        if let Some(value) = reference.get("row_count") {
            let count = value.as_u64().or_else(|| value.as_str()?.parse().ok());
            if count.is_none() || count != record["row_count"].as_u64() {
                return Err(format!("Cash row count differs for {kind}"));
            }
        }
        if let Some(value) = reference.get("manifest_path") {
            let path = self.path(value)?;
            let record = self.record(&path, &kind.replace(".v1", "_manifest.v1"))?;
            if let Some(digest) = reference.get("manifest_sha256") {
                compare_digest(digest, &record["content_hash"])?;
            }
        }
        Ok(path)
    }
}

fn compare_digest(expected: &Value, observed: &Value) -> Result<(), String> {
    if string(expected)?.trim_start_matches("sha256:")
        != string(observed)?.trim_start_matches("sha256:")
    {
        return Err("Native cash artifact hash differs".into());
    }
    Ok(())
}

pub(super) type CashSeries = (Vec<String>, Vec<f64>, Option<Vec<f64>>);

pub(super) fn nav(path: &Path, canceled: &dyn Fn() -> bool) -> Result<CashSeries, String> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(path).map_err(error)?)
        .map_err(error)?;
    let mut benchmark = reader
        .schema()
        .index_of("BAH_Equity")
        .is_ok()
        .then(Vec::new);
    let mut time = Vec::new();
    let mut nav = Vec::new();
    for batch in reader.build().map_err(error)? {
        checkpoint(canceled)?;
        let batch = batch.map_err(error)?;
        fn column<'a, T: 'static>(
            batch: &'a arrow_array::RecordBatch,
            name: &str,
        ) -> Result<&'a T, String> {
            batch
                .column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<T>())
                .ok_or_else(|| format!("Cash metric column {name} is missing"))
        }
        time.extend(
            column::<StringArray>(&batch, "Time")?
                .iter()
                .map(|time| time.unwrap_or_default().to_owned()),
        );
        nav.extend(
            column::<Float64Array>(&batch, "Equity_value")?
                .values()
                .iter()
                .copied(),
        );
        if let Some(benchmark) = &mut benchmark {
            benchmark.extend(
                column::<Float64Array>(&batch, "BAH_Equity")?
                    .values()
                    .iter()
                    .copied(),
            );
        }
    }
    Ok((time, nav, benchmark))
}
