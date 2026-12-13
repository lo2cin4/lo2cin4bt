use std::path::Path;

use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::super::super::selected_replay::{artifact, display, fenced, measure};
use super::{
    charts::string, checkpoint, detail_index, error, read_json, write_json, PublishInput,
    PublishedCandidates,
};

const RESULT: &str = "perpetual_backtest_result.v1";

pub(in crate::desktop_runner) fn storage_id(candidate: &str) -> String {
    let mut safe = String::new();
    for part in candidate
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|part| !part.is_empty())
    {
        if !safe.is_empty() {
            safe.push('_');
        }
        safe.push_str(part);
    }
    let digest = format!("{:x}", Sha256::digest(candidate.as_bytes()));
    format!(
        "{}_{}",
        safe[..safe.len().min(79)].trim_end_matches('_'),
        &digest[..16]
    )
}

pub(super) fn children(envelope: &Value) -> &[Value] {
    envelope["results"]
        .as_array()
        .map_or_else(|| std::slice::from_ref(envelope), Vec::as_slice)
}

/// The optional reporting benchmark does not restrict the scored execution grid.
/// Match Autorunner's legacy coverage binding over the actual sealed session labels.
pub(super) fn bind_scoring_window(
    bundle: &Path,
    manifest: &Value,
    requests: &mut [Value],
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
    let request = &requests[0];
    let window = &request["workflow"]["window"];
    let data = &request["data_requirements"];
    let label = |value: &Value| {
        value
            .as_str()
            .map(|text| text.split('T').next().unwrap().to_owned())
    };
    let start = label(&window["start"]).or_else(|| label(&data["start_date"]));
    let end = label(&window["end"]).or_else(|| label(&data["end_date"]));
    let path = fenced(
        bundle,
        Path::new(string(&manifest["tables"]["execution_rows"]["path"])?),
    )?;
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).map_err(error)?)
            .map_err(error)?;
    let column = reader.schema().index_of("session_label").map_err(error)?;
    let projection = ProjectionMask::roots(reader.parquet_schema(), [column]);
    let mut source_start = None;
    let mut effective_start = None;
    let mut effective_end = None;
    for batch in reader.with_projection(projection).build().map_err(error)? {
        checkpoint(canceled)?;
        let batch = batch.map_err(error)?;
        let labels = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .ok_or("Invalid execution session labels")?;
        for session in labels.iter().flatten() {
            source_start.get_or_insert_with(|| session.to_owned());
            if start.as_deref().is_none_or(|bound| session >= bound)
                && end.as_deref().is_none_or(|bound| session <= bound)
            {
                effective_start.get_or_insert_with(|| session.to_owned());
                if effective_end.as_deref() != Some(session) {
                    effective_end = Some(session.to_owned());
                }
            }
        }
    }
    let start =
        effective_start.ok_or("Evaluation interval has no execution sessions in request")?;
    let history = label(&window["history_start"])
        .filter(|history| history <= &start)
        .or(source_start)
        .ok_or("Missing sealed execution history")?;
    let window = json!({"history_start":history,"start":start,"end":effective_end});
    for request in requests {
        request["workflow"]["window"] = window.clone();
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
    let PublishInput {
        app,
        requests,
        envelope,
        sealed,
        ..
    } = *input;
    let results = children(envelope);
    let bundle = &envelope["artifact_bundle"];
    let storage = string(&bundle["run_id"])?;
    if results.len() != requests.len() || bundle["candidate_count"] != results.len() {
        return Err("Perpetual response candidate count differs".into());
    }
    let mut rows = Vec::with_capacity(results.len());
    let mut candidates = Vec::with_capacity(results.len());
    let mut index_rows = Vec::with_capacity(results.len());
    let mut reports = Vec::with_capacity(results.len());
    let mut hashes = Vec::with_capacity(results.len());
    let mut artifacts = Vec::new();
    let mut tables = Map::new();
    let matrix = requests[0]["workflow"]["workflow_id"] == "parameter_matrix";
    let batch_root = if matrix {
        managed.join(format!("perpetual_batch_{storage}"))
    } else {
        managed.to_owned()
    };
    for (index, (request, child)) in requests.iter().zip(results).enumerate() {
        checkpoint(canceled)?;
        let native = &child["perpetual_backtest_result"];
        let report = &child["result_validation"];
        let id = string(&request["strategy"]["strategy_id"])?;
        let storage_child = if matrix {
            format!("{storage}_candidate_{index:06}")
        } else {
            storage.to_owned()
        };
        let owner = batch_root.join(format!("perpetual_{storage_child}"));
        if report["status"] != "valid"
            || native["candidate_id"] != id
            || native["request_id"] != request["request_id"]
            || native["request_hash"] != request["request_hash"]
            || native["source_bundle_id"] != sealed["bundle_id"]
            || native["source_content_hash"] != sealed["content_hash"]
            || native["execution_spec"] != request["simulation"]["perpetual_execution_spec"]
            || native["run_id"] != storage_child
            || !crate::native_paths::matches(&native["locator_path"],&owner.join("candidate_detail_locator.json"))
        {
            return Err(
                "Perpetual response identity differs from its request or sealed source".into(),
            );
        }
        let result_path = owner.join(format!("{RESULT}.json"));
        if read_json(&result_path)? != *native {
            return Err("Saved perpetual result differs from engine response".into());
        }
        let mut paths = Map::new();
        for (role, reference) in native["artifacts"]
            .as_object()
            .ok_or("Missing perpetual artifacts")?
        {
            let file = owner.join(format!("{role}.parquet"));
            let kind = format!("perpetual_{}.v1", role.trim_start_matches("perpetual_"));
            let record = artifact(app, &file, &kind, Some(id), canceled)?;
            if !crate::native_paths::matches(&reference["path"],&file)
                || reference["sha256"] != record["content_hash"]
                || reference["row_count"] != record["row_count"]
            {
                return Err(format!("Perpetual artifact differs for {role}"));
            }
            paths.insert(role.clone(), record["relative_path"].clone());
            let parts = tables.entry(role.clone()).or_insert_with(|| json!([]));
            parts.as_array_mut().unwrap().push(json!({"path":display(&file),"content_hash":record["content_hash"],
                "byte_count":record["size_bytes"],"total_row_count":record["row_count"],"row_count":record["row_count"]}));
            artifacts.push(string(&record["relative_path"])?.to_owned());
            records.push(record);
        }
        let mode = native["result_materialization"].as_str().unwrap_or("full");
        let (file, kind) = match mode {
            "summary_only" if paths.is_empty() => (
                owner.join("normal_execution_result.json"),
                "perpetual_execution_envelope.v1",
            ),
            "full" if !paths.is_empty() => {
                (owner.join("period.sqlite"), "perpetual_account_journal.v1")
            }
            _ => return Err("Invalid perpetual materialization".into()),
        };
        let extra = artifact(app, &file, kind, Some(id), canceled)?;
        if mode == "full"
            && (native["journal_sha256"] != extra["content_hash"]
                || !crate::native_paths::matches(&native["journal_path"],&file))
        {
            return Err("Perpetual journal identity differs".into());
        }
        for record in [
            artifact(app, &result_path, RESULT, Some(id), canceled)?,
            extra,
        ] {
            artifacts.push(string(&record["relative_path"])?.to_owned());
            records.push(record);
        }
        let params = &request["workflow"]["resolved_parameters"];
        let summary = &native["summary"];
        let performance = &summary["performance"];
        let final_equity = if mode == "summary_only" {
            summary["final_equity"].clone()
        } else {
            let (time, equity) = nav(
                &app.join(string(&paths["execution_equity_curve"])?),
                canceled,
            )?;
            if time.is_empty() {
                return Err("Missing perpetual NAV observations".into());
            }
            equity.into_iter().last().unwrap()
        };
        rows.push(json!({"backtest_id":id,"strategy_id":id,"label":id,
            "result_type":"usdt_perpetual","result_materialization":mode,"detail_available":mode == "full",
            "final_equity":final_equity,"total_return":performance["Total_return"],"cagr":performance["Annualized_return (CAGR)"],
            "sharpe":performance["Sharpe"],"sortino":performance["Sortino"],"calmar":performance["Calmar"],
            "max_drawdown":performance["Max_drawdown"],"trade_count":null,"fill_count":summary["actual_fills"],
            "closed_trade_statistics_available":summary["closed_trade_statistics_available"],"execution_backend":"rust_perpetual_account",
            "semantic_combo":params,"semantic_fields":[],"result_validation":report,"perpetual_summary":summary,
            "candidate_detail_artifact":{"schema_version":"candidate_artifact_descriptor.v1",
                "contract_id":"lo2cin4bt.candidate_detail_artifact.v1","artifact_type":"backtest_candidate_detail",
                "storage_mode":"shared_columnar","run_id":input.submission.run_id,"storage_run_id":storage,"candidate_id":id,
                "index_schema":"candidate_detail_index.v1","index_ref":{"candidate_id":id,"candidate_index":null}},
            "candidate_detail_locator":{"schema_version":"candidate_detail_locator.v1","contract_id":"lo2cin4bt.candidate_detail_locator.v1",
                "run_id":input.submission.run_id,"candidate_id":id,"reader":"shared_backtest_detail_reader.v1",
                "source":"managed_rust_result_tables","status":"source_tables_ready"}}));
        index_rows.push(json!({"backtest_id":id,"strategy_id":id,"strategy_display_label":rows[index]["label"],
            "result_type":"usdt_perpetual","semantic_combo":params,"semantic_fields":[],"execution_backend":"rust_perpetual_account"}));
        candidates.push(
            json!({"strategy_id":id,"run_validation":{"status":"valid","result_validation":report,
            "accounting_backend":"rust_perpetual_account"},"table_paths":paths}),
        );
        hashes.push(string(&report["result_hash"])?);
        reports.push(report);
    }
    let locator = Path::new(string(&bundle["locator_path"])?);
    let expected = if matrix {
        batch_root.join("candidate_detail_locator.json")
    } else {
        managed.join(format!("perpetual_{storage}/candidate_detail_locator.json"))
    };
    if !crate::native_paths::matches(&json!(locator),&expected) && locator != Path::new(&display(&expected)) {
        return Err("Perpetual locator owner differs".into());
    }
    let index = detail_index::write(app, &expected, storage, results.len(), &tables, canceled)?;
    artifacts.insert(0, string(&index.metadata["index_path"])?.to_owned());
    records.push(index.record);
    let bundle_paths = if matrix {
        json!({})
    } else {
        candidates[0]["table_paths"].clone()
    };
    Ok(PublishedCandidates {
        rows,
        canonical_candidates: candidates,
        index_rows,
        reports,
        hashes,
        paths: bundle_paths,
        artifacts,
        metadata: index.metadata,
        candidate_tables: index.tables,
    })
}

pub(super) fn nav(
    path: &Path,
    canceled: &dyn Fn() -> bool,
) -> Result<(Vec<Value>, Vec<Value>), String> {
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(path).map_err(error)?,
    )
    .map_err(error)?
    .build()
    .map_err(error)?;
    let (mut times, mut equity) = (Vec::new(), Vec::new());
    for batch in reader {
        checkpoint(canceled)?;
        let batch = batch.map_err(error)?;
        let time = batch
            .column_by_name("Time")
            .ok_or("Missing perpetual NAV timestamps")?;
        let nav = batch
            .column_by_name("Equity_value")
            .ok_or("Missing perpetual NAV values")?;
        for index in 0..batch.num_rows() {
            times.push(crate::detail::detail_arrow_value(time.as_ref(), index)?);
            equity.push(crate::detail::detail_arrow_value(nav.as_ref(), index)?);
        }
    }
    Ok((times, equity))
}

pub(super) fn replay_evidence(
    app: &Path,
    snapshot: &Path,
    manifest: &Path,
    requests: &[Value],
    sealed: &Value,
    records: &mut Vec<Value>,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let collection = snapshot.join("resolved_engine_requests.json");
    write_json(&collection, &json!(requests))?;
    let record = artifact(
        app,
        &collection,
        "engine_request_collection.v2",
        None,
        canceled,
    )?;
    let relative = record["relative_path"].clone();
    records.push(record);
    let bundle = manifest.parent().ok_or("Missing bundle directory")?;
    let bundle = display(bundle.strip_prefix(app).map_err(error)?).replace('\\', "/") + "/";
    let inputs: Vec<_> = records.iter().filter(|record| record["relative_path"] == relative ||
        record["relative_path"].as_str().is_some_and(|name| name.starts_with(&bundle)))
        .map(|record| json!({"relative_path":record["relative_path"],"content_hash":record["content_hash"]})).collect();
    let binary = std::env::current_exe().map_err(error)?;
    let (_, hash) = measure(&binary, canceled)?;
    Ok(
        json!({"replay_request_collection":relative,"immutable_inputs":inputs,
        "immutable_provenance":{"native_sha256":&hash[7..],"source_bundle_id":sealed["bundle_id"],"source_content_hash":sealed["content_hash"]}}),
    )
}
