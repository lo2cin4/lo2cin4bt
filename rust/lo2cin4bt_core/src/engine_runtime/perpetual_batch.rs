//! Normal Matrix batch delegates each candidate to the sole perpetual producer.
//! This is native result production; public admission/index/UI remain coupled gates.
use super::*;
use crate::engine_request::RunScopeId;
use serde_json::json;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;

fn invalid(message: &str) -> EngineRuntimeError {
    EngineRuntimeError::InvalidRequest(format!("perpetual_batch: {message}"))
}

pub(super) fn execute(
    input: EngineRequestBatchExecutionV3Input,
    plans: &[CompiledRoutePlan],
    request_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    let summary_only = input.result_materialization == ResultMaterializationV1::SummaryOnly;
    let root = input
        .artifact_output_dir
        .as_deref()
        .filter(|path| !path.is_empty())
        .ok_or_else(|| invalid("managed artifact root required"))?;
    let run_id = input
        .artifact_run_id
        .as_deref()
        .ok_or_else(|| invalid("run identity required"))?;
    if !Path::new(root).is_dir() {
        return Err(invalid("managed artifact root must exist"));
    }
    const METADATA_BUDGET: usize = 64 * 1024 * 1024;
    if input.engine_requests.len() > 65536
        || crate::engine_service::serialized_json_size(&input.engine_requests)
            .map_err(|error| invalid(&error.to_string()))?
            > METADATA_BUDGET
    {
        return Err(invalid("candidate metadata budget exceeded"));
    }
    let first = input
        .engine_requests
        .first()
        .ok_or_else(|| invalid("empty candidate set"))?;
    let mut candidate_ids = BTreeSet::new();
    let mut request_ids = BTreeSet::new();
    // Validate the complete batch before creating output or executing any account.
    for (index, request) in input.engine_requests.iter().enumerate() {
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        if !matches!(
            request.workflow.run_scope,
            RunScopeId::MatrixBatch
                | RunScopeId::ValidationTrainWindow
                | RunScopeId::ValidationTestWindow
        ) || request.workflow.workflow_id != first.workflow.workflow_id
            || request.workflow.run_scope != first.workflow.run_scope
            || request.workflow.window != first.workflow.window
            || request.data_requirements.symbols
                != input.market_data_bundle.execution_stream.symbols
            || !candidate_ids.insert(request.strategy.strategy_id.clone())
            || !request_ids.insert(request.request_id.clone())
        {
            return Err(invalid(
                "requires unique candidates on one workflow/scope/source/window",
            ));
        }
        crate::perpetual_result_artifacts::check_context(request, run_id)?;
        crate::perpetual_result_artifacts::check_context(
            request,
            &format!("{run_id}_candidate_{index:06}"),
        )?;
        validate_sealed_execution_identity_request(request)?;
        request
            .validate()
            .map_err(|error| invalid(&error.to_string()))?;
    }
    let workers = if summary_only {
        candidate_workers::width(input.engine_requests.len(), input.market_data_bundle.tables.execution_rows.row_count as u64)
    } else {
        1
    };
    candidate_workers::ordered(0..input.engine_requests.len(), workers, canceled, progress,
        &|index, canceled, progress| {
        let request = &input.engine_requests[index];
        let source_progress=|table:&str,rows:usize|progress(json!({"request_id":request_id,"stage":"backtester","phase":"source_replay","operation_phase":"perpetual_batch_preflight","table_id":table,"rows_processed":rows,"candidate_prepared":index,"candidate_completed":0,"candidate_total":input.engine_requests.len()}));
        let source_phase=|operation:&str,state:&str|progress(json!({"request_id":request_id,"stage":"backtester","phase":"source_preparation_work","operation_phase":"perpetual_batch_preflight","operation":operation,"state":state,"candidate_prepared":index,"candidate_completed":0,"candidate_total":input.engine_requests.len()}));
        crate::perpetual_request_contract::prepare_with_control(
            request,
            &input.market_data_bundle,
            &input.market_data_bundle_root,
            Some(crate::runtime_market_data_view::RuntimeReplayControl {canceled,progress:&source_progress,phase_progress:&source_phase}),
        )?
        .prepare_source_validation_retained(summary_only).map(|_| ())
    }, |_, ()| Ok(()))?;
    let batch_root = Path::new(root).join(format!("perpetual_batch_{run_id}"));
    if batch_root.exists() {
        return Err(invalid("existing batch output cannot be replaced"));
    }
    std::fs::create_dir(&batch_root).map_err(|error| invalid(&error.to_string()))?;
    let batch_root_text = batch_root.to_string_lossy().into_owned();
    let total = input.engine_requests.len();
    let mut results = Vec::with_capacity(total);
    let mut paths: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut candidates = Vec::with_capacity(total);
    let mut result_metadata_bytes = 0usize;
    candidate_workers::ordered(0..total, workers, canceled, progress, &|index, canceled, progress| {
        let request = &input.engine_requests[index];
        let candidate_run_id = format!("{run_id}_candidate_{index:06}");
        let candidate_progress = |mut value: Value| {
            value["request_id"] = json!(request_id);
            value["candidate_completed"] = json!(index);
            value["candidate_total"] = json!(total);
            progress(value);
        };
        if summary_only {
            request
                .validate_v3_with_plan(plans[index])
                .map_err(runtime_request_error)?;
            let mut result = crate::perpetual_result_artifacts::execute_summary_with_observer(
                request,
                &input.market_data_bundle,
                &input.market_data_bundle_root,
                &batch_root_text,
                &candidate_run_id,
                canceled,
                &|rows| candidate_progress(json!({"rows_processed":rows})),
                Some(&candidate_progress),
            )?;
            attach_execution_identities(
                &mut result,
                std::slice::from_ref(request),
                &input.market_data_bundle.seal.content_hash,
                false,
            )?;
            Ok(result)
        } else {
            execute_planned(
                EngineRequestExecutionV3Input {
                    engine_request: request.clone(),
                    market_data_bundle: input.market_data_bundle.clone(),
                    market_data_bundle_root: input.market_data_bundle_root.clone(),
                    artifact_output_dir: Some(batch_root_text.clone()),
                    artifact_run_id: Some(candidate_run_id.clone()),
                },
                plans[index],
                ResultMaterializationV1::Full,
                canceled,
                &|mut value| {
                    value["request_id"] = json!(request_id);
                    value["candidate_completed"] = json!(index);
                    value["candidate_total"] = json!(total);
                    progress(value);
                },
            )
        }
    }, |index, result| {
        let candidate_run_id = format!("{run_id}_candidate_{index:06}");
        // The envelope, locator candidates and path index coexist until the
        // batch is complete. Bound their total rather than just candidate count.
        let bytes = crate::engine_service::serialized_json_size(&result)
            .map_err(|error| invalid(&error.to_string()))?;
        result_metadata_bytes = bytes
            .checked_mul(3)
            .and_then(|bytes| result_metadata_bytes.checked_add(bytes))
            .ok_or_else(|| invalid("result metadata budget overflow"))?;
        if result_metadata_bytes > METADATA_BUDGET {
            return Err(invalid(
                "result metadata budget exceeded; batch was not published",
            ));
        }
        let native = &result["perpetual_backtest_result"];
        let tables = native["artifacts"]
            .as_object()
            .ok_or_else(|| invalid("native artifacts missing"))?;
        for (role, reference) in tables {
            paths.entry(role.clone()).or_default().push(
                reference["path"]
                    .as_str()
                    .ok_or_else(|| invalid("native artifact path missing"))?
                    .to_owned(),
            );
        }
        let mut candidate =
            json!({"candidate_id":native["candidate_id"],"candidate_index":index,"tables":tables});
        if summary_only {
            let path = batch_root
                .join(format!("perpetual_{candidate_run_id}"))
                .join("perpetual_backtest_result.v1.json");
            candidate["result_materialization"] = json!("summary_only");
            candidate["detail_available"] = json!(false);
            candidate["summary_path"] = json!(crate::native_paths::key(&path));
            candidate["summary_sha256"] = json!(crate::perpetual_result_artifacts::hash_file(
                &path, canceled
            )?);
            candidate["request_hash"] = native["request_hash"].clone();
            candidate["source_content_hash"] = native["source_content_hash"].clone();
            candidate["execution_spec"] = native["execution_spec"].clone();
        }
        candidates.push(candidate);
        results.push(result);
        progress(json!({"request_id":request_id,"stage":"backtester",
            "candidate_completed":index+1,"candidate_total":total,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339()}));
        Ok(())
    })?;
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    let locator = crate::artifact_tables::shared_locator_manifest(run_id, &paths, candidates);
    let locator_path = batch_root.join("candidate_detail_locator.json");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&locator_path)
        .map_err(|error| invalid(&error.to_string()))?;
    file.write_all(
        &serde_json::to_vec_pretty(&locator).map_err(|error| invalid(&error.to_string()))?,
    )
    .map_err(|error| invalid(&error.to_string()))?;
    file.sync_all()
        .map_err(|error| invalid(&error.to_string()))?;
    Ok(
        json!({"schema_version":"perpetual_batch_execution.v1","candidate_count":total,
        "accounting_backend":"rust_perpetual_account","results":results,
        "artifact_bundle":{"schema_version":"shared_result_artifact_bundle.v1",
            "run_id":run_id,"candidate_count":total,"locator_path":locator_path},
        "result_table_kernel":"rust_arrow_parquet_bundle.v1"}),
    )
}
