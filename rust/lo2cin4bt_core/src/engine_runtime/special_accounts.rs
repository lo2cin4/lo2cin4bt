use super::*;

pub(super) fn run_multivenue_perpetual(
    input: EngineRequestExecutionV3Input,
    canceled: &dyn Fn() -> bool,
) -> Result<Value,EngineRuntimeError> {
    use crate::perpetual_portfolio as portfolio;
    input.engine_request.validate_v3_preparation().map_err(runtime_request_error)?;
    validate_sealed_execution_identity_request(&input.engine_request)?;
    let plan=portfolio::request_plan(&input.engine_request)
        .map_err(|e|EngineRuntimeError::InvalidRequest(e.to_string()))?
        .ok_or_else(||EngineRuntimeError::InvalidRequest("missing wallet portfolio plan".into()))?;
    let evidence=portfolio::evidence(&plan,&input.market_data_bundle)
        .map_err(|e|EngineRuntimeError::InvalidBundle(e.to_string()))?;
    crate::market_data_kernel::replay_market_data_bundle_v3_with_cancellation(
        crate::market_data_kernel::MarketDataBundleV3ReplayInput{manifest:input.market_data_bundle.clone(),
            bundle_root:input.market_data_bundle_root,batch_rows:crate::market_data_kernel::MAX_BATCH_ROWS},canceled,
    ).map_err(|e|if canceled(){EngineRuntimeError::Canceled}else{EngineRuntimeError::InvalidBundle(e)})?;
    let context=format!("multivenue_perpetual.v1:{}:{}",portfolio::exact_digest(&plan)
        .map_err(|e|EngineRuntimeError::InvalidRequest(e.to_string()))?,input.market_data_bundle.seal.content_hash);
    let io_error=|e:std::io::Error|EngineRuntimeError::Accounting(format!("wallet portfolio artifact: {e}"));
    let target=input.artifact_output_dir.as_deref().map(std::path::Path::new)
        .map(std::path::Path::canonicalize).transpose().map_err(io_error)?;
    let temp=match &target {Some(dir)=>tempfile::tempdir_in(dir),None=>tempfile::tempdir()}.map_err(io_error)?;
    let staged=temp.path().join("journal.sqlite");
    let mut response=portfolio::execute(&plan,evidence,context.as_bytes(),&staged,canceled)
        .map_err(|e|if canceled(){EngineRuntimeError::Canceled}else{EngineRuntimeError::Accounting(e.to_string())})?;
    response["schema_version"]=serde_json::json!("multivenue_perpetual_result.v1");
    response["source_content_hash"]=serde_json::json!(input.market_data_bundle.seal.content_hash);
    response["request_hash"]=serde_json::json!(input.engine_request.request_hash);
    if let Some(dir)=target {
        if canceled(){return Err(EngineRuntimeError::Canceled);}
        let id=portfolio::exact_digest(&context).map_err(|e|EngineRuntimeError::Accounting(e.to_string()))?;
        let path=dir.join(format!("wallets-{id}.sqlite"));
        std::fs::hard_link(&staged,&path).map_err(io_error)?;
        response["journal_path"]=serde_json::json!(path);
    }
    Ok(response)
}

pub(super) fn run_expiring_futures(
    input: EngineRequestExecutionV3Input,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, EngineRuntimeError> {
    use crate::expiring_futures as lifecycle;
    input.engine_request.validate_v3_preparation().map_err(runtime_request_error)?;
    validate_sealed_execution_identity_request(&input.engine_request)?;
    let plan = lifecycle::request_plan(&input.engine_request)
        .map_err(|e| EngineRuntimeError::InvalidRequest(e.into()))?
        .ok_or_else(|| EngineRuntimeError::InvalidRequest("missing futures plan".into()))?;
    let bound = lifecycle::replay_sealed(
        &plan, &input.market_data_bundle, &input.market_data_bundle_root, canceled,
    ).map_err(|error| {
        if canceled() {
            EngineRuntimeError::Canceled
        } else if error.code() == lifecycle::SESSION_CUTOFF_CODE {
            EngineRuntimeError::InvalidFuturesSessionCutoff(error.to_string())
        } else {
            EngineRuntimeError::InvalidBundle(error.to_string())
        }
    })?;
    let context = format!("expiring_futures.v1:{}:{}", lifecycle::exact_digest(&plan).map_err(|e| EngineRuntimeError::InvalidRequest(e.into()))?,
        input.market_data_bundle.seal.content_hash);
    let io_error = |e: std::io::Error| EngineRuntimeError::Accounting(format!("futures artifact: {e}"));
    let output = input.artifact_output_dir.as_deref().map(std::path::Path::new)
        .map(std::path::Path::canonicalize).transpose().map_err(io_error)?;
    let temp = match &output {
        Some(dir) => tempfile::tempdir_in(dir),
        None => tempfile::tempdir(),
    }.map_err(io_error)?;
    let staged = temp.path().join("journal.sqlite");
    let (head, result) = lifecycle::execute(bound,context.as_bytes(),&staged,canceled)
        .map_err(|e| if canceled() { EngineRuntimeError::Canceled } else { EngineRuntimeError::Accounting(e.into()) })?;
    let mut response = serde_json::json!({
        "schema_version":"expiring_futures_execution_result.v1",
        "terminal":result,"journal_head":head,"source_content_hash":input.market_data_bundle.seal.content_hash,
        "request_hash":input.engine_request.request_hash,"result_validation":{"status":"valid","checks":["economic_replay","exact_postings","wallet_balance"]},
    });
    if let Some(dir) = output {
        if canceled() { return Err(EngineRuntimeError::Canceled); }
        let digest = lifecycle::exact_digest(&context).map_err(|e| EngineRuntimeError::Accounting(e.into()))?;
        let dest = dir.join(format!("futures-{digest}.sqlite"));
        std::fs::hard_link(&staged,&dest).map_err(io_error)?;
        response["journal_path"] = serde_json::json!(dest);
    }
    Ok(response)
}
