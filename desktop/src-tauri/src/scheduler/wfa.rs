use super::*;

use crate::strategy_sources::{unsupported_search, UNSUPPORTED_SEARCH};

pub(super) fn strategy_reference<'a>(
    root: &Path,
    compiler: &strategy_compiler::Compiler,
    config: &'a Value,
) -> Result<&'a str, AdmissionError> {
    if unsupported_search(config).is_some() {
        return Err(AdmissionError(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_wfa",
            UNSUPPORTED_SEARCH.into(),
        ));
    }
    if config["schema_version"] != "wfa_run" {
        return Err(AdmissionError::invalid(
            "Use a wfa_run wrapper with strategy_run_path.",
        ));
    }
    let reference = config["strategy_run_path"]
        .as_str()
        .map(str::trim)
        .filter(|reference| !reference.is_empty())
        .ok_or_else(|| AdmissionError::invalid("Missing WFA strategy_run_path."))?;
    let response = compiler
        .request(root, "validate_wfa_config", config.clone())
        .map_err(|failure| match failure {
            strategy_compiler::Failure::Unavailable(message) => AdmissionError(
                StatusCode::SERVICE_UNAVAILABLE,
                "engine_unavailable",
                message,
            ),
            _ => AdmissionError::invalid("Invalid WFA configuration."),
        })?;
    if response["result"]["strategy_run_path"] != reference {
        return Err(AdmissionError::invalid(
            response["error"]["message"]
                .as_str()
                .unwrap_or("Invalid WFA configuration."),
        ));
    }
    Ok(reference)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn canceled_wfa_does_not_dispatch() {
        let scheduler = Scheduler::for_test();
        let root = tempfile::tempdir().unwrap();
        let submission = || AdmittedBatch::fixture("wfa", &["missing.json"]);
        let (batch, _) = scheduler.enqueue(
            root.path().to_owned(),
            submission(),
            vec![json!({"module":"wfa", "status":"queued", "label":"test"})],
        );
        let id = batch["batch_id"].as_str().unwrap();
        assert_eq!(scheduler.cancel(id).status(), StatusCode::OK);
        scheduler
            .execute_configs(id, root.path().to_owned(), submission())
            .await
            .unwrap();
        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.batches[id].snapshot["status"], "canceled");
        assert!(state.batches[id].snapshot["jobs"][0]["run_id"].is_null());
        assert!(!root.path().join("outputs/app").exists());
    }
}
