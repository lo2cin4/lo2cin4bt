use super::*;

pub(super) fn strategy_reference<'a>(
    root: &Path,
    compiler: &strategy_compiler::Compiler,
    config: &'a Value,
) -> Result<Option<&'a str>, AdmissionError> {
    if config["schema_version"] != "wfa_run" {
        return Ok(None);
    }
    let optimizer = &config["optimizer"];
    let optuna = optimizer["type"]
        .as_str()
        .is_some_and(|name| name.trim().eq_ignore_ascii_case("optuna"))
        || !optimizer["optuna"].is_null();
    if !optuna {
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
        if !response["result"]["strategy_run_path"].is_string() {
            return Err(AdmissionError::invalid(
                response["error"]["message"]
                    .as_str()
                    .unwrap_or("Invalid WFA configuration."),
            ));
        }
    }
    config["strategy_run_path"]
        .as_str()
        .map(str::trim)
        .filter(|reference| !reference.is_empty())
        .map(Some)
        .ok_or_else(|| AdmissionError::invalid("Missing WFA strategy_run_path."))
}

impl Scheduler {
    /// The shared dispatcher owns native completion and only returns control
    /// to the worker lane for a typed fallback.
    pub(super) async fn dispatch_wfa(
        &self,
        id: &str,
        root: &Path,
        submission: &Submission,
    ) -> Result<bool, String> {
        self.dispatch_native_config(id, root, submission, "wfa", "desktop_wfa_execute")
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn canceled_wfa_does_not_dispatch() {
        let (_ready, readiness) = watch::channel(false);
        let scheduler = Scheduler::new("127.0.0.1:1".parse().unwrap(), readiness, "test", "test");
        let root = tempfile::tempdir().unwrap();
        let submission = || Submission {
            module: "wfa".into(),
            config_paths: vec!["missing.json".into()],
        };
        let (batch, _) = scheduler.enqueue(
            root.path().to_owned(),
            submission(),
            vec![json!({"module":"wfa", "status":"queued", "label":"test"})],
        );
        let id = batch["batch_id"].as_str().unwrap();
        assert_eq!(scheduler.cancel(id).status(), StatusCode::OK);
        assert!(scheduler
            .dispatch_wfa(id, root.path(), &submission())
            .await
            .unwrap());
        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.batches[id].snapshot["status"], "canceled");
        assert!(state.batches[id].snapshot["jobs"][0]["run_id"].is_null());
        assert!(!root.path().join("outputs/app").exists());
    }
}
