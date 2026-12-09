use super::*;

impl Scheduler {
    pub(super) async fn check_backtest_dispatch(
        &self,
        id: &str,
        root: &Path,
        submission: &Submission,
    ) -> Result<(), String> {
        let [config] = submission.config_paths.as_slice() else {
            return Ok(());
        };
        {
            let state = self.state.lock().unwrap();
            let batch = &state.batches[id];
            if batch.cancel || batch.snapshot["jobs"][0]["module"] != "autorunner" {
                return Ok(());
            }
        }
        let root = root.to_owned();
        let config = PathBuf::from(config);
        let scheduler = self.clone();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let canceled = || scheduler.state.lock().unwrap().batches[&id].cancel;
            if canceled() {
                return Ok(());
            }
            let canonical = catalog::display_path(&config).map_err(|error| error.to_string())?;
            let repo = catalog::display_path(&root).map_err(|error| error.to_string())?;
            if canonical != config || !canonical.starts_with(repo) {
                return Err("Batch config location changed after admission.".into());
            }
            let content = read_config(&canonical).map_err(|error| error.2)?;
            let result = strategy_compiler::mutating_operation(
                &root,
                "desktop_backtest_execute",
                json!({"content":content}),
                canceled,
                |_| {},
            );
            if canceled() {
                return Ok(());
            }
            let result = result?;
            if result["status"] == "fallback_required" && result["reason"].is_string() {
                return Ok(());
            }
            Err("Unexpected reply at the desktop backtest admission boundary.".into())
        })
        .await
        .map_err(|error| error.to_string())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn canceled_config_never_starts_native_admission() {
        let (_ready, readiness) = watch::channel(false);
        let scheduler = Scheduler::new("127.0.0.1:1".parse().unwrap(), readiness, "test", "test");
        let root = tempfile::tempdir().unwrap();
        let submission = || Submission {
            module: "autorunner".into(),
            config_paths: vec!["unavailable.json".into()],
        };
        let (batch, _) = scheduler.enqueue(
            root.path().to_owned(),
            submission(),
            vec![json!({"module":"autorunner", "status":"queued", "label":"test"})],
        );
        let id = batch["batch_id"].as_str().unwrap();
        assert_eq!(scheduler.cancel(id).status(), StatusCode::OK);
        scheduler
            .check_backtest_dispatch(id, root.path(), &submission())
            .await
            .unwrap();
        assert_eq!(
            scheduler.state.lock().unwrap().batches[id].snapshot["status"],
            "canceled"
        );
    }
}
