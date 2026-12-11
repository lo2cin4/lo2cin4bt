use super::*;

impl Scheduler {
    pub(super) async fn check_backtest_dispatch(
        &self,
        id: &str,
        root: &Path,
        submission: &Submission,
    ) -> Result<bool, String> {
        self.dispatch_native_config(
            id,
            root,
            submission,
            "autorunner",
            "desktop_backtest_execute",
        )
        .await
    }

    pub(super) async fn dispatch_native_config(
        &self,
        id: &str,
        root: &Path,
        submission: &Submission,
        module: &'static str,
        operation: &'static str,
    ) -> Result<bool, String> {
        let [config] = submission.config_paths.as_slice() else {
            return Ok(false);
        };
        {
            let state = self.state.lock().unwrap();
            let batch = &state.batches[id];
            if batch.cancel || batch.snapshot["jobs"][0]["module"] != module {
                return Ok(batch.cancel);
            }
        }
        let root = root.to_owned();
        let config = PathBuf::from(config);
        let scheduler = self.clone();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let canceled = || scheduler.state.lock().unwrap().batches[&id].cancel;
            if canceled() {
                return Ok(true);
            }
            let canonical = catalog::display_path(&config).map_err(|error| error.to_string())?;
            let repo = catalog::display_path(&root).map_err(|error| error.to_string())?;
            let product = catalog::display_path(scheduler.worker.product_root())
                .map_err(|error| error.to_string())?;
            let examples = product.join("backtester/contracts/strategy/examples");
            if canonical != config
                || (!canonical.starts_with(repo) && canonical.parent() != Some(examples.as_path()))
            {
                return Err("Batch config location changed after admission.".into());
            }
            let content = read_config(&canonical).map_err(|error| error.2)?;
            let run_id = format!(
                "{}_{:012x}", Utc::now().format("%Y%m%d"),
                uuid::Uuid::new_v4().as_u128() & 0xffffffffffff
            );
            let filename = canonical.file_name().and_then(|name| name.to_str())
                .ok_or("Batch config filename is invalid.")?;
            let result = strategy_compiler::mutating_operation(
                &root,
                operation,
                json!({"content":content,"repo_root":root,"product_root":product,"run_id":run_id,"config_path":canonical,
                    "config_filename":filename,"server_session_id":&*scheduler.session,
                    "owner_pid":std::process::id(),"owner_process_started_at":composition::process_start()}),
                canceled,
                |event| scheduler.native_config_progress(&id, &event),
            );
            let mut state = scheduler.state.lock().unwrap();
            let batch = state.batches.get_mut(&id).unwrap();
            match result {
                Ok(result) if result["status"] == "completed" && result["run_id"] == run_id => {
                    let job = &mut batch.snapshot["jobs"][0];
                    job["run_id"] = json!(run_id);
                    job["result_refs"] = json!({"module":module,"run_id":run_id,
                        "semantic_label":result["semantic_label"]});
                    let event = json!({"type":"job_finished","timestamp":timestamp(),
                        "job_id":job["job_id"],"run_id":run_id,"status":"completed"});
                    batch.finish("completed", "Completed");
                    batch.append(event);
                    Ok(true)
                }
                _ if batch.cancel => {
                    batch.finish("canceled", "Canceled by user request");
                    Ok(true)
                }
                Ok(result) if result["status"] == "fallback_required" && result["reason"].is_string() => Ok(false),
                Err(error) => Err(error),
                _ => Err(format!("Unexpected reply from {operation}.")),
            }
        })
        .await
        .map_err(|error| error.to_string())?
    }

    pub(super) fn native_config_progress(&self, id: &str, event: &Value) {
        // Engine transport acceptance precedes admission and can still lead to the worker.
        let Some(
            stage @ ("market_data_ingress"
            | "market_data_seal"
            | "backtester"
            | "validation_workflow"
            | "app_export"),
        ) = event["stage"].as_str().or_else(|| event["step"].as_str())
        else {
            return;
        };
        {
            let mut state = self.state.lock().unwrap();
            let batch = state.batches.get_mut(id).unwrap();
            if batch.cancel {
                return;
            }
            if !batch.dispatched {
                batch.dispatched = true;
                let now = timestamp();
                let job = &mut batch.snapshot["jobs"][0];
                job["status"] = json!("running");
                job["started_at"] = json!(now);
                job["resources"]["capacity_held"] = json!(true);
                let started = json!({"type":"job_started","timestamp":now,"job_id":job["job_id"],
                    "label":job["label"],"display_label":job["display_label"]});
                batch.refresh_status();
                batch.append(started);
            }
        }
        let message = event["message"]
            .as_str()
            .or_else(|| event["phase"].as_str())
            .unwrap_or("Running native job");
        self.native_progress(id, stage, message, event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn canceled_config_never_starts_native_admission() {
        let scheduler = Scheduler::for_test();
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

    #[test]
    fn running_backtest_cancellation_keeps_the_job_unpublished() {
        let scheduler = Scheduler::for_test();
        let root = tempfile::tempdir().unwrap();
        let (batch, _) = scheduler.enqueue(
            root.path().to_owned(),
            Submission {
                module: "autorunner".into(),
                config_paths: vec!["test.json".into()],
            },
            vec![
                json!({"module":"autorunner","status":"queued","label":"test",
                "resources":{},"logs":[],"log_events":[],"stage_durations":{}}),
            ],
        );
        let id = batch["batch_id"].as_str().unwrap();
        scheduler.native_config_progress(id, &json!({"stage":"accepted"}));
        {
            let state = scheduler.state.lock().unwrap();
            assert_eq!(state.batches[id].snapshot["status"], "queued");
            assert!(!state.batches[id].dispatched);
        }
        scheduler.native_config_progress(
            id,
            &json!({"step":"backtester","message":"Executing candidate"}),
        );
        assert_eq!(scheduler.cancel(id).status(), StatusCode::OK);
        let state = scheduler.state.lock().unwrap();
        let row = &state.batches[id];
        assert!(row.cancel);
        assert_eq!(row.snapshot["jobs"][0]["cancel_requested"], true);
        assert!(row.snapshot["jobs"][0]["run_id"].is_null());
        assert!(!root.path().join("outputs/app/run_registry").exists());
    }
}
