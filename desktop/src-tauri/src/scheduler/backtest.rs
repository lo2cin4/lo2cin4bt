use super::*;

impl Scheduler {
    pub(super) async fn execute_configs(
        &self,
        id: &str,
        root: PathBuf,
        submission: AdmittedBatch,
    ) -> Result<(), String> {
        let scheduler = self.clone();
        let id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            let repo = catalog::display_path(&root).map_err(|error| error.to_string())?;
            let product = catalog::display_path(scheduler.product_root()).map_err(|error| error.to_string())?;
            for (index, config) in submission.configs.iter().enumerate() {
                let operation = {
                    let mut state = scheduler.state.lock().unwrap();
                    let batch = state.batches.get_mut(&id).unwrap();
                    if batch.cancel {
                        if active(&batch.snapshot) {
                            batch.finish("canceled", "Canceled before execution");
                        }
                        break;
                    }
                    batch.dispatched = true;
                    match batch.snapshot["jobs"][index]["module"].as_str() {
                        Some("autorunner") => "desktop_backtest_execute",
                        Some("wfa") => "desktop_wfa_execute",
                        _ => return Err("Unsupported batch module.".into()),
                    }
                };
                let run_id = format!("{}_{:012x}", Utc::now().format("%Y%m%d"),
                    uuid::Uuid::new_v4().as_u128() & 0xffffffffffff);
                let result = (|| {
                    let content = config.file.read_checked()?;
                    if let Some(strategy) = &config.strategy {
                        strategy.read_checked()?;
                    }
                    let canonical = &config.file.path;
                    let filename = canonical.file_name().and_then(|name| name.to_str())
                        .ok_or("Batch config filename is invalid.")?;
                    strategy_compiler::mutating_operation(
                        &repo, operation,
                        json!({"admission":config.admission,"content":content,"repo_root":repo,"product_root":product,"run_id":run_id,
                            "config_path":canonical,"config_filename":filename,"server_session_id":&*scheduler.session,
                            "owner_pid":std::process::id(),"owner_process_started_at":composition::process_start()}),
                        || scheduler.state.lock().unwrap().batches[&id].cancel,
                        |event| scheduler.native_config_progress(&id, index, &event),
                    )
                })();
                let mut state = scheduler.state.lock().unwrap();
                let batch = state.batches.get_mut(&id).unwrap();
                batch.complete_config(index, &run_id, result);
                scheduler.changes.send_replace(());
            }
            Ok(())
        }).await.map_err(|error| error.to_string())?
    }

    fn native_config_progress(&self, id: &str, index: usize, event: &Value) {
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
            if batch.snapshot["jobs"][index]["status"] == "queued" {
                batch.dispatched = true;
                let now = timestamp();
                let job = &mut batch.snapshot["jobs"][index];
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
        self.native_progress(id, index, stage, message, event);
    }
}

impl Batch {
    // A completed job must never mark the remaining configs in this batch as published.
    fn complete_config(&mut self, index: usize, run_id: &str, result: Result<Value, String>) {
        let job = &mut self.snapshot["jobs"][index];
        match result {
            Ok(result) if result["status"] == "completed" && result["run_id"] == run_id => {
                job["run_id"] = json!(run_id);
                job["result_refs"] = json!({"module":job["module"],"run_id":run_id,
                    "semantic_label":result["semantic_label"]});
                Self::finish_job(job, "completed", "Completed");
            }
            _ if self.cancel => Self::finish_job(job, "canceled", "Canceled by user request"),
            Err(message) => Self::finish_job(job, "failed", &message),
            Ok(result) => {
                let message = result["reason"]
                    .as_str()
                    .unwrap_or("Invalid native execution response.");
                Self::finish_job(job, "failed", message);
            }
        }
        let event = json!({"type":"job_finished","timestamp":timestamp(),
            "job_id":job["job_id"],"run_id":job["run_id"],"status":job["status"]});
        self.append(event);
        self.publish_status();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_batch_keeps_each_jobs_progress_and_terminal_result_separate() {
        let scheduler = Scheduler::for_test();
        let jobs = ["autorunner", "wfa"].map(|module| {
            json!({
                "module":module,"status":"queued","stage":"queued","logs":[],"log_events":[],
                "stage_durations":{},"resources":{}
            })
        });
        let (batch, _) = scheduler.enqueue(
            PathBuf::new(),
            AdmittedBatch::fixture("mixed", &["one.json", "two.json"]),
            jobs.into(),
        );
        let id = batch["batch_id"].as_str().unwrap();
        scheduler.native_config_progress(id, 0, &json!({"step":"backtester","message":"First"}));
        {
            let mut state = scheduler.state.lock().unwrap();
            let batch = state.batches.get_mut(id).unwrap();
            batch.complete_config(0, "one", Ok(json!({"status":"completed","run_id":"one"})));
            assert_eq!(batch.snapshot["status"], "queued");
            assert!(batch.snapshot["completed_at"].is_null());
            assert_eq!(batch.snapshot["jobs"][1]["status"], "queued");
        }
        scheduler.native_config_progress(
            id,
            1,
            &json!({"step":"validation_workflow","message":"Second"}),
        );
        let mut state = scheduler.state.lock().unwrap();
        let batch = state.batches.get_mut(id).unwrap();
        batch.complete_config(
            1,
            "two",
            Ok(json!({"status":"rejected","reason":"Unsupported config"})),
        );
        let jobs = &batch.snapshot["jobs"];
        assert_eq!(jobs[0]["progress"]["message"], "First");
        assert_eq!(jobs[0]["result_refs"]["run_id"], "one");
        assert_eq!(jobs[1]["progress"]["message"], "Second");
        assert_eq!(jobs[1]["error"], "Unsupported config");
        assert!(jobs[1]["run_id"].is_null());
        assert_eq!(batch.snapshot["status"], "partial");
        assert!(batch.snapshot["completed_at"].is_string());
    }

    #[test]
    fn changed_input_cannot_replace_a_preflighted_config_in_the_queue() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("strategy.json");
        std::fs::write(&path, "{}").unwrap();
        let input = AdmittedFile::new(catalog::display_path(&path).unwrap(), "{}");
        assert_eq!(input.read_checked().unwrap(), "{}");
        std::fs::write(path, r#"{"version":2}"#).unwrap();
        assert!(input
            .read_checked()
            .unwrap_err()
            .contains("changed after admission"));
    }

    #[tokio::test]
    async fn canceled_config_never_starts_native_admission() {
        let scheduler = Scheduler::for_test();
        let root = tempfile::tempdir().unwrap();
        let submission = || AdmittedBatch::fixture("autorunner", &["unavailable.json"]);
        let (batch, _) = scheduler.enqueue(
            root.path().to_owned(),
            submission(),
            vec![json!({"module":"autorunner", "status":"queued", "label":"test"})],
        );
        let id = batch["batch_id"].as_str().unwrap();
        assert_eq!(scheduler.cancel(id).status(), StatusCode::OK);
        scheduler
            .execute_configs(id, root.path().to_owned(), submission())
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
            AdmittedBatch::fixture("autorunner", &["test.json"]),
            vec![
                json!({"module":"autorunner","status":"queued","label":"test",
                "resources":{},"logs":[],"log_events":[],"stage_durations":{}}),
            ],
        );
        let id = batch["batch_id"].as_str().unwrap();
        scheduler.native_config_progress(id, 0, &json!({"stage":"accepted"}));
        {
            let state = scheduler.state.lock().unwrap();
            assert_eq!(state.batches[id].snapshot["status"], "queued");
            assert!(!state.batches[id].dispatched);
        }
        scheduler.native_config_progress(
            id,
            0,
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
