use super::*;

impl Scheduler {
    pub(super) async fn execute_native_replay(
        &self,
        id: &str,
        root: &Path,
    ) -> Result<(), String> {
        let attempt = {
            let mut state = self.state.lock().unwrap();
            let batch = state.batches.get_mut(id).unwrap();
            if batch.cancel {
                return Ok(());
            }
            batch.dispatched = true;
            batch.replay.clone().expect("queued replay owns an attempt")
        };
        let engine_root = root.to_owned();
        let scheduler = self.clone();
        let batch_id = id.to_owned();
        let payload = attempt.execution_payload();
        let result = tokio::task::spawn_blocking(move || {
            strategy_compiler::mutating_operation(
                &engine_root,
                "desktop_selected_replay",
                payload,
                || scheduler.state.lock().unwrap().batches[&batch_id].cancel,
                |event| scheduler.replay_progress(&batch_id, event),
            )
        })
        .await
        .map_err(|error| error.to_string())?;

        let mut state = self.state.lock().unwrap();
        let batch = state.batches.get_mut(id).unwrap();
        let close = |status, code, detail| {
            attempt
                .close(status, code, detail)
                .map_err(|rejection| rejection.1)
        };
        match result {
            Ok(result) if result["status"] == "completed" => {
                close(
                    "completed",
                    "verified_full",
                    "Original financial facts preserved",
                )?;
                let job = &mut batch.snapshot["jobs"][0];
                job["result_refs"] = json!({"module":"selected_replay","run_id":job["run_id"],"semantic_label":null});
                let event = json!({"type":"job_finished","job_id":job["job_id"],"run_id":job["run_id"],
                    "status":"completed","timestamp":timestamp()});
                batch.append(event);
                batch.finish("completed", "Completed");
            }
            _ if batch.cancel => {
                close("cancelled", "cancelled", "Canceled by user request")?;
                batch.finish("canceled", "Canceled by user request");
            }
            Ok(result) if result["reason"].is_string() => {
                let message = format!("{}. Rerun the source strategy with sealed inputs before replay.",
                    result["reason"].as_str().unwrap());
                close("unavailable", "unsupported_replay", &message)?;
                batch.finish("failed", &message);
            }
            Err(message) => {
                let (code, _) = message
                    .split_once(": ")
                    .unwrap_or(("native_replay_execution_failed", ""));
                let status = if code == "financial_identity_mismatch" {
                    "mismatch"
                } else {
                    "unavailable"
                };
                close(status, code, &message)?;
                batch.finish("failed", &message);
                batch.snapshot["jobs"][0]["failure"] =
                    json!({"stage":"selected_replay","code":code,"message":message});
            }
            Ok(_) => return Err("Invalid native selected replay result".into()),
        }
        Ok(())
    }

    fn replay_progress(&self, id: &str, event: Value) {
        let (Some(stage), Some(message)) = (event["step"].as_str(), event["message"].as_str())
        else {
            return;
        };
        {
            let mut state = self.state.lock().unwrap();
            let batch = state.batches.get_mut(id).unwrap();
            if batch.cancel {
                return;
            }
            let job = &mut batch.snapshot["jobs"][0];
            if job["status"] == "queued" {
                let now = timestamp();
                for field in ["started_at", "updated_at", "stage_started_at"] {
                    job[field] = json!(now);
                }
                job["status"] = json!("running");
                job["resources"]["capacity_held"] = json!(true);
                let started = json!({"type":"job_started","timestamp":now,"job_id":job["job_id"],
                    "label":job["label"],"display_label":job["display_label"]});
                batch.refresh_status();
                batch.append(started);
            }
        }
        self.native_progress(id, 0, stage, message, &event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_replay_emits_job_start_and_progress_only_for_replay_steps() {
        let scheduler = Scheduler::for_test();
        let root = tempfile::tempdir().unwrap();
        let candidate = "strategy:parameter_matrix:fixed";
        selected_replay::fixture(
            root.path(),
            "test-run",
            candidate,
            "summary_only",
            "perpetual_backtest_result.v1",
        );
        let (queued, _) = scheduler
            .enqueue_replay(root.path(), "test-run".into(), candidate.into())
            .unwrap();
        let id = queued["batch_id"].as_str().unwrap();
        scheduler.replay_progress(id, json!({"stage":"accepted"}));
        assert_eq!(scheduler.state.lock().unwrap().batches[id].public(), queued);

        scheduler.replay_progress(id, json!({"step":"replay_engine","message":"Executing"}));
        let active = scheduler.state.lock().unwrap().batches[id].public();
        assert_eq!(active["status"], "running");
        assert_eq!(active["jobs"][0]["resources"]["capacity_held"], true);
        assert_eq!(active["events"][1]["type"], "job_started");
        assert_eq!(active["events"][2]["stage"], "replay_engine");
        assert_eq!(active["events"][2]["progress"]["message"], "Executing");

        scheduler
            .state
            .lock()
            .unwrap()
            .batches
            .get_mut(id)
            .unwrap()
            .dispatched = true;
        assert_eq!(scheduler.cancel(id).status(), StatusCode::OK);
        let pending = scheduler.state.lock().unwrap().batches[id].public();
        scheduler.replay_progress(id, json!({"step":"replay_publish","message":"Publishing"}));
        assert_eq!(
            scheduler.state.lock().unwrap().batches[id].public(),
            pending
        );
    }
}
