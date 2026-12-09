use super::*;

const BODY_LIMIT: usize = 128 * 1024;
const ANALYSIS: &str = "/api/app/compositions/analysis";

impl Scheduler {
    pub(crate) async fn composition_route(
        &self,
        request: Request<gateway::GatewayBody>,
        root: &Path,
    ) -> Result<gateway::GatewayResponse, Request<gateway::GatewayBody>> {
        let (parts, body) = request.into_parts();
        let analysis = parts.uri.path() == ANALYSIS;
        let name = if analysis {
            "Composition analysis"
        } else {
            "Composition"
        };
        let Ok(bytes) = Limited::new(body, BODY_LIMIT).collect().await else {
            return Ok(respond(
                StatusCode::PAYLOAD_TOO_LARGE,
                &json!({"detail":format!("{name} request exceeds metadata budget")}),
            ));
        };
        let bytes = bytes.to_bytes();
        let Some(job) = gateway::decode_json_bytes(&bytes) else {
            return Ok(respond(
                StatusCode::UNPROCESSABLE_ENTITY,
                &json!({"detail":format!("Invalid {} request JSON",name.to_ascii_lowercase())}),
            ));
        };
        let key = parts
            .headers
            .get("idempotency-key")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let scheduler = self.clone();
        let root = root.to_owned();
        let outcome = tokio::task::spawn_blocking(move || {
            scheduler.admit_composition(root, job, key, analysis)
        })
        .await;
        match outcome {
            Ok(Ok(Some(response))) => Ok(response),
            Ok(Ok(None)) => Err(Request::from_parts(
                parts,
                Full::new(bytes)
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )),
            Ok(Err(error)) => {
                eprintln!("Native composition admission: {error}");
                Ok(typed_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "composition_submission_storage",
                    "提交記錄暫時無法讀寫，請稍後再試。",
                ))
            }
            Err(_) => Ok(typed_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "Composition admission failed.",
            )),
        }
    }

    fn admit_composition(
        &self,
        root: PathBuf,
        job: Value,
        key: Option<String>,
        analysis: bool,
    ) -> Result<Option<gateway::GatewayResponse>, String> {
        let _admission = self.composition_admission.lock().unwrap();
        let id = Self::batch_id(&self.state.lock().unwrap());
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let mut payload = json!({"repo_root":root,"batch_id":id,"session_id":self.session(),"nonce":nonce,
            "key":key,"analysis_route":analysis,"job":job});
        let result = strategy_compiler::mutating_operation(
            &root,
            "desktop_composition_admission",
            payload.clone(),
            || false,
            |_| {},
        )?;
        if result["fallback"] == true {
            if !*self.ready.borrow() {
                // Keep the worker proxy's availability response for compatibility jobs.
                eprintln!(
                    "Composition submission requires compatibility admission: {}",
                    result["reason"]
                );
            }
            return Ok(None);
        }
        if let Some(status) = result["status"]
            .as_u64()
            .and_then(|v| u16::try_from(v).ok())
            .and_then(|v| StatusCode::from_u16(v).ok())
        {
            // A compatibility submission can have a valid receipt owned by
            // the running FastAPI session. The shared claim prevents enqueue
            // even if that worker has already pruned its batch.
            if *self.ready.borrow()
                && matches!(
                    result["body"]["error"]["code"].as_str(),
                    Some("composition_submission_unavailable" | "composition_analysis_submission_unavailable")
                )
            {
                return Ok(None);
            }
            return Ok(Some(respond(status, &result["body"])));
        }
        if let Some(existing) = result["replay"].as_str() {
            let state = self.state.lock().unwrap();
            let response = state.batches.get(existing).map_or_else(|| {
                let (code,message) = if analysis {
                    ("composition_analysis_submission_unavailable","Saved analysis submission is no longer available")
                } else {
                    ("composition_submission_unavailable","這次提交已有紀錄，但即時批次已不可讀。未有重新建立；請到執行中心及已儲存組合核對。")
                };
                typed_error(StatusCode::CONFLICT,code,message)
            },|batch|respond(StatusCode::OK,&batch.public()));
            return Ok(Some(response));
        }
        let config = result["config_path"]
            .as_str()
            .ok_or("Missing native composition config path")?;
        let label = Path::new(config)
            .file_name()
            .and_then(|value| value.to_str())
            .ok_or("Invalid native composition config path")?;
        let jobs = vec![
            json!({"module":"composition","label":label,"display_label":job["name"],
            "label_badges":[],"status":"queued","stage":"queued","stage_message":QUEUE_MESSAGE,
            "weight":1,"run_id":null,"started_at":null,"stage_durations":{},"completed_at":null,
            "error":null,"failure":{},"cancel_requested":false,"cancel_requested_at":null,
            "process":{"exit_observed":false},"resources":released_resources(),"logs":[],"log_events":[],
            "progress":{},"result_refs":{}}),
        ];
        let (batch, drain) = self.enqueue_locked(
            &mut self.state.lock().unwrap(),
            id,
            Work::Composition { root: root.clone(), job },
            jobs,
            None,
        );
        if drain {
            tokio::spawn(self.clone().drain());
        }
        payload["confirm"] = json!(true);
        let confirmed = strategy_compiler::mutating_operation(
            &root, "desktop_composition_admission", payload, || false, |_| {},
        )?;
        if confirmed["confirmed"] != true {
            return Err("Composition submission receipt was not confirmed".into());
        }
        Ok(Some(respond(StatusCode::OK, &batch)))
    }

    pub(super) async fn execute_composition(
        &self,
        id: &str,
        root: PathBuf,
        request: Value,
    ) -> Result<(), String> {
        let run_id = format!(
            "{}_{:012x}",
            Utc::now().format("%Y%m%d"),
            uuid::Uuid::new_v4().as_u128() & 0xffffffffffff
        );
        {
            let mut state = self.state.lock().unwrap();
            let batch = state.batches.get_mut(id).unwrap();
            if batch.cancel {
                return Ok(());
            }
            batch.dispatched = true;
            let job = &mut batch.snapshot["jobs"][0];
            let now = timestamp();
            for field in ["started_at", "updated_at", "stage_started_at"] {
                job[field] = json!(now);
            }
            job["status"] = json!("running");
            job["stage"] = json!("starting");
            job["stage_message"] = json!("Starting in the global sequential lane");
            job["resources"]["capacity_held"] = json!(true);
            let started = json!({"type":"job_started","timestamp":now,"job_id":job["job_id"],
                "label":job["label"],"display_label":job["display_label"]});
            batch.refresh_status();
            batch.append(started);
            self.changes.send_replace(());
        }
        let id = id.to_owned();
        let scheduler = self.clone();
        let outcome = tokio::task::spawn_blocking({
            let id = id.clone();
            let run_id = run_id.clone();
            let name = request["name"].clone();
            move || {
                let analysis = request["schema_version"] == "strategy_composition_job.v2";
                let payload = json!({"repo_root":root,"run_id":run_id,"job":request,
                    "owner_pid":std::process::id(),"owner_process_started_at":process_start()});
                let cancel_scheduler = scheduler.clone();
                let cancel_id = id.clone();
                let response = strategy_compiler::mutating_operation(
                    &root,
                    "desktop_composition_run",
                    payload,
                    move || cancel_scheduler.state.lock().unwrap().batches[&cancel_id].cancel,
                    |event| scheduler.composition_progress(&id, analysis, event),
                );
                (response, name)
            }
        })
        .await
        .map_err(|err| err.to_string())?;
        let mut state = self.state.lock().unwrap();
        let batch = state.batches.get_mut(&id).unwrap();
        let (result, name) = outcome;
        match result {
            Ok(result) if result["run_id"] == run_id && result["status"] == "completed" => {
                let job = &mut batch.snapshot["jobs"][0];
                job["run_id"] = json!(run_id);
                job["result_refs"] =
                    json!({"module":"composition","run_id":run_id,"semantic_label":name});
                let event = json!({"type":"job_finished","timestamp":timestamp(),"job_id":job["job_id"],
                    "run_id":run_id,"status":"completed"});
                batch.finish("completed", "Completed");
                batch.append(event);
                Ok(())
            }
            Err(_) if batch.cancel => {
                batch.finish("canceled", "Canceled by user request");
                Ok(())
            }
            Err(error) => Err(error),
            Ok(_) => Err("Invalid native composition result.".into()),
        }
    }

    fn composition_progress(&self, id: &str, analysis: bool, event: Value) {
        let Some(step) = event["step"].as_str() else {
            return;
        };
        let stage = if step == "composition_preflight" && analysis {
            "composition_analysis_preflight"
        } else if step == "composition_publish" && analysis {
            "composition_analysis_publish"
        } else if matches!(step, "composition_preflight" | "composition_publish") {
            step
        } else if analysis {
            "composition_analysis"
        } else {
            "composition"
        };
        let message = event["message"].as_str().unwrap_or(if analysis {
            "正在分析已儲存組合"
        } else {
            "正在計算策略組合"
        });
        self.native_progress(id, stage, message, &event);
    }

    pub(super) fn native_progress(&self, id: &str, stage: &str, message: &str, event: &Value) {
        let mut state = self.state.lock().unwrap();
        let batch = state.batches.get_mut(id).unwrap();
        if batch.cancel {
            return;
        }
        let job = &mut batch.snapshot["jobs"][0];
        let now = timestamp();
        if job["stage"] != stage {
            if let Some(start) = job["stage_started_at"]
                .as_str()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            {
                let duration = (Utc::now() - start.with_timezone(&Utc))
                    .num_milliseconds()
                    .max(0) as f64
                    / 1000.0;
                let earlier = job["stage"].as_str().unwrap_or_default().to_owned();
                let total = job["stage_durations"][&earlier]
                    .as_f64()
                    .unwrap_or_default();
                job["stage_durations"][earlier] = json!(total + duration);
            }
            job["stage_started_at"] = json!(now);
        }
        job["stage"] = json!(stage);
        job["stage_message"] = json!(message);
        job["updated_at"] = json!(now);
        job["progress"] = event.clone();
        let text = format!("[{stage}] {message}");
        for (name, value) in [
            ("logs", json!(text)),
            (
                "log_events",
                json!({"schema_version":"run_log_event.v1","timestamp_utc":now,"stage":stage,"message":message,"text":text}),
            ),
        ] {
            let logs = job[name].as_array_mut().unwrap();
            if logs.len() == 250 {
                logs.remove(0);
            }
            logs.push(value);
        }
        let job_id = job["job_id"].clone();
        batch.append(json!({"type":"job_log","timestamp":now,"job_id":job_id,"stage":stage,"message":message,"progress":event}));
        self.changes.send_replace(());
    }
}

#[cfg(windows)]
pub(super) fn process_start() -> Option<f64> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessTimes};
    let (mut started, mut exited, mut kernel, mut user) = (
        FILETIME::default(),
        FILETIME::default(),
        FILETIME::default(),
        FILETIME::default(),
    );
    let ok = unsafe {
        GetProcessTimes(
            GetCurrentProcess(),
            &mut started,
            &mut exited,
            &mut kernel,
            &mut user,
        )
    };
    let ticks = (u64::from(started.dwHighDateTime) << 32) | u64::from(started.dwLowDateTime);
    (ok != 0).then(|| (ticks - 116_444_736_000_000_000) as f64 / 10_000_000.0)
}

#[cfg(not(windows))]
pub(super) fn process_start() -> Option<f64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_composition_json_matches_route_specific_errors() {
        let (_sender, receiver) = watch::channel(false);
        let scheduler = Scheduler::new("127.0.0.1:1".parse().unwrap(), receiver, "test", "test");
        let root = tempfile::tempdir().unwrap();
        for (endpoint, name) in [
            ("/api/app/compositions", "Composition"),
            (ANALYSIS, "Composition analysis"),
        ] {
            for (body, status, detail) in [
                (
                    vec![b' '; BODY_LIMIT + 1],
                    StatusCode::PAYLOAD_TOO_LARGE,
                    format!("{name} request exceeds metadata budget"),
                ),
                (
                    vec![b' '; BODY_LIMIT],
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!("Invalid {} request JSON", name.to_ascii_lowercase()),
                ),
                (
                    b"{".to_vec(),
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!("Invalid {} request JSON", name.to_ascii_lowercase()),
                ),
            ] {
                let request = Request::post(endpoint)
                    .body(
                        Full::new(Bytes::from(body))
                            .map_err(|never| match never {})
                            .boxed_unsync(),
                    )
                    .unwrap();
                let response = scheduler
                    .composition_route(request, root.path())
                    .await
                    .ok()
                    .unwrap();
                assert_eq!(response.status(), status);
                assert_eq!(response.headers()["x-lo2cin4bt-read-side"], "native");
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                assert_eq!(
                    serde_json::from_slice::<Value>(&bytes).unwrap(),
                    json!({"detail":detail})
                );
            }
        }
    }

    #[test]
    fn composition_queued_cancellation_removes_work_before_dispatch() {
        let (_sender, receiver) = watch::channel(false);
        let scheduler = Scheduler::new("127.0.0.1:1".parse().unwrap(), receiver, "test", "test");
        let root = tempfile::tempdir().unwrap();
        let job = json!({"status":"queued","stage":"queued","resources":released_resources()});
        scheduler.enqueue_locked(
            &mut scheduler.state.lock().unwrap(),
            "test-batch".into(),
            Work::Composition {
                root: root.path().to_owned(),
                job: Value::Null,
            },
            vec![job],
            None,
        );
        assert_eq!(scheduler.cancel("test-batch").status(), StatusCode::OK);
        assert!(scheduler.claim().is_none());
        let state = scheduler.state.lock().unwrap();
        let batch = state.batches["test-batch"].public();
        assert_eq!(batch["status"], "canceled");
        assert_eq!(batch["jobs"][0]["resources"], released_resources());
        assert_eq!(batch["events"][1]["type"], "batch_cancel_requested");
    }
}
