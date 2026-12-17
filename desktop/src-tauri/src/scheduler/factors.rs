use super::*;
use crate::read_side::factors::{self, workspace_path, OUTPUT};
use crate::strategy_sources::digest;
use std::{
    fs::{self, File},
    io::{Read, Seek},
    process::{Command, Stdio},
    time::Duration,
};

// Resolve all paths before admission and again after waiting in the FIFO.
// The typed engine owns the remaining ResearchRequest validation.
fn validate(root: &Path, request: &Value) -> Result<String, &'static str> {
    let obj = request
        .as_object()
        .ok_or("Expected a preset or ResearchRequest object.")?;
    if let Some(preset) = obj.get("preset") {
        if obj.len() != 1
            || !factors::presets()
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["id"] == *preset)
        {
            return Err("Unknown or ambiguous research preset.");
        }
        return Ok(format!("Synthetic · {}", preset.as_str().unwrap()));
    }
    let id = request["signal_id"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or("Missing signal_id.")?;
    for field in ["market", "model", "execution", "fold_policy"] {
        if !request[field].is_object() {
            return Err("Incomplete ResearchRequest.");
        }
    }
    if !request["trial_count"].is_u64() {
        return Err("Missing trial_count.");
    }
    let safe = |v: &Value| v.as_str().and_then(|p| workspace_path(root, p));
    safe(&request["vault_dir"]).ok_or("Use a persistent vault_dir under workspace/.")?;
    let panel = request["factors"]
        .as_object()
        .filter(|m| !m.is_empty())
        .ok_or("Missing factors.")?;
    for dirs in panel.values() {
        for dir in dirs
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or("Missing factor directories.")?
        {
            if !safe(dir).is_some_and(|p| p.join("factor_manifest.json").is_file()) {
                return Err("Expected sealed factor directories under workspace/.");
            }
        }
    }
    Ok(id.to_owned())
}

impl Scheduler {
    pub(crate) async fn factor_route(
        &self,
        request: Request<gateway::GatewayBody>,
        root: &Path,
    ) -> gateway::GatewayResponse {
        let Ok(bytes) = Limited::new(request.into_body(), MAX_BODY).collect().await else {
            return typed_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_too_large",
                "Research request exceeds 4 MiB.",
            );
        };
        let Some(request) = gateway::decode_json_bytes(&bytes.to_bytes()) else {
            return invalid_request();
        };
        let root = root.to_owned();
        let result = tokio::task::spawn_blocking(move || {
            let label = validate(&root, &request)?;
            Ok::<_, &'static str>((root, request, label))
        })
        .await;
        let (root, request, label) = match result {
            Ok(Ok(admission)) => admission,
            Ok(Err(e)) => return AdmissionError::invalid(e).response(),
            Err(_) => {
                return typed_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal_error",
                    "Research admission failed.",
                )
            }
        };
        let study_id = uuid::Uuid::new_v4().simple().to_string();
        let job = json!({"module":"factor_research","label":label,"display_label":label,
            "label_badges":[],"status":"queued","stage":"queued","stage_message":QUEUE_MESSAGE,
            "weight":1,"run_id":study_id,"started_at":null,"stage_durations":{},"completed_at":null,
            "error":null,"failure":{},"cancel_requested":false,"cancel_requested_at":null,
            "process":{"exit_observed":false},"resources":released_resources(),"logs":[],"log_events":[],
            "progress":{},"result_refs":{}});
        let (batch, drain) = {
            let mut state = self.state.lock().unwrap();
            let id = Self::batch_id(&state);
            self.enqueue_locked(
                &mut state,
                id,
                Work::FactorResearch { root, request },
                vec![job],
                None,
            )
        };
        if drain {
            tokio::spawn(self.clone().drain());
        }
        respond(StatusCode::OK, &batch)
    }

    pub(super) async fn execute_factor(
        &self,
        id: &str,
        root: PathBuf,
        request: Value,
    ) -> Result<(), String> {
        let Some(job) = self.start_single_job(id) else {
            return Ok(());
        };
        let study_id = job["run_id"].as_str().ok_or("Missing study ID")?.to_owned();
        let scheduler = self.clone();
        let batch_id = id.to_owned();
        let result = tokio::task::spawn_blocking(move || {
            let canceled = || scheduler.state.lock().unwrap().batches[&batch_id].cancel;
            run(&root, &study_id, &request, canceled).map_err(|e| e.to_string())
        })
        .await
        .map_err(|e| e.to_string())?;
        let mut state = self.state.lock().unwrap();
        let batch = state.batches.get_mut(id).unwrap();
        match result {
            Ok(()) => {
                let job = &mut batch.snapshot["jobs"][0];
                job["result_refs"] = json!({"module":"factor_research","study_id":job["run_id"]});
                let event = json!({"type":"job_finished","timestamp":timestamp(),"job_id":job["job_id"],"run_id":job["run_id"],"status":"completed"});
                batch.finish("completed", "Study saved");
                batch.append(event);
                Ok(())
            }
            Err(_) if batch.cancel => {
                batch.finish(
                    "canceled",
                    "Research canceled. Check the vault before retrying.",
                );
                Ok(())
            }
            Err(e) => Err(e),
        }
    }
}

fn run(
    root: &Path,
    id: &str,
    request: &Value,
    canceled: impl Fn() -> bool,
) -> Result<(), gateway::BoxError> {
    let engine = strategy_compiler::executable(root).ok_or("Rust engine unavailable.")?;
    validate(root, request)?;
    let parent = workspace_path(root, OUTPUT).ok_or("Unsafe research output directory.")?;
    fs::create_dir_all(&parent)?;
    let dir = parent.join(id);
    fs::create_dir(&dir)?;
    let relative = Path::new(OUTPUT).join(id);
    let mut command = Command::new(engine);
    command
        .current_dir(root)
        .arg("ml-alpha")
        .stdin(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
    }
    if let Some(preset) = request["preset"].as_str() {
        command.args(["--demo", preset]).arg(&relative);
    } else {
        serde_json::to_writer(File::create_new(dir.join("research.json"))?, request)?;
        command
            .arg(relative.join("research.json"))
            .arg(relative.join("signal"));
    }
    // Spool directly to disk so neither pipe can block cancellation.
    let mut stderr = tempfile::tempfile_in(&dir)?;
    let summary = dir.join("study.json");
    let mut child = command
        .stdout(File::create_new(&summary)?)
        .stderr(stderr.try_clone()?)
        .spawn()?;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if canceled() {
            let _ = child.kill();
            child.wait()?;
            return Err("Study canceled".into());
        }
        std::thread::sleep(Duration::from_millis(40));
    };
    if !status.success() {
        stderr.rewind()?;
        let mut message = String::new();
        stderr.take(4096).read_to_string(&mut message)?;
        return Err(format!("ml-alpha {status}: {}", message.trim()).into());
    }
    let bytes = fs::read(&summary)?;
    let study: Value = serde_json::from_slice(&bytes)?;
    let manifest: Value =
        serde_json::from_slice(&fs::read(dir.join("signal/signal_manifest.json"))?)?;
    if manifest != study["manifest"]
        || manifest["schema_version"] != "alpha_signal.v1"
        || manifest["model_hash"] != study["receipt"]["model_hash"]
        || study["backtest"]["result_validation"]["errors"] != json!([])
    {
        return Err("Inconsistent native study evidence.".into());
    }
    let record = json!({"study_id":id,"created_at":timestamp(),"preset":request["preset"],
        "study_sha256":digest(&bytes),"content_hash":manifest["content_hash"],
        "manifest_sha256":digest(&serde_json::to_vec(&manifest)?)});
    let mut index = tempfile::NamedTempFile::new_in(&dir)?;
    serde_json::to_writer(&mut index, &record)?;
    if canceled() {
        return Err("Study canceled".into());
    }
    index.persist_noclobber(dir.join("index.json"))?;
    Ok(())
}
