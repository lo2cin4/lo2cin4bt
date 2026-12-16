//! Desktop Run Center owns batch ordering, public state, and event cursors.
//! All admitted jobs execute on one native FIFO lane.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use chrono::{Local, SecondsFormat, Utc};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{header, Method, Request, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::watch;

use crate::read_side::selected_replay;
use crate::{catalog, gateway, read_side, strategy_compiler};

mod backtest;
mod composition;
mod factors;
mod replay;
mod wfa;

const MAX_EVENTS: usize = 500;
const MAX_BODY: usize = 4 * 1024 * 1024;
const QUEUE_MESSAGE: &str = "Queued: waiting for the previous job to reach a terminal state.";

#[derive(Deserialize)]
struct Submission {
    module: String,
    config_paths: Vec<String>,
}

struct AdmittedBatch {
    module: String,
    configs: Vec<AdmittedConfig>,
}

struct AdmittedConfig {
    admission: crate::strategy_sources::Admission,
    file: AdmittedFile,
    strategy: Option<AdmittedFile>,
}

// Keep the FIFO bounded by path and digest, even when many jobs share a strategy.
struct AdmittedFile {
    path: PathBuf,
    digest: String,
}

impl AdmittedFile {
    fn new(path: PathBuf, content: &str) -> Self {
        Self {
            path,
            digest: crate::strategy_sources::digest(content.as_bytes()),
        }
    }

    fn read_checked(&self) -> Result<String, String> {
        if catalog::display_path(&self.path).map_err(|err| err.to_string())? != self.path {
            return Err("Config location changed after admission. Submit the batch again.".into());
        }
        let content = read_config(&self.path).map_err(|error| error.2)?;
        if crate::strategy_sources::digest(content.as_bytes()) != self.digest {
            return Err("Config changed after admission. Submit the batch again.".into());
        }
        Ok(content)
    }
}

#[cfg(test)]
impl AdmittedBatch {
    fn fixture(module: &str, paths: &[&str]) -> Self {
        let configs = paths
            .iter()
            .map(|path| AdmittedConfig {
                file: AdmittedFile::new(PathBuf::from(path), ""),
                strategy: None,
                admission: crate::strategy_sources::Admission::new(b"", None, Default::default()),
            })
            .collect();
        Self {
            module: module.into(),
            configs,
        }
    }
}

struct AdmissionError(StatusCode, &'static str, String);

impl AdmissionError {
    fn invalid(message: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, "invalid_request", message.into())
    }

    fn response(self) -> gateway::GatewayResponse {
        typed_error(self.0, self.1, self.2)
    }
}

struct Batch {
    snapshot: Value,
    events: VecDeque<Value>,
    cursor: u64,
    claimed: bool,
    dispatched: bool,
    cancel: bool,
    replay: Option<selected_replay::Attempt>,
}

enum Work {
    FactorResearch {
        root: PathBuf,
        request: Value,
    },
    Config {
        submission: AdmittedBatch,
        root: PathBuf,
    },
    Replay {
        root: PathBuf,
    },
    Composition {
        root: PathBuf,
        job: Value,
    },
}

impl Batch {
    fn public(&self) -> Value {
        let mut result = self.snapshot.clone();
        result["events"] = json!(self.events);
        result
    }

    fn append(&mut self, mut event: Value) {
        self.cursor += 1;
        event["seq"] = json!(self.cursor);
        self.snapshot["updated_at"] = event["timestamp"].clone();
        if self.events.len() == MAX_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back(event);
    }

    fn mark_cancel_pending(&mut self) {
        let now = timestamp();
        for job in self.snapshot["jobs"].as_array_mut().unwrap() {
            if job["status"] == "running" && job["cancel_requested"] != true {
                job["cancel_requested"] = json!(true);
                job["cancel_requested_at"] = json!(now);
                job["stage_message"] =
                    json!("Cancel requested; stopping at the next safe checkpoint");
            }
        }
    }

    fn cancel_queued(&mut self) {
        let count = self.snapshot["jobs"].as_array().unwrap().len();
        self.append(
            json!({"type":"batch_cancel_requested","timestamp":timestamp(),
            "canceled_jobs":count,"cancel_requested_jobs":0}),
        );
        self.finish("canceled", "Canceled before execution");
    }

    fn refresh_status(&mut self) {
        let jobs = self.snapshot["jobs"].as_array().unwrap();
        let has = |status| jobs.iter().any(|job| job["status"] == status);
        let status = if has("running")
            || jobs
                .iter()
                .any(|job| job["resources"]["capacity_held"] == true)
        {
            "running"
        } else if has("queued") {
            "queued"
        } else if has("failed") {
            if has("completed") || has("partial") || has("canceled") {
                "partial"
            } else {
                "failed"
            }
        } else if has("partial") || (has("canceled") && has("completed")) {
            "partial"
        } else if has("canceled") {
            "canceled"
        } else {
            "completed"
        };
        self.snapshot["status"] = json!(status);
        if !active(&self.snapshot) && self.snapshot["completed_at"].is_null() {
            self.snapshot["completed_at"] = json!(timestamp());
        }
    }

    fn finish(&mut self, status: &str, message: &str) {
        for job in self.snapshot["jobs"].as_array_mut().unwrap() {
            if active(job) {
                Self::finish_job(job, status, message);
            }
        }
        self.publish_status();
    }

    fn finish_job(job: &mut Value, status: &str, message: &str) {
        let now = timestamp();
        job["status"] = json!(status);
        job["stage"] = json!(status);
        job["stage_message"] = json!(message);
        job["updated_at"] = json!(now);
        job["completed_at"] = json!(now);
        job["process"] = json!({"exit_observed": true});
        job["resources"] = released_resources();
        if status == "failed" {
            job["error"] = json!(message);
            job["failure"] = json!({"code":"native_execution_failed","message":message});
        }
        let text = format!("[{status}] {message}");
        let timestamp_utc = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
        for (field, value, maximum) in [
            ("logs", json!(text), 250),
            (
                "log_events",
                json!({"schema_version":"run_log_event.v1","timestamp_utc":timestamp_utc,
                    "stage":status,"message":message,"text":text}),
                250,
            ),
        ] {
            if !job[field].is_array() {
                job[field] = json!([]);
            }
            let items = job[field].as_array_mut().unwrap();
            if items.len() >= maximum {
                items.drain(..items.len() - maximum + 1);
            }
            items.push(value);
        }
    }

    fn publish_status(&mut self) {
        self.refresh_status();
        self.append(
            json!({"type":"batch_status","status":self.snapshot["status"],"timestamp":timestamp()}),
        );
    }
}

#[derive(Default)]
struct State {
    batches: HashMap<String, Batch>,
    pending: VecDeque<(String, Work)>,
    terminal: VecDeque<String>,
    draining: bool,
}

#[derive(Clone)]
pub(crate) struct Scheduler {
    state: Arc<Mutex<State>>,
    changes: watch::Sender<()>,
    product: PathBuf,
    session: Arc<str>,
    started_at: Arc<str>,
    retained: usize,
    compiler: Arc<strategy_compiler::Compiler>,
    composition_admission: Arc<Mutex<()>>,
}

impl Scheduler {
    pub(crate) fn session(&self) -> &str {
        &self.session
    }

    pub(crate) fn product_root(&self) -> &Path {
        &self.product
    }

    pub(crate) async fn strategy_capabilities(&self, root: PathBuf) -> Result<Value, &'static str> {
        let compiler = self.compiler.clone();
        tokio::task::spawn_blocking(move || {
            let mut response = compiler.request(&root, "capabilities", json!({})).ok()?;
            let catalog = response["result"].get_mut("strategy_capabilities")?.take();
            (catalog["schema_version"] == "strategy_capabilities.v1").then_some(catalog)
        })
        .await
        .ok()
        .flatten()
        .ok_or("Native strategy capabilities unavailable.")
    }

    pub(crate) fn prewarm_compiler(&self, root: &Path) {
        let root = root.to_owned();
        let compiler = self.compiler.clone();
        tokio::task::spawn_blocking(move || compiler.prewarm(&root));
    }

    pub(crate) fn new(product: PathBuf, session: &str, started_at: &str) -> Self {
        Self {
            state: Arc::default(),
            changes: watch::channel(()).0,
            product,
            session: session.into(),
            started_at: started_at.into(),
            retained: std::env::var("LO2CIN4BT_APP_RETAINED_TERMINAL_BATCHES")
                .ok()
                .and_then(|value| value.trim().parse::<usize>().ok())
                .unwrap_or(50)
                .max(1),
            compiler: Arc::default(),
            composition_admission: Arc::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self::new(PathBuf::from("."), "app-test", "2026-12-08T00:00:00+00:00")
    }

    pub(crate) fn live_status(&self, include_services: bool) -> Value {
        let state = self.state.lock().unwrap();
        let mut active_batches: Vec<_> = state
            .batches
            .values()
            .map(|batch| &batch.snapshot)
            .filter(|batch| active(batch))
            .cloned()
            .collect();
        active_batches.sort_by(|a, b| {
            b["created_at"]
                .as_str()
                .cmp(&a["created_at"].as_str())
                .then_with(|| b["batch_id"].as_str().cmp(&a["batch_id"].as_str()))
        });
        let mut result = json!({
            "server_session_id": &*self.session, "server_started_at": &*self.started_at,
            "active_batches": active_batches,
            "resource_snapshot": {
                "cpu_count": std::thread::available_parallelism().map_or(1, usize::from),
                "scheduler_capacity": 1, "active_batch_count": active_batches.len(),
            },
        });
        if include_services {
            result["rust_batch_services"] = json!({});
        }
        result
    }

    pub(crate) async fn route(
        &self,
        request: Request<gateway::GatewayBody>,
        root: &Path,
    ) -> gateway::GatewayResponse {
        let path = request.uri().path();
        if request.method() == Method::POST {
            if let Some((run, candidate)) = selected_replay::route(path) {
                if run.contains('/') {
                    return gateway::error(StatusCode::NOT_FOUND, "Not Found");
                }
                let scheduler = self.clone();
                let root = root.to_owned();
                let admitted = tokio::task::spawn_blocking(move || {
                    scheduler.enqueue_replay(&root, run, candidate)
                })
                .await;
                return match admitted {
                    Ok(Ok((batch, drain))) => {
                        if drain {
                            tokio::spawn(self.clone().drain());
                        }
                        respond(StatusCode::OK, &batch)
                    }
                    Ok(Err(selected_replay::Rejected(code, message))) => {
                        typed_error(StatusCode::CONFLICT, code, message)
                    }
                    Err(_) => typed_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "internal_error",
                        "Replay admission failed.",
                    ),
                };
            }
        }
        if path == "/api/app/batches" && request.method() == Method::POST {
            let root = root.to_owned();
            let Ok(body) = Limited::new(request.into_body(), MAX_BODY).collect().await else {
                return typed_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request_too_large",
                    "Batch request is too large.",
                );
            };
            let Ok(mut submission) = serde_json::from_slice::<Submission>(&body.to_bytes()) else {
                return invalid_request();
            };
            if submission.module == "validation_workflow" {
                submission.module = "wfa".into();
            }
            if !["autorunner", "wfa", "mixed"].contains(&submission.module.as_str()) {
                return invalid_request();
            }
            if submission.config_paths.is_empty() {
                return AdmissionError::invalid("config_paths cannot be empty").response();
            }
            let compiler = self.compiler.clone();
            let product = self.product.clone();
            let admitted = tokio::task::spawn_blocking(move || {
                let (submission, jobs) = preflight(&root, &product, &compiler, submission)?;
                Ok::<_, AdmissionError>((submission, jobs, root))
            })
            .await;
            let (submission, jobs, root) = match admitted {
                Ok(Ok(value)) => value,
                Ok(Err(error)) => return error.response(),
                Err(_) => {
                    return typed_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "internal_error",
                        "Batch admission failed.",
                    )
                }
            };
            let (batch, drain) = self.enqueue(root, submission, jobs);
            if drain {
                tokio::spawn(self.clone().drain());
            }
            return respond(StatusCode::OK, &batch);
        }
        if let Some(batch) = path.strip_prefix("/api/app/batches/") {
            let (id, action) = batch.split_once('/').unwrap_or((batch, ""));
            match (request.method(), action) {
                (&Method::GET, "") => return self.get(id),
                (&Method::POST, "cancel") => return self.cancel(id),
                (&Method::GET, "stream") => {
                    if !self.state.lock().unwrap().batches.contains_key(id) {
                        return unknown_batch(id);
                    }
                    return self.upgrade(id, request.headers());
                }
                _ => {}
            }
        }
        gateway::error(StatusCode::NOT_FOUND, "Not Found")
    }

    fn enqueue(&self, root: PathBuf, submission: AdmittedBatch, jobs: Vec<Value>) -> (Value, bool) {
        let mut state = self.state.lock().unwrap();
        let id = Self::batch_id(&state);
        self.enqueue_locked(
            &mut state,
            id,
            Work::Config { submission, root },
            jobs,
            None,
        )
    }

    fn batch_id(state: &State) -> String {
        loop {
            let id = format!(
                "{}_{:06}",
                Local::now().format("%Y%m%d_%H%M%S"),
                uuid::Uuid::new_v4().as_u128() % 1_000_000
            );
            if !state.batches.contains_key(&id) {
                return id;
            }
        }
    }

    fn enqueue_replay(
        &self,
        root: &Path,
        run_id: String,
        candidate_id: String,
    ) -> Result<(Value, bool), selected_replay::Rejected> {
        let duplicate = |state: &State| {
            state
                .batches
                .values()
                .find(|batch| {
                    active(&batch.snapshot)
                        && batch.replay.is_some()
                        && batch.snapshot["jobs"][0]["run_id"] == run_id
                        && batch.snapshot["jobs"][0]["label"] == candidate_id
                })
                .map(Batch::public)
        };
        if let Some(batch) = duplicate(&self.state.lock().unwrap()) {
            return Ok((batch, false));
        }
        let admission = selected_replay::admit(root, &run_id, &candidate_id)?;
        let mut state = self.state.lock().unwrap();
        if let Some(batch) = duplicate(&state) {
            return Ok((batch, false));
        }
        let id = Self::batch_id(&state);
        let attempt = admission.reserve(&id)?;
        let jobs = vec![
            json!({"module":"selected_replay","label":candidate_id,"display_label":candidate_id,
            "label_badges":[],"status":"queued","stage":"queued","stage_message":"Selected replay queued",
            "weight":1,"run_id":run_id,"started_at":null,"stage_durations":{},"completed_at":null,
            "error":null,"failure":{},"cancel_requested":false,"cancel_requested_at":null,
            "process":{"exit_observed":false},"resources":released_resources(),"logs":[],"log_events":[],
            "progress":{},"result_refs":{}}),
        ];
        Ok(self.enqueue_locked(
            &mut state,
            id,
            Work::Replay {
                root: root.to_owned(),
            },
            jobs,
            Some(attempt),
        ))
    }

    fn enqueue_locked(
        &self,
        state: &mut State,
        id: String,
        work: Work,
        mut jobs: Vec<Value>,
        replay: Option<selected_replay::Attempt>,
    ) -> (Value, bool) {
        let module = match &work {
            Work::Config { submission, .. } => &submission.module,
            Work::Replay { .. } => "selected_replay",
            Work::Composition { .. } => "composition",
            Work::FactorResearch { .. } => "factor_research",
        };
        let created = timestamp();
        for (index, job) in jobs.iter_mut().enumerate() {
            job["job_id"] = json!(format!("{id}_{:02}", index + 1));
            for field in ["created_at", "updated_at", "stage_started_at"] {
                job[field] = json!(created);
            }
        }
        let mut batch = Batch {
            snapshot: json!({"server_session_id": &*self.session, "batch_id":id,
                "module":module,"created_at":created,"updated_at":created,
                "completed_at":null,"status":"queued","jobs":jobs}),
            events: VecDeque::new(),
            cursor: 0,
            claimed: false,
            dispatched: false,
            cancel: false,
            replay,
        };
        batch.append(json!({"type":"batch_submitted","timestamp":created,"job_count":jobs.len()}));
        let public = batch.public();
        state.batches.insert(id.clone(), batch);
        state.pending.push_back((id, work));
        let drain = !state.draining;
        state.draining = true;
        self.changes.send_replace(());
        (public, drain)
    }

    fn start_single_job(&self, id: &str) -> Option<Value> {
        let mut state = self.state.lock().unwrap();
        let batch = state.batches.get_mut(id).unwrap();
        if batch.cancel {
            return None;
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
        let started_job = job.clone();
        batch.refresh_status();
        batch.append(started);
        self.changes.send_replace(());
        Some(started_job)
    }

    fn claim(&self) -> Option<(String, Work)> {
        let mut state = self.state.lock().unwrap();
        let next = state.pending.pop_front();
        if let Some((id, _)) = &next {
            state.batches.get_mut(id).unwrap().claimed = true;
        } else {
            state.draining = false;
        }
        next
    }

    async fn drain(self) {
        while let Some((id, submission)) = self.claim() {
            let result = self.execute(&id, submission).await;
            let mut state = self.state.lock().unwrap();
            let batch = state.batches.get_mut(&id).unwrap();
            if let Err(message) = result {
                if let Some(attempt) = &batch.replay {
                    let _ = attempt.close("unavailable", "native_execution_failed", &message);
                }
                batch.finish("failed", &message);
            }
            self.retain_terminal(&mut state, id);
            self.changes.send_replace(());
        }
    }

    fn retain_terminal(&self, state: &mut State, id: String) {
        state.terminal.push_back(id);
        while state.terminal.len() > self.retained {
            state.batches.remove(&state.terminal.pop_front().unwrap());
        }
    }

    async fn execute(&self, id: &str, work: Work) -> Result<(), String> {
        match work {
            Work::FactorResearch { root, request } => self.execute_factor(id, root, request).await,
            Work::Composition { root, job } => self.execute_composition(id, root, job).await,
            Work::Config { root, submission } => self.execute_configs(id, root, submission).await,
            Work::Replay { root } => self.execute_native_replay(id, &root).await,
        }
    }

    fn get(&self, id: &str) -> gateway::GatewayResponse {
        self.state.lock().unwrap().batches.get(id).map_or_else(
            || unknown_batch(id),
            |batch| respond(StatusCode::OK, &batch.public()),
        )
    }

    fn cancel(&self, id: &str) -> gateway::GatewayResponse {
        let mut state = self.state.lock().unwrap();
        let Some(batch) = state.batches.get_mut(id) else {
            return unknown_batch(id);
        };
        if !active(&batch.snapshot) || batch.cancel {
            return respond(StatusCode::OK, &batch.public());
        }
        if batch.dispatched {
            batch.cancel = true;
            batch.mark_cancel_pending();
            self.changes.send_replace(());
            return respond(StatusCode::OK, &batch.public());
        }
        if let Some(attempt) = &batch.replay {
            if let Err(selected_replay::Rejected(code, message)) =
                attempt.close("cancelled", "cancelled", "Canceled before execution")
            {
                return typed_error(StatusCode::CONFLICT, code, message);
            }
        }
        batch.cancel = true;
        batch.cancel_queued();
        let public = batch.public();
        let claimed = batch.claimed;
        state.pending.retain(|(queued_id, _)| queued_id != id);
        if !claimed {
            self.retain_terminal(&mut state, id.into());
        }
        self.changes.send_replace(());
        respond(StatusCode::OK, &public)
    }

    fn upgrade(&self, id: &str, headers: &header::HeaderMap) -> gateway::GatewayResponse {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use sha1::{Digest, Sha1};

        let host = headers[header::HOST].to_str().expect("validated host");
        let same_origin = headers.get_all(header::ORIGIN).iter().count() == 1
            && headers[header::ORIGIN].to_str().is_ok_and(|origin| {
                ["http://", "https://"]
                    .iter()
                    .any(|scheme| origin.eq_ignore_ascii_case(&format!("{scheme}{host}")))
            });
        if !same_origin {
            return gateway::error(StatusCode::FORBIDDEN, "same-origin WebSocket required");
        }
        let key = headers
            .get(header::SEC_WEBSOCKET_KEY)
            .and_then(|key| key.to_str().ok())
            .filter(|key| STANDARD.decode(key).is_ok_and(|bytes| bytes.len() == 16));
        let valid = gateway::requests_upgrade(headers)
            && headers[header::UPGRADE]
                .as_bytes()
                .eq_ignore_ascii_case(b"websocket")
            && headers
                .get(header::SEC_WEBSOCKET_VERSION)
                .is_some_and(|version| version == "13");
        let Some(key) = key.filter(|_| valid) else {
            return gateway::error(StatusCode::BAD_REQUEST, "Invalid WebSocket upgrade.");
        };
        let mut digest = Sha1::new();
        digest.update(key);
        digest.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
        let mut upgrade = hyper::Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::UPGRADE, "websocket")
            .header(header::CONNECTION, "Upgrade")
            .header(
                header::SEC_WEBSOCKET_ACCEPT,
                STANDARD.encode(digest.finalize()),
            )
            .body(
                Full::<Bytes>::default()
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .expect("valid WebSocket response");
        upgrade.extensions_mut().insert(BatchStream {
            scheduler: self.clone(),
            id: id.into(),
            changes: self.changes.subscribe(),
        });
        upgrade
    }
}

#[derive(Clone)]
pub(crate) struct BatchStream {
    scheduler: Scheduler,
    id: String,
    changes: watch::Receiver<()>,
}

impl BatchStream {
    pub(crate) fn page(&self, cursor: &mut Option<u64>) -> Option<Vec<Value>> {
        let state = self.scheduler.state.lock().unwrap();
        let batch = state.batches.get(&self.id)?;
        let oldest = batch
            .events
            .front()
            .and_then(|event| event["seq"].as_u64())
            .unwrap_or(batch.cursor + 1);
        let page = match *cursor {
            Some(previous) if previous >= oldest - 1 && previous <= batch.cursor => batch
                .events
                .iter()
                .filter(|event| event["seq"].as_u64().unwrap() > previous)
                .cloned()
                .collect(),
            previous => vec![
                json!({"type": if previous.is_none() { "batch_snapshot" } else { "batch_resync" },
                "batch":batch.snapshot,"cursor":batch.cursor}),
            ],
        };
        *cursor = Some(batch.cursor);
        Some(page)
    }

    pub(crate) async fn changed(&mut self) -> bool {
        self.changes.changed().await.is_ok()
    }
}

fn preflight(
    root: &Path,
    product: &Path,
    compiler: &strategy_compiler::Compiler,
    submission: Submission,
) -> Result<(AdmittedBatch, Vec<Value>), AdmissionError> {
    let root =
        catalog::display_path(root).map_err(|err| AdmissionError::invalid(err.to_string()))?;
    let product =
        catalog::display_path(product).map_err(|err| AdmissionError::invalid(err.to_string()))?;
    let example_path = Path::new("backtester/contracts/strategy/examples");
    let examples = product.join(example_path);
    let mut jobs = Vec::with_capacity(submission.config_paths.len());
    let mut configs = Vec::with_capacity(submission.config_paths.len());
    for raw in &submission.config_paths {
        let requested = Path::new(raw.trim());
        let Some(name) = requested.file_name().and_then(|name| name.to_str()) else {
            return Err(AdmissionError::invalid("config_path cannot be empty"));
        };
        if !name.to_ascii_lowercase().ends_with(".json") {
            return Err(AdmissionError::invalid(format!(
                "Batch config must be a .json file: {raw}"
            )));
        }
        if name.starts_with("strategy-run-v2-") || name.starts_with("wfa-run-v2-") {
            return Err(AdmissionError::invalid(
                "Legacy config aliases are no longer accepted.",
            ));
        }
        let base = if requested.starts_with(example_path) {
            &product
        } else {
            &root
        };
        let resolved = catalog::display_path(&base.join(requested)).map_err(|_| {
            AdmissionError::invalid(format!("Batch config file does not exist: {raw}"))
        })?;
        let builtin = resolved == examples.join(name);
        let mut module = submission.module.as_str();
        if builtin {
            let builtin_module = if catalog::BUILTINS.contains(&name) {
                Some("autorunner")
            } else if name.starts_with("wfa-run-") && name.ends_with(".json") {
                Some("wfa")
            } else {
                None
            };
            if let Some(builtin_module) = builtin_module {
                if module != "mixed" && module != builtin_module {
                    return Err(AdmissionError::invalid(
                        "Builtin CONFIG module differs from requested batch module",
                    ));
                }
                module = builtin_module;
            }
        } else if module == "mixed" {
            module = ["autorunner", "wfa"]
                .into_iter()
                .find(|module| under_config_root(&root, &resolved, module))
                .unwrap_or("autorunner");
        }
        let allowed_builtin = builtin
            && (module == "autorunner" && catalog::BUILTINS.contains(&name)
                || module == "wfa" && name.starts_with("wfa-run-") && name.ends_with(".json"));
        if !allowed_builtin
            && (!resolved.starts_with(&root) || !under_config_root(&root, &resolved, module))
        {
            return Err(AdmissionError::invalid(format!(
                "Batch config escaped its configured workspace: {raw}"
            )));
        }
        let label = resolved.file_name().unwrap().to_string_lossy().into_owned();
        let text = read_config(&resolved)?;
        let parsed = parse_config(&text)?;
        let (strategy, strategy_text) = if module == "autorunner" {
            (None, None)
        } else {
            let reference = wfa::strategy_reference(&root, compiler, &parsed)?;
            let path = crate::strategy_sources::strategy_source(&root, &product, &resolved, reference)
                .map_err(AdmissionError::invalid)?;
            let strategy = catalog::display_path(&path)
                .map_err(|_| AdmissionError::invalid("Referenced strategy_run does not exist"))?;
            let content = read_config(&strategy)?;
            (Some(AdmittedFile::new(strategy, &content)), Some(content))
        };
        let formulas = compile_strategy(&root, compiler, strategy_text.as_deref().unwrap_or(&text))?;
        let admission = crate::strategy_sources::Admission::new(
            text.as_bytes(), strategy_text.as_deref().map(str::as_bytes), formulas,
        );
        let platform = &parsed["platform"];
        let display_label = if module == "wfa" {
            &label
        } else {
            platform["display_label"]
                .as_str()
                .filter(|label| !label.trim().is_empty())
                .unwrap_or(&label)
        };
        let badges = if module != "wfa" && platform["is_default"] == true {
            vec!["Default"]
        } else {
            vec![]
        };
        jobs.push(json!({"module":module,"label":label,"display_label":display_label,"label_badges":badges,
            "status":"queued","stage":"queued","stage_message":QUEUE_MESSAGE,"weight":1,
            "run_id":null,"started_at":null,"stage_durations":{},"completed_at":null,
            "error":null,"failure":{},"cancel_requested":false,"cancel_requested_at":null,
            "process":{"exit_observed":false},"resources":released_resources(),
            "logs":[],"log_events":[],"progress":{},"result_refs":{}}));
        configs.push(AdmittedConfig {
            admission,
            file: AdmittedFile::new(resolved, &text),
            strategy,
        });
    }
    Ok((
        AdmittedBatch {
            module: submission.module,
            configs,
        },
        jobs,
    ))
}

fn under_config_root(root: &Path, path: &Path, module: &str) -> bool {
    let folder = match module {
        "autorunner" => "runs",
        "wfa" => "wfa",
        _ => return false,
    };
    catalog::display_path(&root.join("workspace").join(folder))
        .is_ok_and(|directory| directory.starts_with(root) && path.starts_with(directory))
}

fn read_config(path: &Path) -> Result<String, AdmissionError> {
    if !path.is_file()
        || path
            .metadata()
            .is_ok_and(|metadata| metadata.len() > MAX_BODY as u64)
    {
        return Err(AdmissionError::invalid(
            "Batch config must be a bounded JSON file.",
        ));
    }
    std::fs::read_to_string(path).map_err(|err| AdmissionError::invalid(err.to_string()))
}

fn parse_config(text: &str) -> Result<Value, AdmissionError> {
    serde_json::from_str::<Value>(text.trim_start_matches('\u{feff}'))
        .ok()
        .filter(Value::is_object)
        .ok_or_else(|| AdmissionError::invalid("Batch config requires a JSON object."))
}

fn compile_strategy(
    root: &Path,
    compiler: &strategy_compiler::Compiler,
    text: &str,
) -> Result<std::collections::BTreeMap<String, String>, AdmissionError> {
    match compiler.compile(root, text) {
        Ok(mut compiled) => serde_json::from_value(compiled["formula_sources"].take())
            .map_err(|_| AdmissionError::invalid("Missing compiler dependency record")),
        Err(strategy_compiler::Failure::Unsupported(code, message)) => Err(AdmissionError(
            StatusCode::UNPROCESSABLE_ENTITY,
            code,
            message.into(),
        )),
        Err(strategy_compiler::Failure::Invalid(error)) => Err(AdmissionError::invalid(
            error["diagnostics"][0]["message"]
                .as_str()
                .or(error["message"].as_str())
                .unwrap_or("Invalid strategy configuration."),
        )),
        Err(strategy_compiler::Failure::Unavailable(message)) => Err(AdmissionError(
            StatusCode::SERVICE_UNAVAILABLE,
            "engine_unavailable",
            message,
        )),
    }
}

fn released_resources() -> Value {
    json!({"network_active":false,"capacity_held":false,"unsealed_temp_artifacts":0})
}

fn active(value: &Value) -> bool {
    matches!(value["status"].as_str(), Some("queued" | "running"))
}

fn timestamp() -> String {
    Local::now().to_rfc3339_opts(SecondsFormat::Secs, false)
}

fn respond(status: StatusCode, body: &Value) -> gateway::GatewayResponse {
    read_side::native_response(status, Bytes::from(serde_json::to_vec(body).unwrap()))
}

fn invalid_request() -> gateway::GatewayResponse {
    typed_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        "request_validation_failed",
        "Request payload does not match the API contract.",
    )
}

fn unknown_batch(id: &str) -> gateway::GatewayResponse {
    typed_error(
        StatusCode::NOT_FOUND,
        "not_found",
        format!("Unknown batch: {id}"),
    )
}

fn typed_error(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
) -> gateway::GatewayResponse {
    let message = message.into();
    respond(
        status,
        &json!({"error":{"code":code,"message":message},"detail":message}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scheduler() -> Scheduler {
        Scheduler::for_test()
    }

    fn queue(scheduler: &Scheduler, name: &str) -> String {
        let submission = AdmittedBatch::fixture("autorunner", &[name]);
        let (batch, _) = scheduler.enqueue(
            PathBuf::new(),
            submission,
            vec![json!({"status":"queued","label":name})],
        );
        batch["batch_id"].as_str().unwrap().into()
    }

    #[test]
    fn fifo_and_native_live_status() {
        let scheduler = scheduler();
        let idle = scheduler.live_status(false);
        assert_eq!(idle["server_session_id"], "app-test");
        assert_eq!(idle["server_started_at"], "2026-12-08T00:00:00+00:00");
        assert_eq!(idle["active_batches"], json!([]));
        assert_eq!(idle["resource_snapshot"]["scheduler_capacity"], 1);
        assert!(idle["resource_snapshot"]["cpu_count"].as_u64().unwrap() > 0);
        assert!(idle.get("rust_batch_services").is_none());
        let first = queue(&scheduler, "first.json");
        let second = queue(&scheduler, "second.json");
        assert_eq!(
            scheduler.live_status(false)["resource_snapshot"]["active_batch_count"],
            2
        );
        assert_eq!(scheduler.claim().unwrap().0, first);
        assert_eq!(scheduler.claim().unwrap().0, second);
        assert!(scheduler.claim().is_none());
    }

    #[tokio::test]
    async fn replay_shares_fifo_deduplicates_and_cancels_durably() {
        use http_body_util::BodyExt;
        let directory = tempfile::tempdir().unwrap();
        let repo = directory.path();
        let run = "source";
        let candidate = "strategy:matrix:fixed";
        selected_replay::fixture(
            repo,
            run,
            candidate,
            "summary_only",
            "perpetual_backtest_result.v1",
        );
        let scheduler = scheduler();
        let first = queue(&scheduler, "earlier.json");
        let (batch, drain) = scheduler
            .enqueue_replay(repo, run.into(), candidate.into())
            .unwrap();
        assert!(!drain);
        let id = batch["batch_id"].as_str().unwrap();
        assert_eq!(
            scheduler
                .enqueue_replay(repo, run.into(), candidate.into())
                .unwrap(),
            (batch.clone(), false)
        );
        assert_eq!(
            scheduler.live_status(false)["resource_snapshot"]["active_batch_count"],
            2
        );
        let root = repo.join("outputs/app").canonicalize().unwrap();
        let path = format!("/api/app/runs/{run}/candidates/{candidate}/selected-replay");
        let response = read_side::ReadSide::default()
            .get(
                &Method::GET,
                &path.parse().unwrap(),
                &header::HeaderMap::new(),
                repo,
            )
            .await
            .unwrap();
        let body: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(body["status"], "active");
        assert_eq!(body["batch_id"], id);
        assert_eq!(scheduler.claim().unwrap().0, first);
        assert_eq!(scheduler.cancel(id).status(), StatusCode::OK);
        assert!(scheduler.claim().is_none());
        let mut records = root.join("selected_replay_attempts").read_dir().unwrap();
        let record: Value = serde_json::from_slice(
            &std::fs::read(records.next().unwrap().unwrap().path()).unwrap(),
        )
        .unwrap();
        assert_eq!(record["status"], "cancelled");
        assert_eq!(record["attempt_id"], body["attempt_id"]);
        assert!(records.next().is_none());
    }

    #[test]
    fn queued_cancellation_releases_resources_and_removes_pending_job() {
        let scheduler = scheduler();
        let id = queue(&scheduler, "cancel.json");
        assert_eq!(scheduler.cancel(&id).status(), StatusCode::OK);
        let state = scheduler.state.lock().unwrap();
        let batch = state.batches.get(&id).unwrap();
        assert!(state.pending.is_empty());
        assert_eq!(batch.snapshot["status"], "canceled");
        assert_eq!(batch.snapshot["jobs"][0]["process"]["exit_observed"], true);
        assert_eq!(batch.events[1]["type"], "batch_cancel_requested");
        assert_eq!(batch.events[1]["seq"], 2);
    }

    #[test]
    fn running_cancel_waits_for_native_release() {
        let scheduler = scheduler();
        let id = queue(&scheduler, "running.json");
        scheduler.claim().unwrap();
        {
            let mut state = scheduler.state.lock().unwrap();
            let batch = state.batches.get_mut(&id).unwrap();
            batch.dispatched = true;
            batch.snapshot["jobs"][0] = json!({"status":"running","process":{"exit_observed":false},
                "resources":{"capacity_held":true}});
            batch.refresh_status();
        }
        assert_eq!(scheduler.cancel(&id).status(), StatusCode::OK);
        let mut state = scheduler.state.lock().unwrap();
        let batch = state.batches.get_mut(&id).unwrap();
        assert_eq!(batch.snapshot["status"], "running");
        assert_eq!(batch.snapshot["jobs"][0]["cancel_requested"], true);
        assert_eq!(
            batch.snapshot["jobs"][0]["resources"]["capacity_held"],
            true
        );
        batch.finish("canceled", "Canceled by user request");
        assert_eq!(batch.snapshot["status"], "canceled");
        assert_eq!(batch.snapshot["jobs"][0]["process"]["exit_observed"], true);
    }

    #[tokio::test]
    async fn websocket_event_stream_snapshots_and_resyncs() {
        let scheduler = scheduler();
        let id = queue(&scheduler, "stream.json");
        let mut stream = BatchStream {
            scheduler: scheduler.clone(),
            id: id.clone(),
            changes: scheduler.changes.subscribe(),
        };
        let mut cursor = None;
        let page = stream.page(&mut cursor).unwrap();
        assert_eq!(page[0]["type"], "batch_snapshot");
        assert_eq!(page[0]["cursor"], 1);
        scheduler.cancel(&id);
        assert!(stream.changed().await);
        assert_eq!(
            stream.page(&mut cursor).unwrap()[0]["type"],
            "batch_cancel_requested"
        );
        assert_eq!(cursor, Some(3));
        cursor = Some(u64::MAX);
        assert_eq!(stream.page(&mut cursor).unwrap()[0]["type"], "batch_resync");
    }

    #[test]
    fn native_compiler_rejects_invalid_strategy_when_engine_is_installed() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        match compile_strategy(
            &root,
            &strategy_compiler::Compiler::default(),
            r#"{"schema_version":"strategy_run"}"#,
        ) {
            Err(AdmissionError(StatusCode::BAD_REQUEST, "invalid_request", message)) => {
                assert!(!message.is_empty());
            }
            Err(AdmissionError(StatusCode::SERVICE_UNAVAILABLE, _, message))
                if message.contains("executable is unavailable") =>
            {
                // Cargo unit tests also run on desktop-only developer checkouts.
            }
            _ => panic!("invalid config escaped native strategy admission"),
        }
    }
}
