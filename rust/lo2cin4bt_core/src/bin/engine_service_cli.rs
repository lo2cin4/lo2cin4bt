use chrono::{DateTime, NaiveDate, Utc};
use lo2cin4bt_core::static_exchange_calendars::{
    StaticCalendarId, static_calendar_metadata, static_sessions_in_range,
};
use lo2cin4bt_core::yahoo_market_data_ingress::{
    YAHOO_MAX_ATTEMPTS, YahooChartWindow, YahooMarketDataIngressInput, YahooNullBarPolicy,
    YahooReqwestTransport, run_yahoo_market_data_ingress,
};
use lo2cin4bt_core::{
    ENGINE_SERVICE_MAX_PAYLOAD_BYTES, ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES,
    ENGINE_SERVICE_PROTOCOL_VERSION, EngineOperation, EngineServiceCommand, EngineServiceError,
    EngineServiceRequest, EngineServiceResponse, EngineServiceStatus, MeasuredEngineServiceRequest,
    handle_measured_engine_service_request,
    handle_measured_engine_service_request_with_cancellation_and_progress,
};
use std::collections::HashMap;
use std::io::{self, BufRead, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const ENGINE_WORKER_THREAD_NAME: &str = "engine-worker";

fn spawn_worker<F>(job: F, inject_failure: bool) -> io::Result<thread::JoinHandle<()>>
where
    F: FnOnce() + Send + 'static,
{
    if inject_failure {
        return Err(io::Error::other("injected worker spawn failure"));
    }
    thread::Builder::new()
        .name(ENGINE_WORKER_THREAD_NAME.to_string())
        .spawn(job)
}

fn worker_spawn_failure(
    request_id: &str,
    operation: Option<EngineOperation>,
    error: io::Error,
) -> EngineServiceResponse {
    let mut response = failure_for_identity(
        request_id,
        operation,
        "worker_spawn_failed",
        format!("unable to spawn engine worker: {error}"),
    );
    if let Some(detail) = response.error.as_mut() {
        detail.retryable = true;
    }
    response
}

const ENGINE_SERVICE_MAX_ACTIVE_OPERATIONS: usize = 64;
const ENGINE_SERVICE_MAX_IN_FLIGHT_PAYLOAD_BYTES: usize = 256 * 1024 * 1024;

fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Default)]
struct ServerResources {
    active: HashMap<String, ActiveRequest>,
    in_flight_payload_bytes: usize,
    active_mdb_v3: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ActiveRequest {
    payload_bytes: usize,
    is_mdb_v3: bool,
    cancel_requested: bool,
}

impl ServerResources {
    fn reserve(
        &mut self,
        request_id: &str,
        payload_bytes: usize,
        is_mdb_v3: bool,
    ) -> Result<(), &'static str> {
        if self.active.contains_key(request_id) {
            return Err("Rust server request_id is already active");
        }
        if self.active.len() >= ENGINE_SERVICE_MAX_ACTIVE_OPERATIONS {
            return Err("Rust server active-operation ceiling reached");
        }
        if is_mdb_v3 && self.active_mdb_v3 >= 2 {
            return Err("MarketDataBundle v3 concurrency/scratch ceiling reached");
        }
        let next_payload_bytes = self
            .in_flight_payload_bytes
            .checked_add(payload_bytes)
            .ok_or("Rust server aggregate in-flight payload accounting overflow")?;
        if next_payload_bytes > ENGINE_SERVICE_MAX_IN_FLIGHT_PAYLOAD_BYTES {
            return Err("Rust server aggregate in-flight payload ceiling reached");
        }
        self.active.insert(
            request_id.to_string(),
            ActiveRequest {
                payload_bytes,
                is_mdb_v3,
                cancel_requested: false,
            },
        );
        self.in_flight_payload_bytes = next_payload_bytes;
        if is_mdb_v3 {
            self.active_mdb_v3 += 1;
        }
        Ok(())
    }

    fn request_cancel(&mut self, request_id: &str) -> bool {
        let Some(record) = self.active.get_mut(request_id) else {
            return false;
        };
        record.cancel_requested = true;
        true
    }

    fn request_cancel_all(&mut self) {
        for record in self.active.values_mut() {
            record.cancel_requested = true;
        }
    }

    fn finish(&mut self, request_id: &str, payload_bytes: usize, is_mdb_v3: bool) -> bool {
        let record = self
            .active
            .remove(request_id)
            .expect("inactive resource reservation finish");
        assert_eq!(
            record.payload_bytes, payload_bytes,
            "active payload reservation identity mismatch"
        );
        assert_eq!(
            record.is_mdb_v3, is_mdb_v3,
            "active MDB v3 reservation identity mismatch"
        );
        self.in_flight_payload_bytes = self
            .in_flight_payload_bytes
            .checked_sub(record.payload_bytes)
            .expect("active payload accounting underflow");
        if record.is_mdb_v3 {
            self.active_mdb_v3 = self
                .active_mdb_v3
                .checked_sub(1)
                .expect("active MDB v3 accounting underflow");
        }
        record.cancel_requested
    }
}

struct ResourceReservation {
    resources: Arc<Mutex<ServerResources>>,
    request_id: String,
    payload_bytes: usize,
    is_mdb_v3: bool,
    finished: bool,
}

impl ResourceReservation {
    fn acquire(
        resources: Arc<Mutex<ServerResources>>,
        request_id: &str,
        payload_bytes: usize,
        is_mdb_v3: bool,
    ) -> Result<Self, &'static str> {
        {
            let mut state = resources.lock().unwrap_or_else(|error| error.into_inner());
            state.reserve(request_id, payload_bytes, is_mdb_v3)?;
        }
        Ok(Self {
            resources,
            request_id: request_id.to_string(),
            payload_bytes,
            is_mdb_v3,
            finished: false,
        })
    }

    fn terminal_finish(&mut self) -> bool {
        assert!(
            !self.finished,
            "resource reservation finished more than once"
        );
        self.finished = true;
        let mut state = self
            .resources
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.finish(&self.request_id, self.payload_bytes, self.is_mdb_v3)
    }
}

impl Drop for ResourceReservation {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let mut state = self
            .resources
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.finish(&self.request_id, self.payload_bytes, self.is_mdb_v3);
    }
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let result = if args.is_empty() || args == ["--server"] {
        run_server()
    } else {
        market_data_command(&args)
    };
    if let Err(exc) = result {
        eprintln!("{exc}");
        std::process::exit(2);
    }
}

fn seal_factor_command(
    path: &std::path::Path,
    output: &std::path::Path,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    use lo2cin4bt_core::{
        factor_store::{seal_factor, FactorSpec},
        pit_pipeline::{read_pit, PitManifest, PitReadOptions, PitVersion, SeriesPolicy},
    };
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request {
        source_path: std::path::PathBuf,
        source_sha256: Option<String>,
        backfill_lag_days: Option<u32>,
        pit_policy: std::collections::BTreeMap<String, SeriesPolicy>,
        factor: FactorSpec,
        decisions: Vec<i64>,
    }
    let req: Request = serde_json::from_slice(&std::fs::read(path)?)?;
    let input = path.parent().ok_or("invalid spec path")?.join(req.source_path);
    let source = read_pit(&input, PitReadOptions { backfill_lag_days: req.backfill_lag_days })?;
    let policy = PitManifest {
        schema_version: PitVersion::V1,
        source_sha256: req.source_sha256.unwrap_or_else(|| source.source_sha256().into()),
        series: req.pit_policy,
    };
    let m = seal_factor(output, &req.factor, &source, &policy, &req.decisions)?.manifest;
    Ok(serde_json::json!({
        "schema_version": m.schema_version, "factor_id": m.spec.factor_id,
        "row_count": m.row_count, "content_hash": m.content_hash,
        "parquet_relative_path": m.parquet_relative_path,
        "future_perturbation_verified": m.future_perturbation_verified,
        "backfill": m.backfill
    }))
}

fn market_data_command(args: &[String]) -> Result<(), String> {
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let result = match args.as_slice() {
        ["seal-factor", spec, output] => {
            seal_factor_command(spec.as_ref(), output.as_ref()).map_err(|e| e.to_string())?
        }
        ["ml-alpha", "--demo", preset, root] => {
            let study = lo2cin4bt_core::ml_alpha::run_demo(preset, std::path::Path::new(root))
                .map_err(|e| e.to_string())?;
            serde_json::to_value(study).map_err(|e| e.to_string())?
        }
        ["ml-alpha", request, output] => {
            let data = std::fs::read(request).map_err(|e| e.to_string())?;
            let study = lo2cin4bt_core::ml_alpha::discover_and_backtest(
                &serde_json::from_slice(&data).map_err(|e| e.to_string())?,
                std::path::Path::new(output),
            ).map_err(|e| e.to_string())?;
            serde_json::to_value(study).map_err(|e| e.to_string())?
        }
        ["periodic-comparison", repo, request, receipt] => {
            lo2cin4bt_core::composition_files::run_periodic_files(
                repo.as_ref(), request.as_ref(), receipt.as_ref(), &|| false,
            )?
        }
        ["plan-wfa", root, wrapper, timeline] => {
            let data = std::fs::read(timeline).map_err(|error| error.to_string())?;
            let timeline = serde_json::from_slice(&data).map_err(|error| error.to_string())?;
            lo2cin4bt_core::wfa_planner::plan(
                std::path::Path::new(root), std::path::Path::new(wrapper), timeline,
            )?
        }
        ["static-calendar", calendar, first, last] => {
            let id = StaticCalendarId::parse_strict(calendar).map_err(|err| err.to_string())?;
            let date =
                |label| NaiveDate::parse_from_str(label, "%Y-%m-%d").map_err(|err| err.to_string());
            let first = date(first)?;
            let last = date(last)?;
            if (last - first).num_days() > 46 * 366 {
                return Err("Static calendar query exceeds 46 years.".into());
            }
            let sessions =
                static_sessions_in_range(id, first, last).map_err(|err| err.to_string())?;
            serde_json::json!({"metadata": static_calendar_metadata(id), "sessions": sessions})
        }
        [
            "yahoo-ingress",
            symbol,
            interval,
            start,
            end,
            source_identity,
            output,
            options @ ..,
        ] => {
            let null_policy = match options {
                [] => YahooNullBarPolicy::RejectAnyNull,
                ["--skip-all-null-placeholders"] => YahooNullBarPolicy::SkipAllNullPlaceholders,
                _ => return Err(MARKET_DATA_USAGE.into()),
            };
            let instant = |value| {
                DateTime::parse_from_rfc3339(value)
                    .map(|timestamp| timestamp.with_timezone(&Utc))
                    .map_err(|err| err.to_string())
            };
            let input = YahooMarketDataIngressInput {
                symbol: (*symbol).into(),
                interval: (*interval).into(),
                source_identity: (*source_identity).into(),
                window: YahooChartWindow {
                    start: instant(start)?,
                    end_exclusive: instant(end)?,
                },
                max_attempts: YAHOO_MAX_ATTEMPTS,
                null_policy,
            };
            let mut transport = YahooReqwestTransport::new().map_err(|err| err.to_string())?;
            let result = run_yahoo_market_data_ingress(input, &mut transport, output)
                .map_err(|err| err.to_string())?;
            serde_json::to_value(result).map_err(|err| err.to_string())?
        }
        ["--help" | "-h"] => {
            println!("{MARKET_DATA_USAGE}");
            return Ok(());
        }
        _ => return Err(MARKET_DATA_USAGE.into()),
    };
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &result).map_err(|err| err.to_string())?;
    writeln!(stdout).map_err(|err| err.to_string())
}

const MARKET_DATA_USAGE: &str = "No arguments or --server: run the engine_service.v1 JSON Lines server.\n\
    seal-factor <spec.json> <out_dir>\n\
    ml-alpha --demo <btc|etfs> <fresh-study-directory>\n\
    ml-alpha <research.json> <signal-directory>\n\
    plan-wfa <repository-root> <wrapper.json> <evaluation-timeline.json>\n\
    periodic-comparison <repository-root> <request.json> <receipt.json>\n\
    static-calendar <calendar-id> <first-date> <last-date-inclusive>\n\
    yahoo-ingress <symbol> <interval> <start-rfc3339> <end-exclusive-rfc3339> \
    <source-identity> <output.parquet> [--skip-all-null-placeholders]";

fn consumes_worker_resources(command: EngineServiceCommand) -> bool {
    matches!(
        command,
        EngineServiceCommand::Execute
            | EngineServiceCommand::ExecuteEngineRequest
            | EngineServiceCommand::ExecuteEngineRequestBatch
            | EngineServiceCommand::Prepare
            | EngineServiceCommand::BindSealed
            | EngineServiceCommand::ValidateEngineRequest
            | EngineServiceCommand::CompileStrategyConfig
            | EngineServiceCommand::ValidateWfaConfig
    )
}

fn prune_finished_workers(workers: &mut Vec<thread::JoinHandle<()>>) {
    let mut active = Vec::with_capacity(workers.len());
    for handle in workers.drain(..) {
        if handle.is_finished() {
            let _ = handle.join();
        } else {
            active.push(handle);
        }
    }
    *workers = active;
}

fn run_server() -> Result<(), String> {
    let stdin = io::stdin();
    let mut input = stdin.lock();
    let stdout = Arc::new(Mutex::new(io::stdout()));
    let resources = Arc::new(Mutex::new(ServerResources::default()));
    run_server_io(&mut input, stdout, resources)
}

fn run_server_io<R: BufRead, W: Write + Send + 'static>(
    input: &mut R,
    stdout: Arc<Mutex<W>>,
    resources: Arc<Mutex<ServerResources>>,
) -> Result<(), String> {
    let mut workers: Vec<thread::JoinHandle<()>> = Vec::new();

    let loop_result: Result<(), String> = (|| {
        loop {
            prune_finished_workers(&mut workers);
            let input_text =
                match read_bounded_line(input, ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES)? {
                    None => break,
                    Some(Ok(value)) => value,
                    Some(Err(message)) => {
                        write_response(&stdout, &invalid_envelope(&message))?;
                        continue;
                    }
                };
            if input_text.trim().is_empty() {
                continue;
            }
            let request = match serde_json::from_str::<EngineServiceRequest>(&input_text) {
                Ok(request) => request,
                Err(exc) => {
                    write_response(&stdout, &invalid_envelope(&exc.to_string()))?;
                    continue;
                }
            };
            drop(input_text);
            let measured = match MeasuredEngineServiceRequest::new(request) {
                Ok(measured) => measured,
                Err(error) => {
                    write_response(
                        &stdout,
                        &EngineServiceResponse::failure(
                            &error.0,
                            "invalid_request",
                            format!("unable to size request payload: {}", error.1),
                        ),
                    )?;
                    continue;
                }
            };

            match measured.request().command {
                command if consumes_worker_resources(command) => {
                    let payload_bytes = measured.payload_bytes();
                    if payload_bytes > ENGINE_SERVICE_MAX_PAYLOAD_BYTES {
                        write_response(
                            &stdout,
                            &EngineServiceResponse::failure(
                                measured.request(),
                                "resource_budget_exceeded",
                                format!(
                                    "payload uses {payload_bytes} bytes; server ceiling is {ENGINE_SERVICE_MAX_PAYLOAD_BYTES}"
                                ),
                            ),
                        )?;
                        continue;
                    }
                    let is_mdb_v3 = matches!(
                        measured.request().operation,
                        Some(
                            EngineOperation::MarketDataBundleV3Replay
                                | EngineOperation::MarketDataBundleV3Seal
                                | EngineOperation::MarketDataBundleV3AtomicIngressSeal
                        )
                    );
                    let reservation = match ResourceReservation::acquire(
                        Arc::clone(&resources),
                        &measured.request().request_id,
                        payload_bytes,
                        is_mdb_v3,
                    ) {
                        Ok(reservation) => reservation,
                        Err(message) => {
                            write_response(
                                &stdout,
                                &EngineServiceResponse::failure(
                                    measured.request(),
                                    "resource_budget_exceeded",
                                    message.to_string(),
                                ),
                            )?;
                            continue;
                        }
                    };
                    write_response(
                        &stdout,
                        &EngineServiceResponse::progress(
                            measured.request(),
                            serde_json::json!({"stage": "accepted"}),
                        ),
                    )?;
                    let worker_stdout = Arc::clone(&stdout);
                    let request_id = measured.request().request_id.clone();
                    let operation = measured.request().operation;
                    let deadline_unix_ms = measured.request().deadline_unix_ms;
                    let cancellation_resources = Arc::clone(&resources);
                    let cancellation_request_id = request_id.clone();
                    let failure_id = request_id.clone();
                    let failure_operation = operation;
                    let worker = spawn_worker(
                        move || {
                            let mut reservation = reservation;
                            let response = match catch_unwind(AssertUnwindSafe(|| {
                                handle_measured_engine_service_request_with_cancellation_and_progress(
                                    measured,
                                    || {
                                        cancellation_resources
                                            .lock()
                                            .unwrap_or_else(|error| error.into_inner())
                                            .active
                                            .get(&cancellation_request_id)
                                            .is_some_and(|record| record.cancel_requested)
                                    },
                                    |progress| {
                                        let _ = write_response(&worker_stdout, &progress);
                                    },
                                )
                            })) {
                                Ok(response) => response,
                                Err(_) => failure_for_identity(
                                    &request_id,
                                    operation,
                                    "worker_panic",
                                    "Rust engine worker panicked".to_string(),
                                ),
                            };
                            let was_canceled = reservation.terminal_finish();
                            let deadline_expired = deadline_unix_ms
                                .is_some_and(|deadline| current_unix_ms() > deadline);
                            // This operation acknowledges cancellation only before its
                            // durable result-package commit. A late cancel cannot undo it.
                            let publication_completed = matches!(operation, Some(
                                EngineOperation::DesktopCompositionRun | EngineOperation::DesktopSelectedReplay
                                    | EngineOperation::DesktopMarketDataIngress | EngineOperation::DesktopBacktestExecute
                            )) && response.status == EngineServiceStatus::Ok
                                && response.result.as_ref().is_some_and(|result| result["status"] == "completed");
                            let final_response = if (was_canceled || deadline_expired) && !publication_completed {
                                failure_for_identity(
                                    &request_id,
                                    operation,
                                    if deadline_expired {
                                        "deadline_exceeded"
                                    } else {
                                        "canceled"
                                    },
                                    if deadline_expired {
                                        "request deadline elapsed during execution".to_string()
                                    } else {
                                        "request canceled by control command".to_string()
                                    },
                                )
                            } else {
                                response
                            };
                            let _ = write_response(&worker_stdout, &final_response);
                        },
                        false,
                    );
                    match worker {
                        Ok(handle) => workers.push(handle),
                        Err(error) => {
                            write_response(
                                &stdout,
                                &worker_spawn_failure(&failure_id, failure_operation, error),
                            )?;
                        }
                    }
                }
                EngineServiceCommand::Cancel => {
                    let target = measured
                        .request()
                        .payload
                        .get("target_request_id")
                        .and_then(serde_json::Value::as_str)
                        .filter(|value| !value.trim().is_empty())
                        .map(str::to_string);
                    let response = handle_measured_engine_service_request(measured);
                    if response.status == EngineServiceStatus::Ok {
                        if let Some(target) = target {
                            resources
                                .lock()
                                .unwrap_or_else(|error| error.into_inner())
                                .request_cancel(&target);
                        }
                    }
                    write_response(&stdout, &response)?;
                }
                EngineServiceCommand::Shutdown => {
                    let response = handle_measured_engine_service_request(measured);
                    let should_shutdown = response.status == EngineServiceStatus::ShuttingDown;
                    write_response(&stdout, &response)?;
                    if should_shutdown {
                        break;
                    }
                }
                _ => {
                    let response = handle_measured_engine_service_request(measured);
                    write_response(&stdout, &response)?;
                }
            }
        }
        Ok(())
    })();

    // Signal cancellation to all still-active workers and join them before
    // exiting so no background worker is killed mid-write on Shutdown or EOF.
    resources
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .request_cancel_all();
    for handle in workers {
        let _ = handle.join();
    }
    loop_result
}

fn failure_for_identity(
    request_id: &str,
    operation: Option<EngineOperation>,
    code: &str,
    message: String,
) -> EngineServiceResponse {
    EngineServiceResponse {
        protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
        request_id: request_id.to_string(),
        status: EngineServiceStatus::Error,
        operation,
        result: None,
        error: Some(EngineServiceError {
            code: code.to_string(),
            message,
            retryable: false,
        }),
    }
}

fn invalid_envelope(message: &str) -> EngineServiceResponse {
    EngineServiceResponse {
        protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
        request_id: String::new(),
        status: EngineServiceStatus::Error,
        operation: None,
        result: None,
        error: Some(EngineServiceError {
            code: "invalid_envelope".to_string(),
            message: message.to_string(),
            retryable: false,
        }),
    }
}

fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<Result<String, String>>, String> {
    let mut bytes = Vec::with_capacity(4096.min(max_bytes));
    let mut oversized = false;
    loop {
        let buffer = reader
            .fill_buf()
            .map_err(|error| format!("unable to read stdin frame: {error}"))?;
        if buffer.is_empty() {
            if bytes.is_empty() && !oversized {
                return Ok(None);
            }
            break;
        }
        let end = buffer.iter().position(|byte| *byte == b'\n');
        let consumed = end.map_or(buffer.len(), |index| index + 1);
        let content_end = end.unwrap_or(buffer.len());
        if !oversized {
            if bytes.len().saturating_add(content_end) > max_bytes {
                oversized = true;
                bytes.clear();
            } else {
                bytes.extend_from_slice(&buffer[..content_end]);
            }
        }
        reader.consume(consumed);
        if end.is_some() {
            break;
        }
    }
    if oversized {
        return Ok(Some(Err(format!(
            "request line exceeds the {max_bytes}-byte server ceiling"
        ))));
    }
    if bytes.last() == Some(&b'\r') {
        bytes.pop();
    }
    match String::from_utf8(bytes) {
        Ok(value) => Ok(Some(Ok(value))),
        Err(error) => Ok(Some(Err(format!("stdin frame is not UTF-8: {error}")))),
    }
}

fn write_response<W: Write>(
    stdout: &Arc<Mutex<W>>,
    response: &EngineServiceResponse,
) -> Result<(), String> {
    let timing_enabled = std::env::var_os("LO2CIN4BT_ENGINE_PHASE_TIMINGS").is_some();
    let serialization_started = Instant::now();
    let encoded = serde_json::to_string(response)
        .map_err(|exc| format!("unable to serialize engine response: {exc}"))?;
    let serialization_ms = serialization_started.elapsed().as_millis();
    let write_started = Instant::now();
    let mut writer = stdout
        .lock()
        .map_err(|_| "engine stdout lock poisoned".to_string())?;
    writeln!(writer, "{encoded}").map_err(|exc| format!("unable to write stdout: {exc}"))?;
    writer
        .flush()
        .map_err(|exc| format!("unable to flush stdout: {exc}"))?;
    if timing_enabled && response.status == EngineServiceStatus::Ok {
        eprintln!(
            "{{\"event\":\"engine_phase_timing\",\"request_id\":{:?},\"phase\":\"response_serialization\",\"phase_elapsed_ms\":{},\"bytes\":{}}}",
            response.request_id,
            serialization_ms,
            encoded.len()
        );
        eprintln!(
            "{{\"event\":\"engine_phase_timing\",\"request_id\":{:?},\"phase\":\"response_write_transport\",\"phase_elapsed_ms\":{}}}",
            response.request_id,
            write_started.elapsed().as_millis()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn spawn_failure_is_request_scoped() {
        let resources = Arc::new(Mutex::new(ServerResources::default()));
        let other = ResourceReservation::acquire(Arc::clone(&resources), "other", 8, false).unwrap();
        let failing = ResourceReservation::acquire(Arc::clone(&resources), "failed", 12, true).unwrap();
        let error = spawn_worker(move || drop(failing), true).unwrap_err();
        let response = worker_spawn_failure("failed", None, error);
        assert_eq!(response.request_id, "failed");
        assert_eq!(response.error.as_ref().unwrap().code, "worker_spawn_failed");
        assert!(response.error.unwrap().retryable);
        { let state = resources.lock().unwrap(); assert_eq!(state.active.len(), 1); assert_eq!(state.in_flight_payload_bytes, 8); assert_eq!(state.active_mdb_v3, 0); }
        spawn_worker(move || drop(other), false).unwrap().join().unwrap();
        let later = ResourceReservation::acquire(Arc::clone(&resources), "later", 4, false).unwrap();
        spawn_worker(move || drop(later), false).unwrap().join().unwrap();
        let state = resources.lock().unwrap();
        assert!(state.active.is_empty());
        assert_eq!(state.in_flight_payload_bytes, 0);
        assert_eq!(state.active_mdb_v3, 0);
    }

    #[test]
    fn thread_name_is_independent_of_request_id() {
        let id = "bad\0id".to_string();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = spawn_worker(move || {
            tx.send((thread::current().name().unwrap().to_string(), id)).unwrap();
        }, false).unwrap();
        handle.join().unwrap();
        let (name, protocol_id) = rx.recv().unwrap();
        assert_eq!(name, "engine-worker");
        assert_eq!(protocol_id, "bad\0id");
    }

    #[test]
    fn bounded_reader_rejects_and_discards_one_oversized_frame() {
        let mut bytes = vec![b'x'; 17];
        bytes.extend_from_slice(b"\n{}\n");
        let mut input = Cursor::new(bytes);
        let first = read_bounded_line(&mut input, 16).unwrap().unwrap();
        assert!(first.unwrap_err().contains("16-byte"));
        let second = read_bounded_line(&mut input, 16).unwrap().unwrap().unwrap();
        assert_eq!(second, "{}");
    }

    #[test]
    fn bounded_reader_accepts_exact_ceiling_and_eof() {
        let mut input = Cursor::new(b"1234567890123456\n".to_vec());
        assert_eq!(
            read_bounded_line(&mut input, 16).unwrap().unwrap().unwrap(),
            "1234567890123456"
        );
        assert!(read_bounded_line(&mut input, 16).unwrap().is_none());
    }

    #[test]
    fn bounded_reader_enforces_exact_64_mib_line_boundary() {
        let mut exact = vec![b'x'; ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES];
        exact.push(b'\n');
        let mut exact_input = Cursor::new(exact);
        assert_eq!(
            read_bounded_line(&mut exact_input, ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES)
                .unwrap()
                .unwrap()
                .unwrap()
                .len(),
            ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES
        );
        drop(exact_input);

        let mut oversized = vec![b'x'; ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES + 1];
        oversized.push(b'\n');
        let mut oversized_input = Cursor::new(oversized);
        assert!(
            read_bounded_line(&mut oversized_input, ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES)
                .unwrap()
                .unwrap()
                .unwrap_err()
                .contains("67108864-byte")
        );
    }

    #[test]
    fn aggregate_payload_reservation_uses_checked_atomic_ceiling_and_releases() {
        let resources = Arc::new(Mutex::new(ServerResources::default()));
        let one_request = ENGINE_SERVICE_MAX_PAYLOAD_BYTES;
        let first =
            ResourceReservation::acquire(Arc::clone(&resources), "aggregate-1", one_request, false)
                .unwrap();
        let second =
            ResourceReservation::acquire(Arc::clone(&resources), "aggregate-2", one_request, false)
                .unwrap();
        let third =
            ResourceReservation::acquire(Arc::clone(&resources), "aggregate-3", one_request, false)
                .unwrap();
        let fourth =
            ResourceReservation::acquire(Arc::clone(&resources), "aggregate-4", one_request, false)
                .unwrap();
        assert_eq!(
            resources.lock().unwrap().in_flight_payload_bytes,
            ENGINE_SERVICE_MAX_IN_FLIGHT_PAYLOAD_BYTES
        );
        assert!(
            ResourceReservation::acquire(Arc::clone(&resources), "aggregate-over", 1, false,)
                .err()
                .unwrap()
                .contains("aggregate")
        );
        drop(second);
        let replacement =
            ResourceReservation::acquire(Arc::clone(&resources), "aggregate-5", 1, false).unwrap();
        assert_eq!(
            resources.lock().unwrap().in_flight_payload_bytes,
            3 * one_request + 1
        );
        drop((first, third, fourth, replacement));
        let final_state = resources.lock().unwrap();
        assert!(final_state.active.is_empty());
        assert_eq!(final_state.in_flight_payload_bytes, 0);
    }

    #[test]
    fn duplicate_and_mdb_rejections_do_not_leak_resource_accounting() {
        let resources = Arc::new(Mutex::new(ServerResources::default()));
        let first =
            ResourceReservation::acquire(Arc::clone(&resources), "mdb-1", 10, true).unwrap();
        let second =
            ResourceReservation::acquire(Arc::clone(&resources), "mdb-2", 20, true).unwrap();
        assert!(
            ResourceReservation::acquire(Arc::clone(&resources), "mdb-1", 999, false,)
                .err()
                .unwrap()
                .contains("already active")
        );
        assert!(
            ResourceReservation::acquire(Arc::clone(&resources), "mdb-3", 30, true,)
                .err()
                .unwrap()
                .contains("concurrency")
        );
        {
            let state = resources.lock().unwrap();
            assert_eq!(state.active.len(), 2);
            assert_eq!(state.in_flight_payload_bytes, 30);
            assert_eq!(state.active_mdb_v3, 2);
        }
        drop((first, second));
        let state = resources.lock().unwrap();
        assert!(state.active.is_empty());
        assert_eq!(state.in_flight_payload_bytes, 0);
        assert_eq!(state.active_mdb_v3, 0);
    }

    #[test]
    fn reservation_releases_on_worker_panic_and_terminal_error_scope() {
        let resources = Arc::new(Mutex::new(ServerResources::default()));
        let panic_resources = Arc::clone(&resources);
        assert!(catch_unwind(AssertUnwindSafe(move || {
            let _reservation =
                ResourceReservation::acquire(panic_resources, "panic", 123, false).unwrap();
            panic!("worker panic probe");
        }))
        .is_err());
        {
            let mut reservation =
                ResourceReservation::acquire(Arc::clone(&resources), "typed-error", 456, false)
                    .unwrap();
            let _terminal_error: Result<(), &str> = Err("typed operation error");
            assert!(!reservation.terminal_finish());
        }
        {
            let mut reservation =
                ResourceReservation::acquire(Arc::clone(&resources), "success", 789, false)
                    .unwrap();
            assert!(!reservation.terminal_finish());
        }
        let state = resources.lock().unwrap();
        assert!(state.active.is_empty());
        assert_eq!(state.in_flight_payload_bytes, 0);
    }

    #[test]
    fn aggregate_checked_add_overflow_rejects_without_mutation() {
        let mut state = ServerResources {
            active: HashMap::new(),
            in_flight_payload_bytes: usize::MAX,
            active_mdb_v3: 0,
        };
        assert!(state
            .reserve("overflow", 1, false)
            .unwrap_err()
            .contains("overflow"));
        assert!(state.active.is_empty());
        assert_eq!(state.in_flight_payload_bytes, usize::MAX);
    }

    #[test]
    #[should_panic(expected = "active payload accounting underflow")]
    fn finish_accounting_underflow_fails_loud() {
        let mut state = ServerResources {
            active: HashMap::from([(
                "underflow".to_string(),
                ActiveRequest {
                    payload_bytes: 1,
                    is_mdb_v3: false,
                    cancel_requested: false,
                },
            )]),
            in_flight_payload_bytes: 0,
            active_mdb_v3: 0,
        };
        state.finish("underflow", 1, false);
    }

    #[test]
    #[should_panic(expected = "inactive resource reservation finish")]
    fn duplicate_finish_fails_loud() {
        let mut state = ServerResources::default();
        state.finish("missing", 0, false);
    }

    #[test]
    fn cancel_finish_race_has_no_stale_flag_and_allows_same_id_reuse() {
        let resources = Arc::new(Mutex::new(ServerResources::default()));
        let mut first =
            ResourceReservation::acquire(Arc::clone(&resources), "reuse", 10, false).unwrap();
        assert!(resources.lock().unwrap().request_cancel("reuse"));
        assert!(first.terminal_finish());
        assert!(!resources.lock().unwrap().request_cancel("reuse"));

        let mut reused =
            ResourceReservation::acquire(Arc::clone(&resources), "reuse", 20, false).unwrap();
        assert!(!reused.terminal_finish());
        let state = resources.lock().unwrap();
        assert!(state.active.is_empty());
        assert_eq!(state.in_flight_payload_bytes, 0);
    }

    #[test]
    fn large_validate_is_cancel_reachable_and_releases_exact_accounting() {
        let resources = Arc::new(Mutex::new(ServerResources::default()));
        let request = EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: "large-validate".to_string(),
            command: EngineServiceCommand::ValidateEngineRequest,
            operation: None,
            payload: serde_json::json!({"blob": "x".repeat(1024 * 1024)}),
            deadline_unix_ms: None,
            resource_budget: Default::default(),
        };
        let measured = MeasuredEngineServiceRequest::new(request).unwrap();
        assert!(consumes_worker_resources(measured.request().command));
        let payload_bytes = measured.payload_bytes();
        let mut reservation = ResourceReservation::acquire(
            Arc::clone(&resources),
            &measured.request().request_id,
            payload_bytes,
            false,
        )
        .unwrap();
        assert!(resources.lock().unwrap().request_cancel("large-validate"));
        let response = handle_measured_engine_service_request(measured);
        assert_eq!(response.status, EngineServiceStatus::Error);
        assert!(reservation.terminal_finish());
        let state = resources.lock().unwrap();
        assert!(state.active.is_empty());
        assert_eq!(state.in_flight_payload_bytes, 0);
    }

    #[test]
    fn control_commands_do_not_consume_or_observe_worker_quota() {
        assert!(consumes_worker_resources(EngineServiceCommand::Execute));
        assert!(consumes_worker_resources(
            EngineServiceCommand::ValidateEngineRequest
        ));
        for command in [
            EngineServiceCommand::Health,
            EngineServiceCommand::Capabilities,
            EngineServiceCommand::Cancel,
            EngineServiceCommand::Shutdown,
        ] {
            assert!(!consumes_worker_resources(command));
        }
    }

    #[test]
    fn line_payload_mdb_and_aggregate_limits_are_distinct_contracts() {
        assert_eq!(ENGINE_SERVICE_MAX_REQUEST_LINE_BYTES, 64 * 1024 * 1024);
        assert_eq!(ENGINE_SERVICE_MAX_PAYLOAD_BYTES, 64 * 1024 * 1024);
        assert_eq!(
            ENGINE_SERVICE_MAX_IN_FLIGHT_PAYLOAD_BYTES,
            256 * 1024 * 1024
        );
        assert_eq!(
            lo2cin4bt_core::MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES,
            8 * 1024 * 1024
        );
    }

    #[test]
    fn worker_handler_source_does_not_deep_clone_request_payload() {
        let source = include_str!("engine_service_cli.rs");
        let forbidden = ["request", ".clone()"].concat();
        assert!(!source.contains(&forbidden));
        let worker_index = source.find("spawn_worker(\n").or_else(|| source.find("spawn_worker(move ||")).unwrap();
        let handler_index = worker_index
            + source[worker_index..]
                .find("handle_measured_engine_service_request_with_cancellation_and_progress(")
                .unwrap();
        let finish_index = worker_index
            + source[worker_index..]
                .find("reservation.terminal_finish()")
                .unwrap();
        assert!(handler_index < finish_index);
        assert!(source.find("drop(input_text)").unwrap() < handler_index);

        let core_source = include_str!("../engine_service.rs");
        let payload_clone = ["request.payload", ".clone()"].concat();
        assert!(!core_source.contains(&payload_clone));
    }

    #[test]
    fn h12_invalid_cancel_and_shutdown_do_not_apply_side_effects_and_non_utf8_recovers() {
        let resources = Arc::new(Mutex::new(ServerResources::default()));
        // Pre-reserve an active request to verify invalid Cancel does NOT mark it canceled.
        let active_reservation =
            ResourceReservation::acquire(Arc::clone(&resources), "active-job", 32, false).unwrap();

        let bad_cancel = serde_json::json!({
            "protocol_version": "wrong-version",
            "request_id": "bad-cancel-1",
            "command": "cancel",
            "payload": {"target_request_id": "active-job"}
        });
        let bad_shutdown = serde_json::json!({
            "protocol_version": "wrong-version",
            "request_id": "bad-shutdown-1",
            "command": "shutdown",
            "payload": {}
        });
        let health = serde_json::json!({
            "protocol_version": ENGINE_SERVICE_PROTOCOL_VERSION,
            "request_id": "health-after-errors",
            "command": "health",
            "payload": {}
        });
        let good_cancel = serde_json::json!({
            "protocol_version": ENGINE_SERVICE_PROTOCOL_VERSION,
            "request_id": "good-cancel-1",
            "command": "cancel",
            "payload": {"target_request_id": "active-job"}
        });
        let good_shutdown = serde_json::json!({
            "protocol_version": ENGINE_SERVICE_PROTOCOL_VERSION,
            "request_id": "good-shutdown-1",
            "command": "shutdown",
            "payload": {}
        });

        let trailing_health = serde_json::json!({
            "protocol_version": ENGINE_SERVICE_PROTOCOL_VERSION,
            "request_id": "health-after-shutdown-ignored",
            "command": "health",
            "payload": {}
        });

        let mut stream = Vec::new();
        stream.extend_from_slice(bad_cancel.to_string().as_bytes());
        stream.push(b'\n');
        stream.extend_from_slice(bad_shutdown.to_string().as_bytes());
        stream.push(b'\n');
        // Invalid UTF-8 line must return a single invalid_envelope error, not abort the server.
        stream.extend_from_slice(&[0xff, 0xfe, b'\n']);
        stream.extend_from_slice(health.to_string().as_bytes());
        stream.push(b'\n');
        stream.extend_from_slice(good_cancel.to_string().as_bytes());
        stream.push(b'\n');
        stream.extend_from_slice(good_shutdown.to_string().as_bytes());
        stream.push(b'\n');
        // Must never be processed because valid Shutdown exits the server loop.
        stream.extend_from_slice(trailing_health.to_string().as_bytes());
        stream.push(b'\n');

        let mut input = Cursor::new(stream);
        let output = Arc::new(Mutex::new(Vec::<u8>::new()));
        run_server_io(&mut input, Arc::clone(&output), Arc::clone(&resources)).unwrap();

        let text = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        let responses: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(responses.len(), 6, "got responses: {responses:?}");
        assert_eq!(responses[0]["request_id"], "bad-cancel-1");
        assert_eq!(responses[0]["status"], "error");
        assert_eq!(responses[1]["request_id"], "bad-shutdown-1");
        assert_eq!(responses[1]["status"], "error");
        assert_eq!(responses[2]["status"], "error");
        assert_eq!(responses[2]["error"]["code"], "invalid_envelope");
        assert_eq!(responses[3]["request_id"], "health-after-errors");
        assert_eq!(responses[3]["status"], "ok");
        assert_eq!(responses[4]["request_id"], "good-cancel-1");
        assert_eq!(responses[4]["status"], "ok");
        assert_eq!(responses[5]["request_id"], "good-shutdown-1");
        assert_eq!(responses[5]["status"], "shutting_down");

        // Now verify independently that an invalid Cancel followed by no valid
        // Cancel (and before shutdown) leaves `cancel_requested == false`.
        let resources2 = Arc::new(Mutex::new(ServerResources::default()));
        let mut r2 =
            ResourceReservation::acquire(Arc::clone(&resources2), "active-job", 32, false).unwrap();
        let req = serde_json::from_value::<EngineServiceRequest>(bad_cancel).unwrap();
        let measured = MeasuredEngineServiceRequest::new(req).unwrap();
        let resp = handle_measured_engine_service_request(measured);
        assert_eq!(resp.status, EngineServiceStatus::Error);
        assert!(!r2.terminal_finish());

        drop(active_reservation);
    }

    #[test]
    fn h12_clean_shutdown_joins_spawned_workers_before_exiting() {
        let resources = Arc::new(Mutex::new(ServerResources::default()));
        let validate_req = serde_json::json!({
            "protocol_version": ENGINE_SERVICE_PROTOCOL_VERSION,
            "request_id": "worker-job-1",
            "command": "validate_engine_request",
            "payload": {}
        });
        let shutdown_req = serde_json::json!({
            "protocol_version": ENGINE_SERVICE_PROTOCOL_VERSION,
            "request_id": "shutdown-join-1",
            "command": "shutdown",
            "payload": {}
        });
        let mut stream = Vec::new();
        stream.extend_from_slice(validate_req.to_string().as_bytes());
        stream.push(b'\n');
        stream.extend_from_slice(shutdown_req.to_string().as_bytes());
        stream.push(b'\n');

        let mut input = Cursor::new(stream);
        let output = Arc::new(Mutex::new(Vec::<u8>::new()));
        run_server_io(&mut input, Arc::clone(&output), Arc::clone(&resources)).unwrap();

        // Because run_server_io joins all active workers before returning,
        // `resources.active` must be completely empty and the worker's terminal
        // response must already be written to `output`.
        assert!(resources.lock().unwrap().active.is_empty());
        let text = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        let responses: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        // Progress ("accepted"), shutdown ("shutting_down"), and worker's terminal response ("error" or "canceled").
        assert_eq!(responses.len(), 3, "got responses: {responses:?}");
        assert!(responses.iter().any(|r| {
            r["request_id"] == "worker-job-1" && r["status"] == "error"
        }));
    }
}
