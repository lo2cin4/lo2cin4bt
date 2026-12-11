use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use futures_util::{stream, StreamExt};
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full, Limited, StreamBody};
use hyper::body::{Body, Frame, Incoming};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::http::uri::Authority;
use hyper::{client, Method, Request, Response, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::time::{sleep, timeout};

use crate::{authoring, catalog, copilot, http_server, read_side, screenshots};
use crate::worker::{WorkerError, WorkerSupervisor};

const HEALTH: &str = "/api/app/health";
const FOCUS: &str = "/api/app/ui/focus";
const EVENTS: &str = "/api/app/ui/events";
const CONFIGS: &str = "/api/app/run-center/configs";
const COPILOT_CONFIG: &str = "/api/app/copilot/config";
const COPILOT_TEST: &str = "/api/app/copilot/test";
const COPILOT_MODELS: &str = "/api/app/copilot/models";
const COPILOT_CHAT: &str = "/api/app/copilot/chat";
pub(crate) const WORKER_VALIDATE: &str = "/api/app/internal/copilot/validate-config";
pub(crate) const WORKER_TOOL_HEADER: &str = "x-lo2cin4bt-worker-tool";
const READ_PROJECTION_HEADER: &str = "x-lo2cin4bt-read-projection";
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const REVIEW_PREVIEW_BODY_LIMIT: usize = 64 * 1024;
const CONTENT_SECURITY_POLICY: &str = "default-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'; img-src 'self' data: blob:; style-src 'self' 'unsafe-inline'; font-src 'self' data:; connect-src 'self' ws: wss:";
const ALLOWED_UI_ROUTES: &[&str] = &[
    "/",
    "/run-center",
    "/metrics",
    "/metrics/parameter-matrix",
    "/metrics/backtests",
    "/wfa",
    "/compositions",
];
const ALLOWED_SEARCH_KEYS: &[&str] = &["runId", "backtestId", "tab", "candidateId"];

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type GatewayBody = UnsyncBoxBody<Bytes, io::Error>;
pub(crate) type GatewayResponse = Response<GatewayBody>;

pub(crate) struct Gateway {
    root: PathBuf,
    worker: WorkerSupervisor,
    public_addr: Option<SocketAddr>,
    screenshot_token: String,
    session_id: String,
    started_at: String,
    focus: Mutex<FocusSnapshot>,
    events: broadcast::Sender<Arc<FocusEvent>>,
    copilot: copilot::Copilot,
    read_side: read_side::ReadSide,
    authoring: authoring::Authoring,
    scheduler: crate::scheduler::Scheduler,
}

enum Route {
    Health,
    FocusSnapshot,
    FocusPublish,
    Events,
    Configs,
    Copilot(copilot::Action),
    Screenshots,
    WorkerOnly,
    Proxy,
    Static,
    Disallowed(&'static str),
}

fn route_for<B>(request: &Request<B>) -> Route {
    let path = request.uri().path();
    if percent_decode_str(path).decode_utf8().is_ok_and(|decoded| {
        decoded.strip_suffix('/').unwrap_or(&decoded) == screenshots::PATH
    }) {
        return if request.method() == Method::POST {
            Route::Screenshots
        } else {
            Route::Disallowed("POST")
        };
    }
    match (request.method(), path) {
        (&Method::GET, HEALTH) => Route::Health,
        (&Method::GET, FOCUS) => Route::FocusSnapshot,
        (&Method::POST, FOCUS) => Route::FocusPublish,
        (&Method::GET, EVENTS) => Route::Events,
        (&Method::GET, CONFIGS) => Route::Configs,
        (&Method::GET, COPILOT_CONFIG) => Route::Copilot(copilot::Action::ReadConfig),
        (&Method::PUT, COPILOT_CONFIG) => Route::Copilot(copilot::Action::UpdateConfig),
        (&Method::POST, COPILOT_TEST) => Route::Copilot(copilot::Action::Test),
        (&Method::POST, COPILOT_MODELS) => Route::Copilot(copilot::Action::Models),
        (&Method::POST, COPILOT_CHAT) => Route::Copilot(copilot::Action::Chat),
        (_, COPILOT_CONFIG) => Route::Disallowed("GET, PUT"),
        (_, COPILOT_TEST | COPILOT_MODELS | COPILOT_CHAT) => Route::Disallowed("POST"),
        (_, WORKER_VALIDATE) => Route::WorkerOnly,
        (_, path) if path.starts_with("/api/app/internal/scheduler/") => Route::WorkerOnly,
        (_, FOCUS) => Route::Disallowed("GET, POST"),
        (_, HEALTH | EVENTS | CONFIGS) => Route::Disallowed("GET"),
        (_, path) if path.starts_with("/api/") || path == "/api" => Route::Proxy,
        (&Method::GET | &Method::HEAD, _) => Route::Static,
        _ => Route::Disallowed("GET, HEAD"),
    }
}

#[derive(Default, Serialize)]
struct FocusSnapshot {
    seq: u64,
    latest: Option<Arc<FocusEvent>>,
}

#[derive(Serialize)]
struct FocusEvent {
    seq: u64,
    #[serde(rename = "type")]
    kind: &'static str,
    path: String,
    search: std::collections::BTreeMap<String, String>,
    reason: String,
    updated_at: String,
}

#[derive(Deserialize)]
struct FocusRequest {
    #[serde(alias = "route")]
    path: String,
    #[serde(default)]
    search: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    reason: String,
}

impl Gateway {
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn scheduler(&self) -> crate::scheduler::Scheduler {
        self.scheduler.clone()
    }

    pub(crate) fn product_root(&self) -> &Path {
        self.worker.product_root()
    }

    pub(crate) fn new(root: PathBuf, worker: WorkerSupervisor) -> Self {
        let session_id = format!("app-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let started_at = chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, false);
        let scheduler = crate::scheduler::Scheduler::new(worker.clone(), &session_id, &started_at);
        Self {
            root,
            worker,
            public_addr: None,
            screenshot_token: uuid::Uuid::new_v4().simple().to_string(),
            session_id,
            started_at,
            focus: Mutex::default(),
            events: broadcast::channel(64).0,
            copilot: copilot::Copilot::default(),
            read_side: read_side::ReadSide::default(),
            authoring: authoring::Authoring::default(),
            scheduler,
        }
    }

    pub(crate) async fn serve(mut self, listener: TcpListener) {
        self.public_addr = listener.local_addr().ok();
        let gateway = Arc::new(self);
        loop {
            let stream = match listener.accept().await {
                Ok((stream, _)) => stream,
                Err(error) => {
                    eprintln!("gateway accept: {error}");
                    sleep(POLL_INTERVAL).await;
                    continue;
                }
            };
            let gateway = gateway.clone();
            tokio::spawn(async move {
                let _ = http_server::serve_connection(stream, &gateway).await;
            });
        }
    }

    pub(crate) async fn handle(&self, request: Request<GatewayBody>) -> GatewayResponse {
        let path = request.uri().path();
        let no_store = path.starts_with("/api/") || path.starts_with("/assets/");
        let mut response = if let Err(response) = validate_headers(&request) {
            if authoring::Action::parse(request.method(), path).is_some() {
                authoring::security_error(response.status())
            } else {
                *response
            }
        } else {
            self.route(request).await
        };
        let html = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/html"));
        secure_headers(response.headers_mut(), no_store || html);
        response
    }

    async fn route(&self, mut request: Request<GatewayBody>) -> GatewayResponse {
        match route_for(&request) {
            Route::Health => json_response(&self.health()),
            Route::FocusSnapshot => json_response(&*self.focus.lock().unwrap()),
            Route::FocusPublish => self.publish_focus(request.into_body()).await,
            Route::Events => self.ui_events(),
            Route::Configs => match self.run_center_configs().await {
                Ok(configs) => json_response(&configs),
                Err(message) => error(StatusCode::INTERNAL_SERVER_ERROR, message),
            },
            Route::Copilot(action) => {
                let (parts, body) = request.into_parts();
                let host = parts.headers[header::HOST]
                    .to_str()
                    .expect("validated Host");
                self.copilot.handle(action, body, self, host).await
            }
            Route::Screenshots => screenshots::handle(request, &self.root, self.public_addr, &self.screenshot_token).await,
            Route::WorkerOnly => error(StatusCode::NOT_FOUND, "Not Found"),
            Route::Disallowed(allowed) => {
                let mut response = error(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
                response
                    .headers_mut()
                    .insert(header::ALLOW, HeaderValue::from_static(allowed));
                response
            }
            Route::Proxy => {
                if request.method() == Method::POST
                    && matches!(request.uri().path(), "/api/app/compositions" | "/api/app/compositions/analysis")
                {
                    request = match self.scheduler.composition_route(request, &self.root).await {
                        Ok(response) => return response,
                        Err(legacy) => legacy,
                    };
                }
                if request.method() == Method::POST
                    && request.uri().path() == crate::benchmark_catalog::IMPORT_PATH
                {
                    return crate::benchmark_catalog::import(&self.root, request.into_body()).await;
                }
                if request.method() == Method::GET && request.uri().path() == "/api/app/live-status" {
                    let include_services = request.headers().get(READ_PROJECTION_HEADER)
                        .is_some_and(|value| value == "live");
                    let live = self.scheduler.live_status(include_services);
                    return read_side::native_response(StatusCode::OK, Bytes::from(serde_json::to_vec(&live).unwrap()));
                }
                if request.uri().path() == "/api/app/batches" || request.uri().path().starts_with("/api/app/batches/")
                    || (request.method() == Method::POST
                        && read_side::selected_replay::route(request.uri().path()).is_some())
                {
                    return self.scheduler.route(request, &self.root).await;
                }
                if let Some(action) = authoring::Action::parse(request.method(), request.uri().path()) {
                    return self.authoring.handle(action, request, self, &self.root).await;
                }
                if request.method() == Method::GET && request.uri().path() == "/api/app/command-center" {
                    if let Some(response) = self.native_command_center().await {
                        return response;
                    }
                }
                if let Some(response) = self.read_side.get(request.method(), request.uri(), request.headers(), &self.root).await {
                    return response;
                }
                if request.headers().get(screenshots::NATIVE_ONLY).is_some_and(|value| value == self.screenshot_token.as_str()) {
                    if let Some(response) = read_side::screenshot_read(request.method(), request.uri(), &self.root).await {
                        return response;
                    }
                    return screenshots::unavailable_read();
                }
                if request.method() == Method::POST && read_side::accepts_review_preview(request.uri())
                    && request.headers().get(header::CONTENT_TYPE).is_some_and(|value| value == "application/json")
                    && !request.headers().contains_key(header::CONTENT_ENCODING)
                    && request.headers().get(header::CONTENT_LENGTH)
                        .and_then(|value| value.to_str().ok()?.parse::<usize>().ok())
                        .is_some_and(|length| length <= REVIEW_PREVIEW_BODY_LIMIT)
                {
                    let (parts, body) = request.into_parts();
                    let Ok(body) = Limited::new(body, REVIEW_PREVIEW_BODY_LIMIT).collect().await else {
                        return error(StatusCode::BAD_REQUEST, "Invalid request body.");
                    };
                    let body = body.to_bytes();
                    let projected = self.read_side.review_preview(&parts.uri, &parts.headers, &self.root, &body).await;
                    if let Some(response) = projected {
                        return response;
                    }
                    request = Request::from_parts(parts, Full::new(body)
                        .map_err(|never| match never {}).boxed_unsync());
                }
                request.headers_mut().remove(WORKER_TOOL_HEADER);
                request.headers_mut().remove(READ_PROJECTION_HEADER);
                if read_side::publish_on_fallback(request.method(), request.uri()) {
                    request.headers_mut().insert(READ_PROJECTION_HEADER, HeaderValue::from_static("publish"));
                }
                let observe_legacy = request.method() == Method::POST
                    && matches!(request.uri().path(), "/api/app/compositions" | "/api/app/compositions/analysis");
                let merge_command = request.method() == Method::GET
                    && request.uri().path() == "/api/app/command-center";
                if observe_legacy || merge_command {
                    request.headers_mut().remove(header::ACCEPT_ENCODING);
                }
                let mut response = self.proxy(request).await;
                if response.status().is_success() && (observe_legacy || merge_command) {
                    let (mut parts, body) = response.into_parts();
                    let Ok(bytes) = Limited::new(body, 32 * 1024 * 1024).collect().await else {
                        return error(StatusCode::BAD_GATEWAY, "Invalid worker response body.");
                    };
                    let mut bytes = bytes.to_bytes();
                    if let Ok(mut value) = serde_json::from_slice::<Value>(&bytes) {
                        if observe_legacy {
                            self.scheduler.observe_legacy(value);
                        } else {
                            let live = self.scheduler.live_status(true);
                            value["active_batches"] = live["active_batches"].clone();
                            value["resource_snapshot"]["active_batch_count"] =
                                live["resource_snapshot"]["active_batch_count"].clone();
                            parts.headers.remove(header::CONTENT_LENGTH);
                            bytes = Bytes::from(serde_json::to_vec(&value).unwrap());
                        }
                    }
                    response = Response::from_parts(parts, Full::new(bytes)
                        .map_err(|never| match never {}).boxed_unsync());
                }
                response
            }
            Route::Static => {
                serve_static(
                    self.product_root().join("plotter/web/dist"),
                    request.uri().path().to_owned(),
                    request.method() == Method::HEAD,
                )
                .await
            }
        }
    }

    async fn native_command_center(&self) -> Option<GatewayResponse> {
        let mut snapshot = self.read_side.command(&self.root).await?;
        snapshot.merge_live(&self.scheduler.live_status(true))?;
        Some(read_side::native_response(StatusCode::OK, Bytes::from(serde_json::to_vec(&snapshot).ok()?)))
    }

    pub(crate) fn health(&self) -> serde_json::Value {
        json!({
            "status": "ok",
            "version": env!("CARGO_PKG_VERSION"),
            "gateway": "rust_in_process_v1",
            "server_session_id": self.session_id,
            "server_started_at": self.started_at,
            "python_worker_ready": self.worker.is_ready(),
        })
    }

    pub(crate) async fn run_center_configs(&self) -> Result<serde_json::Value, &'static str> {
        let root = self.root.clone();
        let product = self.product_root().to_owned();
        match tokio::task::spawn_blocking(move || catalog::run_center_configs(&root, &product)).await {
            Ok(Ok(configs)) => Ok(configs),
            failure => {
                eprintln!("Run Center config listing failed: {failure:?}");
                Err("Unable to list Run Center configs.")
            }
        }
    }

    pub(crate) async fn publish_focus(&self, body: GatewayBody) -> GatewayResponse {
        let Ok(body) = Limited::new(body, 64 * 1024).collect().await else {
            return error(StatusCode::BAD_REQUEST, "Invalid UI focus payload.");
        };
        let Ok(mut request) = serde_json::from_slice::<FocusRequest>(&body.to_bytes()) else {
            return error(StatusCode::BAD_REQUEST, "Invalid UI focus payload.");
        };
        if let Some(run_id) = request.search.remove("run_id") {
            if request.search.insert("runId".into(), run_id).is_some() {
                return error(StatusCode::BAD_REQUEST, "Specify only one run ID.");
            }
        }
        let path = python_trim(&request.path);
        if !ALLOWED_UI_ROUTES.contains(&path) {
            return error(
                StatusCode::BAD_REQUEST,
                format!("Unsupported UI route {:?}", request.path),
            );
        }
        for (key, value) in &mut request.search {
            if !ALLOWED_SEARCH_KEYS.contains(&key.as_str()) {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!("Unsupported search parameter {key:?}"),
                );
            }
            let trimmed = python_trim(value);
            if trimmed.chars().count() > 512 || trimmed.contains(['\r', '\n', '\0']) {
                return error(
                    StatusCode::BAD_REQUEST,
                    format!("Invalid value for search parameter {key:?}"),
                );
            }
            *value = trimmed.to_owned();
        }
        request.search.retain(|_, value| !value.is_empty());

        let mut snapshot = self.focus.lock().unwrap();
        snapshot.seq += 1;
        let event = Arc::new(FocusEvent {
            seq: snapshot.seq,
            kind: "focus",
            path: path.to_owned(),
            search: request.search,
            reason: python_trim(&request.reason).chars().take(240).collect(),
            updated_at: Utc::now().to_rfc3339(),
        });
        snapshot.latest = Some(event.clone());
        let _ = self.events.send(event.clone());
        json_response(&*event)
    }

    fn ui_events(&self) -> GatewayResponse {
        let (seq, receiver) = {
            let snapshot = self.focus.lock().unwrap();
            (snapshot.seq, self.events.subscribe())
        };
        let ready = Frame::data(Bytes::from(format!(
            "event: ready\ndata: {{\"seq\":{seq}}}\n\n"
        )));
        let events = stream::unfold(receiver, |mut receiver| async move {
            let data = loop {
                match timeout(Duration::from_secs(14), receiver.recv()).await {
                    Ok(Ok(event)) => {
                        break format!(
                            "event: focus\ndata: {}\n\n",
                            serde_json::to_string(&*event).expect("serializable focus event")
                        )
                        .into()
                    }
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                    Ok(Err(broadcast::error::RecvError::Closed)) => return None,
                    Err(_) => break Bytes::from_static(b": keep-alive\n\n"),
                }
            };
            Some((Ok::<_, Infallible>(Frame::data(data)), receiver))
        });
        let body = StreamBody::new(stream::iter([Ok(ready)]).chain(events));
        let mut response = response(StatusCode::OK, "text/event-stream; charset=utf-8", body);
        response
            .headers_mut()
            .insert("x-accel-buffering", HeaderValue::from_static("no"));
        response
    }

    pub(crate) async fn proxy(&self, request: Request<GatewayBody>) -> GatewayResponse {
        proxy_worker(&self.worker, &self.scheduler, request).await
    }
}

pub(crate) async fn proxy_worker(
    worker: &WorkerSupervisor,
    scheduler: &crate::scheduler::Scheduler,
    request: Request<GatewayBody>,
) -> GatewayResponse {
    if let Err(failure) = worker.ensure_started(scheduler).await {
        return error(StatusCode::SERVICE_UNAVAILABLE, failure.message());
    }
    proxy_ready_worker(worker, request).await
}

pub(crate) async fn proxy_ready_worker(
    worker: &WorkerSupervisor, mut request: Request<GatewayBody>,
) -> GatewayResponse {
        if !worker.is_ready() {
            return error(StatusCode::SERVICE_UNAVAILABLE, WorkerError::Unavailable.message());
        }
        let Ok(Ok(stream)) = timeout(POLL_INTERVAL, TcpStream::connect(worker.address())).await else {
            return error(StatusCode::SERVICE_UNAVAILABLE, WorkerError::Unavailable.message());
        };

        // Send origin-form to the fixed loopback upstream. Preserve Host and
        // Origin so FastAPI's own security checks see the public authority.
        let target = request
            .uri()
            .path_and_query()
            .expect("origin-form route")
            .clone();
        *request.uri_mut() = Uri::from(target);
        let is_upgrade = requests_upgrade(request.headers());
        let chunked = request.headers().contains_key(header::TRANSFER_ENCODING);
        strip_hop_headers(request.headers_mut(), is_upgrade);
        if chunked {
            request.headers_mut().insert(
                header::TRANSFER_ENCODING,
                HeaderValue::from_static("chunked"),
            );
        }

        let Ok((mut sender, connection)) =
            client::conn::http1::handshake(TokioIo::new(stream)).await
        else {
            return error(
                StatusCode::BAD_GATEWAY,
                "Unable to connect to Python worker.",
            );
        };
        tokio::spawn(connection.with_upgrades());
        let mut upstream = match sender.send_request(request).await {
            Ok(response) => response,
            Err(_) => {
                return error(
                    StatusCode::BAD_GATEWAY,
                    "Python worker did not return a response.",
                )
            }
        };
        let switched = upstream.status() == StatusCode::SWITCHING_PROTOCOLS;
        if switched && (!is_upgrade || !requests_upgrade(upstream.headers())) {
            return error(
                StatusCode::BAD_GATEWAY,
                "Unexpected upstream protocol upgrade.",
            );
        }
        strip_hop_headers(upstream.headers_mut(), switched);
        upstream.map(|body: Incoming| body.map_err(io::Error::other).boxed_unsync())
}

pub(crate) fn python_trim(text: &str) -> &str {
    text.trim_matches(|ch: char| ch.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&ch))
}

fn validate_headers<B>(request: &Request<B>) -> Result<(), Box<GatewayResponse>> {
    let headers = request.headers();
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok());
    let trusted = host
        .and_then(|host| host.parse::<Authority>().ok())
        .is_some_and(|authority| {
            let name = authority.host();
            matches!(name, "127.0.0.1" | "[::1]") || name.eq_ignore_ascii_case("localhost")
        })
        && host.is_some_and(|host| {
            !host.contains(['@', '\\'])
                && host.rsplit_once(':').is_none_or(|(_, port)| {
                    host == "[::1]" || port.parse::<u16>().is_ok_and(|port| port != 0)
                })
        })
        && headers.get_all(header::HOST).iter().count() == 1;

    if !trusted {
        return Err(Box::new(error(
            StatusCode::MISDIRECTED_REQUEST,
            "The local app accepts loopback hosts only.",
        )));
    }
    if matches!(
        *request.method(),
        Method::POST | Method::PUT | Method::DELETE | Method::PATCH
    ) && headers.contains_key(header::ORIGIN)
    {
        // The gateway serves plain HTTP. Origin serializes without a path.
        let expected = format!("http://{}", host.expect("validated Host"));
        let same_origin = headers.get_all(header::ORIGIN).iter().count() == 1
            && headers[header::ORIGIN]
                .to_str()
                .is_ok_and(|origin| origin.eq_ignore_ascii_case(&expected));
        if !same_origin {
            return Err(Box::new(error(
                StatusCode::FORBIDDEN,
                "State-changing requests must be same-origin.",
            )));
        }
    }
    Ok(())
}

fn secure_headers(headers: &mut HeaderMap, no_store: bool) {
    for (key, value) in [
        ("content-security-policy", CONTENT_SECURITY_POLICY),
        ("x-content-type-options", "nosniff"),
        ("x-frame-options", "DENY"),
        ("referrer-policy", "no-referrer"),
        ("cross-origin-opener-policy", "same-origin"),
    ] {
        headers.insert(
            HeaderName::from_static(key),
            HeaderValue::from_static(value),
        );
    }
    if no_store {
        headers.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-store, max-age=0"),
        );
        headers.insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
        headers.insert(header::EXPIRES, HeaderValue::from_static("0"));
    }
}

fn connection_tokens(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(',').map(str::trim))
}

pub(crate) fn requests_upgrade(headers: &HeaderMap) -> bool {
    headers.contains_key(header::UPGRADE)
        && connection_tokens(headers).any(|token| token.eq_ignore_ascii_case("upgrade"))
}

fn strip_hop_headers(headers: &mut HeaderMap, upgrade: bool) {
    let named: Vec<_> = connection_tokens(headers)
        .filter_map(|name| HeaderName::from_bytes(name.as_bytes()).ok())
        .filter(|name| !upgrade || *name != header::UPGRADE)
        .collect();
    for name in named {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "transfer-encoding",
    ] {
        headers.remove(name);
    }
    if upgrade {
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    } else {
        headers.remove(header::UPGRADE);
    }
}

async fn serve_static(root: PathBuf, request_path: String, head: bool) -> GatewayResponse {
    let Ok(decoded) = percent_decode_str(&request_path).decode_utf8() else {
        return error(StatusCode::NOT_FOUND, "Not Found");
    };
    let relative = decoded.strip_prefix('/').unwrap_or(&decoded);
    if relative.contains(['\\', ':', '\0'])
        || relative.split('/').any(|part| matches!(part, ".." | "."))
        || Path::new(relative)
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return error(StatusCode::NOT_FOUND, "Not Found");
    }
    let relative = if relative.starts_with("assets/") || relative.starts_with("fonts/") {
        PathBuf::from(relative)
    } else {
        PathBuf::from("index.html")
    };
    let Ok(root) = tokio::fs::canonicalize(root).await else {
        return error(
            StatusCode::NOT_FOUND,
            "Frontend distribution is unavailable.",
        );
    };
    let Ok(file) = tokio::fs::canonicalize(root.join(&relative)).await else {
        return error(StatusCode::NOT_FOUND, "Not Found");
    };
    if !file.starts_with(&root) {
        return error(StatusCode::NOT_FOUND, "Not Found");
    }
    let Ok(metadata) = tokio::fs::metadata(&file).await else {
        return error(StatusCode::NOT_FOUND, "Not Found");
    };
    if !metadata.is_file() {
        return error(StatusCode::NOT_FOUND, "Not Found");
    }
    let content_type = match relative.extension().and_then(|ext| ext.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("css") => "text/css",
        Some("js" | "mjs") => "application/javascript",
        Some("woff2") => "font/woff2",
        Some("woff") => "font/woff",
        Some("ttf") => "font/ttf",
        Some("png") => "image/png",
        Some("svg") => "image/svg+xml",
        Some("webp") => "image/webp",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("ico") => "image/x-icon",
        Some("json" | "map") => "application/json",
        Some("wasm") => "application/wasm",
        _ => "application/octet-stream",
    };
    let data = if head {
        Bytes::new()
    } else {
        match tokio::fs::read(file).await {
            Ok(bytes) => Bytes::from(bytes),
            Err(_) => return error(StatusCode::NOT_FOUND, "Not Found"),
        }
    };
    let length = if head {
        metadata.len()
    } else {
        data.len() as u64
    };
    let mut response = response(StatusCode::OK, content_type, Full::new(data));
    response
        .headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    response
}

pub(crate) fn response<B>(status: StatusCode, content_type: &'static str, body: B) -> GatewayResponse
where
    B: Body<Data = Bytes, Error = Infallible> + Send + 'static,
{
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .body(body.map_err(|never| match never {}).boxed_unsync())
        .expect("valid response headers")
}

pub(crate) fn json_response(value: &impl Serialize) -> GatewayResponse {
    response(
        StatusCode::OK,
        "application/json",
        Full::new(Bytes::from(
            serde_json::to_vec(value).expect("serializable gateway payload"),
        )),
    )
}

pub(crate) fn decode_json_bytes(raw: &[u8]) -> Option<Value> {
    // json.loads(bytes) accepts BOM-marked UTF-8, UTF-16 and UTF-32 and
    // identifies the latter two encodings by their leading zero bytes.
    let parsed = if let Some(raw) = raw.strip_prefix(b"\xef\xbb\xbf") {
        serde_json::from_slice(raw)
    } else if raw.starts_with(&[0xff, 0xfe, 0, 0])
        || raw.starts_with(&[0, 0, 0xfe, 0xff])
        || (raw.len() >= 4 && (raw[..3] == [0, 0, 0] || raw[1..4] == [0, 0, 0]))
    {
        let little = raw[0] != 0;
        let raw = if raw.starts_with(&[0xff, 0xfe]) || raw.starts_with(&[0, 0, 0xfe, 0xff]) {
            &raw[4..]
        } else {
            raw
        };
        if raw.len() % 4 != 0 {
            return None;
        }
        let decoded: Option<String> = raw
            .chunks_exact(4)
            .map(|chunk| {
                let bytes = chunk.try_into().unwrap();
                char::from_u32(if little {
                    u32::from_le_bytes(bytes)
                } else {
                    u32::from_be_bytes(bytes)
                })
            })
            .collect();
        serde_json::from_str(&decoded?)
    } else if raw.starts_with(&[0xff, 0xfe])
        || raw.starts_with(&[0xfe, 0xff])
        || (raw.len() >= 2 && (raw[0] == 0 || raw[1] == 0))
    {
        let little = matches!(raw[1], 0 | 0xfe);
        let raw = if matches!(raw[0], 0xff | 0xfe) {
            &raw[2..]
        } else {
            raw
        };
        if raw.len() % 2 != 0 {
            return None;
        }
        let words: Vec<_> = raw
            .chunks_exact(2)
            .map(|chunk| {
                let bytes = chunk.try_into().unwrap();
                if little {
                    u16::from_le_bytes(bytes)
                } else {
                    u16::from_be_bytes(bytes)
                }
            })
            .collect();
        serde_json::from_str(&String::from_utf16(&words).ok()?)
    } else {
        serde_json::from_slice(raw)
    };
    parsed.ok()
}

pub(crate) fn error(status: StatusCode, detail: impl AsRef<str>) -> GatewayResponse {
    let mut response = json_response(&json!({"detail": detail.as_ref()}));
    *response.status_mut() = status;
    response
}

pub(crate) async fn probe_health(address: SocketAddr) -> io::Result<bool> {
    let stream = TcpStream::connect(address).await?;
    let (mut sender, connection) = client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(io::Error::other)?;
    let connection = tokio::spawn(connection);
    let request = Request::builder()
        .uri(HEALTH)
        .header(header::HOST, address.to_string())
        .header(header::CONNECTION, "close")
        .body(Full::<Bytes>::default())
        .expect("valid health probe");
    let response = sender.send_request(request).await;
    let healthy = match response {
        Ok(response) if response.status() == StatusCode::OK => {
            let body = Limited::new(response.into_body(), 4096)
                .collect()
                .await
                .map_err(io::Error::other)?;
            serde_json::from_slice::<serde_json::Value>(&body.to_bytes()).is_ok_and(|body| {
                body["status"] == "ok"
                    && body["server_session_id"].is_string()
                    && body["server_started_at"].is_string()
            })
        }
        _ => false,
    };
    connection.abort();
    Ok(healthy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn gateway(root: &Path) -> Gateway {
        let worker = WorkerSupervisor::new(root.to_owned(), "127.0.0.1:9".parse().unwrap(), String::new());
        Gateway::new(root.to_owned(), worker)
    }

    fn request(method: Method, path: &str, body: &'static str) -> Request<GatewayBody> {
        Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "127.0.0.1:2424")
            .body(
                Full::new(Bytes::from_static(body.as_bytes()))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap()
    }

    async fn payload(response: GatewayResponse) -> Value {
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
    }

    #[tokio::test]
    async fn screenshot_route_never_falls_through_to_the_worker() {
        let root = tempfile::tempdir().unwrap();
        let mut gateway = gateway(root.path());
        gateway.public_addr = Some("127.0.0.1:2424".parse().unwrap());
        for (path, body, status) in [
            (screenshots::PATH, "{", StatusCode::BAD_REQUEST),
            (screenshots::PATH, "{}", StatusCode::UNPROCESSABLE_ENTITY),
            ("/api/app/%73creenshots/", r#"{"run_id":"missing","backtest_id":"example:single_backtest:fixed"}"#, StatusCode::NOT_FOUND),
        ] {
            let reply = gateway.handle(request(Method::POST, path, body)).await;
            assert_eq!(reply.status(), status);
            assert_eq!(reply.headers()["x-lo2cin4bt-read-side"], "native");
            assert_eq!(gateway.health()["python_worker_ready"], false);
        }
    }

    #[tokio::test]
    async fn host_and_mutation_origin_are_checked() {
        let gateway = gateway(Path::new("."));
        for host in [
            "example.com",
            "127.0.0.1.evil.invalid",
            "127.0.0.1:0",
            "localhost:65536",
            "other@localhost",
        ] {
            let mut request = request(Method::GET, HEALTH, "");
            request
                .headers_mut()
                .insert(header::HOST, HeaderValue::from_static(host));
            assert_eq!(
                gateway.handle(request).await.status(),
                StatusCode::MISDIRECTED_REQUEST
            );
        }
        for host in ["127.0.0.1", "LOCALHOST:2424", "[::1]", "[::1]:2424"] {
            let mut request = request(Method::GET, HEALTH, "");
            request
                .headers_mut()
                .insert(header::HOST, HeaderValue::from_static(host));
            assert_eq!(gateway.handle(request).await.status(), StatusCode::OK);
        }
        for method in [Method::POST, Method::PUT, Method::PATCH, Method::DELETE] {
            for origin in [
                "http://localhost:2424",
                "https://127.0.0.1:2424",
                "http://127.0.0.1:2425",
                "null",
            ] {
                let mut request = request(method.clone(), FOCUS, r#"{"path":"/"}"#);
                request
                    .headers_mut()
                    .insert(header::ORIGIN, HeaderValue::from_static(origin));
                assert_eq!(
                    gateway.handle(request).await.status(),
                    StatusCode::FORBIDDEN
                );
            }
        }
        let mut same_origin = request(Method::POST, FOCUS, r#"{"path":"/"}"#);
        same_origin.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:2424"),
        );
        assert_eq!(gateway.handle(same_origin).await.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn health_is_native_during_cold_start() {
        let gateway = gateway(Path::new("."));
        let response = timeout(
            Duration::from_millis(100),
            gateway.handle(request(Method::GET, HEALTH, "")),
        )
        .await
        .unwrap();
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "no-store, max-age=0"
        );
        assert_eq!(response.headers()["x-content-type-options"], "nosniff");
        assert_eq!(response.headers()["x-frame-options"], "DENY");
        assert_eq!(response.headers()["referrer-policy"], "no-referrer");
        let cold = payload(response).await;
        assert_eq!(cold["status"], "ok");
        assert_eq!(cold["gateway"], "rust_in_process_v1");
        assert_eq!(cold["python_worker_ready"], false);
        assert!(
            chrono::DateTime::parse_from_rfc3339(cold["server_started_at"].as_str().unwrap())
                .is_ok()
        );
        assert_eq!(payload(gateway.handle(request(Method::GET, HEALTH, "")).await).await, cold);
    }

    #[tokio::test]
    async fn focus_validates_and_publishes_to_sse() {
        let gateway = gateway(Path::new("."));
        assert_eq!(
            payload(gateway.handle(request(Method::GET, FOCUS, "")).await).await,
            json!({"seq":0, "latest":null})
        );
        let events = gateway.handle(request(Method::GET, EVENTS, "")).await;
        assert_eq!(
            events.headers()[header::CONTENT_TYPE],
            "text/event-stream; charset=utf-8"
        );
        let mut stream = events.into_body();
        assert_eq!(
            stream.frame().await.unwrap().unwrap().into_data().unwrap(),
            Bytes::from_static(b"event: ready\ndata: {\"seq\":0}\n\n")
        );
        for input in [
            r#"{"path":"//example.com"}"#,
            r#"{"path":"/metrics/other"}"#,
            r#"{"path":"/wfa","search":{"unexpected":"yes"}}"#,
            r#"{"path":"/wfa","search":{"runId":"a\nb"}}"#,
            r#"{"path":"/wfa","search":{"runId":1}}"#,
        ] {
            assert_eq!(
                gateway
                    .handle(request(Method::POST, FOCUS, input))
                    .await
                    .status(),
                StatusCode::BAD_REQUEST
            );
        }
        let event = payload(gateway.handle(request(Method::POST, FOCUS,
            r#"{"path":" /metrics/backtests ","search":{"runId":" xyz ","tab":" ","backtestId":"a","candidateId":"b"},"reason":" open "}"#
        )).await).await;
        assert_eq!(event["seq"], 1);
        assert_eq!(event["path"], "/metrics/backtests");
        assert_eq!(event["type"], "focus");
        assert_eq!(
            event["search"],
            json!({"runId":"xyz","backtestId":"a","candidateId":"b"})
        );
        assert_eq!(event["reason"], "open");
        assert_eq!(
            payload(gateway.handle(request(Method::GET, FOCUS, "")).await).await,
            json!({"seq":1,"latest":event})
        );
        let frame = timeout(Duration::from_secs(1), stream.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let message = std::str::from_utf8(&frame).unwrap();
        let data = message.strip_prefix("event: focus\ndata: ").unwrap();
        assert_eq!(serde_json::from_str::<Value>(data).unwrap(), event);
    }

    #[tokio::test]
    async fn static_spa_assets_and_traversal() {
        let temp = tempfile::tempdir().unwrap();
        let dist = temp.path().join("plotter/web/dist");
        std::fs::create_dir_all(dist.join("fonts")).unwrap();
        std::fs::create_dir_all(dist.join("assets")).unwrap();
        std::fs::write(dist.join("index.html"), "<html>Workbench</html>").unwrap();
        std::fs::write(dist.join("fonts/local.woff2"), "font").unwrap();
        std::fs::write(temp.path().join("plotter/web/private.txt"), "private").unwrap();
        let gateway = gateway(temp.path());
        for path in ["/", "/run-center"] {
            let response = gateway.handle(request(Method::GET, path, "")).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "text/html; charset=utf-8"
            );
            assert_eq!(
                response.headers()[header::CACHE_CONTROL],
                "no-store, max-age=0"
            );
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                "<html>Workbench</html>"
            );
        }
        let response = gateway
            .handle(request(Method::GET, "/fonts/local.woff2", ""))
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "font/woff2");
        assert_eq!(
            response.into_body().collect().await.unwrap().to_bytes(),
            "font"
        );
        for path in [
            "/assets/missing.js",
            "/assets/%2e%2e/%2e%2e/private.txt",
            "/fonts/..%5c..%5cprivate.txt",
            "/assets/foo:bar",
        ] {
            assert_eq!(
                gateway
                    .handle(request(Method::GET, path, ""))
                    .await
                    .status(),
                StatusCode::NOT_FOUND
            );
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(
                temp.path().join("plotter/web/private.txt"),
                dist.join("assets/external.txt"),
            )
            .unwrap();
            assert_eq!(
                gateway
                    .handle(request(Method::GET, "/assets/external.txt", ""))
                    .await
                    .status(),
                StatusCode::NOT_FOUND
            );
        }
    }

    #[tokio::test]
    async fn run_center_configs_matches_python_exactly() {
        let repository = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .unwrap();
        let gateway = gateway(&repository);
        #[cfg(windows)]
        let python = repository.join(".venv/Scripts/python.exe");
        #[cfg(not(windows))]
        let python = repository.join(".venv/bin/python");
        let reference = std::process::Command::new(python)
            .current_dir(&repository)
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .args([
                "-c",
                r#"
import json
from pathlib import Path
from app.api.service import AppAPIService
from app.runtime.registry_state import _RegistryStateMixin

root = Path.cwd().resolve()
runtime = _RegistryStateMixin()
runtime.product_root = root
runtime.workspace = {kind: root / 'workspace' / kind for kind in ('runs', 'wfa')}
service = AppAPIService.__new__(AppAPIService)
service.runtime = runtime
print(json.dumps(service.run_center_configs(), allow_nan=False))
"#,
            ])
            .output()
            .expect("run Python catalogue reference from the project environment");
        assert!(
            reference.status.success(),
            "{}",
            String::from_utf8_lossy(&reference.stderr)
        );
        let expected: Value = serde_json::from_slice(&reference.stdout).unwrap();
        let actual = payload(gateway.handle(request(Method::GET, CONFIGS, "")).await).await;
        for module in ["autorunner", "wfa", "statanalyser"] {
            let expected_rows = expected[module].as_array().unwrap();
            let actual_rows = actual[module].as_array().unwrap();
            assert_eq!(actual_rows.len(), expected_rows.len(), "{module}");
            for (actual, expected) in actual_rows.iter().zip(expected_rows) {
                for (key, expected) in expected.as_object().unwrap() {
                    assert_eq!(
                        &actual[key], expected,
                        "{module} {} field {key}",
                        actual["label"]
                    );
                }
                assert_eq!(
                    actual.as_object().unwrap().len(),
                    expected.as_object().unwrap().len()
                );
            }
        }
        assert_eq!(
            actual.as_object().unwrap().len(),
            expected.as_object().unwrap().len()
        );
    }
}
