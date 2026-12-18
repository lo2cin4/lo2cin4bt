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
use hyper::body::{Body, Frame};
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::http::uri::Authority;
use hyper::{client, Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::time::{sleep, timeout};

use crate::{authoring, catalog, copilot, http_server, read_side, screenshots};

const HEALTH: &str = "/api/app/health";
const UPDATE_CHECK: &str = "/api/app/update-check";
const UPDATE_APPLY: &str = "/api/app/update-apply";
const FOCUS: &str = "/api/app/ui/focus";
const EVENTS: &str = "/api/app/ui/events";
const CAPABILITIES: &str = "/api/app/run-center/strategy-capabilities";
const CONFIGS: &str = "/api/app/run-center/configs";
const COPILOT_CONFIG: &str = "/api/app/copilot/config";
const COPILOT_TEST: &str = "/api/app/copilot/test";
const COPILOT_MODELS: &str = "/api/app/copilot/models";
const COPILOT_CHAT: &str = "/api/app/copilot/chat";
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
    "/factors",
];
const ALLOWED_SEARCH_KEYS: &[&str] = &["runId", "backtestId", "tab", "candidateId", "studyId"];

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type GatewayBody = UnsyncBoxBody<Bytes, io::Error>;
pub(crate) type GatewayResponse = Response<GatewayBody>;

pub(crate) struct Gateway {
    pub(crate) updater: crate::updater::Updater,
    root: PathBuf,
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
    UpdateCheck,
    UpdateApply,
    FocusSnapshot,
    FocusPublish,
    Events,
    Configs,
    Capabilities,
    Copilot(copilot::Action),
    Screenshots,
    Api,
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
        (&Method::GET, UPDATE_CHECK) => Route::UpdateCheck,
        (&Method::POST, UPDATE_APPLY) => Route::UpdateApply,
        (_, UPDATE_CHECK) => Route::Disallowed("GET"),
        (_, UPDATE_APPLY) => Route::Disallowed("POST"),
        (&Method::GET, FOCUS) => Route::FocusSnapshot,
        (&Method::POST, FOCUS) => Route::FocusPublish,
        (&Method::GET, EVENTS) => Route::Events,
        (&Method::GET, CONFIGS) => Route::Configs,
        (&Method::GET, CAPABILITIES) => Route::Capabilities,
        (&Method::GET, COPILOT_CONFIG) => Route::Copilot(copilot::Action::ReadConfig),
        (&Method::PUT, COPILOT_CONFIG) => Route::Copilot(copilot::Action::UpdateConfig),
        (&Method::POST, COPILOT_TEST) => Route::Copilot(copilot::Action::Test),
        (&Method::POST, COPILOT_MODELS) => Route::Copilot(copilot::Action::Models),
        (&Method::POST, COPILOT_CHAT) => Route::Copilot(copilot::Action::Chat),
        (_, COPILOT_CONFIG) => Route::Disallowed("GET, PUT"),
        (_, COPILOT_TEST | COPILOT_MODELS | COPILOT_CHAT) => Route::Disallowed("POST"),
        (_, FOCUS) => Route::Disallowed("GET, POST"),
        (_, HEALTH | EVENTS | CONFIGS | CAPABILITIES) => Route::Disallowed("GET"),
        (_, path) if path.starts_with("/api/") || path == "/api" => Route::Api,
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
        self.scheduler.product_root()
    }

    pub(crate) fn new(root: PathBuf, product: PathBuf) -> Self {
        let session_id = format!("app-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let started_at = chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, false);
        let scheduler = crate::scheduler::Scheduler::new(product, &session_id, &started_at);
        Self {
            updater: Default::default(),
            root,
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
        let no_store = path == "/api" || path.starts_with("/api/") || path.starts_with("/assets/");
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

    async fn route(&self, request: Request<GatewayBody>) -> GatewayResponse {
        // Keep new submissions and concurrent writes out of an install transaction.
        let _access = if request.uri().path() != UPDATE_APPLY &&
            !matches!(*request.method(), Method::GET | Method::HEAD) {
            let Ok(guard) = self.updater.access.try_read() else {
                return error(StatusCode::CONFLICT, "Update in progress");
            };
            Some(guard)
        } else { None };
        match route_for(&request) {
            Route::Health => json_response(&self.health()),
            Route::UpdateCheck => self.updater.check().await,
            Route::UpdateApply => self.updater.apply(self, request.into_body()).await,
            Route::FocusSnapshot => json_response(&*self.focus.lock().unwrap()),
            Route::FocusPublish => self.publish_focus(request.into_body()).await,
            Route::Events => self.ui_events(),
            Route::Capabilities => match self.strategy_capabilities().await {
                Ok(value) => json_response(&value),
                Err(message) => error(StatusCode::SERVICE_UNAVAILABLE, message),
            },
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
            Route::Disallowed(allowed) => {
                let mut response = error(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
                response
                    .headers_mut()
                    .insert(header::ALLOW, HeaderValue::from_static(allowed));
                response
            }
            Route::Api => self.api(request).await,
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

    // Copilot uses this same in-process dispatcher for run queries and submissions.
    pub(crate) async fn api(&self, request: Request<GatewayBody>) -> GatewayResponse {
        let method = request.method();
        let path = request.uri().path();
        match (method, path) {
            (&Method::POST, "/api/factor-research/run") => {
                return self.scheduler.factor_route(request, &self.root).await;
            }
            (&Method::GET, path) if path.starts_with("/api/factor-research/") => {
                return read_side::factors::get(&self.root, path).await;
            }
            (&Method::POST, "/api/app/compositions" | "/api/app/compositions/analysis") => {
                return self.scheduler.composition_route(request, &self.root).await;
            }
            (&Method::POST, crate::benchmark_catalog::IMPORT_PATH) => {
                return crate::benchmark_catalog::import(&self.root, request.into_body()).await;
            }
            (&Method::GET, "/api/app/live-status") => {
                let include_services = request.headers().get(READ_PROJECTION_HEADER)
                    .is_some_and(|value| value == "live");
                let live = self.scheduler.live_status(include_services);
                return read_side::native_response(StatusCode::OK, Bytes::from(serde_json::to_vec(&live).unwrap()));
            }
            (&Method::GET, "/api/app/command-center") => {
                return self.native_command_center().await.unwrap_or_else(|| {
                    error(StatusCode::CONFLICT, "Unable to verify the saved run registry.")
                });
            }
            _ => {}
        }
        if path == "/api/app/batches" || path.starts_with("/api/app/batches/")
            || (*method == Method::POST && read_side::selected_replay::route(path).is_some())
        {
            return self.scheduler.route(request, &self.root).await;
        }
        if let Some(action) = authoring::Action::parse(method, path) {
            return self.authoring.handle(action, request, self, &self.root).await;
        }
        if *method == Method::POST && read_side::accepts_review_preview(request.uri()) {
            let (parts, body) = request.into_parts();
            if parts.headers.contains_key(header::CONTENT_ENCODING)
                || !parts.headers.get(header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .is_some_and(|value| value.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case("application/json"))
            {
                return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "Expected uncompressed JSON.");
            }
            let Ok(body) = Limited::new(body, REVIEW_PREVIEW_BODY_LIMIT).collect().await else {
                return error(StatusCode::PAYLOAD_TOO_LARGE, "Invalid or oversized review preview.");
            };
            return self.read_side.review_preview(&parts.uri, &parts.headers, &self.root, &body.to_bytes()).await
                .unwrap_or_else(|| error(StatusCode::UNPROCESSABLE_ENTITY, "Invalid or unavailable review preview."));
        }
        if let Some(response) = self.read_side.get(method, request.uri(), request.headers(), &self.root).await {
            return response;
        }
        if request.headers().get(screenshots::NATIVE_ONLY).is_some_and(|value| value == self.screenshot_token.as_str()) {
            return read_side::screenshot_read(method, request.uri(), &self.root).await
                .unwrap_or_else(screenshots::unavailable_read);
        }
        error(StatusCode::NOT_FOUND, "Not Found")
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
            "runtime": "rust",
        })
    }

    pub(crate) async fn strategy_capabilities(&self) -> Result<Value, &'static str> {
        self.scheduler.strategy_capabilities(self.root.clone()).await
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
        let path = trim_input(&request.path);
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
            let trimmed = trim_input(value);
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
            reason: trim_input(&request.reason).chars().take(240).collect(),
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
}

pub(crate) fn trim_input(text: &str) -> &str {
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
                    && body["runtime"] == "rust"
                    && body["version"] == env!("CARGO_PKG_VERSION")
                    && body["gateway"] == "rust_in_process_v1"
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
        Gateway::new(root.to_owned(), root.to_owned())
    }

    fn request(method: Method, path: &str, body: &str) -> Request<GatewayBody> {
        Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "127.0.0.1:2424")
            .body(
                Full::new(Bytes::copy_from_slice(body.as_bytes()))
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
    async fn factor_routes_respect_workspace_and_fifo_boundaries() {
        let tmp = tempfile::tempdir().unwrap();
        let app = gateway(tmp.path());
        let overview = "/api/factor-research/overview";
        let run = "/api/factor-research/run";
        let empty = payload(app.handle(request(Method::GET, overview, "")).await).await;
        assert_eq!(empty["presets"][0]["id"], "btc");
        assert_eq!(empty["presets"][1]["symbols"], json!(["QQQ","SPY","TLT","GLD"]));
        for key in ["studies", "signals", "factors"] {
            assert_eq!(empty[key], json!([]));
        }
        for input in [json!({"preset":"other"}), json!({"preset":"btc","vault_dir":"bad"}),
            json!({"signal_id":"x","market":{},"execution":{},"fold_policy":{},"model":{},
                "factors":{"BTC":["workspace/store"]},"trial_count":1,"vault_dir":"workspace/../vault"})] {
            reject(&app, run, input, StatusCode::BAD_REQUEST, "invalid_request").await;
        }
        assert!(app.scheduler().live_status(false)["active_batches"].as_array().unwrap().is_empty());
        for id in ["..", "a/b", "%2e%2e", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"] {
            let path = format!("/api/factor-research/studies/{id}");
            assert_eq!(app.handle(request(Method::GET, &path, "")).await.status(), StatusCode::NOT_FOUND);
        }
        let queued = payload(app.handle(request(Method::POST, run, r#"{"preset":"btc"}"#)).await).await;
        assert_eq!(queued["module"], "factor_research");
        assert_eq!(queued["jobs"][0]["module"], "factor_research");
        let path = format!("/api/app/batches/{}/cancel", queued["batch_id"].as_str().unwrap());
        let canceled = payload(app.handle(request(Method::POST, &path, "")).await).await;
        assert_eq!(canceled["status"], "canceled");
        assert!(!tmp.path().join("workspace").exists());
    }

    async fn reject(gateway: &Gateway, path: &str, input: Value, status: StatusCode, code: &str) -> String {
        let response = gateway.handle(request(Method::POST, path, &input.to_string())).await;
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], code);
        assert_eq!(body["error"]["message"], body["detail"]);
        body["detail"].as_str().unwrap().to_owned()
    }

    #[tokio::test]
    async fn g14_matrix_template_lifecycle() {
        let workspace = tempfile::tempdir().unwrap();
        let root = workspace.path();
        let app = root.join("outputs/app");
        for dir in ["outputs/app/result_packages", "outputs/app/chart_payloads/run", "workspace/wfa"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
        }
        let chart = "chart_payloads/run/parameter_matrix_payload.json";
        let ids = ["a:parameter_matrix:a","a:parameter_matrix:b"];
        let raw = json!({"schema_version":"3.8","contract_id":"lo2cin4bt-app-parameter-heatmap-payload-v2",
            "run_id":"run","rows":[
                {"backtest_id":ids[0],"sharpe":2,"max_drawdown":-0.5,"trade_count":2},
                {"backtest_id":ids[1],"sharpe":1,"max_drawdown":-0.1,"trade_count":10}
            ],"study_summary":{}});
        let bytes = serde_json::to_vec(&raw).unwrap();
        std::fs::write(app.join(chart), &bytes).unwrap();
        let commit = json!({"schema_version":"result_package_manifest.v1","contract_id":"lo2cin4bt.result_package.v1",
            "status":"committed","run_id":"run","workflow":"parameter_matrix",
            "candidates":ids.map(|id|json!({"candidate_id":id,"artifact_refs":[]})),
            "artifacts":[{"relative_path":chart,"artifact_type":"parameter_matrix_payload_json",
                "schema_version":"3.8","row_count":2,"size_bytes":bytes.len(),"candidate_id":null,
                "content_hash":format!("sha256:{}",crate::strategy_sources::digest(&bytes))}]});
        std::fs::write(app.join("result_packages/run.json"),commit.to_string()).unwrap();
        let server = gateway(root);
        let matrix = "/api/app/metrics/run/parameter-matrix";
        let templates = "/api/app/parameter-review/templates";
        let get = || server.handle(request(Method::GET,matrix,""));
        assert_eq!(payload(get().await).await, raw);
        let template = json!({"name":"review","ranking":{"weights":{"drawdown_penalty_weight":5}},
            "acceptance":{"min_trade_count":5}});
        let name = r#"{"name":"review"}"#;
        payload(server.handle(request(Method::POST,templates,&template.to_string())).await).await;
        payload(server.handle(request(Method::PUT,&format!("{templates}/default"),name)).await).await;
        let saved = payload(get().await).await;
        assert_eq!(saved["rows"][0]["backtest_id"],ids[1]);
        assert_eq!(saved["rows"][0]["robust_score"],0.5);
        assert_eq!(saved["shortlist_rows"][1]["pre_review_status"],"pre_review_fail");
        assert_eq!(saved["study_summary"]["accepted_candidate_count"],1);
        let url = format!("{matrix}/review-preview");
        let body = r#"{"ranking":{"profile":"performance_first"},"acceptance":{"min_trade_count":2}}"#;
        let preview_request = || request(Method::POST, &url, body);
        assert_eq!(server.handle(preview_request()).await.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        let mut post = preview_request();
        post.headers_mut().insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        let preview = payload(server.handle(post).await).await;
        assert_eq!(preview["rows"][0]["backtest_id"],ids[0]);
        assert_eq!(preview["study_summary"]["accepted_candidate_count"],2);
        assert_eq!(payload(get().await).await,saved);
        payload(server.handle(request(Method::DELETE,templates,name)).await).await;
        assert!(root.join(crate::authoring::TEMPLATE_STORE).exists());
        assert_eq!(payload(get().await).await,raw);
        std::fs::write(app.join(chart),b"{}").unwrap();
        assert_eq!(get().await.status(),StatusCode::NOT_FOUND);
    }

    mod composition_selection;
    mod cash_sections;

    #[tokio::test]
    async fn native_mixed_batch_serves_fresh_indexed_results_when_engine_is_installed() {
        let product = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        if crate::strategy_compiler::executable(&product).is_none() {
            return;
        }
        // Isolate the verification pins from concurrently running gateway tests.
        let workspace = tempfile::tempdir().unwrap();
        let verification = std::env::var_os("LO2CIN4BT_MIXED_TEST_ROOT");
        let root = crate::catalog::display_path(verification.as_deref().map(Path::new).unwrap_or(workspace.path())).unwrap();
        let config = "workspace/runs/test.json";
        let wrapper = "workspace/wfa/test.json";
        if verification.is_none() {
            for dir in ["workspace/runs", "workspace/wfa", "outputs/app/run_registry"] {
                std::fs::create_dir_all(root.join(dir)).unwrap();
            }
            let mut strategy: Value = serde_json::from_str(include_str!(
                "../../../tests/fixtures/weight_baseline/qqq_sma_cross.json"
            )).unwrap();
            strategy["universe"]["symbols"] = json!(["AAA"]);
            strategy["parameter_domains"] = json!({
                "short_ma":{"type":"set","values":[1,2]},"long_ma":{"type":"set","values":[3]}
            });
            strategy["combo_limits"] = json!({});
            strategy["simulation"]["account"]["balance_mode"] = json!("normalized_equity");
            let data = &mut strategy["data"];
            data.as_object_mut().unwrap().remove("benchmark");
            data["provider"] = json!("csv");
            data["start_date"] = json!("2024-03-08");
            data["end_date"] = json!("2024-07-06");
            data["bar_time"]["streams"][0]["source"] = json!({"kind":"external","provider_id":"csv"});
            std::fs::copy(product.join("tests/fixtures/v230/cross-market-replay-v1/tables/session_windows_xnys.parquet"),root.join("sessions.parquet")).unwrap();
            data["session_window_authority"] = json!({
                "calendar_id":"XNYS","rules_version":"fixture-2024-v1",
                "logical_rows_hash":"5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4",
                "table_path":"sessions.parquet"
            });
            for (name, value) in [("open",100),("high",102),("low",98),("close",101),("volume",1000)] {
                let path = root.join(format!("{name}.csv"));
                let rows = ["2024-03-08","2024-03-11","2024-07-03","2024-07-05"]
                    .map(|date| format!("{date},{value}\n")).join("");
                std::fs::write(&path, format!("Time,AAA\n{rows}")).unwrap();
                data[name] = json!({"path":path});
            }
            let formulas = root.join("workspace/indicators/custom");
            std::fs::create_dir_all(&formulas).unwrap();
            std::fs::write(formulas.join("fast.json"),r#"{"expression":"sma(CLOSE, short_ma)"}"#).unwrap();
            let fast = &mut strategy["computed_fields"][0];
            *fast = json!({"name":fast["name"],"type":"formula","definition":"fast"});
            let wfa = json!({"schema_version":"wfa_run","strategy_run_path":config,
                "platform":{"workflow_id":"walk_forward_analysis"},
                "windowing":{"mode":"rolling","size_mode":"fixed","train_size":2,"test_size":1},
                "optimizer":{"type":"grid","objectives":["total_return"]}});
            std::fs::write(root.join(config), strategy.to_string()).unwrap();
            std::fs::write(root.join(wrapper), wfa.to_string()).unwrap();
            let pin = crate::strategy_sources::digest(strategy.to_string().as_bytes());
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "gateway::tests::native_mixed_batch_serves_fresh_indexed_results_when_engine_is_installed"])
                .env("LO2CIN4BT_MIXED_TEST_ROOT", &root)
                .env("LO2CIN4BT_VERIFICATION_INPUTS", json!([root, [pin]]).to_string())
                .output().unwrap();
            assert!(output.status.success(), "{} {}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let gateway = Gateway::new(root.clone(), product.clone());
        let body = json!({"module":"mixed","config_paths":[config,wrapper]});
        let batch = payload(gateway.handle(request(Method::POST, "/api/app/batches", &body.to_string())).await).await;
        let path = format!("/api/app/batches/{}", batch["batch_id"].as_str().unwrap());
        let get = |path: &str| gateway.handle(request(Method::GET, path, ""));
        let batch = timeout(Duration::from_secs(120), async {
            loop {
                let batch = payload(get(&path).await).await;
                if !batch["completed_at"].is_null() { break batch; }
                sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
        assert_eq!(batch["status"], "completed", "{}", batch["jobs"]);
        let run = batch["jobs"][0]["run_id"].as_str().unwrap();
        let wfa = batch["jobs"][1]["run_id"].as_str().unwrap();
        let config_hash = |name: &str| crate::strategy_sources::digest(&std::fs::read(root.join(name)).unwrap());
        for (id,source,referenced) in [(run,config,None),(wfa,wrapper,Some(config_hash(config)))] {
            let path = root.join(format!("outputs/app/run_snapshots/{id}/run_snapshot.json"));
            let snapshot: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(snapshot["admission"],json!({
                "schema_version":"execution_dependencies.v1","config_sha256":config_hash(source),
                "strategy_sha256":referenced,"formulas":{"fast":"bc9da38a45cba2ac736b41c1e9b182745a8440a3ac628d3734f3f3b28b757aa8"}
            }));
        }
        payload(get(&format!("/api/app/wfa/{wfa}/dashboard")).await).await;
        let metrics = format!("/api/app/metrics/{run}");
        let header = payload(get(&format!("{metrics}/overview?projection=header")).await).await;
        assert_eq!(header["candidates"].as_array().unwrap().len(), 2);
        let candidate = header["candidates"][0]["backtest_id"].as_str().unwrap();
        let id = candidate.replace(':', "%3A");
        let portfolio = payload(get(&format!("{metrics}/portfolio-runs/{id}")).await).await;
        assert_eq!(portfolio["portfolio_run"]["summary"]["backtest_id"], candidate);
        let matrix_detail = format!("{metrics}/parameter-matrix/candidates/{id}/detail");
        let selected = payload(get(&matrix_detail).await).await;
        assert_eq!(selected["candidate_id"], candidate);
        assert_eq!(selected["validation"]["source_projection_verified"], true);
        assert_eq!(payload(get(&format!("{matrix_detail}/raw")).await).await["strategy_id"], candidate);
        let base = format!("/api/app/backtests/{run}/{id}");
        let detail = payload(get(&format!("{base}?projection=summary")).await).await;
        assert_eq!(detail["backtest_id"], candidate);
        let csv = get(&format!("{base}/export.csv")).await;
        assert_eq!(csv.status(), StatusCode::OK);
        let bytes = csv.into_body().collect().await.unwrap().to_bytes();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert_eq!(text.lines().count(), 5);
        assert!(text.lines().skip(1).all(|line| line.ends_with(candidate)));
        let download = format!("{base}/export.raw");
        let raw = get(&download).await;
        assert_eq!(raw.headers()[header::CONTENT_TYPE], "application/zip");
        let bytes = raw.into_body().collect().await.unwrap().to_bytes();
        assert!(bytes.starts_with(b"PK\x03\x04"));
        assert_eq!(&bytes[bytes.len()-22..bytes.len()-18], b"PK\x05\x06");
        let file = root.join(format!("outputs/app/chart_payloads/{run}/backtest_detail_{}.json",
            crate::strategy_sources::digest(candidate.as_bytes())));
        assert!(file.is_file());
        composition_selection::check_fresh_selections(
            &gateway, &root, run, header["candidates"].as_array().unwrap(),
        ).await;
        std::fs::write(file, b"corrupt").unwrap();
        for url in [base, download, format!("{metrics}/portfolio-runs/{id}")] {
            assert_eq!(get(&url).await.status(), StatusCode::NOT_FOUND);
        }
    }

    #[tokio::test]
    async fn authoring_and_queue_share_strict_admission_even_for_an_existing_historical_file() {
        let workspace = tempfile::tempdir().unwrap();
        let root = workspace.path();
        if crate::strategy_compiler::executable(root).is_none() {
            return;
        }
        let server = gateway(root);
        let catalog = payload(server.handle(request(Method::GET, CAPABILITIES, "")).await).await;
        assert_eq!(catalog["schema_version"], "strategy_capabilities.v1");
        assert_eq!(catalog["admission_intent"], "new_run");
        assert_eq!(catalog["version"], env!("CARGO_PKG_VERSION"));
        assert!(catalog["registered_operation_count"].as_u64().unwrap() >= 81);
        let blocks = catalog["building_blocks"].as_array().unwrap();
        for id in ["cross_asset.ratio", "cross_asset.spread", "FirstBreakout", "FixedExpiry", "ACT/360", "XBSP", "data.panel_pit", "composition_correlation_matrix.v1"] {
            assert!(blocks.iter().any(|block| block["id"] == id));
        }
        assert_eq!(catalog["connectors"]["ibkr"]["connector_id"], "ibkr_rust_v1");
        let path = "workspace/runs/historical.json";
        std::fs::create_dir_all(root.join("workspace/runs")).unwrap();
        let mut config: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/weight_baseline/qqq_sma_cross.json"
        )).unwrap();
        config["data"].as_object_mut().unwrap().remove("benchmark");
        config["simulation"]["account"]["balance_mode"] = json!("normalized_equity");
        let content = config.to_string();
        std::fs::write(root.join(path), &content).unwrap();
        let authoring = reject(&server, "/api/app/run-center/strategy-config/preflight",
            json!({"content":content,"config_path":path}), StatusCode::BAD_REQUEST, "invalid_request").await;
        let queue = reject(&server, "/api/app/batches", json!({"module":"autorunner","config_paths":[path]}),
            StatusCode::BAD_REQUEST, "invalid_request").await;
        assert_eq!(authoring, queue);
        assert!(queue.contains("normalized_equity_new_run_retired"), "{queue}");
        assert!(!root.join("outputs").exists());
    }

    #[tokio::test]
    async fn unsupported_configs_are_rejected_before_enqueue_or_save() {
        let workspace = tempfile::tempdir().unwrap();
        let root = workspace.path();
        let gateway = gateway(root);
        let batches = "/api/app/batches";
        for dir in ["workspace/runs", "workspace/wfa"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
        }
        let path = "workspace/runs/test.json";
        for field in [json!({"op":"extension.signal"}), json!({"type":"formula","definition":"old.py"})] {
            let config = json!({"schema_version":"strategy_run","computed_fields":[field]});
            std::fs::write(root.join(path), config.to_string()).unwrap();
            let detail = reject(&gateway, batches, json!({"module":"autorunner","config_paths":[path]}),
                StatusCode::UNPROCESSABLE_ENTITY, "unsupported_extension").await;
            assert!(detail.contains("workspace/indicators/custom/*.json") && detail.contains("inline formula"));
            let preflight = reject(&gateway, "/api/app/run-center/strategy-config/preflight",
                json!({"content":config.to_string(),"config_path":path}),
                StatusCode::UNPROCESSABLE_ENTITY, "unsupported_extension").await;
            assert_eq!(detail, preflight);
            let save = reject(&gateway, "/api/app/run-center/strategy-config/save",
                json!({"content":config.to_string(),"config_path":path,
                    "expected_current_sha256":crate::strategy_sources::digest(config.to_string().as_bytes())}),
                StatusCode::UNPROCESSABLE_ENTITY, "unsupported_extension").await;
            assert_eq!(save, detail);
            assert_eq!(std::fs::read_dir(root.join("workspace/runs")).unwrap().count(), 1);
        }

        for optimizer in [
            json!({"type":"OPTUNA"}), json!({"type":"grid","optuna":{}}),
            json!({"selection_method":"dense_kmeans"}), json!({"robust_selector":{}}),
            json!({"clustering":true}),
        ] {
            let wrapper = "workspace/wfa/test.json";
            let config = json!({"schema_version":"wfa_run","optimizer":optimizer, "strategy_run_path":path});
            std::fs::write(root.join(wrapper), config.to_string()).unwrap();
            let detail = reject(&gateway, batches, json!({"module":"mixed","config_paths":[wrapper]}),
                StatusCode::UNPROCESSABLE_ENTITY, "unsupported_wfa").await;
            assert!(detail.contains("rolling or anchored grid WFA"));
        }
        reject(&gateway, batches, json!({"module":"retired","config_paths":[path]}),
            StatusCode::UNPROCESSABLE_ENTITY, "request_validation_failed").await;
        reject(&gateway, batches, json!({"module":"autorunner","config_paths":[]}),
            StatusCode::BAD_REQUEST, "invalid_request").await;
        assert_eq!(gateway.scheduler.live_status(false)["active_batches"], json!([]));
        assert!(!root.join("outputs").exists());
    }

    #[tokio::test]
    async fn screenshot_route_returns_native_validation_errors() {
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
        assert_eq!(cold["runtime"], "rust");
        assert_eq!(cold["version"], env!("CARGO_PKG_VERSION"));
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
    async fn run_center_lists_only_native_modules_from_separate_product_root() {
        let workspace = tempfile::tempdir().unwrap();
        let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let gateway = Gateway::new(workspace.path().to_owned(), repository);
        let configs = payload(gateway.handle(request(Method::GET, CONFIGS, "")).await).await;
        assert_eq!(configs.as_object().unwrap().len(), 2);
        for (module, schema) in [("autorunner", "strategy_run"), ("wfa", "wfa_run")] {
            let rows = configs[module].as_array().unwrap();
            assert_eq!(rows.len(), 11);
            for row in rows {
                assert_eq!(row["catalog_kind"], "builtin");
                assert_eq!(row["module"], module);
                assert_eq!(row["raw_config"]["schema_version"], schema);
                assert!(Path::new(row["value"].as_str().unwrap()).is_file());
            }
        }
    }

    #[tokio::test]
    async fn unknown_api_and_missing_batches_return_json_even_with_a_frontend() {
        let workspace = tempfile::tempdir().unwrap();
        let dist = workspace.path().join("plotter/web/dist");
        std::fs::create_dir_all(&dist).unwrap();
        std::fs::write(dist.join("index.html"), "SPA").unwrap();
        let gateway = gateway(workspace.path());
        for (method, path) in [
            (Method::GET, "/api"),
            (Method::GET, "/api/app/retired/runs"),
            (Method::POST, "/api/app/internal/scheduler/test"),
            (Method::POST, "/api/app/internal/copilot/validate-config"),
            (Method::GET, "/api/app/batches/20261212_120000_123456"),
            (Method::POST, "/api/app/batches/20261212_120000_123456/cancel"),
            (Method::DELETE, "/api/unknown"),
        ] {
            let response = gateway.handle(request(method, path, "")).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            let body = response.into_body().collect().await.unwrap().to_bytes();
            assert!(serde_json::from_slice::<Value>(&body).unwrap()["detail"].is_string());
        }
    }
}
