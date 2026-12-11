use std::collections::HashSet;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{LazyLock, Mutex};

use bytes::Bytes;
use chrono::{Local, SecondsFormat, Timelike, Utc};
use http_body_util::{BodyExt, Full};
use hyper::{header, Method, Request, StatusCode, Uri};
use percent_encoding::percent_decode_str;
use regex::Regex;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use tempfile::Builder;
use uuid::Uuid;

use crate::catalog::{display_path, BUILTINS};
use crate::gateway::{error, json_response, response, Gateway, GatewayBody, GatewayResponse};
use crate::strategy_compiler::{self, Failure as CompilerFailure};

const TARGET_ERROR: &str = "CONFIG target must be a JSON file directly in workspace/runs";
const CONFLICT: &str = "CONFIG changed since it was opened; reload before saving";
const CHANGED: &str = "CONFIG changed during validation; reload before saving";
const TEMPLATE_STORE: &str = "workspace/wfa/parameter-review-templates.json";
const TARGET_PATTERN: &str = "^[a-zA-Z0-9_-]+$";
static FOLDER_TARGET: LazyLock<Regex> = LazyLock::new(|| Regex::new(TARGET_PATTERN).unwrap());
static PACKAGE_ID: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$").unwrap());

#[derive(Clone, Copy)]
pub(crate) enum Action {
    ReadConfig,
    PreflightConfig,
    SaveConfig,
    ListTemplates,
    SaveTemplate,
    DeleteTemplate,
    DefaultTemplate,
    OpenWorkspace,
    OpenFolder,
    BenchmarkCatalog,
}

impl Action {
    pub(crate) fn parse(method: &Method, path: &str) -> Option<Self> {
        Some(match (method, path.strip_prefix("/api/app/")?) {
            (&Method::GET, "run-center/strategy-config") => Self::ReadConfig,
            (&Method::POST, "run-center/strategy-config/preflight") => Self::PreflightConfig,
            (&Method::POST, "run-center/strategy-config/save") => Self::SaveConfig,
            (&Method::GET, "parameter-review/templates") => Self::ListTemplates,
            (&Method::POST, "parameter-review/templates") => Self::SaveTemplate,
            (&Method::DELETE, "parameter-review/templates") => Self::DeleteTemplate,
            (&Method::PUT, "parameter-review/templates/default") => Self::DefaultTemplate,
            (&Method::POST, "workspace/open") => Self::OpenWorkspace,
            (&Method::POST, "folders/open") => Self::OpenFolder,
            (&Method::GET, "compositions/benchmarks/catalog") => Self::BenchmarkCatalog,
            _ => return None,
        })
    }
}

#[derive(Default)]
pub(crate) struct Authoring {
    save: tokio::sync::Mutex<()>,
}
static TEMPLATES: Mutex<()> = Mutex::new(());

type Failure = (StatusCode, String);
type Result<T> = std::result::Result<T, Failure>;

fn bad(message: impl Into<String>) -> Failure {
    (StatusCode::BAD_REQUEST, message.into())
}

fn internal() -> Failure {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "Internal Server Error".into(),
    )
}

fn finish(result: Result<Value>) -> GatewayResponse {
    match result {
        Ok(value) => json_response(&value),
        Err((StatusCode::INTERNAL_SERVER_ERROR, detail)) if detail == "Internal Server Error" => {
            response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "text/plain; charset=utf-8",
                Full::new(Bytes::from(detail)),
            )
        }
        Err((StatusCode::UNPROCESSABLE_ENTITY, _)) => validation(),
        Err((StatusCode::BAD_REQUEST, detail)) => {
            typed_error(StatusCode::BAD_REQUEST, "invalid_request", &detail)
        }
        Err((status, detail)) => typed_error(status, "internal_error", &detail),
    }
}

fn native(mut reply: GatewayResponse) -> GatewayResponse {
    reply.headers_mut().insert(
        "x-lo2cin4bt-read-side",
        header::HeaderValue::from_static("native"),
    );
    reply
}

pub(crate) fn security_error(status: StatusCode) -> GatewayResponse {
    let (code, message) = if status == StatusCode::MISDIRECTED_REQUEST {
        (
            "untrusted_host",
            "The local app accepts loopback hosts only.",
        )
    } else {
        (
            "cross_origin_request_forbidden",
            "State-changing requests must be same-origin.",
        )
    };
    let mut response = json_response(&json!({"error":{"code":code,"message":message}}));
    *response.status_mut() = status;
    response
}

impl Authoring {
    pub(crate) async fn handle(
        &self,
        action: Action,
        request: Request<GatewayBody>,
        gateway: &Gateway,
        root: &Path,
    ) -> GatewayResponse {
        native(self.dispatch(action, request, gateway, root).await)
    }

    async fn dispatch(
        &self,
        action: Action,
        request: Request<GatewayBody>,
        gateway: &Gateway,
        root: &Path,
    ) -> GatewayResponse {
        let (parts, body) = request.into_parts();
        let root = root.to_owned();
        match action {
            Action::BenchmarkCatalog => {
                return tokio::task::spawn_blocking(move || {
                    crate::benchmark_catalog::catalog(&root)
                })
                .await
                .unwrap_or_else(|_| finish(Err(internal())));
            }
            Action::ReadConfig => {
                let path = parts
                    .uri
                    .query()
                    .unwrap_or("")
                    .split('&')
                    .filter_map(|entry| {
                        let (key, value) = entry.split_once('=').unwrap_or((entry, ""));
                        (url_decode(key) == "config_path").then(|| url_decode(value))
                    })
                    .next_back();
                let Some(path) = path else {
                    return validation();
                };
                let product = gateway.product_root().to_owned();
                return blocking(move || read_config(&root, &product, &path)).await;
            }
            Action::ListTemplates => {
                return blocking(move || templates(&root, action, &Value::Null)).await
            }
            _ => {}
        }
        let payload = match parse_body(action, &parts.headers, body).await {
            Ok(payload) => payload,
            Err(failure) => return finish(Err(failure)),
        };
        if matches!(action, Action::SaveConfig) {
            let _guard = self.save.lock().await;
            let opened = match OpenConfig::load(&root, &payload) {
                Ok(opened) => opened,
                Err(failure) => return finish(Err(failure)),
            };
            let validated = preflight(gateway, &root, &opened.path, &payload, &parts.headers).await;
            if validated.status() != StatusCode::OK {
                return validated;
            }
            let Some(proof) = validated
                .into_body()
                .collect()
                .await
                .ok()
                .and_then(|body| serde_json::from_slice(&body.to_bytes()).ok())
            else {
                return error(StatusCode::BAD_GATEWAY, "Invalid strategy preflight response");
            };
            return blocking(move || {
                opened.save(&root, string(&payload["content"]).as_bytes(), proof)
            })
            .await;
        }
        if matches!(action, Action::PreflightConfig) {
            let path = match display_path(&root)
                .map_err(|error| bad(error.to_string()))
                .and_then(|root| workspace_target(&root, &root.join(string(&payload["config_path"]))))
            {
                Ok(path) => path,
                Err(failure) => return finish(Err(failure)),
            };
            return preflight(gateway, &root, &path, &payload, &parts.headers).await;
        }
        blocking(move || match action {
            Action::OpenWorkspace | Action::OpenFolder => open_folder(
                &root,
                string(&payload["target"]),
                matches!(action, Action::OpenWorkspace),
                launch_folder,
            ),
            _ => templates(&root, action, &payload),
        })
        .await
    }
}

async fn preflight(
    gateway: &Gateway,
    root: &Path,
    path: &Path,
    payload: &Value,
    headers: &header::HeaderMap,
) -> GatewayResponse {
    let selected = path.to_owned();
    let root = root.to_owned();
    let content = string(&payload["content"]).to_owned();
    let result = tokio::task::spawn_blocking(move || preflight_content(&root, &selected, &content)).await;
    match result {
        Ok(Ok(proof)) => finish(proof),
        Err(_) => finish(Err(internal())),
        Ok(Err(CompilerFailure::Invalid(error))) => finish(Err(bad(string(&error["message"])))),
        Ok(Err(CompilerFailure::Unavailable(message))) => error(StatusCode::BAD_GATEWAY, &message),
        Ok(Err(CompilerFailure::UnsupportedExtension)) => {
            let mut validation_request = Request::new(
                Full::new(Bytes::from(
                    json!({"config_path": path, "content": payload["content"]}).to_string(),
                ))
                .map_err(|never| match never {})
                .boxed_unsync(),
            );
            *validation_request.method_mut() = Method::POST;
            *validation_request.uri_mut() =
                Uri::from_static("/api/app/run-center/strategy-config/preflight");
            let outgoing = validation_request.headers_mut();
            for key in [header::HOST, header::ORIGIN] {
                if let Some(value) = headers.get(&key) {
                    outgoing.insert(key, value.clone());
                }
            }
            outgoing.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/json"),
            );
            gateway.proxy(validation_request).await
        }
    }
}

fn preflight_content(root: &Path, path: &Path, content: &str) -> std::result::Result<Result<Value>, CompilerFailure> {
    let old = if path.is_file() {
        match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) => return Ok(Err(bad(io_detail(path, error)))),
        }
    } else {
        Vec::new()
    };
    let historical = serde_json::from_slice::<Value>(old.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&old))
        .is_ok_and(|c| c["schema_version"] == "strategy_run"
            && c["simulation"]["account"]["balance_mode"] == "normalized_equity"
            && c["simulation"].get("cash_quantity_capability").is_none()
            && c["simulation"].get("perpetual_execution_config").is_none());
    let raw = content.strip_prefix('\u{feff}').unwrap_or(content);
    if let Err(error) = serde_json::from_str::<Value>(raw) {
        let syntax = json_syntax(raw.as_bytes(), &error);
        let position = syntax["loc"][1].as_u64().unwrap_or(0) as usize;
        let prefix: String = raw.chars().take(position).collect();
        let line = prefix.bytes().filter(|b| *b == b'\n').count() + 1;
        let column = prefix.rsplit('\n').next().unwrap_or("").chars().count() + 1;
        return Ok(Err(bad(format!("{}: line {line} column {column} (char {position})", string(&syntax["ctx"]["error"])))));
    }
    let compiled = strategy_compiler::compile(root, content, !historical)?;
    Ok(Ok(json!({"status":"static_preflight_passed_data_pending","config_path":path,
        "content_sha256":digest(content.as_bytes()),"request_hash":compiled["request_hash"],
        "workflow":compiled["workflow_id"],"window":compiled["engine_request"]["workflow"]["window"]})))
}

async fn blocking(operation: impl FnOnce() -> Result<Value> + Send + 'static) -> GatewayResponse {
    finish(
        tokio::task::spawn_blocking(operation)
            .await
            .unwrap_or_else(|_| Err(internal())),
    )
}

fn url_decode(value: &str) -> String {
    percent_decode_str(&value.replace('+', " "))
        .decode_utf8_lossy()
        .into_owned()
}

fn typed_error(status: StatusCode, code: &str, detail: &str) -> GatewayResponse {
    let mut reply = json_response(&json!({"error":{"code":code,"message":detail},"detail":detail}));
    *reply.status_mut() = status;
    reply
}

fn validation() -> GatewayResponse {
    typed_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        "request_validation_failed",
        "Request payload does not match the API contract.",
    )
}

async fn parse_body(
    action: Action,
    headers: &header::HeaderMap,
    body: GatewayBody,
) -> Result<Value> {
    let raw = body
        .collect()
        .await
        .map_err(|_| bad("There was an error parsing the body"))?
        .to_bytes();
    let validation_error = || (StatusCode::UNPROCESSABLE_ENTITY, String::new());
    let non_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|header| header.to_str().ok())
        .map(|mime| {
            mime.split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
        })
        .is_some_and(|mime| {
            !mime.is_empty()
                && mime != "application/json"
                && !(mime.starts_with("application/") && mime.ends_with("+json"))
        });
    if non_json || raw.is_empty() {
        return Err(validation_error());
    }
    let raw = raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw);
    let value: Value = serde_json::from_slice(raw).map_err(|_| validation_error())?;
    let object = value.as_object().ok_or_else(validation_error)?;
    let string_field = |field: &str| object.get(field).is_some_and(Value::is_string);
    let valid = match action {
        Action::PreflightConfig | Action::SaveConfig => {
            string_field("config_path")
                && string_field("content")
                && object
                    .get("expected_current_sha256")
                    .is_none_or(|input| input.is_null() || input.is_string())
        }
        Action::SaveTemplate => {
            string_field("name")
                && ["acceptance", "ranking"].iter().all(|field| {
                    object
                        .get(*field)
                        .is_none_or(|input| input.is_null() || input.is_object())
                })
        }
        Action::DeleteTemplate | Action::DefaultTemplate => string_field("name"),
        _ => object
            .get("target")
            .and_then(Value::as_str)
            .is_some_and(|target| FOLDER_TARGET.is_match(target)),
    };
    valid.then_some(value).ok_or_else(validation_error)
}

fn json_syntax(raw: &[u8], error: &serde_json::Error) -> Value {
    let offset: usize = raw
        .split_inclusive(|b| *b == b'\n')
        .take(error.line().saturating_sub(1))
        .map(<[u8]>::len)
        .sum();
    let eof = error.is_eof();
    let position = offset + error.column().saturating_sub(usize::from(!eof));
    let mut message = error.to_string();
    message.truncate(message.find(" at line ").unwrap_or(message.len()));
    let message = match message.as_str() {
        "key must be a string" | "EOF while parsing an object" | "trailing comma"
            if raw.get(position) != Some(&b']') =>
        {
            "Expecting property name enclosed in double quotes"
        }
        "expected value"
        | "EOF while parsing a value"
        | "EOF while parsing a list"
        | "trailing comma" => "Expecting value",
        "expected `:`" => "Expecting ':' delimiter",
        "expected `,` or `}`" | "expected `,` or `]`" => "Expecting ',' delimiter",
        "trailing characters" => "Extra data",
        other => other,
    };
    let position = String::from_utf8_lossy(&raw[..position.min(raw.len())])
        .chars()
        .count();
    json!({"type":"json_invalid","loc":["body",position],"msg":"JSON decode error","input":{},"ctx":{"error":message}})
}

fn string(value: &Value) -> &str {
    value.as_str().unwrap_or("")
}

fn trim(text: &str) -> &str {
    text.trim_matches(|ch: char| ch.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&ch))
}

pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

// Path.resolve(strict=False) also resolves an existing ancestor of a missing path.
fn resolve(path: &Path) -> io::Result<PathBuf> {
    let mut unresolved = Vec::new();
    for ancestor in path.ancestors() {
        if let Ok(mut resolved) = display_path(ancestor) {
            for part in unresolved.into_iter().rev() {
                if part == ".." {
                    resolved.pop();
                } else {
                    resolved.push(part);
                }
            }
            return Ok(resolved);
        }
        if let Some(part) = ancestor.components().next_back() {
            unresolved.push(part.as_os_str());
        }
    }
    Err(io::Error::new(io::ErrorKind::InvalidInput, "Invalid path"))
}

fn io_detail(path: &Path, error: io::Error) -> String {
    let (code, message) = match error.kind() {
        io::ErrorKind::NotFound => (2, "No such file or directory"),
        io::ErrorKind::PermissionDenied => (13, "Permission denied"),
        io::ErrorKind::IsADirectory => (21, "Is a directory"),
        _ => return format!("{error}: {}", path.display()),
    };
    let path = path.to_string_lossy().replace('\\', "\\\\");
    let quote = if path.contains('\'') && !path.contains('"') {
        '"'
    } else {
        '\''
    };
    format!(
        "[Errno {code}] {message}: {quote}{}{quote}",
        path.replace(quote, &format!("\\{quote}"))
    )
}

fn same_path(a: &Path, b: &Path) -> bool {
    a == b
        || (cfg!(windows)
            && a.to_string_lossy().to_lowercase() == b.to_string_lossy().to_lowercase())
}

pub(crate) fn redirected(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| {
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            metadata.file_attributes() & 0x400 != 0
        }
        #[cfg(not(windows))]
        metadata.file_type().is_symlink()
    })
}

fn workspace_target(root: &Path, raw: &Path) -> Result<PathBuf> {
    if raw.as_os_str().to_string_lossy().contains('\0') {
        return Err(bad("embedded null byte"));
    }
    if redirected(raw) {
        return Err(bad("CONFIG target must not be a symlink"));
    }
    let path = resolve(raw).map_err(|error| bad(io_detail(raw, error)))?;
    let runs = resolve(&root.join("workspace/runs")).map_err(|error| bad(error.to_string()))?;
    let examples = resolve(&root.join("backtester/contracts/strategy/examples"))
        .map_err(|error| bad(error.to_string()))?;
    if !runs.starts_with(root)
        || path.starts_with(examples)
        || !path.parent().is_some_and(|parent| same_path(parent, &runs))
        || !path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
    {
        return Err(bad(TARGET_ERROR));
    }
    Ok(path)
}

fn read_config(root: &Path, product: &Path, config_path: &str) -> Result<Value> {
    if config_path.contains('\0') {
        return Err(bad("embedded null byte"));
    }
    let root = display_path(root).map_err(|error| bad(error.to_string()))?;
    let examples_relative = Path::new("backtester/contracts/strategy/examples");
    let product = display_path(product).map_err(|error| bad(error.to_string()))?;
    let base = if Path::new(config_path).starts_with(examples_relative) { &product } else { &root };
    let raw = base.join(config_path);
    let requested = resolve(&raw).map_err(|error| bad(io_detail(&raw, error)))?;
    let examples = product.join(examples_relative);
    let builtin = requested
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            BUILTINS.contains(&name) && requested == examples.join(name) && requested.is_file()
        });
    let path = if builtin {
        requested
    } else {
        workspace_target(&root, &raw)?
    };
    let bytes = fs::read(&path).map_err(|error| bad(io_detail(&path, error)))?;
    let content = std::str::from_utf8(&bytes).map_err(|error| {
        let start = error.valid_up_to();
        let end = start + error.error_len().unwrap_or(bytes.len() - start);
        let reason = if error.error_len().is_none() {
            "unexpected end of data"
        } else if matches!(bytes[start], 0xc2..=0xf4) {
            "invalid continuation byte"
        } else {
            "invalid start byte"
        };
        let location = if start + 1 == end {
            format!("byte 0x{:02x} in position {start}", bytes[start])
        } else {
            format!("bytes in position {start}-{}", end - 1)
        };
        bad(format!("'utf-8' codec can't decode {location}: {reason}"))
    })?;
    Ok(json!({"config_path":path,"content":content,"content_sha256":digest(&bytes)}))
}

struct OpenConfig {
    path: PathBuf,
    hash: String,
}

impl OpenConfig {
    fn load(root: &Path, payload: &Value) -> Result<Self> {
        let hash = string(&payload["expected_current_sha256"]);
        if hash.is_empty() {
            return Err(bad("Opened CONFIG hash is required"));
        }
        let root = display_path(root).map_err(|error| bad(error.to_string()))?;
        let path = workspace_target(&root, &root.join(string(&payload["config_path"])))?;
        if read_optional(&path)
            .map_err(|error| bad(io_detail(&path, error)))?
            .is_none_or(|current| digest(&current) != hash)
        {
            return Err(bad(CONFLICT));
        }
        Ok(Self {
            path,
            hash: hash.to_owned(),
        })
    }

    fn save(self, root: &Path, bytes: &[u8], mut proof: Value) -> Result<Value> {
        let root = display_path(root).map_err(|error| bad(error.to_string()))?;
        let path = &self.path;
        let hash = digest(bytes);
        if proof["content_sha256"] != hash
            || proof["config_path"] != json!(path)
            || proof["status"] != "static_preflight_passed_data_pending"
        {
            return Err((
                StatusCode::BAD_GATEWAY,
                "Invalid strategy preflight response".into(),
            ));
        }
        // The compiler validates JSON and strategy admission. Repeat the path
        // and hash checks after validation, including a swapped directory.
        if workspace_target(&root, path).as_ref() != Ok(path) {
            return Err(bad(CHANGED));
        }
        let mut stage = stage_file(path, ".pending", bytes).map_err(|e| bad(io_detail(path, e)))?;
        let staged = fs::read(stage.path()).map_err(|e| bad(io_detail(stage.path(), e)))?;
        if digest(&staged) != hash {
            return Err(bad("staged CONFIG changed during save"));
        }
        let current = read_optional(path).map_err(|e| bad(io_detail(path, e)))?;
        let Some(current) =
            current.filter(|current| digest(current) == self.hash && !redirected(path))
        else {
            return Err(bad(CHANGED));
        };
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let stamp = Local::now().format("%Y%m%d-%H%M%S%3f");
        let backup = path.with_file_name(format!(
            ".{name}.{stamp}{}.backup",
            &Uuid::new_v4().simple().to_string()[..6]
        ));
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&backup)
            .map_err(|e| bad(io_detail(&backup, e)))?;
        file.write_all(&current)
            .and_then(|()| file.sync_all())
            .map_err(|e| bad(io_detail(&backup, e)))?;
        drop(file);
        stage
            .as_file_mut()
            .flush()
            .map_err(|e| bad(io_detail(path, e)))?;
        stage
            .persist(path)
            .map_err(|e| bad(io_detail(path, e.error)))?;
        if digest(&fs::read(path).map_err(|e| bad(io_detail(path, e)))?) != hash {
            return Err(bad(format!(
                "saved CONFIG differs from validated content; backup={}",
                backup.display()
            )));
        }
        proof["status"] = json!("saved_static_preflight_passed_data_pending");
        proof["backup_path"] = json!(backup);
        Ok(proof)
    }
}

fn read_optional(path: &Path) -> io::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn stage_file(path: &Path, suffix: &str, bytes: &[u8]) -> io::Result<tempfile::NamedTempFile> {
    let mut stage = Builder::new()
        .prefix(&format!(
            ".{}.",
            path.file_name().unwrap_or_default().to_string_lossy()
        ))
        .suffix(suffix)
        .tempfile_in(path.parent().expect("file parent"))?;
    stage.write_all(bytes)?;
    stage.as_file().sync_all()?;
    Ok(stage)
}

fn stored_name(item: &Value) -> String {
    py_string(item.get("name"), "")
}

fn py_string(value: Option<&Value>, missing: &str) -> String {
    match value {
        None => missing.into(),
        Some(Value::Null) => "None".into(),
        Some(Value::Bool(true)) => "True".into(),
        Some(Value::Bool(false)) => "False".into(),
        Some(Value::String(text)) => text.clone(),
        Some(value) => value.to_string(),
    }
}

fn default_name(store: &Map<String, Value>) -> String {
    match store.get("default_template_name") {
        Some(Value::Null | Value::Bool(false)) | None => String::new(),
        Some(Value::Number(number)) if number.as_f64() == Some(0.0) => String::new(),
        Some(Value::Array(items)) if items.is_empty() => String::new(),
        Some(Value::Object(items)) if items.is_empty() => String::new(),
        value => trim(&py_string(value, "")).to_owned(),
    }
}

fn templates(root: &Path, action: Action, payload: &Value) -> Result<Value> {
    let list = matches!(action, Action::ListTemplates);
    let name = trim(string(&payload["name"]));
    if !list && name.is_empty() {
        return Err(bad("template name is required"));
    }
    let _guard = TEMPLATES.lock().map_err(|_| internal())?;
    let root = display_path(root).map_err(|_| internal())?;
    let path = root.join(TEMPLATE_STORE);
    let mut store = match read_optional(&path).map_err(|_| internal())? {
        None => Map::new(),
        Some(bytes) => {
            let value: Value = serde_json::from_slice(&bytes).map_err(|e| {
                if list {
                    internal()
                } else {
                    bad(json_syntax(&bytes, &e)["ctx"]["error"]
                        .as_str()
                        .unwrap_or("")
                        .to_owned()
                        + &format!(
                            ": line {} column {} (char {})",
                            e.line(),
                            e.column(),
                            json_syntax(&bytes, &e)["loc"][1]
                        ))
                }
            })?;
            value.as_object().cloned().ok_or_else(|| {
                if list {
                    internal()
                } else {
                    bad(format!(
                        "Parameter review template store requires a JSON object: {}",
                        path.display()
                    ))
                }
            })?
        }
    };
    let mut default = default_name(&store);
    let mut items = match store.remove("templates") {
        Some(Value::Array(items)) => items,
        Some(Value::Object(items)) if list => items
            .into_iter()
            .map(|(key, _)| Value::String(key))
            .collect(),
        Some(Value::String(items)) if list => items.chars().map(|c| json!(c.to_string())).collect(),
        None => Vec::new(),
        _ => return Err(internal()),
    };
    if list {
        for item in &mut items {
            if !item.is_object() {
                *item = json!({});
            }
            item["is_default"] = json!(trim(&stored_name(item)) == default);
        }
        return Ok(
            json!({"schema_version":"1.1","default_template_name":default,"templates":items}),
        );
    }
    if items.iter().any(|item| !item.is_object()) {
        return Err(internal());
    }
    let key = name.to_lowercase();
    let matches = |item: &Value| trim(&stored_name(item)).to_lowercase() == key;
    let status = match action {
        Action::SaveTemplate => {
            items.retain(|item| !matches(item));
            let object = |key: &str| payload[key].as_object().cloned().unwrap_or_default();
            let now = Utc::now();
            let precision = match now.nanosecond() {
                0 => SecondsFormat::Secs,
                nanos if nanos % 1000 == 0 => SecondsFormat::Micros,
                _ => SecondsFormat::Nanos,
            };
            items.push(
                json!({"name":name,"acceptance":object("acceptance"),"ranking":object("ranking"),
                "updated_at":now.to_rfc3339_opts(precision, false)}),
            );
            items.sort_by_cached_key(|item| stored_name(item).to_lowercase());
            if default.is_empty() {
                default = name.into();
                store.insert("default_template_name".into(), json!(default));
            }
            "saved"
        }
        Action::DeleteTemplate => {
            let previous = items.len();
            items.retain(|item| !matches(item));
            if previous == items.len() {
                return Err(bad(format!("template not found: {name}")));
            }
            if default.to_lowercase() == key {
                let replacement = items.first().map(stored_name).unwrap_or_default();
                default = trim(&replacement).into();
                store.insert("default_template_name".into(), json!(replacement));
            }
            "deleted"
        }
        Action::DefaultTemplate => {
            let item = items
                .iter()
                .find(|item| matches(item))
                .ok_or_else(|| bad(format!("template not found: {name}")))?;
            default = trim(&stored_name(item)).into();
            store.insert("default_template_name".into(), json!(default));
            "default_set"
        }
        _ => unreachable!(),
    };
    let count = items.len();
    store.entry("schema_version").or_insert(json!("1.1"));
    store.entry("default_template_name").or_insert(json!(""));
    store.insert("templates".into(), json!(items));
    fs::create_dir_all(path.parent().unwrap()).map_err(|_| internal())?;
    let encoded = serde_json::to_vec_pretty(&store).map_err(|_| internal())?;
    stage_file(&path, ".tmp", &encoded)
        .map_err(|_| internal())?
        .persist(&path)
        .map_err(|_| internal())?;
    if matches!(action, Action::DefaultTemplate) {
        return Ok(json!({"status":status,"name":default,"template_count":count}));
    }
    Ok(json!({"status":status,"name":name,"default_template_name":default,"template_count":count}))
}

fn open_folder(
    root: &Path,
    target: &str,
    workspace_only: bool,
    launch: impl FnOnce(&Path, &Path) -> io::Result<String>,
) -> Result<Value> {
    let normalized = target.to_ascii_lowercase();
    let workspace = match normalized.as_str() {
        "configs" => Some("workspace"),
        "autorunner" | "backtest" | "backtests" => Some("workspace/runs"),
        "wfa" | "walk-forward" => Some("workspace/wfa"),
        "statanalyser" | "factor" => Some("workspace/statanalyser"),
        "datasets" => Some("workspace/datasets"),
        "features" => Some("workspace/features"),
        "strategies" => Some("workspace/strategies"),
        _ => None,
    };
    let folder_error = |error: io::Error| {
        if error.kind() == io::ErrorKind::InvalidInput {
            return bad(error.to_string());
        }
        let scope = if workspace_only {
            "workspace"
        } else {
            "local folder"
        };
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Unable to open {scope}: {error}"),
        )
    };
    let root = display_path(root).map_err(folder_error)?;
    let requested = match workspace {
        Some(path) => root.join(path),
        None if workspace_only => return Err(bad(format!("Unknown workspace target: {target}"))),
        None => match normalized.as_str() {
            "output" | "outputs" | "app-output" | "app-outputs" => root.join("outputs/app"),
            "autorunner-output" | "backtest-output" | "backtests-output" => {
                latest_artifacts(&root, false)?
            }
            "wfa-output" | "walk-forward-output" | "validation-workflow-output" => {
                latest_artifacts(&root, true)?
            }
            _ => return Err(bad(format!("Unknown local folder target: {target}"))),
        },
    };
    let path = resolve(&requested).map_err(folder_error)?;
    if !path.starts_with(&root) {
        return Err(bad(format!("Local folder target escaped repo: {target}")));
    }
    fs::create_dir_all(&path).map_err(folder_error)?;
    let opener = launch(&root, &path).map_err(folder_error)?;
    Ok(json!({"status":"opened","target":normalized,"path":path,"opener":opener}))
}

fn latest_artifacts(root: &Path, wfa: bool) -> Result<PathBuf> {
    let app = root.join("outputs/app");
    let registry = app.join("run_registry");
    let mut rows = Vec::new();
    match fs::read_dir(&registry) {
        Ok(entries) => {
            for entry in entries {
                let path = entry.map_err(|_| internal())?.path();
                if !path
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .is_some_and(|ext| {
                        ext == "json" || (cfg!(windows) && ext.eq_ignore_ascii_case("json"))
                    })
                {
                    continue;
                }
                let bytes = fs::read(&path).map_err(|_| internal())?;
                let row: Value =
                    serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes))
                        .map_err(|e| bad(json_syntax(&bytes, &e)["ctx"]["error"].to_string()))?;
                let module = trim(string(&row["module"])).to_ascii_lowercase();
                let matches = if wfa {
                    matches!(module.as_str(), "wfa" | "validation_workflow")
                } else {
                    module == "autorunner"
                };
                if matches && !string(&row["run_id"]).is_empty() {
                    rows.push(row);
                }
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(internal()),
    }
    rows.sort_by(|a, b| string(&b["created_at"]).cmp(string(&a["created_at"])));
    for row in rows.into_iter().take(100) {
        if !matches!(
            string(&row["status"]).to_ascii_lowercase().as_str(),
            "completed" | "partial"
        ) {
            continue;
        }
        let run = trim(string(&row["run_id"]));
        if !crate::read_side::valid_run_id(run) {
            return Err(bad(
                "run_identity: identity must be a non-empty filename-safe string",
            ));
        }
        let storage = resolve(&app).map_err(|_| internal())?;
        let directory = storage.join("result_packages");
        let path = directory.join(format!("{run}.json"));
        if redirected(&directory) {
            return Err(bad(
                "package_root_escape: result package root cannot be a link",
            ));
        }
        if directory.exists()
            && (!directory.is_dir()
                || display_path(&directory).is_ok_and(|resolved| resolved != directory))
        {
            return Err(bad(
                "package_root_escape: result package root escaped app root",
            ));
        }
        if path.exists() && (redirected(&path) || !path.is_file()) {
            return Err(bad(format!("package_path: {run}")));
        }
        let Some(bytes) =
            read_optional(&path).map_err(|_| bad(format!("package_unavailable: {run}")))?
        else {
            continue;
        };
        std::str::from_utf8(&bytes).map_err(|_| bad(format!("package_unavailable: {run}")))?;
        let package: Value =
            serde_json::from_slice(&bytes).map_err(|_| bad(format!("package_schema: {run}")))?;
        let artifacts = folder_artifacts(&package, run)?;
        let mut paths = Vec::new();
        for artifact in artifacts {
            let path = storage.join(string(&artifact["relative_path"]));
            let role = string(&artifact["artifact_type"]).to_ascii_lowercase();
            let stage = string(&artifact["source_stage"]).to_ascii_lowercase();
            let priority = if !path
                .extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
            {
                50
            } else if (!wfa && role.starts_with("portfolio_"))
                || (wfa && stage == "validation_workflow")
            {
                0
            } else if (!wfa && role.starts_with("backtester")) || (wfa && role.starts_with("wfa")) {
                1
            } else if !wfa && stage == "backtester" {
                2
            } else {
                20
            };
            paths.push((priority, path));
        }
        paths.sort_by_key(|(priority, _)| *priority);
        for (_, path) in paths {
            if let Ok(path) = resolve(&path) {
                let parent = path.parent().unwrap();
                if parent.starts_with(root) && (parent.exists() || path.exists()) {
                    return Ok(parent.to_owned());
                }
            }
        }
    }
    Ok(app.join("run_snapshots"))
}

fn folder_artifacts<'a>(package: &'a Value, run: &str) -> Result<&'a [Value]> {
    if !package.is_object() {
        return Err(bad("package_schema: manifest must be an object"));
    }
    if package["schema_version"] != "result_package_manifest.v1"
        || package["contract_id"] != "lo2cin4bt.result_package.v1"
    {
        return Err(bad("package_schema: manifest schema is invalid"));
    }
    if package["status"] != "committed" || package["run_id"] != run {
        return Err(bad("run_identity: manifest identity is stale"));
    }
    let invalid_lists = || bad("package_schema: manifest lists are invalid");
    let artifacts = package["artifacts"].as_array().ok_or_else(invalid_lists)?;
    let candidates = package["candidates"].as_array().ok_or_else(invalid_lists)?;
    let mut ids = HashSet::new();
    let mut references = Vec::new();
    for row in candidates {
        if !row.is_object() {
            return Err(bad("candidate_identity: candidate row is invalid"));
        }
        let id = py_string(row.get("candidate_id").filter(|value| !value.is_null()), "");
        let id = trim(&id);
        if !PACKAGE_ID.is_match(id) {
            return Err(bad(
                "candidate_identity: identity must be a non-empty filename-safe string",
            ));
        }
        if !ids.insert(id.to_owned()) {
            return Err(bad(format!("duplicate_candidate: {id}")));
        }
        let mut unique = HashSet::new();
        if let Some(refs) = row.get("artifact_refs") {
            let refs = refs
                .as_array()
                .ok_or_else(|| bad(format!("artifact_locator: {id}")))?;
            for reference in refs {
                let reference = reference
                    .as_str()
                    .filter(|value| !value.is_empty() && unique.insert(*value))
                    .ok_or_else(|| bad(format!("artifact_locator: {id}")))?;
                references.push(reference);
            }
        }
    }
    let mut paths = HashSet::new();
    for row in artifacts {
        if !row.is_object() {
            return Err(bad("artifact_schema: artifact row is invalid"));
        }
        let relative = string(&row["relative_path"]);
        if relative.is_empty()
            || Path::new(relative).is_absolute()
            || Path::new(relative).components().any(|part| {
                matches!(
                    part,
                    std::path::Component::ParentDir | std::path::Component::Prefix(_)
                )
            })
        {
            return Err(bad("artifact_path: relative path is invalid"));
        }
        if !paths.insert(relative) {
            return Err(bad(format!("duplicate_artifact: {relative}")));
        }
        for (code, valid) in [
            ("artifact_type", !string(&row["artifact_type"]).is_empty()),
            (
                "artifact_schema",
                !string(&row["schema_version"]).is_empty(),
            ),
            (
                "row_count",
                row["row_count"].as_u64().is_some() || row["row_count"].is_boolean(),
            ),
            (
                "artifact_size",
                row["size_bytes"].as_u64().is_some() || row["size_bytes"].is_boolean(),
            ),
            (
                "artifact_hash",
                string(&row["content_hash"]).starts_with("sha256:"),
            ),
        ] {
            if !valid {
                return Err(bad(format!("{code}: {relative}")));
            }
        }
        let id = &row["candidate_id"];
        if !id.is_null() && !id.as_str().is_some_and(|id| ids.contains(id)) {
            return Err(bad(format!(
                "candidate_identity: {}",
                py_string(Some(id), "")
            )));
        }
    }
    if let Some(reference) = references
        .into_iter()
        .find(|reference| !paths.contains(reference))
    {
        return Err(bad(format!("artifact_locator: {reference}")));
    }
    Ok(artifacts)
}

fn editor_args(value: &str) -> io::Result<Vec<String>> {
    // Match shlex: POSIX quotes may occur within a word, while Windows
    // treats a quote at the beginning of an argument as a separate token.
    let mut args = Vec::new();
    let mut chars = value.chars().peekable();
    while let Some(first) = chars.next() {
        if " \t\r\n".contains(first) {
            continue;
        }
        let mut arg = String::new();
        let mut quote = None;
        let mut next = Some(first);
        while let Some(ch) = next {
            match (quote, ch) {
                (Some(delimiter), ch) if ch == delimiter => {
                    quote = None;
                    if cfg!(windows) {
                        break;
                    }
                }
                (None, '\'' | '"') if !cfg!(windows) || arg.is_empty() => quote = Some(ch),
                (None, ch) if " \t\r\n".contains(ch) => break,
                (None | Some('"'), '\\') if !cfg!(windows) => {
                    let escaped = chars.next().ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "No escaped character")
                    })?;
                    if quote.is_some() && !matches!(escaped, '\\' | '"') {
                        arg.push(ch);
                    }
                    arg.push(escaped);
                }
                _ => arg.push(ch),
            }
            next = chars.next();
        }
        if quote.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "No closing quotation",
            ));
        }
        args.push(arg);
    }
    Ok(args)
}

fn launch_folder(root: &Path, path: &Path) -> io::Result<String> {
    let editor = std::env::var("LO2CIN4BT_FILE_EDITOR").unwrap_or_default();
    let run = |program: &Path, args: &[String]| -> io::Result<()> {
        Command::new(program)
            .args(args)
            .arg(path)
            .current_dir(root)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        Ok(())
    };
    if !trim(&editor).is_empty() {
        let args = editor_args(trim(&editor))?;
        if let Some((program, args)) = args.split_first() {
            run(Path::new(program), args)?;
            return Ok(program.clone());
        }
    }
    if let Some(paths) = std::env::var_os("PATH") {
        #[cfg(windows)]
        let names: Vec<_> = std::env::var("PATHEXT")
            .unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".into())
            .split(';')
            .map(|ext| format!("code{ext}"))
            .collect();
        #[cfg(not(windows))]
        let names = ["code"];
        for directory in std::env::split_paths(&paths) {
            for name in &names {
                let launcher = directory.join(name);
                if launcher.is_file() && executable(&launcher) {
                    run(&launcher, &[])?;
                    return Ok("code".into());
                }
            }
        }
    }
    #[cfg(windows)]
    {
        open_windows(path)?;
        Ok("file-explorer".into())
    }
    #[cfg(not(windows))]
    {
        let (program, opener) = if cfg!(target_os = "macos") {
            ("open", "finder")
        } else {
            ("xdg-open", "xdg-open")
        };
        run(Path::new(program), &[])?;
        Ok(opener.into())
    }
}

fn executable(_path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        _path
            .metadata()
            .is_ok_and(|meta| meta.permissions().mode() & 0o111 != 0)
    }
    #[cfg(windows)]
    true
}

#[cfg(windows)]
fn open_windows(path: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use std::ptr::null;
    use windows_sys::Win32::UI::Shell::ShellExecuteW;
    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // The path is a checked absolute directory, and the shell receives it as
    // an argument to its default open operation.
    let result = unsafe {
        ShellExecuteW(
            std::ptr::null_mut(),
            null(),
            wide.as_ptr(),
            null(),
            null(),
            1,
        )
    };
    if result as usize <= 32 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_reads_exact_bytes_and_rejects_traversal_and_builtin_writes() {
        let temp = tempfile::tempdir().unwrap();
        let root = display_path(temp.path()).unwrap();
        let runs = root.join("workspace/runs");
        fs::create_dir_all(&runs).unwrap();
        let builtin = root
            .join("backtester/contracts/strategy/examples")
            .join(BUILTINS[0]);
        fs::create_dir_all(builtin.parent().unwrap()).unwrap();
        let bytes = b"\xef\xbb\xbf{\r\n}\r\n";
        fs::write(&builtin, bytes).unwrap();
        let result = read_config(&root, &root, builtin.to_str().unwrap()).unwrap();
        assert_eq!(
            result["config_path"],
            json!(display_path(&builtin).unwrap())
        );
        assert_eq!(result["content"], "\u{feff}{\r\n}\r\n");
        assert_eq!(result["content_sha256"], digest(bytes));
        let overwrite = json!({"config_path":builtin,"expected_current_sha256":digest(bytes)});
        assert!(
            matches!(OpenConfig::load(&root, &overwrite), Err(failure) if failure == bad(TARGET_ERROR))
        );
        assert_eq!(
            read_config(&root, &root, "workspace/runs/../../outside.json"),
            Err(bad(TARGET_ERROR))
        );
        assert_eq!(
            read_config(&root, &root, "workspace/runs/nested/draft.json"),
            Err(bad(TARGET_ERROR))
        );
        assert_eq!(fs::read(builtin).unwrap(), bytes);
    }

    #[test]
    fn save_checks_hash_rechecks_after_validation_and_preserves_backup() {
        let temp = tempfile::tempdir().unwrap();
        let root = display_path(temp.path()).unwrap();
        let target = root.join("workspace").join("runs").join("draft.json");
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        let original = b"{}";
        let update = b"{\"edit\":1}\n";
        fs::write(&target, original).unwrap();
        let mut payload = json!({"config_path":target,"expected_current_sha256":"stale"});
        assert!(
            matches!(OpenConfig::load(&root, &payload), Err(failure) if failure == bad(CONFLICT))
        );
        payload["expected_current_sha256"] = json!(digest(original));
        let proof = json!({"config_path":target,"content_sha256":digest(update),
            "status":"static_preflight_passed_data_pending","request_hash":"request",
            "workflow":"single_backtest","window":{}});
        let opened = OpenConfig::load(&root, &payload).unwrap();
        fs::write(&target, b"{\"other\":2}").unwrap();
        assert_eq!(opened.save(&root, update, proof.clone()), Err(bad(CHANGED)));
        assert_eq!(fs::read_dir(target.parent().unwrap()).unwrap().count(), 1);
        fs::write(&target, original).unwrap();
        let opened = OpenConfig::load(&root, &payload).unwrap();
        let saved = opened.save(&root, update, proof).unwrap();
        assert_eq!(
            saved["status"],
            "saved_static_preflight_passed_data_pending"
        );
        assert_eq!(saved["request_hash"], "request");
        assert_eq!(fs::read(&target).unwrap(), update);
        assert_eq!(fs::read(string(&saved["backup_path"])).unwrap(), original);
    }

    #[test]
    fn template_crud_preserves_case_matching_default_rules_and_payloads() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let run = |action, data| templates(root, action, &data);
        assert_eq!(
            run(Action::ListTemplates, Value::Null).unwrap(),
            json!({"schema_version":"1.1","default_template_name":"","templates":[]})
        );
        assert_eq!(
            run(
                Action::SaveTemplate,
                json!({"name":"  Zulu  ","acceptance":{"limit":4}})
            )
            .unwrap(),
            json!({"status":"saved","name":"Zulu","default_template_name":"Zulu","template_count":1})
        );
        run(
            Action::SaveTemplate,
            json!({"name":"Alpha","ranking":{"direction":"asc"}}),
        )
        .unwrap();
        let list = run(Action::ListTemplates, Value::Null).unwrap();
        assert_eq!(list["templates"][0]["ranking"], json!({"direction":"asc"}));
        assert_eq!(list["templates"][0]["is_default"], false);
        assert_eq!(list["templates"][1]["acceptance"], json!({"limit":4}));
        assert_eq!(list["templates"][1]["is_default"], true);
        assert_eq!(
            run(Action::DefaultTemplate, json!({"name":"alpha"})).unwrap(),
            json!({"status":"default_set","name":"Alpha","template_count":2})
        );
        assert_eq!(
            run(Action::DeleteTemplate, json!({"name":"aLpHa"})).unwrap(),
            json!({"status":"deleted","name":"aLpHa","default_template_name":"Zulu","template_count":1})
        );
        assert_eq!(
            run(Action::DeleteTemplate, json!({"name":"Zulu"})).unwrap()["default_template_name"],
            ""
        );
        assert_eq!(
            run(Action::DeleteTemplate, json!({"name":"Zulu"})),
            Err(bad("template not found: Zulu"))
        );
        assert_eq!(
            run(Action::SaveTemplate, json!({"name":" \t"})),
            Err(bad("template name is required"))
        );
        assert_eq!(fs::read_dir(root.join("workspace/wfa")).unwrap().count(), 1);
    }

    #[test]
    fn folder_allowlist_and_launch_hook() {
        let temp = tempfile::tempdir().unwrap();
        let root = display_path(temp.path()).unwrap();
        let no_launch = |_: &Path, _: &Path| panic!("disallowed target reached opener");
        assert_eq!(
            open_folder(&root, "outputs", true, no_launch),
            Err(bad("Unknown workspace target: outputs"))
        );
        assert_eq!(
            open_folder(&root, "../elsewhere", false, no_launch),
            Err(bad("Unknown local folder target: ../elsewhere"))
        );
        for (name, relative, workspace_only) in [
            ("BackTests", "workspace/runs", true),
            ("app-outputs", "outputs/app", false),
            ("wfa-output", "outputs/app/run_snapshots", false),
        ] {
            let expected: PathBuf = root.iter().chain(Path::new(relative).iter()).collect();
            let result = open_folder(&root, name, workspace_only, |cwd, path| {
                assert_eq!(cwd, root);
                assert_eq!(path, expected);
                assert!(path.is_dir());
                Ok("dry-run".into())
            })
            .unwrap();
            assert_eq!(
                result,
                json!({"status":"opened","target":name.to_ascii_lowercase(),
                "path":expected,"opener":"dry-run"})
            );
        }
    }
}
