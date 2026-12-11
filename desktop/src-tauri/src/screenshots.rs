mod browser;
mod cdp;
mod plan;
#[cfg(test)]
mod tests;

use std::fs;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{Local, SecondsFormat};
use http_body_util::{BodyExt, Limited};
use hyper::{header, HeaderMap, Request, StatusCode};
use serde_json::Value;
use tokio::time::timeout;
use uuid::Uuid;

use crate::gateway::{decode_json_bytes, python_trim, GatewayBody, GatewayResponse};
use crate::read_side::{self, native_response, typed_error};

pub(crate) const PATH: &str = "/api/app/screenshots";
pub(crate) const NATIVE_ONLY: &str = "x-lo2cin4bt-screenshot-capture";
const BODY_LIMIT: usize = 64 * 1024;
const PNG_HEADER: &[u8] = b"\x89PNG\r\n\x1a\n";

#[derive(Debug)]
struct CaptureRequest {
    run: String,
    candidate: String,
    mosaic: bool,
}

struct Failure(StatusCode, &'static str, String);

impl Failure {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self(status, code, message.into())
    }

    fn response(self) -> GatewayResponse {
        typed_error(self.0, self.1, &self.2).expect("serializable screenshot error")
    }
}

fn invalid(message: &str) -> Failure {
    Failure::new(StatusCode::BAD_REQUEST, "invalid_request", message)
}

fn schema_error() -> Failure {
    Failure::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        "request_validation_failed",
        "Request payload does not match the API contract.",
    )
}

fn capture_error(error: impl std::fmt::Display) -> Failure {
    Failure::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal_error",
        format!("Screenshot bundle capture failed: {error}"),
    )
}

pub(crate) fn unavailable_read() -> GatewayResponse {
    Failure::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "screenshot_source_unavailable",
        "This result has no native screenshot read projection.",
    )
    .response()
}

pub(crate) async fn handle(
    request: Request<GatewayBody>,
    root: &Path,
    address: Option<SocketAddr>,
    token: &str,
) -> GatewayResponse {
    match capture(request, root, address, token).await {
        Ok(body) => native_response(StatusCode::OK, body.into()),
        Err(error) => error.response(),
    }
}

async fn capture(
    request: Request<GatewayBody>,
    root: &Path,
    address: Option<SocketAddr>,
    token: &str,
) -> Result<Vec<u8>, Failure> {
    let (parts, body) = request.into_parts();
    let body = timeout(
        Duration::from_secs(10),
        Limited::new(body, BODY_LIMIT).collect(),
    )
    .await
    .map_err(|_| invalid("Screenshot request body timed out."))?
    .map_err(|_| invalid("Invalid screenshot request body."))?;
    let mut request = parse(
        &parts.headers,
        address.map(|address| address.port()),
        &body.to_bytes(),
    )?;
    let repo = root.to_owned();
    let run = request.run.clone();
    let candidate = request.candidate.clone();
    let selection = tokio::task::spawn_blocking(move || {
        read_side::screenshot_selection(&repo, &run, &candidate)
    })
    .await
    .map_err(capture_error)?
    .ok_or_else(|| {
        Failure::new(
            StatusCode::NOT_FOUND,
            "not_found",
            "Committed screenshot candidate was not found.",
        )
    })?;
    request.candidate = selection.candidate;
    let plan = plan::Plan::load(&selection.result_type, &selection.materialization)
        .map_err(capture_error)?;
    let executable = browser::find().ok_or_else(|| Failure::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "browser_unavailable",
        "Screenshot capture requires Microsoft Edge or Google Chrome. Set LO2CIN4BT_BROWSER_EXE to a Chromium browser executable.",
    ))?;
    let staging = Staging::create(root, &request.run).map_err(capture_error)?;
    let address = address.expect("capture validates the listening address");
    let outcome = timeout(
        Duration::from_secs(180),
        cdp::capture(&executable, address, token, &request, &plan, &staging.path),
    )
    .await
    .map_err(|_| capture_error("capture exceeded 180 seconds"))?
    .map_err(capture_error)?;
    staging
        .publish(&request, &plan, &outcome)
        .map_err(capture_error)
}

fn parse(headers: &HeaderMap, port: Option<u16>, bytes: &[u8]) -> Result<CaptureRequest, Failure> {
    if headers.contains_key(header::CONTENT_ENCODING) {
        return Err(invalid(
            "Screenshot request body must be uncompressed JSON.",
        ));
    }
    let value = decode_json_bytes(bytes).ok_or_else(|| {
        if bytes.is_empty() {
            schema_error()
        } else {
            invalid("Malformed JSON request body.")
        }
    })?;
    let (Some(run), Some(candidate)) = (
        value.get("run_id").and_then(Value::as_str),
        value.get("backtest_id").and_then(Value::as_str),
    ) else {
        return Err(schema_error());
    };
    let mosaic = match value.get("mosaic") {
        Some(value) => pydantic_bool(value).ok_or_else(schema_error)?,
        None => false,
    };
    let authority = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .and_then(|host| host.parse::<hyper::http::uri::Authority>().ok())
        .ok_or_else(|| invalid("Invalid Host header for screenshot capture."))?;
    if Some(authority.port_u16().unwrap_or(80)) != port {
        return Err(invalid(
            "Screenshot capture rejected: Host port does not match server listening port.",
        ));
    }
    let run = python_trim(run);
    if !read_side::valid_run_id(run) || run.contains('.') {
        return Err(invalid("run_id contains unsupported characters"));
    }
    let candidate = python_trim(candidate);
    if candidate.is_empty() || candidate.chars().count() > 500 {
        return Err(invalid("backtest_id is required"));
    }
    Ok(CaptureRequest {
        run: run.into(),
        candidate: candidate.into(),
        mosaic,
    })
}

fn pydantic_bool(value: &Value) -> Option<bool> {
    match value {
        Value::Bool(value) => Some(*value),
        Value::Number(value) => match value.as_f64()? {
            0.0 => Some(false),
            1.0 => Some(true),
            _ => None,
        },
        Value::String(value) => match value.to_ascii_lowercase().as_str() {
            "0" | "off" | "f" | "false" | "n" | "no" => Some(false),
            "1" | "on" | "t" | "true" | "y" | "yes" => Some(true),
            _ => None,
        },
        _ => None,
    }
}

fn valid_png(bytes: &[u8]) -> bool {
    bytes.len() > PNG_HEADER.len() && bytes.starts_with(PNG_HEADER)
}

struct Staging {
    id: String,
    path: PathBuf,
    final_path: PathBuf,
    published: bool,
}

impl Staging {
    fn create(root: &Path, run: &str) -> io::Result<Self> {
        let root = root.canonicalize()?;
        let mut directory = root.clone();
        for part in ["outputs", "app", "screenshots", run] {
            directory.push(part);
            match fs::create_dir(&directory) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            if !directory.is_dir()
                || crate::authoring::redirected(&directory)
                || directory.canonicalize()? != directory
            {
                return Err(io::Error::other(
                    "Screenshot output directory is redirected",
                ));
            }
        }
        let id = format!(
            "{}_{}",
            Local::now().format("%Y%m%d_%H%M%S"),
            &Uuid::new_v4().simple().to_string()[..6]
        );
        let path = directory.join(format!(".{id}.tmp"));
        let final_path = directory.join(&id);
        if final_path.try_exists()? {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "Screenshot destination already exists",
            ));
        }
        fs::create_dir(&path)?;
        Ok(Self {
            id,
            path,
            final_path,
            published: false,
        })
    }

    fn publish(
        mut self,
        request: &CaptureRequest,
        plan: &plan::Plan,
        outcome: &[plan::Outcome],
    ) -> io::Result<Vec<u8>> {
        let (manifest, response) = plan.manifest(request, &self, outcome)?;
        let mut file = fs::File::create_new(self.path.join("manifest.json"))?;
        file.write_all(&serde_json::to_vec_pretty(&manifest)?)?;
        file.sync_all()?;
        drop(file);
        let body = serde_json::to_vec(&response)?;
        if self.final_path.try_exists()? {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "Screenshot destination already exists",
            ));
        }
        fs::rename(&self.path, &self.final_path)?;
        self.published = true;
        Ok(body)
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        if self.published
            || crate::authoring::redirected(&self.path)
            || !self.path.canonicalize().is_ok_and(|path| path == self.path)
        {
            return;
        }
        if let Ok(company) = Path::new("C:/Company").canonicalize() {
            if let Ok(relative) = self.path.strip_prefix(&company) {
                let trash = company.join(".trash");
                if trash.canonicalize().is_ok_and(|path| path == trash) {
                    if let Ok(slot) = tempfile::Builder::new()
                        .prefix("screenshot-")
                        .tempdir_in(trash)
                    {
                        let destination = slot.path().join(relative);
                        if destination
                            .parent()
                            .is_some_and(|parent| fs::create_dir_all(parent).is_ok())
                            && fs::rename(&self.path, destination).is_ok()
                        {
                            let _ = slot.keep();
                            return;
                        }
                    }
                }
            }
        }
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn wire_path(path: &Path) -> String {
    // Windows canonicalize adds a verbatim prefix that the FastAPI API does not expose.
    let path = path.to_string_lossy();
    if let Some(unc) = path.strip_prefix(r"\\?\UNC\") {
        return format!(r"\\{unc}");
    }
    path.strip_prefix(r"\\?\").unwrap_or(&path).into()
}

fn created_at() -> String {
    Local::now().to_rfc3339_opts(SecondsFormat::Secs, false)
}
