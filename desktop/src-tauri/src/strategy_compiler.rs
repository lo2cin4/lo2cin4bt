use crate::strategy_sources::AdmissionIntent;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Mutex;
use std::time::Duration;

use serde_json::{json, Value};

pub(crate) enum Failure {
    Unsupported(&'static str, &'static str),
    Invalid(Value),
    Unavailable(String),
}

const EXTENSION_MESSAGE: &str = "Custom Python indicator extensions were retired in v2.4.0. Use Pure Rust Formula indicators (workspace/indicators/custom/*.json or an inline formula).";
const WORKFLOW_MESSAGE: &str = "This workflow is unavailable in Pure Rust v2.5.1. Use single_backtest or parameter_matrix, or submit a wfa_run wrapper.";

// Inspect executable references only. Notes and other free text are not indicator requests.
fn requests_extension(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(requests_extension),
        Value::Object(fields) => fields.iter().any(|(key, item)| {
            if let Some(text) = item.as_str() {
                let text = text.trim().to_ascii_lowercase();
                (key == "op" && text.starts_with("extension."))
                    || (matches!(key.as_str(), "op" | "definition" | "module" | "path" | "file"
                        | "extension" | "extension_path" | "indicator_path" | "plugin")
                        && text.ends_with(".py"))
            } else {
                requests_extension(item)
            }
        }),
        _ => false,
    }
}

fn check_features(config: &Value) -> Result<(), Failure> {
    if requests_extension(config)
        || ["indicator_extensions", "custom_indicators", "extensions"].iter().any(|key| {
            config[*key].as_array().is_some_and(|entries| entries.iter().any(|entry|
                entry.as_str().is_some_and(|path| path.trim().to_ascii_lowercase().ends_with(".py"))))
        })
    {
        return Err(Failure::Unsupported("unsupported_extension", EXTENSION_MESSAGE));
    }
    if config["platform"]["workflow_id"].as_str().is_some_and(|id| !matches!(
        id.trim().to_ascii_lowercase().as_str(), "single_backtest" | "parameter_matrix" | "walk_forward_analysis" | "rolling_validation"
    )) {
        return Err(Failure::Unsupported("unsupported_workflow", WORKFLOW_MESSAGE));
    }
    Ok(())
}

pub(crate) fn compile(
    root: &Path,
    content: &str,
) -> Result<Value, Failure> {
    Compiler::default().compile(root, content)
}

#[derive(Default)]
pub(crate) struct Compiler(Mutex<Option<CompilerProcess>>);

impl Compiler {
    pub(crate) fn prewarm(&self, root: &Path) {
        let mut slot = self.0.lock().unwrap();
        if slot.is_none() {
            *slot = CompilerProcess::spawn(root).ok();
        }
    }

    pub(crate) fn compile(
        &self,
        root: &Path,
        content: &str,
    ) -> Result<Value, Failure> {
        if let Ok(config) = serde_json::from_str::<Value>(content.trim_start_matches('\u{feff}')) {
            check_features(&config)?;
        }
        let admission_intent = AdmissionIntent::for_submission(root, content);
        decode(self.request(root, "compile_strategy_config", json!({
            "content":content,"admission_intent":admission_intent
        }))?)
    }

    pub(crate) fn request(
        &self,
        root: &Path,
        command: &str,
        payload: Value,
    ) -> Result<Value, Failure> {
        self.send(root, command, None, payload)
    }

    pub(crate) fn operation(&self, root: &Path, operation: &str, payload: Value) -> Option<Value> {
        let reply = self.send(root, "execute", Some(operation), payload).ok()?;
        (reply["status"] == "ok" && reply["operation"] == operation)
            .then(|| reply["result"].clone())
    }

    fn send(
        &self,
        root: &Path,
        command: &str,
        operation: Option<&str>,
        payload: Value,
    ) -> Result<Value, Failure> {
        let mut slot = self.0.lock().unwrap();
        for _ in 0..2 {
            if slot.is_none() {
                *slot = Some(CompilerProcess::spawn(root)?);
            }
            let result = slot.as_mut().unwrap().request(command, operation, &payload);
            if !matches!(result, Err(Failure::Unavailable(_))) {
                return result;
            }
            *slot = None;
        }
        Err(Failure::Unavailable(
            "Native strategy compiler could not complete the request.".into(),
        ))
    }
}

struct CompilerProcess {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}

impl CompilerProcess {
    fn spawn(root: &Path) -> Result<Self, Failure> {
        let binary = executable(root).ok_or_else(|| {
            Failure::Unavailable("Native strategy compiler executable is unavailable.".into())
        })?;
        let mut command = Command::new(binary);
        command
            .current_dir(root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;
            command.creation_flags(CREATE_NO_WINDOW);
        }
        let mut child = command.spawn().map_err(unavailable)?;
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().expect("piped compiler stdout"));
        Ok(Self {
            child,
            stdin,
            stdout,
        })
    }

    fn request(&mut self, command: &str, operation: Option<&str>, payload: &Value) -> Result<Value, Failure> {
        let message = json!({"protocol_version":"engine_service.v1","request_id":"gateway-native-read",
            "command":command,"operation":operation,"payload":payload,
            "resource_budget":{"max_operation_ms": 15000}});
        writeln!(
            self.stdin.as_mut().expect("piped compiler stdin"),
            "{message}"
        )
        .map_err(unavailable)?;
        let mut line = String::new();
        loop {
            line.clear();
            if self.stdout.read_line(&mut line).map_err(unavailable)? == 0 {
                return Err(Failure::Unavailable(
                    "Native strategy compiler closed its output.".into(),
                ));
            }
            let response: Value = serde_json::from_str(&line).map_err(|err| {
                Failure::Unavailable(format!("Invalid native strategy compiler response: {err}"))
            })?;
            if response["request_id"] != "gateway-native-read"
                || response["protocol_version"] != "engine_service.v1"
            {
                return Err(Failure::Unavailable(
                    "Invalid native strategy compiler response identity.".into(),
                ));
            }
            if response["status"] != "progress" {
                return Ok(response);
            }
        }
    }
}

impl Drop for CompilerProcess {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.wait();
    }
}

/// Mutating commands must never be retried after an ambiguous pipe failure.
pub(crate) fn mutating_operation(
    root: &Path,
    operation: &str,
    payload: Value,
    canceled: impl Fn() -> bool + Send,
    progress: impl Fn(Value),
) -> Result<Value, String> {
    let mut process = CompilerProcess::spawn(root).map_err(operation_transport)?;
    let mut input = process.stdin.take().expect("piped engine stdin");
    let request = json!({"protocol_version":"engine_service.v1","request_id":"desktop-operation",
        "command":"execute","operation":operation,"payload":payload});
    writeln!(input, "{request}").map_err(|error| error.to_string())?;
    let (finished, wait) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            // Keep stdin open until the terminal reply. EOF requests shutdown.
            while let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                wait.recv_timeout(Duration::from_millis(20))
            {
                if canceled() {
                    let cancel = json!({"protocol_version":"engine_service.v1","request_id":"cancel",
                        "command":"cancel","payload":{"target_request_id":"desktop-operation"}});
                    let _ = writeln!(input, "{cancel}");
                    let _ = wait.recv();
                    break;
                }
            }
        });
        let result = (|| {
            let mut line = String::new();
            loop {
                line.clear();
                if process.stdout.read_line(&mut line).map_err(|error| error.to_string())? == 0 {
                    return Err("Native engine closed its output.".into());
                }
                let response: Value = serde_json::from_str(&line).map_err(|error| error.to_string())?;
                if response["request_id"] == "cancel" {
                    continue;
                }
                if response["request_id"] != "desktop-operation"
                    || response["protocol_version"] != "engine_service.v1"
                    || response["operation"] != operation
                {
                    return Err("Invalid native engine response identity.".into());
                }
                match response["status"].as_str() {
                    Some("progress") => progress(response["result"].clone()),
                    Some("ok") => return Ok(response["result"].clone()),
                    _ => return Err(response["error"]["message"].as_str()
                        .unwrap_or("Native engine rejected the request.").into()),
                }
            }
        })();
        let _ = finished.send(());
        result
    })
}

fn operation_transport(error: Failure) -> String {
    match error {
        Failure::Unavailable(message) => message,
        _ => "Native engine is unavailable.".into(),
    }
}

fn unavailable(error: std::io::Error) -> Failure {
    Failure::Unavailable(format!("Native strategy compiler: {error}"))
}

fn decode(response: Value) -> Result<Value, Failure> {
    if response["result"]["valid"] == true {
        return Ok(response["result"].clone());
    }
    let mut error = response["error"].clone();
    if let Some(diagnostics) = response["result"].get("diagnostics") {
        error["diagnostics"] = diagnostics.clone();
    }
    match error["code"].as_str() {
        Some("unsupported_extension") => Err(Failure::Unsupported("unsupported_extension", EXTENSION_MESSAGE)),
        Some("unsupported_workflow") => Err(Failure::Unsupported("unsupported_workflow", WORKFLOW_MESSAGE)),
        Some(_) => Err(Failure::Invalid(error)),
        None => Err(Failure::Unavailable(
            "Invalid native strategy compiler response.".into(),
        )),
    }
}

pub(crate) fn bundled_executable(root: &Path) -> Option<PathBuf> {
    let path = root.join(format!("engine_service_cli{}", std::env::consts::EXE_SUFFIX));
    path.is_file().then_some(path)
}

pub(crate) fn sibling_executable() -> Option<PathBuf> {
    bundled_executable(std::env::current_exe().ok()?.parent()?)
}

pub(crate) fn executable(root: &Path) -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("LO2CIN4BT_RUST_ENGINE_BIN")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
    {
        return path.canonicalize().ok().filter(|path| path.is_file());
    }
    if let Some(sibling) = sibling_executable() {
        return Some(sibling);
    }
    if let Some(bundled) = bundled_executable(root) {
        return Some(bundled);
    }
    let name = format!("engine_service_cli{}", std::env::consts::EXE_SUFFIX);
    let profile = match std::env::var("LO2CIN4BT_RUST_PROFILE").as_deref() {
        Ok("debug") => "debug",
        _ => "release",
    };
    let override_dir = std::env::var_os("CARGO_TARGET_DIR").filter(|v| !v.is_empty());
    let cwd = std::env::current_dir().ok();
    std::iter::once(root)
        .chain(cwd.as_deref())
        .flat_map(|repo| {
            let default = repo
                .parent()
                .map(|parent| parent.join(".cache/rust-target"));
            let configured = override_dir
                .as_ref()
                .map(|dir| repo.join("rust/lo2cin4bt_core").join(dir));
            configured
                .into_iter()
                .chain(default)
                .map(|target| target.join(profile).join(&name))
        })
        .find(|candidate| candidate.is_file())
}
