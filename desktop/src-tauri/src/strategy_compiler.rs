use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

pub(crate) enum Failure {
    UnsupportedExtension,
    Invalid(Value),
    Unavailable(String),
}

pub(crate) fn compile(
    root: &Path,
    content: &str,
    new_account_only: bool,
) -> Result<Value, Failure> {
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
    let unavailable =
        |error: std::io::Error| Failure::Unavailable(format!("Native strategy compiler: {error}"));
    let mut child = command.spawn().map_err(unavailable)?;
    let message = json!({"protocol_version":"engine_service.v1","request_id":"strategy-config",
        "command":"compile_strategy_config","payload":{"content":content,"new_account_only":new_account_only}});
    let mut stdin = child.stdin.take().expect("piped compiler stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("piped compiler stdout"));
    // The service treats EOF as cancellation, so retain stdin until it replies.
    let received = (|| {
        writeln!(stdin, "{message}").map_err(unavailable)?;
        let mut line = String::new();
        loop {
            line.clear();
            if stdout.read_line(&mut line).map_err(unavailable)? == 0 {
                return Err(Failure::Unavailable(
                    "Native strategy compiler closed its output.".into(),
                ));
            }
            let response: Value = serde_json::from_str(&line).map_err(|e| {
                Failure::Unavailable(format!("Invalid native strategy compiler response: {e}"))
            })?;
            if response["request_id"] != "strategy-config"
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
    })();
    drop(stdin);
    let status = child.wait().map_err(unavailable)?;
    let response = received?;
    if !status.success() {
        return Err(Failure::Unavailable(
            "Native strategy compiler could not complete the request.".into(),
        ));
    }
    if response["result"]["valid"] == true {
        return Ok(response["result"].clone());
    }
    let mut error = response["error"].clone();
    if let Some(diagnostics) = response["result"].get("diagnostics") {
        error["diagnostics"] = diagnostics.clone();
    }
    match error["code"].as_str() {
        Some("unsupported_extension") => Err(Failure::UnsupportedExtension),
        Some(_) => Err(Failure::Invalid(error)),
        None => Err(Failure::Unavailable(
            "Invalid native strategy compiler response.".into(),
        )),
    }
}

fn executable(root: &Path) -> Option<PathBuf> {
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
