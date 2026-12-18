//! Portable updates. Only the configured release endpoint supplies URLs.
//! Never use the workspace root as an installation destination.
mod archive;
mod install;
mod release;
#[cfg(test)]
mod tests;

use crate::gateway::{error, json_response, Gateway, GatewayBody, GatewayResponse};
use http_body_util::{BodyExt, Limited};
use hyper::StatusCode;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    env, fs, io,
    path::Path,
    sync::{LazyLock, OnceLock},
    time::Duration,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");
static APP: LazyLock<String> = LazyLock::new(|| format!("lo2cin4bt{}", env::consts::EXE_SUFFIX));
static ENGINE: LazyLock<String> =
    LazyLock::new(|| format!("engine_service_cli{}", env::consts::EXE_SUFFIX));
static OLD: LazyLock<String> = LazyLock::new(|| format!("{}.old", *APP));
#[cfg(target_os = "macos")]
const LAUNCHER: &str = "Start lo2cin4bt.command";
static EXECUTABLES: LazyLock<Vec<&str>> = LazyLock::new(|| {
    vec![
        APP.as_str(),
        ENGINE.as_str(),
        #[cfg(target_os = "macos")]
        LAUNCHER,
    ]
});
static REQUIRED: LazyLock<Vec<&str>> = LazyLock::new(|| {
    let mut paths = EXECUTABLES.clone();
    paths.push("plotter/web/dist/index.html");
    paths
});
static FILES: LazyLock<Vec<&str>> = LazyLock::new(|| {
    let mut paths = EXECUTABLES.clone();
    paths.extend(["AGENTS.md", "LICENSE", "README.txt"]);
    paths
});
const DIRECTORIES: &[&str] = &[
    "plotter/web/dist",
    "app/contracts",
    "backtester/contracts",
    "runtime_contracts",
    "docs",
    "skills",
    "agents",
];
pub(crate) static GUI: OnceLock<tauri::AppHandle> = OnceLock::new();

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn portable(root: &Path) -> bool {
    env::current_exe().is_ok_and(|exe| exe == root.join(&*APP))
}

pub(crate) fn startup(root: &Path) {
    if portable(root) {
        let _ = install::cleanup(root);
    }
}

#[cfg(windows)]
pub(crate) fn wait_for_parent() {
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::Threading::{
        OpenProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE,
    };
    if let Some(pid) = env::var("LO2CIN4BT_UPDATE_PARENT")
        .ok()
        .and_then(|p| p.parse::<u32>().ok())
    {
        // The new image must not attach to the outgoing gateway or delete its
        // backup while Windows still has the old executable mapped.
        unsafe {
            let process = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid);
            if !process.is_null() {
                WaitForSingleObject(process, 30_000);
                CloseHandle(process);
            }
        }
    }
}

#[cfg(unix)]
pub(crate) fn wait_for_parent() {
    // The replacement must bind its own gateway after the old GUI shuts down.
    if let Some(pid) = env::var("LO2CIN4BT_UPDATE_PARENT")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
    {
        for _ in 0..300 {
            if std::os::unix::process::parent_id() != pid {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

fn relaunch(root: &Path) -> io::Result<()> {
    std::process::Command::new(root.join(&*APP))
        .current_dir(root)
        .env("LO2CIN4BT_UPDATE_PARENT", std::process::id().to_string())
        .spawn()?;
    // Leave time to flush the HTTP reply, then use normal Tauri shutdown.
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(500));
        if let Some(gui) = GUI.get() {
            gui.exit(0);
        }
    });
    Ok(())
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    #[serde(default)]
    no_restart: bool,
    expected_version: Option<String>,
}

fn verify(checksum: &[u8], version: &str, zip: &[u8]) -> io::Result<()> {
    let text = std::str::from_utf8(checksum).map_err(|_| invalid("Invalid SHA-256 file"))?;
    let mut parts = text.split_ascii_whitespace();
    let hash = parts.next().unwrap_or_default();
    let name = release::archive_name(version, env::consts::OS, env::consts::ARCH)?;
    if parts
        .next()
        .is_some_and(|v| v.trim_start_matches('*') != name)
        || parts.next().is_some()
        || !hash.eq_ignore_ascii_case(&format!("{:x}", Sha256::digest(zip)))
    {
        return Err(invalid("SHA-256 checksum mismatch"));
    }
    Ok(())
}

pub(crate) struct Updater {
    pub(crate) endpoint: Option<String>,
    pub(crate) access: std::sync::Arc<tokio::sync::RwLock<()>>,
}

impl Default for Updater {
    fn default() -> Self {
        Self {
            endpoint: env::var("LO2CIN4BT_UPDATE_API_URL").ok(),
            access: Default::default(),
        }
    }
}

impl Updater {
    pub async fn check(&self) -> GatewayResponse {
        let latest = async { release::Source::new(self.endpoint.clone())?.latest().await }.await;
        match latest {
            Ok(release) => json_response(&release),
            Err(_) => json_response(
                &json!({"status":"offline","current_version":VERSION,"update_available":false}),
            ),
        }
    }

    pub async fn apply(&self, gateway: &Gateway, body: GatewayBody) -> GatewayResponse {
        let Ok(body) = Limited::new(body, 1024).collect().await else {
            return error(StatusCode::BAD_REQUEST, "Invalid update request");
        };
        let bytes = body.to_bytes();
        let options = if bytes.is_empty() {
            Options::default()
        } else {
            let Ok(options) = serde_json::from_slice(&bytes) else {
                return error(StatusCode::BAD_REQUEST, "Invalid update options");
            };
            options
        };
        let Ok(guard) = self.access.clone().try_write_owned() else {
            return error(StatusCode::CONFLICT, "Another operation is in progress");
        };
        if gateway.scheduler().live_status(false)["resource_snapshot"]["active_batch_count"] != 0 {
            return error(StatusCode::CONFLICT, "Finish running jobs before updating");
        }
        let root = gateway.product_root().to_owned();
        if !cfg!(test) && !portable(&root) {
            return error(
                StatusCode::CONFLICT,
                "Update the portable installation only",
            );
        }
        let restart = !options.no_restart && !cfg!(test) && GUI.get().is_some();
        let result: io::Result<_> = async {
            let source = release::Source::new(self.endpoint.clone())?;
            let release = source.latest().await?;
            let version = release.latest_version;
            if !release.update_available || options.expected_version.is_some_and(|v| v != version) {
                return Err(invalid(
                    "Release changed or already installed. Check for updates again.",
                ));
            }
            let (Some(zip_url), Some(sha_url)) = (release.zip_asset_url, release.sha256_asset_url)
            else {
                return Err(invalid("Missing platform archive or SHA-256 file"));
            };
            let stage = install::Stage::create(&root)?;
            let checksum = source.download(&sha_url, 4096, 15).await?;
            fs::write(stage.path.join("update.zip.sha256"), &checksum)?;
            let zip = source.download(&zip_url, 256 * 1024 * 1024, 180).await?;
            tokio::task::spawn_blocking(move || {
                let _guard = guard;
                fs::write(stage.path.join("update.zip"), &zip)?;
                verify(&checksum, &version, &zip)?;
                stage.install(&zip, || if restart { relaunch(&root) } else { Ok(()) })?;
                Ok(version)
            })
            .await
            .map_err(io::Error::other)?
        }
        .await;
        match result {
            Ok(version) => json_response(&json!({"status":"updated", "previous_version":VERSION,
                "new_version":version, "restart_supported":restart})),
            Err(e) => error(StatusCode::BAD_GATEWAY, e.to_string()),
        }
    }
}
