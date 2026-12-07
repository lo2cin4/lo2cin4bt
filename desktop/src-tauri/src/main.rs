#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tauri::{LogicalPosition, LogicalSize, Manager, RunEvent, Url, WebviewWindow};

const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 2424;
const WINDOW_STATE_VERSION: u8 = 2;
const MIN_MAIN_WIDTH: f64 = 1080.0;
const MIN_MAIN_HEIGHT: f64 = 700.0;
const MAX_DEFAULT_WIDTH: f64 = 1920.0;
const MAX_DEFAULT_HEIGHT: f64 = 1140.0;
const MIN_SPLASH_VISIBLE_MS: u64 = 900;

struct BackendChild(Mutex<Option<Child>>);

struct SplashSync {
    painted: AtomicBool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SavedWindowState {
    #[serde(default)]
    version: u8,
    width: f64,
    height: f64,
    x: f64,
    y: f64,
    maximized: bool,
}

impl BackendChild {
    fn shutdown(&self) {
        if let Ok(mut guard) = self.0.lock() {
            if let Some(mut child) = guard.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

#[tauri::command]
fn splash_painted(state: tauri::State<'_, SplashSync>) {
    state.painted.store(true, Ordering::SeqCst);
}

fn window_state_path(app: &tauri::AppHandle) -> Option<PathBuf> {
    let dir = app.path().app_config_dir().ok()?;
    Some(dir.join("window-state.json"))
}

fn load_window_state(app: &tauri::AppHandle) -> Option<SavedWindowState> {
    let path = window_state_path(app)?;
    let raw = fs::read_to_string(path).ok()?;
    let parsed: SavedWindowState = serde_json::from_str(&raw).ok()?;
    if parsed.version == WINDOW_STATE_VERSION
        && parsed.width >= MIN_MAIN_WIDTH
        && parsed.height >= MIN_MAIN_HEIGHT
        && parsed.width <= 7680.0
        && parsed.height <= 4320.0
    {
        Some(parsed)
    } else {
        None
    }
}

fn save_window_state(app: &tauri::AppHandle, window: &WebviewWindow) {
    let Some(path) = window_state_path(app) else {
        return;
    };
    let scale = window.scale_factor().unwrap_or(1.0).max(0.5);
    let maximized = window.is_maximized().unwrap_or(false);
    let Ok(size) = window.inner_size() else {
        return;
    };
    let Ok(pos) = window.outer_position() else {
        return;
    };
    let logical_w = (size.width as f64 / scale).round();
    let logical_h = (size.height as f64 / scale).round();
    if logical_w < MIN_MAIN_WIDTH || logical_h < MIN_MAIN_HEIGHT {
        return;
    }
    let state = SavedWindowState {
        version: WINDOW_STATE_VERSION,
        width: logical_w,
        height: logical_h,
        x: (pos.x as f64 / scale).round(),
        y: (pos.y as f64 / scale).round(),
        maximized,
    };
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(bytes) = serde_json::to_vec_pretty(&state) {
        let _ = fs::write(path, bytes);
    }
}

fn apply_optimal_window_geometry(app: &tauri::AppHandle, window: &WebviewWindow) {
    if let Some(saved) = load_window_state(app) {
        let _ = window.set_size(LogicalSize::new(saved.width, saved.height));
        let _ = window.set_position(LogicalPosition::new(saved.x, saved.y));
        if saved.maximized {
            let _ = window.maximize();
        }
        return;
    }

    // First launch: maximize on standard laptop/1080p work areas, or open generously
    // (92% x 92%, clamped up to 1920x1140) on 2K/4K/ultrawide displays.
    if let Ok(Some(monitor)) = window.current_monitor() {
        let scale = monitor.scale_factor().max(0.5);
        let work = monitor.work_area();
        let work_w = work.size.width as f64 / scale;
        let work_h = work.size.height as f64 / scale;

        if work_w <= 1680.0 || work_h <= 960.0 {
            let _ = window.maximize();
            return;
        }

        let target_w = (work_w * 0.92).clamp(1360.0, MAX_DEFAULT_WIDTH).round();
        let target_h = (work_h * 0.92).clamp(840.0, MAX_DEFAULT_HEIGHT).round();
        let _ = window.set_size(LogicalSize::new(target_w, target_h));
        let _ = window.center();
    }
}

fn is_backend_healthy(host: &str, port: u16) -> bool {
    let addr: SocketAddr = match format!("{host}:{port}").parse() {
        Ok(value) => value,
        Err(_) => return false,
    };
    let mut stream = match TcpStream::connect_timeout(&addr, Duration::from_millis(350)) {
        Ok(conn) => conn,
        Err(_) => return false,
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(800)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
    let request = format!(
        "GET /api/app/health HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n"
    );
    if stream.write_all(request.as_bytes()).is_err() {
        return false;
    }
    // Read only the initial status-line chunk instead of waiting for TCP EOF,
    // which avoids false timeouts on keep-alive HTTP servers.
    let mut buf = [0u8; 512];
    let n = match stream.read(&mut buf) {
        Ok(bytes) if bytes > 0 => bytes,
        _ => return false,
    };
    let head = String::from_utf8_lossy(&buf[..n]);
    head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200")
}

fn locate_repo_root() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("LO2CIN4BT_REPO_ROOT") {
        let candidate = PathBuf::from(explicit);
        if candidate.join("main.py").is_file() {
            return Some(candidate);
        }
    }
    let mut probe_dirs = Vec::new();
    if let Ok(cwd) = std::env::current_dir() {
        probe_dirs.push(cwd);
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(parent) = exe.parent() {
            probe_dirs.push(parent.to_path_buf());
        }
    }
    for start in probe_dirs {
        let mut cursor: Option<&Path> = Some(start.as_path());
        for _ in 0..8 {
            if let Some(dir) = cursor {
                if dir.join("main.py").is_file() {
                    return Some(dir.to_path_buf());
                }
                cursor = dir.parent();
            }
        }
    }
    None
}

fn resolve_python_executable(repo_root: &Path) -> PathBuf {
    #[cfg(windows)]
    let venv_python = repo_root.join(".venv").join("Scripts").join("python.exe");
    #[cfg(not(windows))]
    let venv_python = repo_root.join(".venv").join("bin").join("python");

    if venv_python.is_file() {
        return venv_python;
    }
    #[cfg(windows)]
    {
        PathBuf::from("python")
    }
    #[cfg(not(windows))]
    {
        PathBuf::from("python3")
    }
}

fn spawn_local_backend(host: &str, port: u16) -> Option<Child> {
    let repo_root = locate_repo_root()?;
    let python = resolve_python_executable(&repo_root);
    let mut cmd = Command::new(python);
    cmd.current_dir(&repo_root)
        .arg("main.py")
        .arg("--host")
        .arg(host)
        .arg("--port")
        .arg(port.to_string())
        .arg("--no-browser")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    if std::env::var_os("CARGO_TARGET_DIR").is_none() {
        if let Some(parent) = repo_root.parent() {
            let shared_target = parent.join(".cache").join("rust-target");
            if shared_target.is_dir() {
                cmd.env("CARGO_TARGET_DIR", shared_target);
            }
        }
    }

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    cmd.spawn().ok()
}

fn main() {
    let host = std::env::var("LO2CIN4BT_HOST").unwrap_or_else(|_| DEFAULT_HOST.to_string());
    let port: u16 = std::env::var("LO2CIN4BT_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_PORT);

    let app = tauri::Builder::default()
        .manage(BackendChild(Mutex::new(None)))
        .manage(SplashSync {
            painted: AtomicBool::new(false),
        })
        .invoke_handler(tauri::generate_handler![splash_painted])
        .setup(move |app| {
            let handle = app.handle().clone();
            let host_bg = host.clone();
            std::thread::spawn(move || {
                let splash_started = Instant::now();

                // Probe or launch the local backend immediately in parallel with the splash animation.
                let mut backend_ready = is_backend_healthy(&host_bg, port);
                if !backend_ready {
                    if let Some(child) = spawn_local_backend(&host_bg, port) {
                        if let Some(state) = handle.try_state::<BackendChild>() {
                            if let Ok(mut guard) = state.0.lock() {
                                *guard = Some(child);
                            }
                        }
                    }
                    let deadline = Instant::now() + Duration::from_secs(30);
                    while Instant::now() < deadline {
                        if is_backend_healthy(&host_bg, port) {
                            backend_ready = true;
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(120));
                    }
                }

                if !backend_ready {
                    if let Some(splash_window) = handle.get_webview_window("splash") {
                        let _ = splash_window.eval(
                            "window.__lo2cin4btSetStatus?.('Unable to reach local engine (:2424). Please check .venv and main.py.', true)",
                        );
                    }
                    return;
                }

                // Pre-load the workbench inside the hidden main window while the curve completes.
                if let Some(main_window) = handle.get_webview_window("main") {
                    apply_optimal_window_geometry(&handle, &main_window);
                    if let Ok(url) = Url::parse(&format!("http://{host_bg}:{port}/")) {
                        let _ = main_window.navigate(url);
                    }
                }

                // Ensure the user sees the crisp ~0.9s curve draw animation, then enter immediately
                // without any extra artificial pause when the backend took longer than 0.9s.
                if let Some(sync) = handle.try_state::<SplashSync>() {
                    let paint_wait = Instant::now() + Duration::from_millis(600);
                    while !sync.painted.load(Ordering::SeqCst) && Instant::now() < paint_wait {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                }
                let min_duration = Duration::from_millis(MIN_SPLASH_VISIBLE_MS);
                if let Some(remaining) = min_duration.checked_sub(splash_started.elapsed()) {
                    std::thread::sleep(remaining);
                }

                if let Some(splash_window) = handle.get_webview_window("splash") {
                    let _ = splash_window.eval("window.__lo2cin4btFadeOut?.()");
                    std::thread::sleep(Duration::from_millis(160));
                }
                if let Some(main_window) = handle.get_webview_window("main") {
                    let _ = main_window.show();
                    let _ = main_window.set_focus();
                }
                if let Some(splash_window) = handle.get_webview_window("splash") {
                    let _ = splash_window.close();
                }
            });
            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("failed to build lo2cin4bt desktop shell");

    app.run(|app_handle, event| {
        if matches!(event, RunEvent::ExitRequested { .. } | RunEvent::Exit) {
            if let Some(main_window) = app_handle.get_webview_window("main") {
                save_window_state(app_handle, &main_window);
            }
            if let Some(state) = app_handle.try_state::<BackendChild>() {
                state.shutdown();
            }
        }
    });
}
