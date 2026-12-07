#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tauri::{Manager, RunEvent, Url};

const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 2424;

struct BackendChild(Mutex<Option<Child>>);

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

fn is_backend_healthy(host: &str, port: u16) -> bool {
    let addr: SocketAddr = match format!("{host}:{port}").parse() {
        Ok(value) => value,
        Err(_) => return false,
    };
    let mut stream = match TcpStream::connect_timeout(&addr, Duration::from_millis(350)) {
        Ok(conn) => conn,
        Err(_) => return false,
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
    let request = format!(
        "GET /api/app/health HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n"
    );
    if stream.write_all(request.as_bytes()).is_err() {
        return false;
    }
    let mut response = String::new();
    if stream.read_to_string(&mut response).is_err() {
        return false;
    }
    response.starts_with("HTTP/1.1 200") || response.starts_with("HTTP/1.0 200")
}

fn locate_repo_root() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("LO2CIN4BT_REPO_ROOT") {
        let candidate = PathBuf::from(explicit);
        if candidate.join("main.py").is_file() {
            return Some(candidate);
        }
    }
    let mut probe_dirs = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(parent) = exe.parent() {
            probe_dirs.push(parent.to_path_buf());
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        probe_dirs.push(cwd);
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
    let skip_splash = std::env::var("LO2CIN4BT_SKIP_SPLASH").ok().as_deref() == Some("1");

    let app = tauri::Builder::default()
        .manage(BackendChild(Mutex::new(None)))
        .setup(move |app| {
            let handle = app.handle().clone();
            let host_bg = host.clone();
            std::thread::spawn(move || {
                let started = Instant::now();
                let mut already_running = is_backend_healthy(&host_bg, port);
                if !already_running {
                    if let Some(child) = spawn_local_backend(&host_bg, port) {
                        if let Some(state) = handle.try_state::<BackendChild>() {
                            if let Ok(mut guard) = state.0.lock() {
                                *guard = Some(child);
                            }
                        }
                    }
                    let deadline = Instant::now() + Duration::from_secs(45);
                    while Instant::now() < deadline {
                        if is_backend_healthy(&host_bg, port) {
                            already_running = true;
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(200));
                    }
                }

                // Keep the black-gold launch animation visible briefly so transition feels intentional.
                let min_splash = if skip_splash {
                    Duration::from_millis(0)
                } else {
                    Duration::from_millis(1350)
                };
                if let Some(remaining) = min_splash.checked_sub(started.elapsed()) {
                    std::thread::sleep(remaining);
                }

                if already_running {
                    if let Some(main_window) = handle.get_webview_window("main") {
                        if let Ok(url) = Url::parse(&format!("http://{host_bg}:{port}/")) {
                            let _ = main_window.navigate(url);
                        }
                        let _ = main_window.show();
                        let _ = main_window.set_focus();
                    }
                    if let Some(splash_window) = handle.get_webview_window("splash") {
                        let _ = splash_window.close();
                    }
                }
            });
            Ok(())
        })
        .build(tauri::generate_context!())
        .expect("failed to build lo2cin4bt desktop shell");

    app.run(|app_handle, event| {
        if matches!(event, RunEvent::ExitRequested { .. } | RunEvent::Exit) {
            if let Some(state) = app_handle.try_state::<BackendChild>() {
                state.shutdown();
            }
        }
    });
}
