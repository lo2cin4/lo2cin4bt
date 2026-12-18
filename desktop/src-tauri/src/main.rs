mod artifact_coordination;
mod authoring;
mod benchmark_catalog;
mod catalog;
#[path = "../../../rust/strategy_sources.rs"]
mod strategy_sources;
mod copilot;
mod gateway;
mod http_server;
mod read_side;
mod research;
mod scheduler;
mod screenshots;
mod strategy_compiler;
mod updater;

use std::fs;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tauri::webview::PageLoadEvent;
use tauri::{LogicalPosition, LogicalSize, Manager, RunEvent, Url, WebviewWindow};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

const DEFAULT_PORT: u16 = 2424;
const WINDOW_STATE_VERSION: u8 = 2;
const MIN_MAIN_WIDTH: f64 = 1080.0;
const MIN_MAIN_HEIGHT: f64 = 700.0;
const MAX_DEFAULT_WIDTH: f64 = 1920.0;
const MAX_DEFAULT_HEIGHT: f64 = 1140.0;
const STARTUP_TIMEOUT: Duration = Duration::from_millis(2500);
const MIN_SPLASH_VISIBLE: Duration = Duration::from_millis(700);
const SPLASH_FADE: Duration = Duration::from_millis(160);

#[derive(Default)]
struct SplashSync {
    painted: OnceLock<Option<Instant>>,
    splash_ready: Notify,
    main_ready: Notify,
}

impl SplashSync {
    fn show_once(&self, show: impl FnOnce() -> tauri::Result<()>) {
        self.painted.get_or_init(|| {
            show().ok()?;
            Some(Instant::now())
        });
        self.splash_ready.notify_one();
    }

    async fn wait_for_startup(&self, limit: Duration) -> Option<Instant> {
        // Both webviews load concurrently. A notification before setup is retained.
        let _ = timeout(limit, async {
            self.splash_ready.notified().await;
            self.main_ready.notified().await;
        })
        .await;
        // Claim an unpainted splash on timeout so a late callback cannot reopen it.
        *self.painted.get_or_init(|| None)
    }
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

#[tauri::command]
fn splash_painted(window: WebviewWindow, state: tauri::State<'_, SplashSync>) {
    if window.label() == "splash" {
        state.show_once(|| window.show());
    }
}

fn workbench_window(window: &WebviewWindow) -> Result<&WebviewWindow, String> {
    if window.label() == "main" {
        Ok(window)
    } else {
        Err("Window controls are available in the workbench.".into())
    }
}

#[tauri::command]
async fn window_minimize(window: WebviewWindow) -> Result<(), String> {
    workbench_window(&window)?
        .minimize()
        .map_err(|error| error.to_string())
}

#[tauri::command]
async fn window_toggle_maximize(window: WebviewWindow) -> Result<bool, String> {
    let window = workbench_window(&window)?;
    let maximized = window.is_maximized().map_err(|error| error.to_string())?;
    if maximized {
        window.unmaximize()
    } else {
        window.maximize()
    }
    .map_err(|error| error.to_string())?;
    Ok(!maximized)
}

#[tauri::command]
async fn window_close(window: WebviewWindow) -> Result<(), String> {
    let window = workbench_window(&window)?;
    save_window_state(window.app_handle(), window);
    window.close().map_err(|error| error.to_string())
}

#[tauri::command]
async fn window_is_maximized(window: WebviewWindow) -> Result<bool, String> {
    workbench_window(&window)?
        .is_maximized()
        .map_err(|error| error.to_string())
}

#[tauri::command]
async fn window_start_dragging(window: WebviewWindow) -> Result<(), String> {
    workbench_window(&window)?
        .start_dragging()
        .map_err(|error| error.to_string())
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

fn locate_repo_root() -> Option<PathBuf> {
    fn is_workspace(path: &Path) -> bool {
        path.join("plotter/web/dist/index.html").is_file()
            || path.join("backtester/contracts/strategy/examples").is_dir()
    }

    if let Ok(explicit) = std::env::var("LO2CIN4BT_REPO_ROOT") {
        let candidate = PathBuf::from(explicit);
        if is_workspace(&candidate) {
            return Some(candidate);
        }
    }
    let exe_dir = std::env::current_exe().ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    if let Some(portable) = exe_dir.as_ref()
        .filter(|dir| dir.join("plotter/web/dist/index.html").is_file())
    {
        return Some(portable.clone());
    }
    for start in std::env::current_dir().ok().into_iter().chain(exe_dir) {
        let mut cursor: Option<&Path> = Some(start.as_path());
        for _ in 0..8 {
            if let Some(dir) = cursor {
                if is_workspace(dir) {
                    return Some(dir.to_path_buf());
                }
                cursor = dir.parent();
            }
        }
    }
    None
}

struct Settings {
    gateway: SocketAddr,
}

impl Settings {
    fn load() -> io::Result<Self> {
        let host = std::env::var("LO2CIN4BT_HOST").unwrap_or_else(|_| "127.0.0.1".into());
        let host: IpAddr = match host.trim().to_ascii_lowercase().as_str() {
            "127.0.0.1" | "localhost" => Ipv4Addr::LOCALHOST.into(),
            "[::1]" | "::1" => Ipv6Addr::LOCALHOST.into(),
            _ => {
                return Err(io::Error::other(
                    "LO2CIN4BT_HOST must be a loopback address",
                ))
            }
        };
        let port = read_port("LO2CIN4BT_PORT")?.unwrap_or(DEFAULT_PORT);
        Ok(Self {
            gateway: SocketAddr::new(host, port),
        })
    }
}

fn read_port(name: &str) -> io::Result<Option<u16>> {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<u16>()
            .ok()
            .filter(|port| *port != 0)
            .map(Some)
            .ok_or_else(|| io::Error::other(format!("{name} must be between 1 and 65535"))),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(io::Error::other(error)),
    }
}

async fn start_gateway(settings: &Settings, attach: bool) -> io::Result<()> {
    use tokio::{net::TcpListener, time::timeout};

    let listener = match TcpListener::bind(settings.gateway).await {
        Ok(listener) => listener,
        Err(error) if attach && error.kind() == io::ErrorKind::AddrInUse => {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                if matches!(
                    timeout(
                        Duration::from_millis(200),
                        gateway::probe_health(settings.gateway)
                    )
                    .await,
                    Ok(Ok(true))
                ) {
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    return Err(io::Error::other(format!(
                        "{} is occupied by an unhealthy service",
                        settings.gateway
                    )));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Err(error) => return Err(error),
    };
    let gateway = workspace_gateway()?;
    updater::startup(gateway.product_root());
    let scheduler = gateway.scheduler();
    let root = gateway.root().to_owned();
    tokio::spawn(gateway.serve(listener));
    scheduler.prewarm_compiler(&root);
    Ok(())
}

fn workspace_gateway() -> io::Result<gateway::Gateway> {
    let product = locate_repo_root().ok_or_else(|| {
        io::Error::other("Unable to find the repository. Set LO2CIN4BT_REPO_ROOT.")
    })?;
    let root = std::env::var_os("LO2CIN4BT_WORKSPACE_ROOT")
        .filter(|path| !path.is_empty())
        .map_or_else(|| product.clone(), PathBuf::from);
    for relative in [
        "workspace/runs",
        "workspace/wfa",
        "records",
        "outputs/app/run_registry",
        "outputs/app/result_packages",
        "outputs/app/run_snapshots",
        "logs",
    ] {
        fs::create_dir_all(root.join(relative))?;
    }
    let root = catalog::display_path(&root)?;
    Ok(gateway::Gateway::new(root, product))
}

fn main() {
    if let Err(error) = run() {
        eprintln!("lo2cin4bt: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(windows)]
    updater::wait_for_parent();
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!("{}", research::HELP);
        return Ok(());
    }
    if args.first().is_some_and(|a| a == "--research") {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
        return rt.block_on(research::run(&args[1..]));
    }
    let headless = std::env::args_os().any(|argument| argument == "--headless")
        || std::env::var("LO2CIN4BT_HEADLESS").as_deref() == Ok("1");
    #[cfg(windows)]
    configure_console(headless);
    let settings = Settings::load()?;
    let url = format!("http://{}", settings.gateway);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(start_gateway(&settings, !headless))?;

    if headless {
        // A detached headless launch may not have a writable stdout.
        use std::io::Write as _;
        let _ = writeln!(io::stdout().lock(), "gateway={url}");
        runtime.block_on(wait_for_shutdown())?;
        return Ok(());
    }

    run_gui(Url::parse(&url)?)?;
    Ok(())
}

#[cfg(windows)]
fn configure_console(headless: bool) {
    use windows_sys::Win32::System::Console::{
        FreeConsole, GetConsoleProcessList, SetConsoleCtrlHandler,
    };

    if headless {
        // A Windows parent can pass down its ignore-Ctrl-C setting.
        unsafe { SetConsoleCtrlHandler(None, 0) };
        return;
    }
    let mut processes = [0; 2];
    // The console subsystem lets headless callers use their existing terminal.
    // Close the private console allocated by Explorer for a GUI-only launch.
    if unsafe { GetConsoleProcessList(processes.as_mut_ptr(), processes.len() as u32) } == 1 {
        unsafe { FreeConsole() };
    }
}

async fn wait_for_shutdown() -> io::Result<()> {
    #[cfg(windows)]
    {
        let mut interrupt = tokio::signal::windows::ctrl_c()?;
        let mut console_break = tokio::signal::windows::ctrl_break()?;
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = console_break.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(windows))]
    tokio::signal::ctrl_c().await
}

fn run_gui(url: Url) -> tauri::Result<()> {
    let app = tauri::Builder::default()
        .manage(SplashSync::default())
        .on_page_load(|webview, page| {
            // Ignore the initial about:blank document.
            if webview.label() == "main"
                && page.url().scheme() == "http"
                && matches!(page.event(), PageLoadEvent::Finished)
            {
                webview.state::<SplashSync>().main_ready.notify_one();
            }
        })
        .invoke_handler(tauri::generate_handler![
            splash_painted,
            window_minimize,
            window_toggle_maximize,
            window_close,
            window_is_maximized,
            window_start_dragging
        ])
        .setup(move |app| {
            let _ = updater::GUI.set(app.handle().clone());
            for label in ["splash", "main"] {
                if let Some(window) = app.get_webview_window(label) {
                    let _ = window.set_background_color(Some(tauri::window::Color(9, 10, 13, 255)));
                }
            }
            let handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                // Preload the workbench while the splash curve draws.
                if let Some(main_window) = handle.get_webview_window("main") {
                    apply_optimal_window_geometry(&handle, &main_window);
                    let _ = main_window.navigate(url);
                }

                let sync = handle.state::<SplashSync>();
                if let Some(painted) = sync.wait_for_startup(STARTUP_TIMEOUT).await {
                    if let Some(remaining) = MIN_SPLASH_VISIBLE.checked_sub(painted.elapsed()) {
                        sleep(remaining).await;
                    }
                    if let Some(splash_window) = handle.get_webview_window("splash") {
                        let _ = splash_window.eval("window.__lo2cin4btFadeOut?.()");
                        sleep(SPLASH_FADE).await;
                    }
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
        .build(tauri::generate_context!())?;

    app.run(|app_handle, event| {
        if matches!(event, RunEvent::ExitRequested { .. } | RunEvent::Exit) {
            if let Some(main_window) = app_handle.get_webview_window("main") {
                save_window_state(app_handle, &main_window);
            }
        }
    });
    Ok(())
}

#[cfg(test)]
mod startup_tests {
    use super::*;

    #[tokio::test]
    async fn early_paint_is_recorded_only_once_after_show() {
        let sync = SplashSync::default();
        let mut shown = Instant::now();
        sync.show_once(|| {
            shown = Instant::now();
            Ok(())
        });
        sync.show_once(|| panic!("duplicate paint reopened splash"));
        sync.main_ready.notify_one();
        let painted = sync.wait_for_startup(STARTUP_TIMEOUT).await.unwrap();
        assert!(painted >= shown);
    }

    #[tokio::test]
    async fn missing_paint_skips_fade_and_blocks_late_show() {
        let sync = SplashSync::default();
        sync.main_ready.notify_one();
        assert_eq!(sync.wait_for_startup(Duration::ZERO).await, None);
        sync.show_once(|| panic!("late paint reopened splash"));
    }

    #[tokio::test]
    async fn missing_main_load_does_not_block_a_painted_splash() {
        let sync = SplashSync::default();
        sync.show_once(|| Ok(()));
        assert!(sync.wait_for_startup(Duration::ZERO).await.is_some());
    }
}
