use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::time::{sleep, timeout, Instant};
use tokio::{
    net::TcpStream,
    sync::{oneshot, watch},
};

const POLL_INTERVAL: Duration = Duration::from_millis(50);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(25);
const RETRY_DELAYS_MS: [u64; 3] = [500, 1000, 2000];
const STDERR_LIMIT: usize = 16 * 1024;

#[derive(Clone)]
pub(crate) struct WorkerSupervisor(Arc<WorkerConfig>);

struct WorkerConfig {
    root: PathBuf,
    address: SocketAddr,
    public_url: String,
    started: OnceLock<()>,
    state: watch::Sender<WorkerState>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkerState {
    Waiting,
    Ready,
    Failed,
}

#[derive(Clone, Copy)]
pub(crate) enum WorkerError {
    Missing,
    Unavailable,
}

impl WorkerError {
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Missing => "Optional Python worker is not installed in this workspace.",
            Self::Unavailable => "Python worker is unavailable.",
        }
    }
}

impl WorkerSupervisor {
    pub(crate) fn new(root: PathBuf, address: SocketAddr, public_url: String) -> Self {
        Self(Arc::new(WorkerConfig {
            root,
            address,
            public_url,
            started: OnceLock::new(),
            state: watch::channel(WorkerState::Waiting).0,
        }))
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.0.address
    }

    pub(crate) fn product_root(&self) -> &Path {
        &self.0.root
    }

    pub(crate) fn is_ready(&self) -> bool {
        *self.0.state.borrow() == WorkerState::Ready
    }

    pub(crate) async fn ensure_started(
        &self,
        scheduler: &crate::scheduler::Scheduler,
    ) -> Result<(), WorkerError> {
        if self.0.started.get().is_none() {
            let python = python_executable(&self.0.root);
            if !python.is_file() {
                return Err(WorkerError::Missing);
            }
            self.0.started.get_or_init(|| {
                // The supervisor outlives the first request, even if it is canceled.
                tokio::spawn(supervise(self.0.clone(), python, scheduler.clone()));
            });
        }
        let mut state = self.0.state.subscribe();
        let readiness = timeout(
            REQUEST_TIMEOUT,
            state.wait_for(|state| *state != WorkerState::Waiting),
        )
        .await;
        match readiness {
            Ok(Ok(state)) if *state == WorkerState::Ready => Ok(()),
            _ => Err(WorkerError::Unavailable),
        }
    }
}

fn python_executable(root: &Path) -> PathBuf {
    #[cfg(windows)]
    return root.join(".venv/Scripts/python.exe");
    #[cfg(not(windows))]
    return root.join(".venv/bin/python");
}

async fn supervise(
    config: Arc<WorkerConfig>,
    python: PathBuf,
    scheduler: crate::scheduler::Scheduler,
) {
    let WorkerConfig {
        root,
        address,
        state,
        ..
    } = config.as_ref();
    let mut diagnostics = String::new();
    for attempt in 0..=RETRY_DELAYS_MS.len() {
        // Refuse an occupied worker port so requests cannot be sent to an
        // unrelated local process, including after a worker exits.
        if let Err(error) = std::net::TcpListener::bind(address) {
            record_failure(root, &mut diagnostics, attempt, &error, "");
            break;
        }
        let stderr = Arc::new(Mutex::new(VecDeque::with_capacity(STDERR_LIMIT)));
        let error = supervise_worker(config.as_ref(), &python, &scheduler, &stderr)
            .await
            .unwrap_err();
        scheduler.set_worker_services(serde_json::json!({}));
        let tail = String::from_utf8_lossy(stderr.lock().unwrap().make_contiguous()).into_owned();
        record_failure(root, &mut diagnostics, attempt, &error, &tail);
        if let Some(delay) = RETRY_DELAYS_MS.get(attempt) {
            sleep(Duration::from_millis(*delay)).await;
        }
    }
    state.send_replace(WorkerState::Failed);
}

fn record_failure(root: &Path, log: &mut String, attempt: usize, error: &io::Error, tail: &str) {
    use std::{fmt::Write as _, io::Write as _};
    let _ = writeln!(
        log,
        "Python worker attempt {}: {error}\n{tail}",
        attempt + 1
    );
    let path = root.join("outputs/app/desktop_worker.log");
    let result =
        std::fs::create_dir_all(path.parent().unwrap()).and_then(|()| std::fs::write(path, log));
    // Explorer launches can leave the gateway without a usable stderr.
    let mut stderr = io::stderr().lock();
    let _ = writeln!(stderr, "Python worker: {error}");
    if let Err(error) = result {
        let _ = writeln!(stderr, "Python worker diagnostic log: {error}");
    }
}

async fn supervise_worker(
    config: &WorkerConfig,
    python: &Path,
    scheduler: &crate::scheduler::Scheduler,
    tail: &Arc<Mutex<VecDeque<u8>>>,
) -> io::Result<()> {
    let mut worker = Worker::spawn(config, python, scheduler)?;
    let stderr = worker.child.stderr.take().expect("piped worker stderr");
    let tail = Arc::clone(tail);
    let (drained, stderr_done) = oneshot::channel();
    std::thread::Builder::new()
        .name("worker-stderr".into())
        .spawn(move || {
            let mut stderr = stderr;
            let mut buffer = [0; 4096];
            while let Ok(count @ 1..) = stderr.read(&mut buffer) {
                let mut tail = tail.lock().unwrap();
                let excess = (tail.len() + count).saturating_sub(STDERR_LIMIT);
                tail.drain(..excess);
                tail.extend(&buffer[..count]);
            }
            let _ = drained.send(());
        })?;
    let stdout = worker.child.stdout.take().expect("piped worker stdout");
    let (report, mut services) = watch::channel(None);
    std::thread::Builder::new()
        .name("worker-status".into())
        .spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(payload) = line.strip_prefix("LO2CIN4BT_WORKER_SERVICES=") {
                    if let Ok(services) = serde_json::from_str(payload) {
                        report.send_replace(Some(services));
                    }
                }
            }
        })?;
    let result = wait_for_worker(&mut worker.child, config, scheduler, &mut services).await;
    config.state.send_replace(WorkerState::Waiting);
    drop(worker);
    // Collect the final bytes without waiting indefinitely for pipe EOF if
    // a descendant still holds a writer.
    let _ = timeout(Duration::from_millis(100), stderr_done).await;
    result
}

async fn wait_for_worker(
    child: &mut Child,
    config: &WorkerConfig,
    scheduler: &crate::scheduler::Scheduler,
    services: &mut watch::Receiver<Option<serde_json::Value>>,
) -> io::Result<()> {
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    let mut healthy = false;
    loop {
        if let Some(status) = child.try_wait()? {
            return Err(io::Error::other(format!("exited with {status}")));
        }
        {
            let report = services.borrow_and_update();
            if report.has_changed() {
                if let Some(report) = report.clone() {
                    scheduler.set_worker_services(report);
                }
            }
        }
        if !healthy {
            // Uvicorn opens its listener after ASGI startup completes. Check
            // the socket so a busy Python thread pool cannot hide readiness.
            healthy = matches!(
                timeout(POLL_INTERVAL, TcpStream::connect(config.address)).await,
                Ok(Ok(_))
            );
            if healthy {
                config.state.send_replace(WorkerState::Ready);
            } else if Instant::now() >= deadline {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "startup timed out"));
            }
        }
        sleep(POLL_INTERVAL).await;
    }
}

struct Worker {
    child: Child,
    #[cfg(windows)]
    job: Option<std::os::windows::io::OwnedHandle>,
}

impl Worker {
    fn spawn(
        config: &WorkerConfig,
        python: &Path,
        scheduler: &crate::scheduler::Scheduler,
    ) -> io::Result<Self> {
        let WorkerConfig {
            root,
            address,
            public_url,
            ..
        } = config;
        let mut command = Command::new(python);
        command
            .current_dir(root)
            .arg("main.py")
            .args([
                "--host",
                "127.0.0.1",
                "--port",
                &address.port().to_string(),
                "--no-browser",
            ])
            .env("LO2CIN4BT_PUBLIC_BASE_URL", public_url)
            .env("LO2CIN4BT_DESKTOP_WORKER", "1")
            .env("LO2CIN4BT_DESKTOP_SESSION", scheduler.session())
            .env("LO2CIN4BT_DESKTOP_STARTED_AT", scheduler.started_at())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(parent) = root.parent() {
            let target = parent.join(".cache/rust-target");
            if target.is_dir() {
                command.env("CARGO_TARGET_DIR", target);
            }
        }
        #[cfg(windows)]
        let job = {
            use std::os::windows::process::CommandExt;
            use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;
            command.creation_flags(CREATE_NO_WINDOW);
            create_worker_job()?
        };
        let mut worker = Self {
            child: command.spawn()?,
            #[cfg(windows)]
            job: None,
        };
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::System::JobObjects::AssignProcessToJobObject;
            // Both handles are owned and remain live for this call.
            if unsafe {
                AssignProcessToJobObject(job.as_raw_handle(), worker.child.as_raw_handle())
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            worker.job = Some(job);
        }
        Ok(worker)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Closing the job also reaps the Windows venv launcher descendants.
        #[cfg(windows)]
        drop(self.job.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(windows)]
fn create_worker_job() -> io::Result<std::os::windows::io::OwnedHandle> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use std::{mem, ptr};
    use windows_sys::Win32::System::JobObjects::{
        CreateJobObjectW, JobObjectExtendedLimitInformation, SetInformationJobObject,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };

    // Null arguments create an unnamed job with a non-inheritable handle.
    let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
    if job.is_null() {
        return Err(io::Error::last_os_error());
    }
    // The newly returned handle is transferred into the RAII owner.
    let job = unsafe { OwnedHandle::from_raw_handle(job) };
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // The pointer and size describe a live structure of the expected class.
    if unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            ptr::from_ref(&limits).cast(),
            mem::size_of_val(&limits) as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(job)
}
