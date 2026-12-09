use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::{sleep, timeout, Instant};
use tokio::{
    net::TcpStream,
    sync::{oneshot, watch},
};

const POLL_INTERVAL: Duration = Duration::from_millis(50);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const RETRY_DELAYS_MS: [u64; 3] = [500, 1000, 2000];
const STDERR_LIMIT: usize = 16 * 1024;

pub(crate) async fn supervise(
    root: PathBuf,
    address: SocketAddr,
    public_url: String,
    ready: watch::Sender<bool>,
    scheduler: crate::scheduler::Scheduler,
) {
    let mut diagnostics = String::new();
    for attempt in 0..=RETRY_DELAYS_MS.len() {
        // Refuse an occupied worker port so requests cannot be sent to an
        // unrelated local process, including after a worker exits.
        if let Err(error) = std::net::TcpListener::bind(address) {
            record_failure(&root, &mut diagnostics, attempt, &error, "");
            break;
        }
        let stderr = Arc::new(Mutex::new(VecDeque::with_capacity(STDERR_LIMIT)));
        let error = supervise_worker(&root, address, &public_url, &ready, &scheduler, &stderr)
            .await
            .unwrap_err();
        ready.send_replace(false);
        scheduler.set_worker_services(serde_json::json!({}));
        let tail = String::from_utf8_lossy(stderr.lock().unwrap().make_contiguous()).into_owned();
        record_failure(&root, &mut diagnostics, attempt, &error, &tail);
        if let Some(delay) = RETRY_DELAYS_MS.get(attempt) {
            sleep(Duration::from_millis(*delay)).await;
        }
    }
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
    root: &Path,
    address: SocketAddr,
    public_url: &str,
    ready: &watch::Sender<bool>,
    scheduler: &crate::scheduler::Scheduler,
    tail: &Arc<Mutex<VecDeque<u8>>>,
) -> io::Result<()> {
    let mut worker = Worker::spawn(root, address, public_url, scheduler)?;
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
    let result = wait_for_worker(
        &mut worker.child,
        root,
        address,
        ready,
        scheduler,
        &mut services,
    )
    .await;
    ready.send_replace(false);
    drop(worker);
    // Collect the final bytes without waiting indefinitely for pipe EOF if
    // a descendant still holds a writer.
    let _ = timeout(Duration::from_millis(100), stderr_done).await;
    result
}

async fn wait_for_worker(
    child: &mut Child,
    root: &Path,
    address: SocketAddr,
    ready: &watch::Sender<bool>,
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
                timeout(POLL_INTERVAL, TcpStream::connect(address)).await,
                Ok(Ok(_))
            );
            if healthy {
                ready.send_replace(true);
                // Let the HTTP worker import and bind before warming the
                // separate authoring process.
                scheduler.prewarm_compiler(root);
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
        root: &Path,
        address: SocketAddr,
        public_url: &str,
        scheduler: &crate::scheduler::Scheduler,
    ) -> io::Result<Self> {
        #[cfg(windows)]
        let python = root.join(".venv/Scripts/python.exe");
        #[cfg(not(windows))]
        let python = root.join(".venv/bin/python");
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
