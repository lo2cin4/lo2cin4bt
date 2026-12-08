use std::io::{self, BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio::time::{sleep, timeout};
use tokio::{net::TcpStream, sync::watch};

const POLL_INTERVAL: Duration = Duration::from_millis(100);

pub(crate) async fn supervise(
    root: PathBuf,
    address: SocketAddr,
    public_url: String,
    ready: watch::Sender<bool>,
    scheduler: crate::scheduler::Scheduler,
) {
    let result = supervise_worker(&root, address, &public_url, &ready, scheduler).await;
    let _ = ready.send(false);
    if let Err(error) = result {
        eprintln!("Python worker: {error}");
    }
}

async fn supervise_worker(
    root: &Path,
    address: SocketAddr,
    public_url: &str,
    ready: &watch::Sender<bool>,
    scheduler: crate::scheduler::Scheduler,
) -> io::Result<()> {
    // Refuse an occupied worker port so requests cannot be sent to an
    // unrelated local process.
    drop(std::net::TcpListener::bind(address)?);
    let mut worker = Worker::spawn(root, address, public_url, &scheduler)?;
    let stdout = worker.child.stdout.take().expect("piped worker stdout");
    std::thread::Builder::new().name("worker-status".into()).spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if let Some(payload) = line.strip_prefix("LO2CIN4BT_WORKER_SERVICES=") {
                if let Ok(services) = serde_json::from_str(payload) {
                    scheduler.set_worker_services(services);
                }
            }
        }
    })?;
    let mut healthy = false;
    loop {
        if let Some(status) = worker.child.try_wait()? {
            return Err(io::Error::other(format!("exited with {status}")));
        }
        if !healthy {
            // Uvicorn opens its listener after ASGI startup completes. Check
            // the socket so a busy Python thread pool cannot hide readiness.
            healthy = matches!(
                timeout(POLL_INTERVAL, TcpStream::connect(address)).await,
                Ok(Ok(_))
            );
            if healthy {
                let _ = ready.send(true);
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
        root: &Path, address: SocketAddr, public_url: &str, scheduler: &crate::scheduler::Scheduler,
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
            .stdout(Stdio::piped());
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
