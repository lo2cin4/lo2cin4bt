#[cfg(windows)]
mod windows;

use std::env;
use std::ffi::{OsStr, OsString};
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tempfile::TempDir;
use tokio::time::{sleep, timeout};

pub(super) fn find() -> Option<PathBuf> {
    resolve(|name| env::var_os(name), cfg!(windows))
}

#[cfg(any(target_os = "macos", test))]
fn macos_browsers(applications: PathBuf) -> impl Iterator<Item = PathBuf> {
    ["Microsoft Edge", "Google Chrome", "Chromium"]
        .into_iter()
        .map(move |name| applications.join(format!("{name}.app/Contents/MacOS/{name}")))
}

fn resolve(get: impl Fn(&str) -> Option<OsString>, windows: bool) -> Option<PathBuf> {
    let override_path = get("LO2CIN4BT_BROWSER_EXE").map(PathBuf::from);
    let installs = [
        ("ProgramFiles(x86)", "Microsoft/Edge/Application/msedge.exe"),
        ("ProgramFiles", "Microsoft/Edge/Application/msedge.exe"),
        ("LOCALAPPDATA", "Microsoft/Edge/Application/msedge.exe"),
        ("ProgramFiles", "Google/Chrome/Application/chrome.exe"),
        ("ProgramFiles(x86)", "Google/Chrome/Application/chrome.exe"),
        ("LOCALAPPDATA", "Google/Chrome/Application/chrome.exe"),
    ];
    let path = get("PATH").unwrap_or_default();
    let names = if windows {
        ["msedge.exe", "chrome.exe", "chromium.exe"]
    } else {
        ["msedge", "chrome", "chromium"]
    };
    let candidates = override_path.into_iter();
    #[cfg(target_os = "macos")]
    let candidates = candidates.chain(
        std::iter::once(PathBuf::from("/Applications"))
            .chain(
                get("HOME")
                    .map(PathBuf::from)
                    .filter(|p| p.is_absolute())
                    .map(|home| home.join("Applications")),
            )
            .filter(|_| !windows)
            .flat_map(macos_browsers),
    );
    candidates
        .chain(installs.into_iter().filter_map(|(variable, name)| {
            get(variable)
                .filter(|_| windows)
                .map(|root| PathBuf::from(root).join(name))
        }))
        .chain(names.into_iter().flat_map(|name| {
            env::split_paths(&path)
                .filter(|p| p.is_absolute())
                .map(move |dir| dir.join(name))
        }))
        .find_map(|path| path.is_file().then(|| path.canonicalize().ok()).flatten())
}

pub(super) struct Browser {
    process: Process,
    profile: Profile,
}

struct Profile(TempDir);

impl Drop for Profile {
    fn drop(&mut self) {
        // The process guard drops first. A Windows descendant or file scanner
        // can still be releasing a profile file when the directory is removed.
        for delay in [20, 40, 80, 160, 320] {
            match std::fs::remove_dir_all(self.0.path()) {
                Ok(()) => return,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return,
                Err(_) => std::thread::sleep(Duration::from_millis(delay)),
            }
        }
        // TempDir makes one final removal attempt when its own guard drops.
    }
}

impl Browser {
    pub(super) fn launch(executable: &Path, sandboxed: bool) -> io::Result<Self> {
        let profile = tempfile::Builder::new()
            .prefix("lo2cin4bt-screenshot-")
            .tempdir()?;
        let mut profile_arg = OsString::from("--user-data-dir=");
        profile_arg.push(profile.path());
        let mut log_arg = OsString::from("--log-file=");
        log_arg.push(profile.path().join("browser.log"));
        let mut args = vec![
            OsStr::new("--headless=new"),
            OsStr::new("--disable-gpu"),
            OsStr::new("--in-process-gpu"),
            OsStr::new("--no-first-run"),
            OsStr::new("--no-default-browser-check"),
            OsStr::new("--disable-background-networking"),
            OsStr::new("--disable-component-update"),
            OsStr::new("--disable-extensions"),
            OsStr::new("--enable-logging"),
            OsStr::new("--no-proxy-server"),
            OsStr::new("--remote-debugging-address=127.0.0.1"),
            OsStr::new("--remote-debugging-port=0"),
            OsStr::new("--window-size=1440,900"),
            &profile_arg,
            &log_arg,
            OsStr::new("about:blank"),
        ];
        if !sandboxed {
            args.insert(0, OsStr::new("--no-sandbox"));
        }
        let process = Process::launch(executable, &args)?;
        Ok(Self {
            process,
            profile: Profile(profile),
        })
    }

    pub(super) fn diagnostic(&self, stage: &str, error: io::Error) -> io::Error {
        let path = self.profile.0.path().join("browser.log");
        let mut log = String::new();
        if let Ok(mut file) = std::fs::File::open(path) {
            use std::io::{Read, Seek, SeekFrom};
            if let Ok(len) = file.seek(SeekFrom::End(0)) {
                let _ = file.seek(SeekFrom::Start(len.saturating_sub(2048)));
                let _ = file.take(2048).read_to_string(&mut log);
            }
        }
        let tail = log.lines().rev().take(3).collect::<Vec<_>>().join(" ");
        if tail.is_empty() {
            io::Error::other(format!("{stage}: {error}"))
        } else {
            io::Error::other(format!("{stage}: {error}. Chromium: {tail}"))
        }
    }

    pub(super) async fn endpoint(&self) -> io::Result<(u16, String)> {
        // Chromium writes its ephemeral loopback port and browser WebSocket
        // path to this file in the private profile once DevTools is listening.
        let address = self.profile.0.path().join("DevToolsActivePort");
        timeout(Duration::from_secs(15), async {
            loop {
                if let Ok(value) = tokio::fs::read_to_string(&address).await {
                    let mut lines = value.lines();
                    let port = lines.next().and_then(|line| line.parse().ok());
                    let path = lines.next().unwrap_or_default();
                    if let Some(port) = port.filter(|port| !matches!(port, 0 | 2424 | 2425)) {
                        if path
                            .strip_prefix("/devtools/browser/")
                            .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
                        {
                            return Ok((port, path.to_owned()));
                        }
                    }
                }
                if self.process.exited()? {
                    return Err(io::Error::other(
                        "The screenshot browser exited before DevTools was ready",
                    ));
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| {
            io::Error::other("The screenshot browser did not open its loopback DevTools endpoint")
        })?
    }
}

#[cfg(windows)]
use windows::Process;

#[cfg(not(windows))]
struct Process(std::sync::Mutex<std::process::Child>);

#[cfg(not(windows))]
impl Process {
    fn launch(executable: &Path, args: &[&OsStr]) -> io::Result<Self> {
        use std::process::{Command, Stdio};
        Command::new(executable)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map(|child| Self(std::sync::Mutex::new(child)))
    }

    fn exited(&self) -> io::Result<bool> {
        Ok(self.0.lock().unwrap().try_wait()?.is_some())
    }
}

#[cfg(not(windows))]
impl Drop for Process {
    fn drop(&mut self) {
        let child = self.0.get_mut().unwrap();
        let _ = child.kill();
        let _ = child.wait();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn profile_cleanup_retries_a_briefly_locked_file() {
        use std::os::windows::fs::OpenOptionsExt;

        let profile = Profile(tempfile::tempdir().unwrap());
        let path = profile.0.path().to_owned();
        let locked = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .share_mode(0)
            .open(path.join("Locked"))
            .unwrap();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(75));
            drop(locked);
        });
        drop(profile);
        release.join().unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn discovers_macos_bundle_executables() {
        for dir in ["/Applications", "/Users/test/Applications"] {
            let paths: Vec<_> = macos_browsers(PathBuf::from(dir)).collect();
            assert_eq!(
                paths,
                [
                    "Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
                    "Google Chrome.app/Contents/MacOS/Google Chrome",
                    "Chromium.app/Contents/MacOS/Chromium",
                ]
                .map(|name| Path::new(dir).join(name))
            );
        }
    }

    #[test]
    fn browser_override_then_edge_then_chrome_then_path() {
        let root = tempfile::tempdir().unwrap();
        let override_path = root.path().join("override");
        let edge = root.path().join("Microsoft/Edge/Application/msedge.exe");
        let chrome = root.path().join("Google/Chrome/Application/chrome.exe");
        let on_path = root.path().join("chrome.exe");
        let find = || {
            resolve(
                |name| match name {
                    "LO2CIN4BT_BROWSER_EXE" => Some(override_path.as_os_str().into()),
                    "PATH" | "ProgramFiles(x86)" | "ProgramFiles" => {
                        Some(root.path().as_os_str().into())
                    }
                    _ => None,
                },
                true,
            )
        };
        assert!(find().is_none());
        for candidate in [&on_path, &chrome, &edge, &override_path] {
            std::fs::create_dir_all(candidate.parent().unwrap()).unwrap();
            std::fs::write(candidate, []).unwrap();
            assert_eq!(find().unwrap(), candidate.canonicalize().unwrap());
        }
    }
}
