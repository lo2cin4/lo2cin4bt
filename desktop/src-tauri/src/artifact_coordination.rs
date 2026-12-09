use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

// Share the Python package stripe so FastAPI and the desktop gateway can
// never publish or recover the same package concurrently.
pub(crate) fn package_lock(root: &Path, id: &str, timeout: Duration) -> io::Result<File> {
    let root = crate::catalog::display_path(root)?;
    let directory = root.join(".runtime-coordination");
    let identity = if cfg!(windows) {
        id.to_ascii_lowercase()
    } else {
        id.to_owned()
    };
    let stripe = 48 + Sha256::digest(format!("{identity}\0"))[0] % 16;
    let path = directory.join(format!("v1-{stripe:02}.lock"));
    if [&directory, &path]
        .iter()
        .any(|path| crate::authoring::redirected(path))
    {
        return Err(io::Error::other(
            "coordination metadata cannot be redirected",
        ));
    }
    fs::create_dir_all(&directory)?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    let deadline = Instant::now() + timeout;
    loop {
        match try_lock(&file) {
            Ok(()) => break,
            Err(error) if lock_contended(&error) && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => return Err(error),
        }
    }
    match file.metadata()?.len() {
        0 => file
            .rewind()
            .and_then(|_| file.write_all(b"0"))
            .and_then(|_| file.sync_all())?,
        1 => {}
        _ => return Err(io::Error::other("coordination stripe has invalid size")),
    }
    Ok(file)
}

#[cfg(windows)]
fn try_lock(file: &File) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::LockFile;
    // Match the worker's msvcrt byte range. Closing this handle releases it.
    if unsafe { LockFile(file.as_raw_handle(), 0, 0, 1, 0) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(windows)]
fn lock_contended(error: &io::Error) -> bool {
    error.raw_os_error() == Some(windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION as i32)
}

#[cfg(unix)]
fn try_lock(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    extern "C" {
        fn flock(fd: std::ffi::c_int, operation: std::ffi::c_int) -> std::ffi::c_int;
    }
    // LOCK_EX | LOCK_NB, matching the worker's Unix file lock.
    if unsafe { flock(file.as_raw_fd(), 2 | 4) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
fn lock_contended(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::WouldBlock
}
