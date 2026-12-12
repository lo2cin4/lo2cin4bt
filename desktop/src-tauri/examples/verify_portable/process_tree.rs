//! The verifier joins a fresh Windows job before starting the desktop. Descendants
//! inherit it. Check creation events against job accounting, including short runs.
use std::io;
use std::mem::size_of_val;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle};
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
use windows_sys::Win32::System::JobObjects::*;
use windows_sys::Win32::System::SystemServices::JOB_OBJECT_MSG_NEW_PROCESS;
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, OpenProcess, QueryFullProcessImageNameW, PROCESS_QUERY_LIMITED_INFORMATION,
};
use windows_sys::Win32::System::IO::{
    CreateIoCompletionPort, GetQueuedCompletionStatus, PostQueuedCompletionStatus,
};

fn check(ok: i32) {
    assert_ne!(
        ok,
        0,
        "Windows process audit: {}",
        io::Error::last_os_error()
    );
}

fn owned(handle: RawHandle) -> OwnedHandle {
    assert!(
        !handle.is_null(),
        "Windows process audit: {}",
        io::Error::last_os_error()
    );
    // All callers pass newly created handles owned by this process.
    unsafe { OwnedHandle::from_raw_handle(handle) }
}

fn watch(port: Arc<OwnedHandle>) -> Vec<PathBuf> {
    let mut images = Vec::new();
    loop {
        let (mut message, mut key, mut pid) = (0, 0, null_mut());
        // For job messages the OVERLAPPED field holds the PID, never dereference it.
        unsafe {
            check(GetQueuedCompletionStatus(
                port.as_raw_handle(),
                &mut message,
                &mut key,
                &mut pid,
                u32::MAX,
            ));
            if key == 0 {
                return images;
            }
            if message == JOB_OBJECT_MSG_NEW_PROCESS {
                let process = owned(OpenProcess(
                    PROCESS_QUERY_LIMITED_INFORMATION,
                    0,
                    pid as u32,
                ));
                let mut path = [0u16; 32768];
                let mut len = path.len() as u32;
                check(QueryFullProcessImageNameW(
                    process.as_raw_handle(),
                    0,
                    path.as_mut_ptr(),
                    &mut len,
                ));
                images.push(PathBuf::from(
                    String::from_utf16(&path[..len as usize]).unwrap(),
                ));
            }
        }
    }
}

pub fn audit(root: &Path, edge: &Path, run: impl FnOnce()) {
    // Both handles stay live until after the monitoring thread has drained.
    let job = unsafe { owned(CreateJobObjectW(null(), null())) };
    let port = Arc::new(unsafe {
        owned(CreateIoCompletionPort(
            INVALID_HANDLE_VALUE,
            null_mut(),
            0,
            1,
        ))
    });
    let association = JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
        CompletionPort: port.as_raw_handle(),
        CompletionKey: job.as_raw_handle(),
    };
    unsafe {
        check(SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectAssociateCompletionPortInformation,
            (&association as *const JOBOBJECT_ASSOCIATE_COMPLETION_PORT).cast(),
            size_of_val(&association) as u32,
        ));
        check(AssignProcessToJobObject(
            job.as_raw_handle(),
            GetCurrentProcess(),
        ));
    }
    let reader = thread::spawn({
        let port = port.clone();
        move || watch(port)
    });
    run();
    let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        unsafe {
            check(QueryInformationJobObject(
                job.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&mut info as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of_val(&info) as u32,
                null_mut(),
            ));
        }
        if info.ActiveProcesses == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Desktop descendants did not exit"
        );
        thread::sleep(Duration::from_millis(25));
    }
    unsafe {
        check(PostQueuedCompletionStatus(
            port.as_raw_handle(),
            0,
            0,
            null(),
        ));
    }
    let images = reader.join().unwrap();
    assert_eq!(
        images.len(),
        info.TotalProcesses as usize,
        "Missed process start"
    );
    for expected in [
        root.join("lo2cin4bt.exe"),
        root.join("engine_service_cli.exe"),
        edge.to_owned(),
    ] {
        let expected = expected.canonicalize().unwrap();
        assert!(
            images
                .iter()
                .any(|p| p.canonicalize().is_ok_and(|image| image == expected)),
            "Did not observe {expected:?} among {images:?}"
        );
    }
    for image in &images {
        let name = image
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_ascii_lowercase();
        assert!(
            !name.starts_with("python")
                && !name.starts_with("pypy")
                && !matches!(
                    name.as_str(),
                    "py.exe" | "pyw.exe" | "node.exe" | "nodejs.exe" | "npm.exe" | "uv.exe"
                ),
            "Unexpected runtime: {image:?}"
        );
    }
    println!("Accounted for {} process starts excluding verifier. Bundled engine and Edge observed. Python 0, Node 0.", images.len() - 1);
}
