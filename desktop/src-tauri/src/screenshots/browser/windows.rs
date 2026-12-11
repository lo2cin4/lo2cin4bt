use std::ffi::{OsStr, OsString};
use std::io;
use std::mem::{size_of, size_of_val};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::ptr::{null, null_mut};
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::WAIT_OBJECT_0;
use windows_sys::Win32::System::JobObjects::{
    CreateJobObjectW, JobObjectBasicAccountingInformation, JobObjectExtendedLimitInformation,
    QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
use windows_sys::Win32::System::Threading::{
    CreateProcessW, DeleteProcThreadAttributeList, InitializeProcThreadAttributeList,
    UpdateProcThreadAttribute, WaitForSingleObject, CREATE_NO_WINDOW, EXTENDED_STARTUPINFO_PRESENT,
    LPPROC_THREAD_ATTRIBUTE_LIST, PROCESS_INFORMATION, PROC_THREAD_ATTRIBUTE_JOB_LIST,
    STARTUPINFOEXW,
};

pub(super) struct Process {
    job: OwnedHandle,
    child: OwnedHandle,
}

impl Process {
    pub(super) fn launch(executable: &Path, args: &[&OsStr]) -> io::Result<Self> {
        // CreateProcess attaches the job before the first browser thread runs,
        // so there is no window for browser subprocesses to escape the job.
        unsafe {
            let job = CreateJobObjectW(null(), null());
            if job.is_null() {
                return Err(io::Error::last_os_error());
            }
            let job = OwnedHandle::from_raw_handle(job);
            let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            check(SetInformationJobObject(
                job.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                size_of_val(&limits) as u32,
            ))?;

            let mut bytes = 0;
            InitializeProcThreadAttributeList(null_mut(), 1, 0, &mut bytes);
            let mut storage = vec![0usize; bytes.div_ceil(size_of::<usize>())];
            let list = storage.as_mut_ptr().cast();
            check(InitializeProcThreadAttributeList(list, 1, 0, &mut bytes))?;
            let list = AttributeList(list);
            let jobs = [job.as_raw_handle()];
            check(UpdateProcThreadAttribute(
                list.0,
                0,
                PROC_THREAD_ATTRIBUTE_JOB_LIST as usize,
                jobs.as_ptr().cast(),
                size_of_val(&jobs),
                null_mut(),
                null_mut(),
            ))?;

            // All fixed arguments and the generated profile path are free of
            // quotes and trailing backslashes.
            let mut command = OsString::from("\"");
            command.push(executable);
            command.push("\"");
            for arg in args {
                command.push(" \"");
                command.push(arg);
                command.push("\"");
            }
            let executable: Vec<_> = executable.as_os_str().encode_wide().chain([0]).collect();
            let mut command: Vec<_> = command.encode_wide().chain([0]).collect();
            let mut startup = STARTUPINFOEXW::default();
            startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
            startup.lpAttributeList = list.0;
            let mut result = PROCESS_INFORMATION::default();
            check(CreateProcessW(
                executable.as_ptr(),
                command.as_mut_ptr(),
                null(),
                null(),
                0,
                CREATE_NO_WINDOW | EXTENDED_STARTUPINFO_PRESENT,
                null(),
                null(),
                &startup.StartupInfo,
                &mut result,
            ))?;
            drop(OwnedHandle::from_raw_handle(result.hThread));
            Ok(Self {
                job,
                child: OwnedHandle::from_raw_handle(result.hProcess),
            })
        }
    }

    pub(super) fn exited(&self) -> io::Result<bool> {
        match unsafe { WaitForSingleObject(self.child.as_raw_handle(), 0) } {
            WAIT_OBJECT_0 => Ok(true),
            windows_sys::Win32::Foundation::WAIT_TIMEOUT => Ok(false),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(2);
        unsafe {
            TerminateJobObject(self.job.as_raw_handle(), 0);
            // Waiting for the parent alone can leave renderer and utility
            // process handles open while the profile guard starts removal.
            let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
            while QueryInformationJobObject(
                self.job.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&mut accounting as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of_val(&accounting) as u32,
                null_mut(),
            ) != 0
                && accounting.ActiveProcesses != 0
                && Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn check(result: i32) -> io::Result<()> {
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

struct AttributeList(LPPROC_THREAD_ATTRIBUTE_LIST);

impl Drop for AttributeList {
    fn drop(&mut self) {
        unsafe { DeleteProcThreadAttributeList(self.0) };
    }
}
