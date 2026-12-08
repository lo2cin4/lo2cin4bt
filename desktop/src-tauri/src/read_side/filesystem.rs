use std::collections::HashMap;
use std::fs::{File, Metadata};
use std::io::Read;
use std::path::Path;

use sha2::{Digest, Sha256};

const MAX_JSON_BYTES: u64 = 64 * 1024 * 1024;

pub(super) fn directory(path: &Path) -> Option<HashMap<String, Option<Generation>>> {
    Some(ordered_directory(path)?.into_iter().collect())
}

pub(super) fn ordered_directory(path: &Path) -> Option<Vec<(String, Option<Generation>)>> {
    platform::directory(path)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Generation {
    pub(super) size: u64,
    identity: (u64, u64, u64, u64, u64),
}

impl Generation {
    pub(super) fn wire(self) -> [u64; 6] {
        let (a, b, c, d, e) = self.identity;
        [self.size, a, b, c, d, e]
    }
}

#[cfg(windows)]
mod platform {
    use super::{File, Generation, Path};
    use std::collections::HashSet;
    use std::io;
    use std::mem::{offset_of, size_of};
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::{
        Foundation::ERROR_NO_MORE_FILES,
        Storage::FileSystem::{
            FileBasicInfo, FileIdBothDirectoryInfo, GetFileInformationByHandle,
            GetFileInformationByHandleEx, BY_HANDLE_FILE_INFORMATION, FILE_BASIC_INFO,
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_ID_BOTH_DIR_INFO,
            FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES,
        },
    };

    const DIRECTORY: u32 = 0x10;
    const REPARSE: u32 = 0x400;

    pub(super) fn stamp(file: &File) -> Option<Generation> {
        let mut basic = FILE_BASIC_INFO::default();
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // The buffers match the information classes and the handle stays live.
        unsafe {
            if GetFileInformationByHandleEx(
                file.as_raw_handle(),
                FileBasicInfo,
                (&mut basic as *mut FILE_BASIC_INFO).cast(),
                size_of::<FILE_BASIC_INFO>() as u32,
            ) == 0
                || GetFileInformationByHandle(file.as_raw_handle(), &mut info) == 0
            {
                return None;
            }
        }
        make_stamp(
            (u64::from(info.nFileSizeHigh) << 32) | u64::from(info.nFileSizeLow),
            basic.CreationTime,
            basic.LastWriteTime,
            basic.ChangeTime,
            (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
            basic.FileAttributes,
        )
    }

    fn make_stamp(
        size: u64,
        creation: i64,
        write: i64,
        change: i64,
        id: u64,
        attrs: u32,
    ) -> Option<Generation> {
        if attrs & (DIRECTORY | REPARSE) != 0 || change == 0 || id == 0 {
            return None;
        }
        Some(Generation {
            size,
            identity: (
                creation as u64,
                write as u64,
                change as u64,
                id,
                u64::from(attrs),
            ),
        })
    }

    pub(super) fn open(path: &Path) -> io::Result<File> {
        File::options()
            .access_mode(FILE_READ_ATTRIBUTES)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
    }

    pub(super) fn directory(path: &Path) -> Option<Vec<(String, Option<Generation>)>> {
        let file = File::options()
            .access_mode(FILE_LIST_DIRECTORY)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
            .ok()?;
        let mut out = Vec::new();
        let mut names = HashSet::new();
        let mut buffer = vec![0u64; 8192];
        let capacity = buffer.len() * size_of::<u64>();
        loop {
            // Each record has a fixed header followed by its variable UTF-16 name.
            let ok = unsafe {
                GetFileInformationByHandleEx(
                    file.as_raw_handle(),
                    FileIdBothDirectoryInfo,
                    buffer.as_mut_ptr().cast(),
                    capacity as u32,
                )
            };
            if ok == 0 {
                return (io::Error::last_os_error().raw_os_error()? as u32 == ERROR_NO_MORE_FILES)
                    .then_some(out);
            }
            let mut offset = 0usize;
            loop {
                let name_offset = offset + offset_of!(FILE_ID_BOTH_DIR_INFO, FileName);
                if offset + size_of::<FILE_ID_BOTH_DIR_INFO>() > capacity {
                    return None;
                }
                // The records are copied by value, so no reference to the buffer escapes.
                let item = unsafe {
                    buffer
                        .as_ptr()
                        .cast::<u8>()
                        .add(offset)
                        .cast::<FILE_ID_BOTH_DIR_INFO>()
                        .read_unaligned()
                };
                let name_len = item.FileNameLength as usize;
                if name_offset % 2 != 0 || name_len % 2 != 0 || name_offset + name_len > capacity {
                    return None;
                }
                let name = unsafe {
                    std::slice::from_raw_parts(
                        buffer.as_ptr().cast::<u8>().add(name_offset).cast::<u16>(),
                        name_len / 2,
                    )
                };
                let name = String::from_utf16(name).ok()?;
                if !matches!(name.as_str(), "." | "..") {
                    let stamp = make_stamp(
                        item.EndOfFile as u64,
                        item.CreationTime,
                        item.LastWriteTime,
                        item.ChangeTime,
                        item.FileId as u64,
                        item.FileAttributes,
                    );
                    if !names.insert(name.to_lowercase()) {
                        return None;
                    }
                    out.push((name, stamp));
                }
                if item.NextEntryOffset == 0 {
                    break;
                }
                if (item.NextEntryOffset as usize) < name_offset + name_len - offset {
                    return None;
                }
                offset += item.NextEntryOffset as usize;
            }
        }
    }
}

#[cfg(unix)]
mod platform {
    use super::{redirected, File, Generation, Metadata, Path};
    use std::io;
    use std::os::unix::fs::MetadataExt;

    pub(super) fn open(path: &Path) -> io::Result<File> {
        File::open(path)
    }

    fn metadata_stamp(metadata: &Metadata) -> Option<Generation> {
        (!redirected(metadata) && metadata.is_file()).then(|| Generation {
            size: metadata.len(),
            identity: (
                metadata.ino(),
                metadata.mtime() as u64,
                metadata.mtime_nsec() as u64,
                metadata.ctime() as u64,
                metadata.ctime_nsec() as u64,
            ),
        })
    }

    pub(super) fn stamp(file: &File) -> Option<Generation> {
        metadata_stamp(&file.metadata().ok()?)
    }

    pub(super) fn directory(path: &Path) -> Option<Vec<(String, Option<Generation>)>> {
        path.read_dir()
            .ok()?
            .map(|item| {
                let item = item.ok()?;
                Some((
                    item.file_name().into_string().ok()?,
                    metadata_stamp(&item.metadata().ok()?),
                ))
            })
            .collect()
    }
}

fn redirected(metadata: &Metadata) -> bool {
    if metadata.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        metadata.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    false
}

pub(super) fn safe_directory(path: &Path) -> Option<()> {
    let metadata = path.symlink_metadata().ok()?;
    (metadata.is_dir() && !redirected(&metadata)).then_some(())
}

pub(super) fn file_generation(path: &Path) -> Option<Option<Generation>> {
    #[cfg(unix)]
    match path.symlink_metadata() {
        Ok(meta) if meta.is_file() && !redirected(&meta) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Some(None),
        _ => return None,
    }
    match platform::open(path) {
        Ok(file) => Some(Some(platform::stamp(&file)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(None),
        Err(_) => None,
    }
}

pub(super) fn read(root: &Path, path: &Path, expected: Generation) -> Option<Vec<u8>> {
    if expected.size > MAX_JSON_BYTES
        || path.canonicalize().ok()? != path
        || !path.starts_with(root)
    {
        return None;
    }
    let mut file = File::open(path).ok()?;
    if platform::stamp(&file)? != expected {
        return None;
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take(expected.size + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    (bytes.len() as u64 == expected.size
        && platform::stamp(&file)? == expected
        && path.canonicalize().ok()? == path)
        .then_some(bytes)
}

pub(super) fn hash(root: &Path, path: &Path, expected: Generation) -> Option<String> {
    if !path.starts_with(root) || path.canonicalize().ok()? != path {
        return None;
    }
    let mut file = File::open(path).ok()?;
    if platform::stamp(&file)? != expected {
        return None;
    }
    let mut digest = Sha256::new();
    let size = std::io::copy(&mut (&mut file).take(expected.size.checked_add(1)?), &mut digest).ok()?;
    (size == expected.size
        && platform::stamp(&file)? == expected
        && path.canonicalize().ok()? == path)
        .then(|| format!("sha256:{:x}", digest.finalize()))
}

// The portable generation scan stays available if the host filesystem cannot
// register a watch. Windows watches changes to the tree and replacements of
// its ancestors, so a clean warm read can skip traversing the same directories.
pub(super) struct DirectoryChanges {
    #[cfg(windows)]
    handles: Vec<ChangeNotification>,
}

impl DirectoryChanges {
    #[cfg(windows)]
    pub(super) fn watch(repo: &Path) -> Option<Self> {
        // Selector evidence can also reference configs in workspace or
        // backtester, so a watch limited to outputs would miss edits.
        Some(Self {
            handles: vec![
                ChangeNotification::watch(repo, true)?,
                ChangeNotification::watch(repo.parent()?, false)?,
            ],
        })
    }

    #[cfg(not(windows))]
    pub(super) fn watch(_root: &Path) -> Option<Self> {
        None
    }

    #[cfg(windows)]
    pub(super) fn clean(&self) -> bool {
        self.handles.iter().all(ChangeNotification::clean)
    }

    #[cfg(not(windows))]
    pub(super) fn clean(&self) -> bool {
        false
    }
}

// A notification is waitable from any thread. Keep exclusive ownership and
// close it with FindCloseChangeNotification, not CloseHandle.
#[cfg(windows)]
struct ChangeNotification(isize);

#[cfg(windows)]
impl ChangeNotification {
    fn watch(path: &Path, subtree: bool) -> Option<Self> {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
        use windows_sys::Win32::Storage::FileSystem::{
            FindFirstChangeNotificationW, FILE_NOTIFY_CHANGE_ATTRIBUTES,
            FILE_NOTIFY_CHANGE_CREATION, FILE_NOTIFY_CHANGE_DIR_NAME, FILE_NOTIFY_CHANGE_FILE_NAME,
            FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SECURITY, FILE_NOTIFY_CHANGE_SIZE,
        };
        let path: Vec<_> = path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let filter = FILE_NOTIFY_CHANGE_DIR_NAME
            | if subtree {
                FILE_NOTIFY_CHANGE_FILE_NAME
                    | FILE_NOTIFY_CHANGE_ATTRIBUTES
                    | FILE_NOTIFY_CHANGE_CREATION
                    | FILE_NOTIFY_CHANGE_LAST_WRITE
                    | FILE_NOTIFY_CHANGE_SECURITY
                    | FILE_NOTIFY_CHANGE_SIZE
            } else {
                0
            };
        // The UTF-16 path is terminated and remains live for the call.
        let handle =
            unsafe { FindFirstChangeNotificationW(path.as_ptr(), i32::from(subtree), filter) };
        (handle != INVALID_HANDLE_VALUE && !handle.is_null()).then(|| Self(handle as isize))
    }

    fn clean(&self) -> bool {
        use windows_sys::Win32::{
            Foundation::WAIT_TIMEOUT, System::Threading::WaitForSingleObject,
        };
        // A signaled or invalid handle requires a new generation scan.
        unsafe { WaitForSingleObject(self.0 as _, 0) == WAIT_TIMEOUT }
    }
}

#[cfg(windows)]
impl Drop for ChangeNotification {
    fn drop(&mut self) {
        use windows_sys::Win32::Storage::FileSystem::FindCloseChangeNotification;
        // This is the live handle exclusively owned by this value.
        unsafe { FindCloseChangeNotification(self.0 as _) };
    }
}
