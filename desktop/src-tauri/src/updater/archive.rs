//! The portable builder emits single-disk ZIP32, stored or raw DEFLATE.
//! Only materialize allowlisted files into an empty private staging tree.
use super::{invalid, DIRECTORIES, FILES, REQUIRED};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::Path;

fn take<'a>(bytes: &mut &'a [u8], len: usize) -> io::Result<&'a [u8]> {
    let (head, tail) = bytes
        .split_at_checked(len)
        .ok_or_else(|| invalid("Truncated ZIP"))?;
    *bytes = tail;
    Ok(head)
}

// Offsets are within fixed-size headers already checked by take().
fn word(header: &[u8], i: usize) -> usize {
    u16::from_le_bytes([header[i], header[i + 1]]) as usize
}

fn dword(header: &[u8], i: usize) -> usize {
    word(header, i) | word(header, i + 2) << 16
}

fn safe_name(raw: &[u8]) -> io::Result<String> {
    let name = std::str::from_utf8(raw)
        .map_err(|_| invalid("Non-UTF8 ZIP path"))?
        .replace('\\', "/");
    for part in name.strip_suffix('/').unwrap_or(&name).split('/') {
        let stem = part
            .split('.')
            .next()
            .unwrap_or("")
            .trim_end()
            .to_ascii_uppercase();
        if part.is_empty()
            || part.ends_with(['.', ' '])
            || part.contains([':', '<', '>', '"', '|', '?', '*'])
            || part.chars().any(char::is_control)
            || matches!(
                stem.as_str(),
                "CON" | "AUX" | "PRN" | "NUL" | "CONIN$" | "CONOUT$"
            )
            || ((stem.starts_with("COM") || stem.starts_with("LPT"))
                && stem.ends_with([
                    '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '¹', '²', '³',
                ])
                && stem.chars().count() == 4)
        {
            return Err(invalid("Unsafe ZIP path"));
        }
    }
    Ok(name)
}

pub(super) fn extract(zip: &[u8], destination: &Path) -> io::Result<()> {
    let end = zip
        .len()
        .checked_sub(22)
        .ok_or_else(|| invalid("Missing ZIP directory"))?;
    let footer = &zip[end..];
    let count = word(footer, 10);
    let offset = dword(footer, 16);
    if &footer[..4] != b"PK\x05\x06"
        || dword(footer, 4) != 0
        || word(footer, 8) != count
        || count > 20_000
        || word(footer, 20) != 0
        || offset.checked_add(dword(footer, 12)) != Some(end)
    {
        return Err(invalid("Invalid or unsupported ZIP directory"));
    }
    let mut directory = &zip[offset..end];
    let mut seen = HashSet::new();
    let mut remaining = 1024_u64 * 1024 * 1024;
    fs::create_dir(destination)?;
    for _ in 0..count {
        let entry = take(&mut directory, 46)?;
        let raw = take(&mut directory, word(entry, 28))?;
        take(&mut directory, word(entry, 30) + word(entry, 32))?;
        let name = safe_name(raw)?;
        let attributes = dword(entry, 38);
        let flags = word(entry, 8);
        let method = word(entry, 10);
        let size = dword(entry, 24) as u64;
        let directory_entry = name.ends_with('/');
        if &entry[..4] != b"PK\x01\x02"
            || flags & !0x80e != 0
            || !matches!(method, 0 | 8)
            || word(entry, 34) != 0
            || attributes & 0x400 != 0
            || !matches!(attributes >> 28, 0 | 4 | 8)
            || (attributes >> 28 == 4 || attributes & 0x10 != 0) && !directory_entry
            || !seen.insert(name.to_lowercase())
        {
            return Err(invalid("Unsupported, linked or duplicate ZIP entry"));
        }
        let mut local = zip
            .get(dword(entry, 42)..offset)
            .ok_or_else(|| invalid("Invalid ZIP offset"))?;
        let header = take(&mut local, 30)?;
        if &header[..4] != b"PK\x03\x04"
            || word(header, 6) != flags
            || word(header, 8) != method
            || take(&mut local, word(header, 26))? != raw
        {
            return Err(invalid("Mismatched ZIP headers"));
        }
        take(&mut local, word(header, 28))?;
        let data = take(&mut local, dword(entry, 20))?;
        if directory_entry
            || !(FILES.contains(&name.as_str())
                || DIRECTORIES.iter().any(|dir| {
                    name.strip_prefix(dir)
                        .is_some_and(|rest| rest.starts_with('/'))
                }))
        {
            continue;
        }
        remaining = remaining
            .checked_sub(size)
            .ok_or_else(|| invalid("Update too large"))?;
        let path = destination.join(&name);
        fs::create_dir_all(path.parent().unwrap())?;
        let mut output = File::create_new(path)?;
        let reader: Box<dyn Read> = match method {
            0 => Box::new(data),
            _ => Box::new(flate2::read::DeflateDecoder::new(data)),
        };
        let mut reader = reader.take(size + 1);
        let mut crc = crc32fast::Hasher::new();
        let mut buffer = [0u8; 32768];
        let mut written = 0;
        loop {
            let n = reader.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            output.write_all(&buffer[..n])?;
            crc.update(&buffer[..n]);
            written += n as u64;
        }
        if written != size || crc.finalize() as usize != dword(entry, 16) {
            return Err(invalid("Corrupt ZIP entry"));
        }
        #[cfg(unix)]
        if super::EXECUTABLES.contains(&name.as_str()) {
            use std::os::unix::fs::PermissionsExt;
            output.set_permissions(fs::Permissions::from_mode(0o755))?;
        }
    }
    if !directory.is_empty()
        || REQUIRED.iter().any(|name| {
            !destination
                .join(name)
                .metadata()
                .is_ok_and(|m| m.is_file() && m.len() > 0)
        })
    {
        return Err(invalid("Incomplete portable ZIP"));
    }
    Ok(())
}
