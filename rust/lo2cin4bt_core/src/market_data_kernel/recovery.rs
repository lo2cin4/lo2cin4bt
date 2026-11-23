use super::*;

pub(super) fn new_scratch_owner_token(bundle_id: &str) -> Result<String, String> {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| format!("system clock precedes UNIX epoch: {error}"))?
        .as_nanos();
    let counter = SCRATCH_TOKEN_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut hasher = Sha256::new();
    hasher.update(b"lo2cin4bt.mdbv3_scratch_owner.v1\0");
    hasher.update(std::process::id().to_be_bytes());
    hasher.update(timestamp.to_be_bytes());
    hasher.update(counter.to_be_bytes());
    hasher.update(bundle_id.as_bytes());
    Ok(format!("{:x}", hasher.finalize()))
}

pub(super) fn lock_scratch_global(temp_root: &Path) -> Result<File, String> {
    let global_lock_path = temp_root.join(SCRATCH_GLOBAL_LOCK_NAME);
    let global_lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&global_lock_path)
        .map_err(|error| format!("scratch recovery lock: {error}"))?;
    global_lock
        .lock_exclusive()
        .map_err(|error| format!("scratch recovery lock: {error}"))?;
    Ok(global_lock)
}

pub(super) fn unlock_scratch_global(global_lock: File) -> Result<(), String> {
    FileExt::unlock(&global_lock).map_err(|error| format!("scratch recovery unlock: {error}"))?;
    drop(global_lock);
    Ok(())
}

#[cfg(test)]
pub(super) fn recover_stale_scratch(temp_root: &Path) -> Result<usize, String> {
    // Recovery scans the shared OS temp root.  The per-directory owner lock
    // protects one scratch directory, but two workers can otherwise both
    // enumerate and release that lock before deleting the same files.  A
    // fixed lock in the shared root serializes the scan/delete transaction;
    // the owner lock remains the authority check for each directory.
    let global_lock = lock_scratch_global(temp_root)?;
    let result = recover_stale_scratch_locked(temp_root);
    let unlock_result = unlock_scratch_global(global_lock);
    match (result, unlock_result) {
        (Ok(recovered), Ok(())) => Ok(recovered),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
    }
}

pub(super) fn recover_stale_scratch_locked(temp_root: &Path) -> Result<usize, String> {
    let mut recovered = 0usize;
    let mut inspected = 0usize;
    for entry in std::fs::read_dir(temp_root)
        .map_err(|error| format!("scratch base cannot be scanned: {error}"))?
    {
        let entry = entry.map_err(|error| format!("scratch entry cannot be read: {error}"))?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let file_type = entry
            .file_type()
            .map_err(|error| format!("scratch entry type cannot be read: {error}"))?;
        if !name.starts_with(SCRATCH_PREFIX) || !file_type.is_dir() || file_type.is_symlink() {
            continue;
        }
        inspected += 1;
        if inspected > MAX_SCRATCH_SCAN_ENTRIES {
            return Err("scratch base exceeds the bounded scan limit".to_string());
        }
        let directory = entry.path();
        let marker_path = directory.join("owner.marker");
        let lock_path = directory.join("owner.lock");
        let lock = match OpenOptions::new().read(true).write(true).open(&lock_path) {
            Ok(file) => file,
            Err(_) => continue,
        };
        match lock.try_lock_exclusive() {
            Ok(()) => {}
            Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
                continue
            }
            Err(error) => return Err(format!("scratch owner lock cannot be checked: {error}")),
        }
        // Claim the directory before opening its marker.  On Windows an open
        // marker handle prevents another recovery worker from deleting the
        // file, so validating before taking the owner lock creates an
        // AccessDenied race between otherwise valid recovery workers.
        let mut marker_text = String::new();
        let Ok(mut marker_file) = File::open(&marker_path) else {
            continue;
        };
        if std::io::Read::by_ref(&mut marker_file)
            .take((MAX_TEXT_BYTES + 1) as u64)
            .read_to_string(&mut marker_text)
            .is_err()
            || marker_text.len() > MAX_TEXT_BYTES
        {
            continue;
        }
        let Ok(marker) = serde_json::from_str::<ScratchOwnerMarker>(&marker_text) else {
            continue;
        };
        if marker.schema_version != SCRATCH_MARKER_SCHEMA
            || marker.cleanup_authority != SCRATCH_CLEANUP_AUTHORITY
            || !is_lower_hex_64(&marker.owner_token)
            || !marker.bundle_id.starts_with("mdbv3-sha256-")
            || !is_lower_hex_64(marker.bundle_id.trim_start_matches("mdbv3-sha256-"))
        {
            continue;
        }
        let mut file_names = BTreeSet::new();
        let children = match std::fs::read_dir(&directory) {
            Ok(children) => children,
            // A live owner can finish and let TempDir remove its directory
            // between the root scan and this inspection.  That is an
            // idempotent cleanup race, not a corrupted scratch artifact.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                FileExt::unlock(&lock).ok();
                continue;
            }
            Err(error) => {
                return Err(format!("stale scratch cannot be inspected: {error}"));
            }
        };
        for child in children {
            let child = child.map_err(|error| format!("stale scratch entry: {error}"))?;
            if !child
                .file_type()
                .map_err(|error| format!("stale scratch entry type: {error}"))?
                .is_file()
            {
                file_names.clear();
                break;
            }
            let Some(child_name) = child.file_name().to_str().map(str::to_string) else {
                file_names.clear();
                break;
            };
            file_names.insert(child_name);
        }
        let allowed = BTreeSet::from([
            "evidence.sqlite3".to_string(),
            "owner.lock".to_string(),
            "owner.marker".to_string(),
        ]);
        if !file_names.contains("owner.lock")
            || !file_names.contains("owner.marker")
            || !file_names.is_subset(&allowed)
        {
            FileExt::unlock(&lock).ok();
            continue;
        }
        drop(marker_file);
        for child_name in file_names.iter().filter(|name| name.as_str() != "owner.lock") {
            match std::fs::remove_file(directory.join(child_name)) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(format!("stale scratch file cannot be removed: {error}"));
                }
            }
        }
        FileExt::unlock(&lock)
            .map_err(|error| format!("stale scratch lock cannot be released: {error}"))?;
        drop(lock);
        match std::fs::remove_file(directory.join("owner.lock")) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!("stale scratch file cannot be removed: {error}"));
            }
        }
        match std::fs::remove_dir(&directory) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!(
                    "stale scratch directory cannot be removed: {error}"
                ));
            }
        }
        recovered += 1;
    }
    Ok(recovered)
}

pub(super) fn lock_seal_global(output_root: &Path) -> Result<File, String> {
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(output_root.join(SEAL_GLOBAL_LOCK_NAME))
        .map_err(|error| format!("seal recovery lock: {error}"))?;
    lock.lock_exclusive()
        .map_err(|error| format!("seal recovery lock: {error}"))?;
    Ok(lock)
}

pub(super) fn unlock_seal_global(lock: File) -> Result<(), String> {
    FileExt::unlock(&lock).map_err(|error| format!("seal recovery unlock: {error}"))?;
    drop(lock);
    Ok(())
}

#[cfg(test)]
pub(super) fn recover_stale_seal_transactions(
    output_root: &Path,
    batch_rows: usize,
) -> Result<usize, String> {
    let global_lock = lock_seal_global(output_root)?;
    let result = recover_stale_seal_transactions_locked(output_root, batch_rows);
    let unlock_result = unlock_seal_global(global_lock);
    match (result, unlock_result) {
        (Ok(recovered), Ok(())) => Ok(recovered),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
    }
}

pub(super) fn recover_stale_seal_transactions_locked(
    output_root: &Path,
    batch_rows: usize,
) -> Result<usize, String> {
    let mut recovered = 0usize;
    let mut inspected = 0usize;
    for entry in
        std::fs::read_dir(output_root).map_err(|error| format!("seal output scan: {error}"))?
    {
        let entry = entry.map_err(|error| format!("seal output entry: {error}"))?;
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if !name.starts_with(SEAL_CONTROL_PREFIX) {
            continue;
        }
        inspected += 1;
        if inspected > MAX_SCRATCH_SCAN_ENTRIES {
            return Err("seal output exceeds the bounded staging scan limit".to_string());
        }
        let sidecar = entry.path();
        let metadata = std::fs::symlink_metadata(&sidecar).map_err(|error| error.to_string())?;
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || is_windows_reparse_point(&metadata)
        {
            continue;
        }
        let Some(owner_token) = name.strip_prefix(SEAL_CONTROL_PREFIX) else {
            continue;
        };
        if !is_lower_hex_64(owner_token) {
            continue;
        }
        let Some(lock) = try_lock_seal_sidecar(&sidecar)? else {
            continue;
        };
        let initial_path = sidecar.join(SEAL_INITIAL_MARKER_NAME);
        let ready_path = sidecar.join(SEAL_READY_MARKER_NAME);
        let initial = read_seal_transaction_marker(&initial_path)?;
        let ready = read_seal_transaction_marker(&ready_path)?;
        let initial_invalid = initial_path.try_exists().unwrap_or(false) && initial.is_none();
        let ready_invalid = ready_path.try_exists().unwrap_or(false) && ready.is_none();
        let expected_staging_name = format!("{SEAL_STAGING_PREFIX}{owner_token}");
        let staging = output_root.join(&expected_staging_name);

        if initial_invalid {
            if staging.try_exists().unwrap_or(false) {
                return Err(
                    "invalid initial marker with staging is quarantined for review".to_string(),
                );
            }
            FileExt::unlock(&lock).map_err(|error| error.to_string())?;
            drop(lock);
            cleanup_seal_sidecar(&sidecar)?;
            recovered += 1;
            continue;
        }
        let Some(initial_marker) = initial else {
            if staging.try_exists().unwrap_or(false) {
                return Err(
                    "missing initial marker with staging is quarantined for review".to_string(),
                );
            }
            FileExt::unlock(&lock).map_err(|error| error.to_string())?;
            drop(lock);
            cleanup_seal_sidecar(&sidecar)?;
            recovered += 1;
            continue;
        };
        if initial_marker.owner_token != owner_token
            || initial_marker.staging_name != expected_staging_name
            || initial_marker.phase != "initial"
            || initial_marker.final_name.is_some()
        {
            return Err("seal initial marker does not match sidecar identity".to_string());
        }
        if ready_invalid {
            if !staging.try_exists().unwrap_or(false) {
                return Err(
                    "invalid ready marker without owned staging is quarantined for review"
                        .to_string(),
                );
            }
            cleanup_owned_staging(&staging, owner_token, &expected_staging_name)?;
            FileExt::unlock(&lock).map_err(|error| error.to_string())?;
            drop(lock);
            cleanup_seal_sidecar(&sidecar)?;
            recovered += 1;
            continue;
        }
        if let Some(marker) = ready {
            if marker.owner_token != owner_token
                || marker.staging_name != expected_staging_name
                || marker.phase != "ready_to_commit"
            {
                return Err("seal ready marker does not match sidecar identity".to_string());
            }
            let final_name = marker
                .final_name
                .as_ref()
                .ok_or_else(|| "seal ready marker omits final target".to_string())?;
            let final_root = output_root.join(final_name);
            if final_root.try_exists().unwrap_or(false) {
                let final_marker_path = final_root.join(STAGING_READY_MARKER_NAME);
                let final_marker = read_seal_transaction_marker(&final_marker_path)?;
                if final_marker_path.try_exists().unwrap_or(false) && final_marker.is_none() {
                    return Err("post-rename final marker is invalid".to_string());
                }
                let manifest = read_sealed_manifest(&final_root)?;
                if manifest.bundle_id != *final_name
                    || manifest.seal.content_hash != final_name.trim_start_matches("mdbv3-sha256-")
                {
                    return Err(
                        "concurrent seal final identity does not match ready target".to_string()
                    );
                }
                replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
                    manifest,
                    bundle_root: final_root.to_string_lossy().into_owned(),
                    batch_rows,
                })
                .map_err(|error| {
                    format!("post-rename seal recovery refused invalid final: {error}")
                })?;
                if final_marker.as_ref() == Some(&marker) {
                    cleanup_final_seal_markers(&final_root)?;
                } else if let Some(other_marker) = final_marker {
                    // Another same-identity publisher owns these final-tree
                    // controls.  Probe its sidecar lifecycle, but never remove
                    // another transaction's marker or lock.
                    let other_sidecar = output_root
                        .join(format!("{SEAL_CONTROL_PREFIX}{}", other_marker.owner_token));
                    let _other_is_active = seal_sidecar_is_active(&other_sidecar)?;
                }
                if staging.try_exists().unwrap_or(false) {
                    cleanup_owned_staging(&staging, owner_token, &expected_staging_name)?;
                }
                FileExt::unlock(&lock).map_err(|error| error.to_string())?;
                drop(lock);
                cleanup_seal_sidecar(&sidecar)?;
                recovered += 1;
                continue;
            }
            if staging.try_exists().unwrap_or(false) {
                cleanup_owned_staging(&staging, owner_token, &expected_staging_name)?;
            } else {
                return Err("ready transaction has neither staging nor final target".to_string());
            }
        } else if staging.try_exists().unwrap_or(false) {
            cleanup_owned_staging(&staging, owner_token, &expected_staging_name)?;
        }
        FileExt::unlock(&lock).map_err(|error| error.to_string())?;
        drop(lock);
        cleanup_seal_sidecar(&sidecar)?;
        recovered += 1;
    }
    Ok(recovered)
}

pub(super) fn read_seal_transaction_marker(
    path: &Path,
) -> Result<Option<SealTransactionMarker>, String> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return Ok(None);
    };
    if text.len() > MAX_TEXT_BYTES {
        return Ok(None);
    }
    let Ok(marker) = serde_json::from_str::<SealTransactionMarker>(&text) else {
        return Ok(None);
    };
    if marker.schema_version != SEAL_STAGING_MARKER_SCHEMA
        || marker.cleanup_authority != SCRATCH_CLEANUP_AUTHORITY
        || !is_lower_hex_64(&marker.owner_token)
        || marker.staging_name != format!("{SEAL_STAGING_PREFIX}{}", marker.owner_token)
        || !matches!(marker.phase.as_str(), "initial" | "ready_to_commit")
        || marker.final_name.as_ref().is_some_and(|name| {
            !name.starts_with("mdbv3-sha256-")
                || !is_lower_hex_64(name.trim_start_matches("mdbv3-sha256-"))
        })
    {
        return Ok(None);
    }
    Ok(Some(marker))
}

pub(super) fn try_lock_seal_sidecar(sidecar: &Path) -> Result<Option<File>, String> {
    let metadata = match std::fs::symlink_metadata(sidecar) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    if !metadata.is_dir()
        || metadata.file_type().is_symlink()
        || is_windows_reparse_point(&metadata)
    {
        return Ok(None);
    }
    let lock = match OpenOptions::new()
        .read(true)
        .write(true)
        .open(sidecar.join("owner.lock"))
    {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    match lock.try_lock_exclusive() {
        Ok(()) => Ok(Some(lock)),
        Err(error) if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
            Ok(None)
        }
        Err(error) => Err(format!("seal sidecar lock cannot be checked: {error}")),
    }
}

pub(super) fn seal_sidecar_is_active(sidecar: &Path) -> Result<bool, String> {
    if !sidecar.try_exists().unwrap_or(false) {
        return Ok(false);
    }
    let Some(lock) = try_lock_seal_sidecar(sidecar)? else {
        return Ok(true);
    };
    FileExt::unlock(&lock).map_err(|error| format!("seal sidecar probe unlock: {error}"))?;
    drop(lock);
    Ok(false)
}

pub(super) fn cleanup_seal_sidecar(sidecar: &Path) -> Result<(), String> {
    for name in [
        SEAL_READY_MARKER_NAME,
        SEAL_READY_MARKER_TEMP_NAME,
        SEAL_INITIAL_MARKER_NAME,
        SEAL_INITIAL_MARKER_TEMP_NAME,
        "owner.lock",
    ] {
        let path = sidecar.join(name);
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!("seal sidecar recovery cleanup: {error}"));
            }
        }
    }
    match std::fs::remove_dir(sidecar) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("seal sidecar recovery cleanup: {error}")),
    }
}

pub(super) fn cleanup_final_seal_markers(final_root: &Path) -> Result<(), String> {
    for marker_name in [STAGING_INITIAL_MARKER_NAME, STAGING_READY_MARKER_NAME] {
        let marker_path = final_root.join(marker_name);
        if !marker_path
            .try_exists()
            .map_err(|error| format!("final seal marker inspect: {error}"))?
        {
            continue;
        }
        let metadata = std::fs::symlink_metadata(&marker_path)
            .map_err(|error| format!("final seal marker inspect: {error}"))?;
        if !metadata.is_file()
            || metadata.file_type().is_symlink()
            || is_windows_reparse_point(&metadata)
        {
            return Err("final seal marker must be a regular non-reparse file".to_string());
        }
        std::fs::remove_file(&marker_path)
            .map_err(|error| format!("final seal marker cleanup: {error}"))?;
        if marker_name == STAGING_INITIAL_MARKER_NAME {
            debug_pause_at_seal_point("after_initial_final_marker_cleanup");
        }
    }
    Ok(())
}

pub(super) fn cleanup_owned_staging(
    staging: &Path,
    owner_token: &str,
    expected_staging_name: &str,
) -> Result<(), String> {
    let marker = [STAGING_READY_MARKER_NAME, STAGING_INITIAL_MARKER_NAME]
        .iter()
        .find_map(|name| {
            read_seal_transaction_marker(&staging.join(name))
                .ok()
                .flatten()
        });
    if let Some(marker) = marker {
        if marker.owner_token != owner_token || marker.staging_name != expected_staging_name {
            return Err(
                "stale staging marker does not match exact transaction identity".to_string(),
            );
        }
    } else if [STAGING_READY_MARKER_NAME, STAGING_INITIAL_MARKER_NAME]
        .iter()
        .any(|name| staging.join(name).try_exists().unwrap_or(false))
    {
        return Err("stale staging auxiliary marker is invalid".to_string());
    }
    let mut count = 0usize;
    if !validate_owned_staging_tree(staging, 0, &mut count)? {
        return Err("stale staging tree failed bounded ownership validation".to_string());
    }
    std::fs::remove_dir_all(staging).map_err(|error| format!("stale seal staging cleanup: {error}"))
}

pub(super) fn validate_owned_staging_tree(
    directory: &Path,
    depth: usize,
    count: &mut usize,
) -> Result<bool, String> {
    if depth > 8 {
        return Ok(false);
    }
    for entry in
        std::fs::read_dir(directory).map_err(|error| format!("seal staging inspect: {error}"))?
    {
        let entry = entry.map_err(|error| format!("seal staging inspect: {error}"))?;
        *count += 1;
        if *count > MAX_SCRATCH_SCAN_ENTRIES {
            return Ok(false);
        }
        let metadata =
            std::fs::symlink_metadata(entry.path()).map_err(|error| error.to_string())?;
        if metadata.file_type().is_symlink() || is_windows_reparse_point(&metadata) {
            return Ok(false);
        }
        if metadata.is_dir() {
            if !validate_owned_staging_tree(&entry.path(), depth + 1, count)? {
                return Ok(false);
            }
        } else if !metadata.is_file() {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(windows)]
pub(super) fn is_windows_reparse_point(metadata: &std::fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    metadata.file_attributes() & 0x400 != 0
}

#[cfg(not(windows))]
pub(super) fn is_windows_reparse_point(_metadata: &std::fs::Metadata) -> bool {
    false
}
