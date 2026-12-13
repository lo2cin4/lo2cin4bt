//! Shared by the gateway and the engine. Stored locators are identities, never
//! filesystem authorities. Only a committed relative path may be opened.

fn safe_component(part: &str) -> bool {
    if part.is_empty()
        || part.ends_with(['.', ' '])
        || part.contains(['\\', ':', '<', '>', '"', '|', '?', '*'])
        || part.chars().any(char::is_control)
    {
        return false;
    }
    let stem = part.split('.').next().unwrap_or_default().trim_end();
    let device = stem.to_ascii_uppercase();
    !matches!(
        device.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !device
        .strip_prefix("COM")
        .or_else(|| device.strip_prefix("LPT"))
        .is_some_and(|port| {
            matches!(
                port,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

/// Package records must already be slash-separated and app-relative.
pub(crate) fn relative_path(path: &str) -> bool {
    path.split('/').all(safe_component)
}

/// Convert a legacy absolute locator to the same key used by the package.
/// Check the original spelling before Path can collapse dots or separators.
/// Never probe the old drive (it may still contain a different copy).
pub(crate) fn snapshot_relative(raw: &str, run: &str) -> Option<String> {
    let normalized = raw.replace('\\', "/");
    let relative = if normalized.starts_with("run_snapshots/") {
        normalized.as_str()
    } else {
        // canonicalize() on Windows also emits verbatim drive paths.
        let disk = normalized.strip_prefix("//?/").unwrap_or(&normalized);
        let body = if disk.as_bytes().first()?.is_ascii_alphabetic() && disk.get(1..3) == Some(":/")
        {
            &disk[3..]
        } else if let Some(unc) = normalized
            .strip_prefix("//?/UNC/")
            .or_else(|| normalized.strip_prefix("//"))
        {
            let mut parts = unc.splitn(3, '/');
            if !safe_component(parts.next()?) || !safe_component(parts.next()?) {
                return None;
            }
            parts.next()?
        } else {
            raw.strip_prefix('/')?
        };
        if !relative_path(body) {
            return None;
        }
        let suffix = body
            .strip_prefix("outputs/app/")
            .or_else(|| body.split_once("/outputs/app/").map(|(_, path)| path))?;
        if suffix.contains("/outputs/app/") {
            return None;
        }
        suffix
    };
    let suffix = relative.strip_prefix("run_snapshots/")?;
    let (owner, file) = suffix.split_once('/')?;
    (owner == run && safe_component(owner) && relative_path(file)).then(|| relative.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_locators_require_the_full_workspace_and_run_identity() {
        let key = "run_snapshots/run/managed_artifacts/equity.parquet";
        for path in [
            key.to_owned(),
            format!("/old location/outputs/app/{key}"),
            format!("D:/another/outputs/app/{key}").replace('/', "\\"),
            format!("//?/D:/archive/outputs/app/{key}"),
            format!("//server/share/old/outputs/app/{key}"),
            format!("//?/UNC/server/share/old/outputs/app/{key}"),
        ] {
            assert_eq!(snapshot_relative(&path, "run").as_deref(), Some(key));
        }
        for prefix in [
            "../",
            "/other/",
            "C:/fakeoutputs/app/",
            "D:outputs/app/",
            "C:/../outputs/app/",
            "C:/./outputs/app/",
            "C:/bad./outputs/app/",
            r"\\.\C:\outputs\app\",
            r"\\?\GLOBALROOT\outputs\app\",
            r"\\?\UNC\server\..\outputs\app\",
            "C:/outputs/app/run_snapshots/other/outputs/app/",
        ] {
            assert_eq!(snapshot_relative(&format!("{prefix}{key}"), "run"), None);
        }
        for tail in [
            "../other/file",
            "a/./file",
            "a//file",
            "a/.. /file",
            "a./file",
            "NUL.json",
            "con .txt",
            "LPT².dat",
            "file:stream",
            "D:/file",
            "a\\..\\file",
        ] {
            let path = format!("run_snapshots/run/{tail}");
            assert!(!relative_path(&path));
            assert_eq!(snapshot_relative(&path, "run"), None);
        }
        assert_eq!(snapshot_relative(key, "other"), None);
    }
}
