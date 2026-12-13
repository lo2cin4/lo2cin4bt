//! Native I/O uses the active owner. A persisted reference is relative to
//! outputs/app for desktop runs. Standalone batches anchor at the shared
//! managed or batch directory, so identical table names stay distinct.
use serde_json::{json, Value};
use std::path::Path;

pub(crate) fn app_root(path: &Path) -> Option<&Path> {
    path.ancestors()
        .find(|p| p.ends_with("outputs/app/run_snapshots"))?
        .parent()
}

pub(crate) fn key(path: &Path) -> String {
    let root = app_root(path)
        .or_else(|| path.ancestors().find(|p| p.ends_with("managed")))
        .or_else(|| {
            path.parent()?.parent().filter(|dir| {
                dir.file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|s| s.starts_with("perpetual_batch_"))
            })
        })
        .or_else(|| path.parent())
        .expect("native artifact has a directory");
    path.strip_prefix(root)
        .expect("artifact owner")
        .to_string_lossy()
        .replace('\\', "/")
}

/// Legacy locators are compared to the exact expected file, never opened.
/// Do not allow a different candidate or run to supply a matching basename.
pub(crate) fn matches(reference: &Value, path: &Path) -> bool {
    let Some(raw) = reference.as_str() else {
        return false;
    };
    if raw == key(path) || raw == path.to_string_lossy() {
        return true;
    }
    let Some(root) = app_root(path) else {
        return false;
    };
    let Some(run) = path
        .strip_prefix(root.join("run_snapshots"))
        .ok()
        .and_then(|p| p.iter().next())
        .and_then(|s| s.to_str())
    else {
        return false;
    };
    crate::saved_result_path::snapshot_relative(raw, run).as_deref() == Some(&key(path))
}

pub(crate) fn cash_performance(result: &Value) -> Value {
    let mut saved = result.clone();
    for reference in ["/metrics/Native_result_path", "/equity_curve/path"] {
        if let Some(field) = saved.pointer_mut(reference) {
            if let Some(raw) = field.as_str() {
                *field = json!(key(Path::new(raw)));
            }
        }
    }
    saved
}
