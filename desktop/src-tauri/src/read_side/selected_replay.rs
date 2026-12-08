use std::path::Path;

use bytes::Bytes;
use hyper::StatusCode;
use serde_json::json;

use super::filesystem::read;
use super::ordered_json::{compact_pydantic, fields, object};
use super::series::{track_optional, unchanged, Evidence};
use super::{digest, manifest, native_response, typed_error, valid_run_id};
use crate::gateway::GatewayResponse;

pub(super) fn status(root: &Path, run: &str, candidate: &str) -> Option<GatewayResponse> {
    if !valid_run_id(run) {
        // ResultPackageStore accepts some legacy IDs which are not portable.
        return None;
    }
    let conflict = |detail: String| typed_error(StatusCode::CONFLICT, "conflict", &detail);
    let mut files = Evidence::new();
    let path = root.join("result_packages").join(format!("{run}.json"));
    let Some(stamp) = track_optional(root, &path, &mut files)? else {
        return conflict(format!("package_not_committed: {run}"));
    };
    let package = manifest(&read(root, &path, stamp)?, run)?;
    if candidate.is_empty()
        || candidate.len() > 256
        || !candidate.as_bytes().first()?.is_ascii_alphanumeric()
        || !candidate
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
    {
        return conflict(
            "candidate_identity: identity must be a non-empty filename-safe string".into(),
        );
    }
    if !package.candidate_refs.contains_key(candidate) {
        return conflict(format!("candidate_not_published: {candidate}"));
    }
    let stable = digest(
        serde_json::to_string(&json!({
            "source_candidate_id": candidate, "source_run_id": run,
        }))
        .ok()?
        .as_bytes(),
    );
    let directory = root.join("selected_replay_attempts");
    let path = directory.join(format!("{stable}.json"));
    let absent = r#"{"status":"not_started","batch_id":null}"#;
    let published = match directory.symlink_metadata() {
        Err(exc) if exc.kind() == std::io::ErrorKind::NotFound => {
            if !unchanged(root, &files) || directory.symlink_metadata().is_ok() {
                return None;
            }
            return Some(native_response(
                StatusCode::OK,
                Bytes::from_static(absent.as_bytes()),
            ));
        }
        _ => track_optional(root, &path, &mut files)?,
    };
    let body = if let Some(stamp) = published {
        let raw = read(root, &path, stamp)?;
        let saved = fields(std::str::from_utf8(&raw).ok()?)?;
        if saved.is_empty() {
            absent.to_owned()
        } else {
            let get = |key| {
                saved
                    .iter()
                    .find(|(name, _)| name == key)
                    .map(|(_, value)| value.get())
            };
            object([
                ("status", compact_pydantic(get("status")?)?),
                (
                    "batch_id",
                    compact_pydantic(get("batch_id").unwrap_or("null"))?,
                ),
                ("attempt_id", compact_pydantic(get("attempt_id")?)?),
            ])?
        }
    } else {
        absent.to_owned()
    };
    unchanged(root, &files).then(|| native_response(StatusCode::OK, Bytes::from(body)))
}
