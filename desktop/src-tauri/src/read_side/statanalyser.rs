use std::io::ErrorKind;
use std::path::Path;

use bytes::Bytes;
use hyper::StatusCode;

use super::filesystem::{read, safe_directory, Generation};
use super::ordered_json::compact_pydantic;
use super::series::{track, track_optional, unchanged, Evidence};
use super::{decode, digest, manifest, native_response, typed_error};
use crate::gateway::GatewayResponse;

pub(super) fn summary(root: &Path, run: &str) -> Option<GatewayResponse> {
    let mut files = Evidence::new();
    let chart = root
        .join("chart_payloads")
        .join(run)
        .join("statanalyser_summary_payload.json");
    let snapshot = root
        .join("run_snapshots")
        .join(run)
        .join("statanalyser_summary.json");
    let Some(chart_stamp) = probe(root, &chart, &mut files)? else {
        if probe(root, &snapshot, &mut files)?.is_some() {
            // Python must generate the initial timestamp and source references.
            return None;
        }
        if probe(root, &snapshot, &mut Vec::new())?.is_none()
            && probe(root, &chart, &mut Vec::new())?.is_none()
        {
            return typed_error(
                StatusCode::NOT_FOUND,
                "not_found",
                "statanalyser summary snapshot missing",
            );
        }
        return None;
    };
    let raw = read(root, &chart, chart_stamp)?;
    let body = compact_pydantic(
        std::str::from_utf8(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw)).ok()?,
    )?;
    let payload = decode(body.as_bytes())?;
    if payload["contract_id"] != "lo2cin4bt-app-statanalyser-summary-payload-v1"
        || payload["schema_version"] != "1.0"
        || payload["run_id"] != run
        || !payload["generated_at"].is_string()
        || payload.get("summary").is_none()
    {
        return None;
    }
    let commit = root.join("result_packages").join(format!("{run}.json"));
    let package = manifest(
        &read(root, &commit, track(root, &commit, &mut files)?)?,
        run,
    )?;
    let records = package
        .records
        .iter()
        .filter(|record| record["artifact_type"] == "statanalyser_summary_json");
    let mut verified = false;
    for record in records {
        let path = root.join(record["relative_path"].as_str()?);
        let stamp = track(root, &path, &mut files)?;
        let raw = read(root, &path, stamp)?;
        if stamp.size != record["size_bytes"].as_u64()?
            || record["content_hash"].as_str()?.strip_prefix("sha256:")? != digest(&raw)
        {
            return None;
        }
        if decode(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))? == payload["summary"] {
            verified = true;
        }
    }
    if !verified || !unchanged(root, &files) {
        return None;
    }
    Some(native_response(StatusCode::OK, Bytes::from(body)))
}

fn probe(root: &Path, path: &Path, files: &mut Evidence) -> Option<Option<Generation>> {
    let ancestors: Vec<_> = path
        .parent()?
        .ancestors()
        .take_while(|p| p.starts_with(root) || Some(*p) == root.parent())
        .collect();
    for parent in ancestors.into_iter().rev() {
        match parent.symlink_metadata() {
            Err(exc) if exc.kind() == ErrorKind::NotFound => return Some(None),
            _ => safe_directory(parent)?,
        }
    }
    track_optional(root, path, files)
}
