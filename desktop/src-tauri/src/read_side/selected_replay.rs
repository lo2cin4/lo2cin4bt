use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use hyper::StatusCode;
use serde_json::{json, Value};

use super::filesystem::{file_generation, hash, read};
use super::ordered_json::{compact_pydantic, fields, object};
use super::series::{track_optional, unchanged, Evidence};
use super::{digest, manifest, native_response, typed_error, valid_run_id};
use crate::gateway::GatewayResponse;

const ID_MESSAGE: &str = "identity must be a non-empty filename-safe string";
const PERPETUAL: &str = "perpetual_backtest_result.v1";
const CASH: &str = "cash_summary_result.v1";

pub(crate) fn route(path: &str) -> Option<(String, String)> {
    let decoded = percent_encoding::percent_decode_str(path).decode_utf8_lossy();
    let tail = decoded
        .strip_prefix("/api/app/runs/")?
        .strip_suffix("/selected-replay")?;
    let (run, candidate) = tail.split_once("/candidates/")?;
    (!run.is_empty()).then(|| (run.into(), candidate.into()))
}

fn candidate_id(candidate: &str) -> bool {
    candidate.len() <= 256
        && candidate
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && candidate
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

fn key(run: &str, candidate: &str) -> String {
    digest(
        json!({"source_candidate_id":candidate, "source_run_id":run})
            .to_string()
            .as_bytes(),
    )
}

#[derive(Debug)]
pub(crate) struct Rejected(pub &'static str, pub String);

fn rejected(code: &'static str, detail: impl std::fmt::Display) -> Rejected {
    Rejected(code, format!("{code}: {detail}"))
}

fn invalid(detail: impl Into<String>) -> Rejected {
    Rejected("selected_replay_invalid", detail.into())
}

fn confinement(root: &Path, path: &Path) -> bool {
    let Ok(relative) = path.strip_prefix(root) else {
        return false;
    };
    let mut current = root.to_owned();
    if crate::authoring::redirected(&current) {
        return false;
    }
    relative.components().all(|part| {
        let std::path::Component::Normal(part) = part else {
            return false;
        };
        current.push(part);
        !crate::authoring::redirected(&current)
            && (!current.exists()
                || current
                    .canonicalize()
                    .is_ok_and(|resolved| resolved == current))
    })
}

pub(crate) struct Admission {
    root: PathBuf,
    record: Value,
}

fn validate_manifest(raw: &[u8], run: &str) -> Result<super::Package, Rejected> {
    let malformed = |detail: &str| rejected("package_schema", detail);
    let value: Value = serde_json::from_slice(raw).map_err(|error| {
        if std::str::from_utf8(raw).is_err() {
            rejected("package_unavailable", run)
        } else if error.is_syntax() || error.is_eof() {
            malformed(run)
        } else {
            malformed("manifest schema is invalid")
        }
    })?;
    if !value.is_object() {
        return Err(malformed("manifest must be an object"));
    }
    if value["schema_version"] != "result_package_manifest.v1"
        || value["contract_id"] != "lo2cin4bt.result_package.v1"
    {
        return Err(malformed("manifest schema is invalid"));
    }
    if value["status"] != "committed" || value["run_id"] != run {
        return Err(rejected("run_identity", "manifest identity is stale"));
    }
    if !value["candidates"].is_array() || !value["artifacts"].is_array() {
        return Err(malformed("manifest lists are invalid"));
    }
    manifest(raw, run).ok_or_else(|| malformed("manifest schema is invalid"))
}

pub(crate) fn admit(repo: &Path, run: &str, candidate: &str) -> Result<Admission, Rejected> {
    if run.trim().is_empty() {
        return Err(invalid("run_id is required"));
    }
    if matches!(run.trim(), "." | "..") || run.contains(['/', '\\', ':']) {
        return Err(invalid("run_id must be a plain filename-safe identifier"));
    }
    if !valid_run_id(run) {
        return Err(rejected("run_identity", ID_MESSAGE));
    }
    let app = repo.join("outputs/app");
    let root = app
        .canonicalize()
        .map_err(|_| rejected("package_not_committed", run))?;
    if crate::authoring::redirected(&repo.join("outputs")) || crate::authoring::redirected(&app) {
        return Err(rejected("package_path", run));
    }
    let path = root.join("result_packages").join(format!("{run}.json"));
    if !confinement(&root, &path) {
        return Err(rejected("package_path", run));
    }
    let stamp = file_generation(&path)
        .ok_or_else(|| rejected("package_path", run))?
        .ok_or_else(|| rejected("package_not_committed", run))?;
    let raw = read(&root, &path, stamp).ok_or_else(|| rejected("package_unavailable", run))?;
    let package = validate_manifest(&raw, run)?;
    if !candidate_id(candidate) {
        return Err(rejected("candidate_identity", ID_MESSAGE));
    }
    let refs = package
        .candidate_refs
        .get(candidate)
        .ok_or_else(|| rejected("candidate_not_published", candidate))?;
    let records: Vec<_> = package
        .records
        .iter()
        .filter(|row| {
            row["candidate_id"] == candidate
                && row["relative_path"]
                    .as_str()
                    .is_some_and(|path| refs.contains(path))
                && matches!(row["artifact_type"].as_str(), Some(CASH | PERPETUAL))
        })
        .collect();
    let unique = || {
        rejected(
            "source_artifact_invalid",
            "native source result is not uniquely committed",
        )
    };
    let source = records.first().ok_or_else(unique)?;
    if records
        .iter()
        .any(|row| row["artifact_type"] != source["artifact_type"])
    {
        return Err(unique());
    }
    if source["artifact_type"] == CASH {
        return Err(rejected(
            "selected_replay_unavailable",
            "cash Summary has no admitted public producer",
        ));
    }
    if records.len() != 1 {
        return Err(rejected(
            "source_artifact_invalid",
            "candidate artifact is not uniquely committed",
        ));
    }
    let relative = source["relative_path"].as_str().unwrap();
    let artifact = root.join(relative);
    let artifact_error = |code| rejected("source_artifact_invalid", format!("{code}: {relative}"));
    if !confinement(&root, &artifact) {
        return Err(rejected("artifact_path", relative));
    }
    let stamp = file_generation(&artifact)
        .flatten()
        .ok_or_else(|| rejected("artifact_path", relative))?;
    if Some(stamp.size) != source["size_bytes"].as_u64() {
        return Err(artifact_error("artifact_size"));
    }
    let bytes =
        read(&root, &artifact, stamp).ok_or_else(|| artifact_error("artifact_unavailable"))?;
    if source["content_hash"] != format!("sha256:{}", digest(&bytes)) {
        return Err(artifact_error("artifact_hash"));
    }
    if source["row_count"] != 1 {
        return Err(artifact_error("row_count"));
    }
    let result: Value =
        serde_json::from_slice(&bytes).map_err(|_| artifact_error("artifact_schema"))?;
    if result["schema_version"] != source["schema_version"] {
        return Err(artifact_error("artifact_schema"));
    }
    if result["result_materialization"] != "summary_only" {
        return Err(rejected(
            "detail_already_available",
            "candidate already has Full detail",
        ));
    }
    let entry_path = root.join("run_registry").join(format!("{run}.json"));
    let entry = if confinement(&root, &entry_path) {
        fs::read(&entry_path)
            .ok()
            .and_then(|raw| {
                serde_json::from_slice::<Value>(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))
                    .ok()
            })
            .unwrap_or_default()
    } else {
        Value::Null
    };
    let provenance = entry["immutable_provenance"].as_object().ok_or_else(|| {
        rejected(
            "provenance_invalid",
            "immutable_provenance must be an object",
        )
    })?;
    if provenance.is_empty()
        || provenance
            .iter()
            .any(|(key, value)| key.is_empty() || value == "")
    {
        return Err(rejected(
            "provenance_invalid",
            "immutable_provenance contains an empty value",
        ));
    }
    if entry["run_id"] != run || entry["status"] != "completed" {
        return Err(rejected(
            "source_identity_invalid",
            "registry identity is not committed",
        ));
    }
    if provenance.values().any(|value| !value.is_string()) {
        return Err(rejected(
            "provenance_mismatch",
            "request provenance differs from server-derived provenance",
        ));
    }
    let inputs = entry["immutable_inputs"]
        .as_array()
        .filter(|items| !items.is_empty())
        .ok_or_else(|| {
            rejected(
                "immutable_input_unavailable",
                "server registry has no immutable inputs",
            )
        })?;
    let mut verified = Vec::with_capacity(inputs.len());
    for input in inputs {
        if !input.is_object() {
            return Err(rejected(
                "immutable_input_invalid",
                "input descriptor is not an object",
            ));
        }
        let relative = input["relative_path"]
            .as_str()
            .unwrap_or_default()
            .replace('\\', "/");
        let expected = input["content_hash"].as_str().unwrap_or_default();
        let path = root.join(&relative);
        if !super::relative_path(&relative)
            || !expected.starts_with("sha256:")
            || !confinement(&root, &path)
        {
            return Err(rejected(
                "immutable_input_invalid",
                input["relative_path"].as_str().unwrap_or_default(),
            ));
        }
        let actual = file_generation(&path)
            .flatten()
            .and_then(|stamp| hash(&root, &path, stamp))
            .ok_or_else(|| rejected("immutable_input_unavailable", &relative))?;
        if actual != expected {
            return Err(rejected("immutable_input_mismatch", &relative));
        }
        verified.push(json!({"relative_path":relative,"content_hash":actual}));
    }
    let stable_key = key(run, candidate);
    let request_key = digest(
        json!({"artifact_type":PERPETUAL, "immutable_provenance":provenance,
        "source_candidate_id":candidate,"source_run_id":run})
        .to_string()
        .as_bytes(),
    );
    Ok(Admission {
        root,
        record: json!({
            "status":"active","source_run_id":run,"source_candidate_id":candidate,
            "request_key":request_key,"stable_key":stable_key,"immutable_provenance":provenance,
            "immutable_inputs":verified,"source_artifact_relative":relative,"source_artifact_hash":source["content_hash"],
        }),
    })
}

#[derive(Clone)]
pub(crate) struct Attempt {
    root: PathBuf,
    path: PathBuf,
    stage: PathBuf,
    record: Value,
}

fn read_record(root: &Path, path: &Path) -> Result<Option<Value>, Rejected> {
    let display = |code| rejected(code, path.display());
    if !confinement(root, path) {
        return Err(display("stage_path_invalid"));
    }
    match fs::read(path) {
        Ok(raw) => serde_json::from_slice::<Value>(&raw)
            .ok()
            .filter(Value::is_object)
            .map(Some)
            .ok_or_else(|| display("stage_state_invalid")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(display("stage_state_invalid")),
    }
}

impl Admission {
    pub(crate) fn reserve(mut self, batch_id: &str) -> Result<Attempt, Rejected> {
        let run = self.record["source_run_id"].as_str().unwrap();
        let _lock =
            crate::artifact_coordination::package_lock(&self.root, run, Duration::from_secs(30))
                .map_err(|error| invalid(error.to_string()))?;
        let stable = self.record["stable_key"].as_str().unwrap();
        let path = self
            .root
            .join("selected_replay_attempts")
            .join(format!("{stable}.json"));
        let active = read_record(&self.root, &path)?.filter(|record| record["status"] == "active");
        let stage;
        if let Some(active) = active {
            let differs = |keys: &[&str]| keys.iter().any(|key| active[key] != self.record[key]);
            if active["request_key"] != self.record["request_key"] {
                return Err(rejected(
                    "active_identity_conflict",
                    "active source identity has different immutable request",
                ));
            }
            if differs(&[
                "source_run_id",
                "source_candidate_id",
                "stable_key",
                "immutable_provenance",
            ]) {
                return Err(rejected(
                    "active_identity_conflict",
                    "active record identity does not match request",
                ));
            }
            if differs(&["source_artifact_relative", "source_artifact_hash"]) {
                return Err(rejected(
                    "source_artifact_invalid",
                    "active source locator differs from committed artifact",
                ));
            }
            let relative = active["stage_relative"].as_str().unwrap_or_default();
            stage = self.root.join(relative);
            if !super::relative_path(relative) || !confinement(&self.root, &stage) {
                return Err(rejected("stage_path_invalid", relative));
            }
            let request =
                read_record(&self.root, &stage.join("request.json"))?.ok_or_else(|| {
                    rejected(
                        "active_stage_unavailable",
                        "active attempt stage is missing",
                    )
                })?;
            if [
                "status",
                "attempt_id",
                "source_run_id",
                "source_candidate_id",
                "request_key",
                "stable_key",
                "source_artifact_relative",
                "source_artifact_hash",
            ]
            .iter()
            .any(|key| request[key] != active[key])
            {
                return Err(rejected(
                    "active_stage_invalid",
                    "active request record does not match active identity",
                ));
            }
            self.record = active;
        } else {
            let attempt_id = uuid::Uuid::new_v4().simple().to_string();
            let relative = format!("selected_replay_stages/{}/{attempt_id}", &stable[..16]);
            stage = self.root.join(&relative);
            if !confinement(&self.root, &stage) {
                return Err(rejected("stage_path_invalid", relative));
            }
            fs::create_dir_all(stage.parent().unwrap())
                .and_then(|()| fs::create_dir(&stage))
                .map_err(|error| invalid(error.to_string()))?;
            self.record["attempt_id"] = json!(attempt_id);
            self.record["stage_relative"] = json!(relative);
            write_record(
                &self.root,
                &stage.join("status.json"),
                &json!({"status":"active","attempt_id":attempt_id}),
            )?;
        }
        self.record["batch_id"] = json!(batch_id);
        self.record["job_id"] = json!(format!("{batch_id}_01"));
        write_record(&self.root, &stage.join("request.json"), &self.record)?;
        write_record(&self.root, &path, &self.record)?;
        Ok(Attempt {
            root: self.root,
            path,
            stage,
            record: self.record,
        })
    }
}

impl Attempt {
    pub(crate) fn execution_payload(&self) -> Value {
        json!({"app_root": self.root, "stage_relative": self.record["stage_relative"],
            "batch_id": self.record["batch_id"]})
    }

    pub(crate) fn close(&self, status: &str, code: &str, detail: &str) -> Result<(), Rejected> {
        let _lock = crate::artifact_coordination::package_lock(
            &self.root,
            self.record["source_run_id"].as_str().unwrap(),
            Duration::from_secs(30),
        )
        .map_err(|error| invalid(error.to_string()))?;
        let Some(mut record) = read_record(&self.root, &self.path)? else {
            return Ok(());
        };
        if record["batch_id"] != self.record["batch_id"] || record["status"] != "active" {
            return Ok(());
        }
        let diagnostic = json!({"code":code,"detail":detail});
        write_record(
            &self.root,
            &self.stage.join("status.json"),
            &json!({
                "status":status,"attempt_id":record["attempt_id"],"diagnostic":diagnostic,
            }),
        )?;
        record["status"] = json!(status);
        record["diagnostic"] = diagnostic;
        write_record(&self.root, &self.path, &record)
    }
}

fn write_record(root: &Path, path: &Path, record: &Value) -> Result<(), Rejected> {
    if !confinement(root, path) {
        return Err(rejected("stage_path_invalid", path.display()));
    }
    let parent = path.parent().unwrap();
    let temporary = parent.join(format!(".{}.tmp", uuid::Uuid::new_v4().simple()));
    let result = (|| -> io::Result<()> {
        fs::create_dir_all(parent)?;
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        let encoded = serde_json::to_vec_pretty(record)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, path)
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&temporary);
        return Err(invalid(error.to_string()));
    }
    Ok(())
}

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
    if !candidate_id(candidate) {
        return conflict(
            "candidate_identity: identity must be a non-empty filename-safe string".into(),
        );
    }
    if !package.candidate_refs.contains_key(candidate) {
        return conflict(format!("candidate_not_published: {candidate}"));
    }
    let stable = key(run, candidate);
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

#[cfg(test)]
pub(crate) fn fixture(repo: &Path, run: &str, candidate: &str, materialization: &str, kind: &str) {
    let root = repo.join("outputs/app");
    for directory in ["result_packages", "run_registry", "run_snapshots"] {
        fs::create_dir_all(root.join(directory)).unwrap();
    }
    let artifact = format!("run_snapshots/{run}.json");
    let result = serde_json::to_vec(
        &json!({"schema_version":kind,"result_materialization":materialization}),
    )
    .unwrap();
    fs::write(root.join(&artifact), &result).unwrap();
    let inputs = format!("run_snapshots/{run}-inputs.json");
    fs::write(root.join(&inputs), b"{}").unwrap();
    fs::write(root.join("run_registry").join(format!("{run}.json")), json!({
        "run_id":run,"status":"completed","immutable_provenance":{"native_sha256":"test"},
        "immutable_inputs":[{"relative_path":inputs,"content_hash":format!("sha256:{}", digest(b"{}"))}],
    }).to_string()).unwrap();
    fs::write(root.join("result_packages").join(format!("{run}.json")), json!({
        "schema_version":"result_package_manifest.v1","contract_id":"lo2cin4bt.result_package.v1",
        "run_id":run,"status":"committed","workflow":"backtest",
        "candidates":[{"candidate_id":candidate,"artifact_refs":[artifact]}],
        "artifacts":[{"relative_path":artifact,"candidate_id":candidate,"artifact_type":kind,
            "schema_version":kind,"content_hash":format!("sha256:{}",digest(&result)),
            "row_count":1,"size_bytes":result.len()}],
    }).to_string()).unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unpublished_ineligible_and_unsafe_replay_sources() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        fixture(
            repo,
            "summary",
            "strategy:matrix:fixed",
            "summary_only",
            PERPETUAL,
        );
        fixture(repo, "full", "strategy:matrix:fixed", "full", PERPETUAL);
        fixture(repo, "cash", "strategy:matrix:fixed", "summary_only", CASH);
        for (run, candidate, code, detail) in [
            (
                "missing",
                "missing",
                "package_not_committed",
                "package_not_committed: missing",
            ),
            (
                "summary",
                "missing",
                "candidate_not_published",
                "candidate_not_published: missing",
            ),
            (
                "summary",
                "../outside",
                "candidate_identity",
                "candidate_identity:",
            ),
            (
                "../outside",
                "missing",
                "selected_replay_invalid",
                "plain filename-safe",
            ),
            ("NUL", "missing", "run_identity", "run_identity:"),
            (
                "summary",
                &"x".repeat(257),
                "candidate_identity",
                "candidate_identity:",
            ),
            (
                "full",
                "strategy:matrix:fixed",
                "detail_already_available",
                "already has Full detail",
            ),
            (
                "cash",
                "strategy:matrix:fixed",
                "selected_replay_unavailable",
                "cash Summary",
            ),
        ] {
            let error = admit(repo, run, candidate)
                .err()
                .expect("invalid replay admitted");
            assert_eq!(error.0, code);
            assert!(error.1.contains(detail), "{}", error.1);
        }
        assert_eq!(
            route("/api/app/runs/summary/candidates/strategy%3Amatrix%3Afixed/selected-replay"),
            Some(("summary".into(), "strategy:matrix:fixed".into()))
        );
    }
}
