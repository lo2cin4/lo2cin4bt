mod candidates;

use std::path::Path;

use bytes::Bytes;
use hyper::StatusCode;
use serde::Serialize;
use serde_json::{json, Value};

use super::{fits_ascii_json, registry, Saved};
use crate::gateway::GatewayResponse;
use crate::read_side::catalog::canonical_json;
use crate::read_side::filesystem::{hash, read, safe_directory};
use crate::read_side::ordered_json::object;
use crate::read_side::series::{track, unchanged, Evidence};
use crate::read_side::{digest, native_response, query_params, relative_path, valid_run_id};

pub(in crate::read_side) enum SourceQuery {
    Analysis(String),
    ImportedBenchmark(String),
    Saved {
        run: String,
        candidate: String,
        benchmark: bool,
    },
    Candidates {
        run: String,
        query: String,
        page: usize,
        size: usize,
    },
}

impl SourceQuery {
    pub(in crate::read_side) fn parse(parts: &[&str], query: &str) -> Option<Self> {
        Some(match parts {
            ["analysis", "sources", run, "selection"] => Self::Analysis((*run).into()),
            ["benchmarks", id, "selection"] => Self::ImportedBenchmark((*id).into()),
            ["benchmarks", "sources", run, "selection"] | ["sources", run, "selection"] => {
                let candidate = query_params(query)
                    .and_then(|mut params| params.remove("candidate_id"))
                    .unwrap_or_default();
                Self::Saved {
                    run: (*run).into(),
                    candidate,
                    benchmark: parts[0] == "benchmarks",
                }
            }
            ["sources", run, "candidates"] => {
                let mut params = query_params(query)?;
                let query = params.remove("q").unwrap_or_default();
                let page = params
                    .get("page")
                    .map_or(Some(1), |value| value.trim().parse().ok())?;
                let size = params
                    .get("page_size")
                    .map_or(Some(10), |value| value.trim().parse().ok())?;
                if query.chars().count() > 200 || page == 0 || !matches!(size, 10 | 20 | 50) {
                    return None;
                }
                Self::Candidates {
                    run: (*run).into(),
                    query,
                    page,
                    size,
                }
            }
            _ => return None,
        })
    }

    pub(in crate::read_side) fn get(
        self,
        repo: &Path,
        root: &Path,
        selections: &std::sync::Mutex<SourceSelections>,
    ) -> Option<GatewayResponse> {
        let run = match &self {
            Self::ImportedBenchmark(id) => {
                if !valid_run_id(id) {
                    return composition_error(
                        StatusCode::BAD_REQUEST,
                        "composition_benchmark_request_invalid",
                        "Invalid immutable benchmark selection",
                    );
                }
                let value = crate::benchmark_catalog::retained_selection(root, id)?;
                let benchmark = &value["benchmark"];
                let identity = object(
                    ["kind", "benchmark_id", "attestation_content_hash"]
                        .into_iter()
                        .map(|key| (key, benchmark[key].to_string())),
                )?;
                let body = object([
                    ("schema_version", value["schema_version"].to_string()),
                    ("benchmark", identity),
                    ("label", value["label"].to_string()),
                    ("provenance_kind", value["provenance_kind"].to_string()),
                    (
                        "valuation_currency",
                        value["valuation_currency"].to_string(),
                    ),
                    ("calendar_id", value["calendar_id"].to_string()),
                    ("coverage_start_ms", value["coverage_start_ms"].to_string()),
                    ("coverage_end_ms", value["coverage_end_ms"].to_string()),
                ])?;
                return Some(native_response(StatusCode::OK, Bytes::from(body)));
            }
            Self::Analysis(run) | Self::Saved { run, .. } | Self::Candidates { run, .. } => run,
        };
        if !valid_run_id(run) {
            return invalid_run();
        }
        let body = match self {
            Self::Analysis(run) => analysis_selection(root, &run)?,
            Self::Saved {
                run,
                candidate,
                benchmark,
            } => {
                if candidate.trim().is_empty() || candidate.len() > 256 {
                    return composition_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "source_identity_invalid",
                        "Invalid composition candidate identity",
                    );
                }
                let result = selections.lock().ok().and_then(|mut reads| {
                    reads.saved_selection(repo, root, &run, &candidate, benchmark)
                });
                return result.or_else(|| {
                    composition_error(
                        StatusCode::CONFLICT,
                        "source_provenance_missing",
                        "Source evidence was unavailable or changed during selection.",
                    )
                });
            }
            Self::Candidates {
                run,
                query,
                page,
                size,
            } => candidates::page(root, &run, &query, page, size)?,
            Self::ImportedBenchmark(_) => unreachable!(),
        };
        Some(native_response(StatusCode::OK, Bytes::from(body)))
    }
}

pub(super) fn invalid_run() -> Option<GatewayResponse> {
    composition_error(
        StatusCode::CONFLICT,
        "source_identity_invalid",
        "Invalid composition run identity",
    )
}

pub(super) fn composition_error(
    status: StatusCode,
    code: &str,
    message: &str,
) -> Option<GatewayResponse> {
    #[derive(Serialize)]
    struct Error<'a> {
        code: &'a str,
        message: &'a str,
    }
    Some(native_response(
        status,
        Bytes::from(
            serde_json::to_vec(&std::collections::BTreeMap::from([(
                "error",
                Error { code, message },
            )]))
            .ok()?,
        ),
    ))
}

fn analysis_selection(root: &Path, run: &str) -> Option<String> {
    let mut files = Evidence::new();
    let saved = Saved::load(root, run, &mut files)?;
    if saved.analysis() || files.first()?.1?.size > 16 * 1024 * 1024 {
        return None;
    }
    let manifest = &saved.body;
    let keys = [
        "schema_version",
        "run_id",
        "config",
        "identities",
        "weights_bps",
        "start_time_ms",
        "end_time_ms",
        "observation_count",
        "metric_contract_version",
        "artifacts",
    ];
    let mut hash_fields = json!({"identity_algorithm":"strategy_composition_output_identity.v1"});
    for key in keys {
        hash_fields[key] = manifest[key].clone();
    }
    let mut canonical = String::new();
    canonical_json(&hash_fields, &mut canonical)?;
    let output_hash = format!("sha256:{}", digest(canonical.as_bytes()));
    let identity = object([
        ("run_id", serde_json::to_string(run).ok()?),
        (
            "composition_output_hash",
            serde_json::to_string(&output_hash).ok()?,
        ),
        (
            "manifest_content_hash",
            serde_json::to_string(&saved.hash).ok()?,
        ),
        (
            "result_package_hash",
            serde_json::to_string(&saved.package_hash).ok()?,
        ),
        (
            "metric_contract_version",
            serde_json::to_string(manifest["metric_contract_version"].as_str()?).ok()?,
        ),
    ])?;
    let window = object([
        (
            "start_time_ms",
            manifest["start_time_ms"].as_i64()?.to_string(),
        ),
        ("end_time_ms", manifest["end_time_ms"].as_i64()?.to_string()),
    ])?;
    if !unchanged(root, &files) {
        return None;
    }
    object([
        (
            "schema_version",
            "\"strategy_composition_analysis_selection.v2\"".into(),
        ),
        ("saved_composition_identity", identity),
        ("available_window", window),
        ("interval_boundary", "\"left_open_right_closed\"".into()),
        (
            "initial_allocation_fee_policy",
            "\"no_initial_allocation_fee\"".into(),
        ),
    ])
}

#[derive(Default)]
pub(in crate::read_side) struct SourceSelections {
    selection_pins: std::collections::HashMap<std::path::PathBuf, String>,
}

impl SourceSelections {
    fn saved_selection(
        &mut self,
        repo: &Path,
        root: &Path,
        run: &str,
        candidate: &str,
        benchmark: bool,
    ) -> Option<GatewayResponse> {
        let key = digest(&serde_json::to_vec(&[run, candidate]).ok()?);
        let path = root
            .join("read_side/composition_source")
            .join(format!("{key}.json"));
        // A projection is writable, unlike a committed package. Trust only bytes
        // pinned after verification in this process. Reverify on restart or move.
        let cached = self
            .selection_pins
            .get(&path)
            .and_then(|pin| cached_selection(root, &path, pin));
        let selection = if let Some(value) = cached {
            value
        } else {
            // Full table verification can exceed the compiler's 15-second
            // metadata budget. Use the same service transport as admission.
            let reply = crate::strategy_compiler::mutating_operation(
                repo,
                "desktop_composition_source_selection",
                json!({"repo_root":repo,"run_id":run,"candidate_id":candidate}),
                || false,
                |_| {},
            )
            .ok()?;
            let value = &reply["body"];
            let status = reply["status"].as_u64()?;
            if matches!(status, 409 | 422) {
                return composition_error(
                    StatusCode::from_u16(status as u16).ok()?,
                    value["error"]["code"].as_str()?,
                    value["error"]["message"].as_str()?,
                );
            }
            if status != 200
                || value["schema_version"] != "strategy_composition_source_selection.v1"
                || value["identity"]["run_id"] != run
                || value["identity"]["candidate_id"] != candidate
            {
                return None;
            }
            let pin = publish_selection(root, &path, run, &key, &reply)?;
            if self.selection_pins.len() >= 256 {
                self.selection_pins.clear();
            }
            self.selection_pins.insert(path, pin);
            value.clone()
        };
        let body = if benchmark {
            json!({
                "schema_version":"composition_benchmark_selection.v1",
                "benchmark":{"kind":"saved_strategy_nav","identity":selection["identity"]},
                "label":"Saved strategy NAV comparator",
                "valuation_currency":selection["valuation_currency"],
                "calendar_id":selection["calendar_id"],
                "availability_policy":"saved_verified_observation_time_and_valid_until"
            })
        } else {
            selection
        };
        Some(native_response(
            StatusCode::OK,
            Bytes::from(body.to_string()),
        ))
    }
}

fn cached_selection(root: &Path, path: &Path, pin: &str) -> Option<Value> {
    let mut evidence = Evidence::new();
    let bytes = read(root, path, track(root, path, &mut evidence)?)?;
    if digest(&bytes) != pin {
        return None;
    }
    let mut stored: Value = serde_json::from_slice(&bytes).ok()?;
    for (relative, expected) in stored["files"].as_object()? {
        let file = root.join(relative.strip_prefix("outputs/app/")?);
        let generation = track(root, &file, &mut evidence)?;
        if json!(generation.wire()) != *expected || file.canonicalize().ok()? != file {
            return None;
        }
    }
    unchanged(root, &evidence).then(|| stored["value"].take())
}

fn publish_selection(
    root: &Path,
    path: &Path,
    run: &str,
    key: &str,
    reply: &Value,
) -> Option<String> {
    use std::io::Write;

    let proofs = reply["files"].as_object()?;
    let commit = format!("result_packages/{run}.json");
    let registry = format!("run_registry/{run}.json");
    let prefix = format!("run_snapshots/{run}/");
    proofs.get(&commit)?;
    let mut evidence = Evidence::new();
    let mut files = serde_json::Map::new();
    for (relative, expected) in proofs {
        if !relative_path(relative)
            || !(relative == &commit || relative == &registry || relative.starts_with(&prefix))
        {
            return None;
        }
        let file = root.join(relative);
        let stamp = track(root, &file, &mut evidence)?;
        // Bind the generation to the exact bytes read by the engine, including
        // changes between the engine reply and this process opening the file.
        if hash(root, &file, stamp)? != expected.as_str()? {
            return None;
        }
        files.insert(format!("outputs/app/{relative}"), json!(stamp.wire()));
    }
    let bytes = serde_json::to_vec(&json!({
        "schema_version":"desktop_run_projection.v1","kind":"composition_source",
        "run_id":key,"files":files,"value":reply["body"]
    }))
    .ok()?;
    let directory = path.parent()?;
    for dir in [directory.parent()?, directory] {
        match std::fs::create_dir(dir) {
            Ok(()) => (),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(_) => return None,
        }
        safe_directory(dir)?;
        if dir.canonicalize().ok()? != dir {
            return None;
        }
    }
    let mut temp = tempfile::NamedTempFile::new_in(directory).ok()?;
    temp.write_all(&bytes).ok()?;
    temp.as_file().sync_all().ok()?;
    if !unchanged(root, &evidence) {
        return None;
    }
    temp.persist(path).ok()?;
    unchanged(root, &evidence).then(|| digest(&bytes))
}
