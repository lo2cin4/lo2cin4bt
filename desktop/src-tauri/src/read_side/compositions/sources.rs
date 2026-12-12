mod candidates;

use std::path::Path;

use bytes::Bytes;
use hyper::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};

use super::{fits_ascii_json, registry, Saved};
use crate::gateway::GatewayResponse;
use crate::read_side::catalog::canonical_json;
use crate::read_side::filesystem::read;
use crate::read_side::ordered_json::{compact, object};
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
                let candidate = query_params(query)?.remove("candidate_id")?;
                if candidate.chars().count() > 256 {
                    return None;
                }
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

    pub(in crate::read_side) fn get(self, root: &Path) -> Option<GatewayResponse> {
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
            } => saved_selection(root, &run, &candidate, benchmark)?,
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

fn saved_selection(root: &Path, run: &str, candidate: &str, benchmark: bool) -> Option<String> {
    let key = digest(serde_json::to_string(&[run, candidate]).ok()?.as_bytes());
    let path = root
        .join("read_side/composition_source")
        .join(format!("{key}.json"));
    let mut evidence = Evidence::new();
    let bytes = read(root, &path, track(root, &path, &mut evidence)?)?;
    #[derive(Deserialize)]
    struct Stored<'a> {
        schema_version: &'a str,
        kind: &'a str,
        run_id: &'a str,
        files: std::collections::HashMap<String, Option<[u64; 6]>>,
        value: &'a RawValue,
    }
    let stored: Stored<'_> = serde_json::from_slice(&bytes).ok()?;
    if stored.schema_version != "desktop_run_projection.v1"
        || stored.kind != "composition_source"
        || stored.run_id != key
    {
        return None;
    }
    let prefix = "outputs/app/";
    let commit = format!("{prefix}result_packages/{run}.json");
    if stored.files.get(&commit)?.is_none() {
        return None;
    }
    for (relative, expected) in stored.files {
        let relative = relative.strip_prefix(prefix)?;
        if !relative_path(relative) {
            return None;
        }
        let path = root.join(relative);
        let generation = track(root, &path, &mut evidence)?;
        if Some(generation.wire()) != expected || path.canonicalize().ok()? != path {
            return None;
        }
    }
    if !unchanged(root, &evidence) {
        return None;
    }
    let body: Value = serde_json::from_str(stored.value.get()).ok()?;
    if body["identity"]["run_id"] != run || body["identity"]["candidate_id"] != candidate {
        return None;
    }
    if !benchmark {
        return Some(stored.value.get().to_owned());
    }
    let selection = crate::read_side::ordered_json::fields(stored.value.get())?;
    let get = |key| {
        selection
            .iter()
            .find(|(name, _)| name == key)
            .and_then(|(_, value)| compact(value.get()))
    };
    object([
        (
            "schema_version",
            "\"composition_benchmark_selection.v1\"".into(),
        ),
        (
            "benchmark",
            object([
                ("kind", "\"saved_strategy_nav\"".into()),
                ("identity", get("identity")?),
            ])?,
        ),
        ("label", "\"Saved strategy NAV comparator\"".into()),
        ("valuation_currency", get("valuation_currency")?),
        ("calendar_id", get("calendar_id")?),
        (
            "availability_policy",
            "\"saved_verified_observation_time_and_valid_until\"".into(),
        ),
    ])
}
