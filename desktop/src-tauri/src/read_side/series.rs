use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use hyper::StatusCode;
use serde_json::{json, Value};

use super::catalog::canonical_json;
use super::filesystem::{file_generation, read, safe_directory, Generation};
use super::metrics::verified_json;
use super::{digest, manifest, Package};

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct SeriesQuery {
    candidates: Vec<String>,
    benchmark: bool,
    limit: usize,
}

impl SeriesQuery {
    pub(super) fn parse(params: &HashMap<String, String>) -> Option<Self> {
        let benchmark = match params
            .get("include_benchmark")
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            None | Some("1" | "true" | "on" | "yes" | "t" | "y") => true,
            Some("0" | "false" | "off" | "no" | "f" | "n") => false,
            _ => return None,
        };
        let limit = match params.get("point_limit") {
            Some(value) => value.parse().ok()?,
            None => 2000,
        };
        if !(1..=10000).contains(&limit) {
            return None;
        }
        let candidates = params.get("candidate_ids").map_or_else(Vec::new, |value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        });
        Some(Self {
            candidates,
            benchmark,
            limit,
        })
    }
}

type Reply = (StatusCode, Bytes);
pub(super) type Evidence = Vec<(PathBuf, Option<Generation>)>;

#[derive(Default)]
pub(super) struct Series {
    entries: HashMap<(String, SeriesQuery), (Evidence, Reply)>,
}

impl Series {
    pub(super) fn get(&mut self, root: &Path, run: &str, query: SeriesQuery) -> Option<Reply> {
        let key = (run.to_owned(), query);
        if let Some((evidence, reply)) = self.entries.get(&key) {
            if unchanged(root, evidence) {
                return Some(reply.clone());
            }
        }
        self.entries.remove(&key);
        let chart = root.join("chart_payloads").join(run);
        let commit = root.join("result_packages").join(format!("{run}.json"));
        let canonical = root
            .join("run_snapshots")
            .join(run)
            .join("canonical_result_bundle.json");
        let index_path = chart.join("metrics_overview_payload.json");
        let mut evidence = Evidence::new();
        let stamp = track(root, &commit, &mut evidence)?;
        let package = manifest(&read(root, &commit, stamp)?, run)?;
        super::track_registry_commit(root, run, &package, &mut evidence)?;
        let stamp = track(root, &canonical, &mut evidence)?;
        let canonical = verified_json(root, &canonical, stamp, &package)?;
        if !matches!(
            canonical["artifact_type"].as_str()?,
            "perpetual_backtest_bundle"
                | "multi_asset_portfolio_matrix_bundle"
                | "cash_spot_bundle"
        ) {
            return None;
        }
        let stamp = track(root, &index_path, &mut evidence)?;
        let index = verified_json(root, &index_path, stamp, &package)?;
        if index["schema_version"] != "metrics_overview_index.v1"
            || index["contract_id"] != "lo2cin4bt.metrics_overview_index.v1"
            || index["run_id"] != run
            || index["payload"]["schema_version"] != "1.32"
            || !index["payload"]["annualization"].is_object()
            || !index["payload"]["strategy_summary"]["time_context"].is_object()
        {
            return None;
        }
        let source = CurveSource {
            root,
            run,
            chart: &chart,
            package: &package,
        };
        let (status, body) = project(&source, &index, &key.1, &canonical, &mut evidence)?;
        if !unchanged(root, &evidence) {
            return None;
        }
        let reply = (status, Bytes::from(serde_json::to_vec(&body).ok()?));
        if self.entries.len() >= 32 {
            self.entries.clear();
        }
        self.entries.insert(key, (evidence, reply.clone()));
        Some(reply)
    }
}

pub(super) fn screenshot_series(root: &Path, run: &str, query: SeriesQuery) -> Option<Reply> {
    let mut source = super::result_reads::Source::open_capture(root, run)?;
    let canonical = source.canonical()?;
    let index = source.metrics_index()?;
    let chart = root.join("chart_payloads").join(run);
    let curve = CurveSource { root, run, chart: &chart, package: source.package() };
    let mut evidence = Evidence::new();
    let (status, value) = project(&curve, &index, &query, &canonical, &mut evidence)?;
    if !source.current() || !unchanged(root, &evidence) {
        return None;
    }
    Some((status, Bytes::from(serde_json::to_vec(&value).ok()?)))
}

pub(super) fn track(root: &Path, path: &Path, evidence: &mut Evidence) -> Option<Generation> {
    track_optional(root, path, evidence)?
}

pub(super) fn track_optional(
    root: &Path,
    path: &Path,
    evidence: &mut Evidence,
) -> Option<Option<Generation>> {
    safe_parents(root, path)?;
    let generation = file_generation(path)?;
    evidence.push((path.to_owned(), generation));
    Some(generation)
}

pub(super) fn unchanged(root: &Path, evidence: &Evidence) -> bool {
    let mut checked = HashSet::new();
    let Some(outputs) = root.parent() else {
        return false;
    };
    evidence.iter().all(|(path, stamp)| {
        if !path.starts_with(root) {
            return false;
        }
        let Some(parent) = path.parent() else {
            return false;
        };
        for directory in parent
            .ancestors()
            .take_while(|p| p.starts_with(root) || *p == outputs)
        {
            if checked.contains(directory) {
                break;
            }
            if safe_directory(directory).is_none() {
                return false;
            }
            checked.insert(directory);
        }
        file_generation(path) == Some(*stamp)
    })
}

fn safe_parents(root: &Path, path: &Path) -> Option<()> {
    if !path.starts_with(root) {
        return None;
    }
    safe_directory(root.parent()?)?;
    for directory in path
        .parent()?
        .ancestors()
        .take_while(|p| p.starts_with(root))
    {
        safe_directory(directory)?;
    }
    Some(())
}

fn project(
    source: &CurveSource<'_>,
    index: &Value,
    query: &SeriesQuery,
    canonical: &Value,
    evidence: &mut Evidence,
) -> Option<(StatusCode, Value)> {
    let items = index["series"].as_array()?;
    if query.candidates.len() > 8 {
        return Some((
            StatusCode::PAYLOAD_TOO_LARGE,
            json!({"error": {
                "code": "metrics_response_budget_exceeded",
                "message": "metrics series request exceeds 8 candidates",
            }}),
        ));
    }
    let mut by_id = HashMap::new();
    for item in items.iter().filter(|item| item.is_object()) {
        let id = match item.get("backtest_id") {
            None | Some(Value::Null) => item.get("series_id"),
            Some(Value::String(s)) if s.is_empty() => item.get("series_id"),
            other => other,
        };
        if let Some(id) = id.filter(|id| !id.is_null()) {
            by_id.insert(id.as_str()?, item);
        }
    }
    if query
        .candidates
        .iter()
        .any(|id| !by_id.contains_key(id.as_str()))
    {
        let message = "metrics series request contains an unknown candidate";
        return Some((
            StatusCode::BAD_REQUEST,
            json!({
                "detail": message,
                "error": {"code": "invalid_request", "message": message},
            }),
        ));
    }
    let series = query
        .candidates
        .iter()
        .map(|id| source.bounded(by_id[id.as_str()], query.limit, evidence))
        .collect::<Option<Vec<_>>>()?;
    let benchmark = if query.benchmark && !index["benchmark_series"].is_null() {
        source.bounded(&index["benchmark_series"], query.limit, evidence)?
    } else {
        Value::Null
    };
    let mut body = json!({
        "schema_version": "metrics_series_payload.v1",
        "contract_id": "lo2cin4bt.metrics_series_payload.v1",
        "run_id": source.run, "series": series, "benchmark_series": benchmark,
        "data_delivery": {
            "schema_version": "metrics_response_budget.v1", "mode": "selected_series",
            "candidate_count": series.len(), "point_limit": query.limit,
            "full_series_included": false, "raw_data_available": true,
        },
    });
    if canonical["artifact_type"] == "cash_spot_bundle" {
        body["candidate_metadata"] = super::cash_series::metadata(
            source.root,
            source.run,
            source.package,
            canonical,
            body["series"].as_array()?,
            evidence,
        )?;
    }
    Some((StatusCode::OK, body))
}

struct CurveSource<'a> {
    root: &'a Path,
    run: &'a str,
    chart: &'a Path,
    package: &'a Package,
}

impl CurveSource<'_> {
    fn bounded(&self, item: &Value, limit: usize, evidence: &mut Evidence) -> Option<Value> {
        let mut out = item.as_object()?.clone();
        let reference = out.remove("data_ref")?;
        let id = reference["series_id"].as_str()?;
        if reference["schema_version"] != "chart_shared_series_ref.v1"
            || reference["kind"] != "chart_xy"
            || id.len() != 64
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return None;
        }
        let path = self.chart.join("shared_series").join(format!("{id}.json"));
        let stamp = track(self.root, &path, evidence)?;
        let envelope = verified_json(self.root, &path, stamp, self.package)?;
        if envelope["schema_version"] != "chart_shared_series.v1"
            || envelope["contract_id"] != "lo2cin4bt.chart_shared_series.v1"
            || envelope["run_id"] != self.run
            || envelope["series_id"] != id
            || envelope["kind"] != "chart_xy"
        {
            return None;
        }
        let data = &envelope["value"];
        let mut canonical = String::new();
        canonical_json(data, &mut canonical)?;
        if digest(canonical.as_bytes()) != id {
            canonical.push_str("\0chart_xy");
            if digest(canonical.as_bytes()) != id {
                return None;
            }
        }
        let x = data["x"].as_array()?;
        let y = data["y"].as_array()?;
        let count = x.len();
        out.extend(data.as_object()?.clone());
        let (mode, returned) = if count <= limit {
            ("full", count)
        } else {
            if limit == 1 || y.len() < count {
                return None;
            }
            let indices = sample_indices(count, limit);
            for (key, values) in [("x", x), ("y", y)] {
                out.insert(
                    key.to_owned(),
                    Value::Array(indices.iter().map(|&i| values[i].clone()).collect()),
                );
            }
            ("uniform_with_terminal_point", limit)
        };
        out.insert(
            "sampling".to_owned(),
            json!({
                "mode": mode, "original_points": count, "returned_points": returned,
            }),
        );
        Some(Value::Object(out))
    }
}

fn sample_indices(count: usize, limit: usize) -> Vec<usize> {
    (0..limit)
        .map(|index| ((index * (count - 1)) as f64 / (limit - 1) as f64).round_ties_even() as usize)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampling_rounds_midpoints_to_even_and_keeps_terminal_point() {
        assert_eq!(sample_indices(6, 3), [0, 2, 5]);
        assert_eq!(sample_indices(8, 3), [0, 4, 7]);
    }
}
