mod backtests;
mod cash_series;
mod catalog;
mod compositions;
pub(crate) mod factors;
mod filesystem;
mod metrics;
mod ordered_json;
mod parameter_matrix;
pub(crate) use parameter_matrix::valid_template;
mod result_reads;
mod result_responses;
#[path = "../../../rust/saved_result_path.rs"]
mod saved_result_path;
pub(crate) use saved_result_path::relative_path;
mod registry;
mod screenshot_capture;
pub(crate) mod selected_replay;
mod series;
mod wfa;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::Full;
use hyper::{Method, StatusCode, Uri};
use percent_encoding::percent_decode_str;
use serde_json::Value;
use crate::strategy_sources::{content_hash, digest};

use self::catalog::{Catalog, CatalogQuery};
use self::filesystem::{file_generation, read, safe_directory, Generation};
use self::metrics::Overviews;
pub(crate) use self::registry::CommandProjection;
pub(crate) use self::screenshot_capture::{screenshot_read, screenshot_selection};
use self::registry::Registry;
use self::series::{Series, SeriesQuery};
use self::wfa::Dashboards;
use crate::gateway::{response, GatewayResponse};

const APP: &str = "/api/app/";
const CATALOG: &str = "/api/app/compositions/catalog";

#[derive(Default)]
pub(crate) struct ReadSide {
    catalog: Arc<Mutex<Catalog>>,
    reviews: Arc<Mutex<Reviews>>,
    overviews: Arc<Mutex<Overviews>>,
    series: Arc<Mutex<Series>>,
    dashboards: Arc<Mutex<Dashboards>>,
    compositions: Arc<Mutex<compositions::Compositions>>,
    source_selections: Arc<Mutex<compositions::SourceSelections>>,
    registry: Arc<Mutex<Registry>>,
    result_reads: Arc<Mutex<result_reads::ResultReads>>,
    result_responses: Arc<Mutex<result_responses::Responses>>,
    account_reader: Arc<crate::strategy_compiler::Compiler>,
}

impl ReadSide {
    pub(crate) async fn get(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &hyper::HeaderMap,
        root: &Path,
    ) -> Option<GatewayResponse> {
        if method != Method::GET {
            return None;
        }
        if let Some(reply) = self.projected_response(method, uri, headers, root, Bytes::new()).await {
            return Some(reply);
        }
        if let Some(reply) = screenshot_capture::native_account_read(uri, root).await {
            return Some(reply);
        }
        let route = Route::parse(uri)?;
        if matches!(route, Route::Download(..) | Route::BacktestDownload(..) | Route::MatrixDetail(_, _, true)) && headers.contains_key(hyper::header::RANGE) {
            return Some(crate::gateway::error(StatusCode::RANGE_NOT_SATISFIABLE, "Download the complete file."));
        }
        if matches!(route, Route::MetricsRuns) {
            if let Ok(registry) = self.registry.try_lock() {
                if let Ok(repo) = root.canonicalize() {
                    if let Some(body) = registry.warm_metrics_bytes(&repo) {
                        return Some(native_response(StatusCode::OK, body));
                    }
                }
            }
        }
        let catalog = Arc::clone(&self.catalog);
        let reviews = Arc::clone(&self.reviews);
        let overviews = Arc::clone(&self.overviews);
        let series = Arc::clone(&self.series);
        let dashboards = Arc::clone(&self.dashboards);
        let compositions = Arc::clone(&self.compositions);
        let source_selections = Arc::clone(&self.source_selections);
        let registry = Arc::clone(&self.registry);
        let result_reads = Arc::clone(&self.result_reads);
        let account_reader = Arc::clone(&self.account_reader);
        let root = root.to_owned();
        tokio::task::spawn_blocking(move || {
            let repo = root.canonicalize().ok()?;
            let root = repo.join("outputs/app");
            let no_store = matches!(&route, Route::Composition(_, compositions::View::AiReadable));
            let body = match route {
                Route::Composition(run, view) => compositions.lock().ok()?.get(&repo, &root, &run, view),
                Route::CompositionSource(query) => return query.get(&repo, &root, &source_selections),
                Route::BacktestDownload(run, candidate, raw) => return backtests::download(&root, &run, &candidate, raw),
                Route::MatrixDetail(run, candidate, raw) => return screenshot_capture::matrix_detail(&root, &run, &candidate, raw),
                Route::AccountSection(run, candidate, section, query) => {
                    let source = result_reads::Source::open(&root, &run)?;
                    if !source.has_candidate(&candidate) {
                        return None;
                    }
                    let page = account_reader.operation(&repo, "desktop_account_section",
                        serde_json::json!({"app_root":root, "run_id":run, "candidate_id":candidate,
                            "section":section, "query":query}))?;
                    if !source.current() || page["run_id"] != run || page["candidate_id"] != candidate || page["section"] != section {
                        return None;
                    }
                    Some(Bytes::from(serde_json::to_vec(&page).ok()?))
                }
                Route::Download(run, role) => return compositions::download(&root, &run, &role),
                Route::Export(run) => {
                    if !valid_run_id(&run) {
                        return compositions::invalid_export();
                    }
                    let bytes = compositions.lock().ok()?.get(&repo, &root, &run, compositions::View::Export)?;
                    let mut reply = native_response(StatusCode::OK, bytes);
                    reply.headers_mut().insert(hyper::header::CONTENT_DISPOSITION, hyper::header::HeaderValue::from_static(
                        "attachment; filename=\"composition-metrics.json\""
                    ));
                    return Some(reply);
                }
                Route::Replay(run, candidate) => return selected_replay::status(&root, &run, &candidate),
                Route::Catalog(query) => catalog.lock().ok()?.get(&root, &query),
                Route::AiReadable(run) => reviews.lock().ok()?.get(&root, &run),
                Route::MetricsHeader(run) => metrics::navigation_header(&root, &run),
                Route::MetricsOverview(run) => overviews.lock().ok()?.get(&root, &run),
                Route::MetricsSeries(run, query) => {
                    let (status, body) = series.lock().ok()?.get(&root, &run, query)?;
                    return Some(native_response(status, body));
                }
                Route::WfaDashboard(run) => dashboards.lock().ok()?.get(&root, &run),
                Route::Result(query) => result_reads.lock().ok()?.get(&repo, query),
                Route::MetricsRuns => registry.lock().ok()?.metrics_bytes(&repo),
                Route::WfaRuns => registry.lock().ok()?.wfa_bytes(&repo),
            }?;
            let mut reply = native_response(StatusCode::OK, body);
            if no_store {
                reply.headers_mut().insert(hyper::header::CACHE_CONTROL, hyper::header::HeaderValue::from_static("no-store"));
            }
            Some(reply)
        })
        .await
        .ok()?
    }

    pub(crate) async fn review_preview(
        &self,
        uri: &Uri,
        headers: &hyper::HeaderMap,
        root: &Path,
        body: &Bytes,
    ) -> Option<GatewayResponse> {
        let query = result_reads::Query::preview(uri.path(), body.clone())?;
        if !parameter_matrix::valid_preview(body) {
            return None;
        }
        if let Some(reply) = self.projected_response(&Method::POST, uri, headers, root, body.clone()).await {
            return Some(reply);
        }
        let cache = Arc::clone(&self.result_reads);
        let root = root.to_owned();
        let reply = tokio::task::spawn_blocking(move || {
            cache.lock().ok()?.get(&root.canonicalize().ok()?, query)
        }).await.ok()??;
        Some(native_response(StatusCode::OK, reply))
    }

    async fn projected_response(
        &self,
        method: &Method,
        uri: &Uri,
        headers: &hyper::HeaderMap,
        root: &Path,
        body: Bytes,
    ) -> Option<GatewayResponse> {
        // Matrix views depend on mutable review rules, never a cached HTTP projection.
        if uri.path().ends_with("/parameter-matrix") || uri.path().ends_with("/parameter-matrix/review-preview") {
            return None;
        }
        let key = result_responses::RequestKey::parse(method, uri)?;
        if !key.admits(headers) {
            return None;
        }
        let cache = Arc::clone(&self.result_responses);
        let root = root.to_owned();
        let method = method.clone();
        tokio::task::spawn_blocking(move || {
            cache.lock().ok()?.get(&root.canonicalize().ok()?, &key, &method, &body)
        }).await.ok()?
    }

    pub(crate) async fn command(&self, root: &Path) -> Option<CommandProjection> {
        let registry = Arc::clone(&self.registry);
        let root = root.to_owned();
        tokio::task::spawn_blocking(move || {
            registry.lock().ok()?.command(&root.canonicalize().ok()?)
        })
        .await
        .ok()?
    }
}

pub(crate) fn accepts_review_preview(uri: &Uri) -> bool {
    result_reads::Query::preview(uri.path(), Bytes::new()).is_some()
}

pub(crate) fn native_response(status: StatusCode, body: Bytes) -> GatewayResponse {
    let mut reply = response(status, "application/json", Full::new(body));
    reply.headers_mut().insert(
        "x-lo2cin4bt-read-side",
        hyper::header::HeaderValue::from_static("native"),
    );
    reply
}

pub(crate) fn typed_error(status: StatusCode, code: &str, message: &str) -> Option<GatewayResponse> {
    #[derive(serde::Serialize)]
    struct Error<'a> {
        code: &'a str,
        message: &'a str,
    }
    #[derive(serde::Serialize)]
    struct Body<'a> {
        error: Error<'a>,
        detail: &'a str,
    }
    let body = Body { error: Error { code, message }, detail: message };
    Some(native_response(status, Bytes::from(serde_json::to_vec(&body).ok()?)))
}

enum Route {
    AccountSection(String, String, String, HashMap<String, String>),
    Catalog(CatalogQuery),
    Composition(String, compositions::View),
    CompositionSource(compositions::SourceQuery),
    Download(String, String),
    BacktestDownload(String, String, bool),
    MatrixDetail(String, String, bool),
    Export(String),
    Replay(String, String),
    MetricsHeader(String),
    AiReadable(String),
    MetricsOverview(String),
    MetricsSeries(String, SeriesQuery),
    WfaDashboard(String),
    MetricsRuns,
    WfaRuns,
    Result(result_reads::Query),
}

impl Route {
    fn parse(uri: &Uri) -> Option<Self> {
        if uri.path() == CATALOG {
            return Some(Self::Catalog(CatalogQuery::parse(
                uri.query().unwrap_or(""),
            )?));
        }
        let path = uri.path().strip_prefix(APP)?;
        let decoded = percent_decode_str(path).decode_utf8().ok()?;
        if let Some(replay) = decoded.strip_prefix("runs/").and_then(|tail| tail.strip_suffix("/selected-replay")) {
            let (run, candidate) = replay.split_once("/candidates/")?;
            return (!run.is_empty() && !run.contains('/')).then(|| Self::Replay(run.into(), candidate.into()));
        }
        if let Some(tail) = path.strip_prefix("backtests/") {
            let parts = tail.split('/').collect::<Vec<_>>();
            if let [run, candidate, "sections", section @ ("cash_valuation" | "cash_financial_events"
                | "cash_orders" | "cash_fills" | "cash_trade_cycles" | "perpetual_orders" | "perpetual_fills"
                | "perpetual_trade_cycles" | "perpetual_account_history" | "perpetual_valuation_series")] = parts.as_slice() {
                let raw = uri.query().unwrap_or_default();
                let params = query_params(raw)?;
                if !valid_run_id(run) || raw.len() > 4096 || params.len() != raw.split('&').filter(|p| !p.is_empty()).count() {
                    return None;
                }
                return Some(Self::AccountSection((*run).into(), result_reads::candidate_id(candidate)?, (*section).into(), params));
            }
            if let [run, candidate, suffix @ ("export.csv" | "export.raw")] = parts.as_slice() {
                if !valid_run_id(run) { return None; }
                return Some(Self::BacktestDownload((*run).into(), result_reads::candidate_id(candidate)?, *suffix == "export.raw"));
            }
        }
        if let Some(tail) = path.strip_prefix("metrics/") {
            let parts = tail.split('/').collect::<Vec<_>>();
            if let [run, "parameter-matrix", "candidates", candidate, "detail", rest @ ..] = parts.as_slice() {
                if !valid_run_id(run) || !matches!(rest, [] | ["raw"]) {
                    return None;
                }
                return Some(Self::MatrixDetail((*run).into(), result_reads::candidate_id(candidate)?, !rest.is_empty()));
            }
        }
        if let Some(query) = result_reads::Query::parse(path, uri.query().unwrap_or("")) {
            return Some(Self::Result(query));
        }
        if let Some(rest) = decoded.strip_prefix("compositions/") {
            let parts: Vec<_> = rest.split('/').collect();
            if parts.iter().any(|part| part.is_empty()) {
                return None;
            }
            if let [run, "tables", role, "download"] = parts.as_slice() {
                let params = query_params(uri.query().unwrap_or(""))?;
                if params.get("format").is_some_and(|format| format != "parquet") {
                    return None;
                }
                return Some(Self::Download((*run).into(), (*role).into()));
            }
            if let [run, "export"] = parts.as_slice() {
                return Some(Self::Export((*run).into()));
            }
            if let Some(source) = compositions::SourceQuery::parse(&parts, uri.query().unwrap_or("")) {
                return Some(Self::CompositionSource(source));
            }
        }
        if let Some(path) = path.strip_prefix("compositions/") {
            let (run, view) = compositions::View::parse(path, uri.query().unwrap_or(""))?;
            return Some(Self::Composition(run.to_owned(), view));
        }
        match path {
            "wfa/runs" => return Some(Self::WfaRuns),
            "metrics/runs" => return Some(Self::MetricsRuns),
            _ => {}
        }
        if let Some(run) = path.strip_prefix("ai-readable/") {
            return valid_run_id(run).then(|| Self::AiReadable(run.to_owned()));
        }
        if let Some(run) = path
            .strip_prefix("wfa/")
            .and_then(|p| p.strip_suffix("/dashboard"))
        {
            return valid_run_id(run).then(|| Self::WfaDashboard(run.to_owned()));
        }
        if let Some(run) = path
            .strip_prefix("metrics/")
            .and_then(|p| p.strip_suffix("/series"))
        {
            if !valid_run_id(run) {
                return None;
            }
            return Some(Self::MetricsSeries(
                run.to_owned(),
                SeriesQuery::parse(&query_params(uri.query().unwrap_or(""))?)?,
            ));
        }
        let run = path.strip_prefix("metrics/")?.strip_suffix("/overview")?;
        let params = query_params(uri.query().unwrap_or(""))?;
        if !valid_run_id(run) {
            return None;
        }
        match params.get("projection").map(String::as_str) {
            Some("header") => Some(Self::MetricsHeader(run.into())),
            None | Some("full") => Some(Self::MetricsOverview(run.into())),
            _ => None,
        }
    }
}

pub(crate) fn valid_run_id(run: &str) -> bool {
    let device = run.split('.').next().unwrap_or("").to_ascii_uppercase();
    !matches!(device.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        && !((device.starts_with("COM") || device.starts_with("LPT"))
            && device.len() == 4
            && matches!(device.as_bytes()[3], b'1'..=b'9'))
        && run.len() <= 255
        && run
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && !run.ends_with('.')
        && run
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c))
}

fn decode(bytes: &[u8]) -> Option<Value> {
    serde_json::from_slice(bytes).ok()
}

// serde_json can round oversized integers to f64. A projection may only
// interpret values whose integer representation survives both JSON decoders.
fn exact_json_numbers(raw: &[u8]) -> Option<()> {
    let mut pos = 0;
    while let Some(byte) = raw.get(pos) {
        match byte {
            b'"' => {
                pos += 1;
                while let Some(byte) = raw.get(pos) {
                    pos += 1;
                    match byte {
                        b'"' => break,
                        b'\\' => pos += 1,
                        _ => {}
                    }
                }
            }
            b'-' | b'0'..=b'9' => {
                let start = pos;
                pos += 1;
                while raw
                    .get(pos)
                    .is_some_and(|digit| digit.is_ascii_digit() || b".eE+-".contains(digit))
                {
                    pos += 1;
                }
                let number = &raw[start..pos];
                if !number.iter().any(|c| b".eE".contains(c)) {
                    let text = std::str::from_utf8(number).ok()?;
                    if text == "-0"
                        || (text.parse::<i64>().is_err() && text.parse::<u64>().is_err())
                    {
                        return None;
                    }
                }
            }
            _ => pos += 1,
        }
    }
    Some(())
}

struct Package {
    workflow: String,
    registry_commit_hash: Option<String>,
    candidate_count: usize,
    // Keep only the artifact records used by these routes.
    records: Vec<Value>,
    candidate_refs: HashMap<String, HashSet<String>>,
}

fn manifest(raw: &[u8], run: &str) -> Option<Package> {
    let value = decode(raw)?;
    if value["schema_version"] != "result_package_manifest.v1"
        || value["contract_id"] != "lo2cin4bt.result_package.v1"
        || value["status"] != "committed"
        || value["run_id"] != run
    {
        return None;
    }
    let candidates = value["candidates"].as_array()?;
    let mut ids = HashSet::with_capacity(candidates.len());
    let mut candidate_refs = HashMap::with_capacity(candidates.len());
    for candidate in candidates {
        let id = candidate["candidate_id"].as_str()?;
        if id.len() > 256
            || !id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c))
            || !ids.insert(id)
        {
            return None;
        }
        let mut refs = HashSet::new();
        for reference in candidate["artifact_refs"].as_array()? {
            let path = reference.as_str()?;
            if !refs.insert(path.to_owned()) {
                return None;
            }
        }
        candidate_refs.insert(id.to_owned(), refs);
    }
    let mut paths = HashSet::new();
    let mut records = Vec::new();
    for record in value["artifacts"].as_array()? {
        let path = record["relative_path"].as_str()?;
        if !relative_path(path)
            || !paths.insert(path)
            || record["artifact_type"].as_str()?.is_empty()
            || record["schema_version"].as_str()?.is_empty()
            || !record["content_hash"].as_str()?.starts_with("sha256:")
            || record["row_count"].as_u64().is_none()
            || record["size_bytes"].as_u64().is_none()
            || (!record["candidate_id"].is_null()
                && !ids.contains(record["candidate_id"].as_str()?))
        {
            return None;
        }
        records.push(record.clone());
    }
    if !candidate_refs.values().flatten().all(|path| paths.contains(path.as_str())) {
        return None;
    }
    Some(Package {
        workflow: value["workflow"].as_str()?.to_owned(),
        registry_commit_hash: match value.get("registry_commit_hash") {
            Some(hash) => Some(hash.as_str()?.to_owned()),
            None => None,
        },
        candidate_count: candidates.len(),
        records,
        candidate_refs,
    })
}

fn track_registry_commit(root: &Path, run: &str, package: &Package, evidence: &mut series::Evidence) -> Option<()> {
    if let Some(hash) = &package.registry_commit_hash {
        let path = root.join("run_registry").join(format!("{run}.json"));
        let stamp = series::track(root, &path, evidence)?;
        let raw = read(root, &path, stamp)?;
        let row = decode(&raw)?;
        if *hash != content_hash(&raw)
            || row["run_id"] != run || row["status"] != "completed" {
            return None;
        }
    }
    Some(())
}

#[derive(Default)]
struct Reviews {
    rows: HashMap<String, ([Generation; 3], Bytes)>,
}

impl Reviews {
    fn get(&mut self, root: &Path, run: &str) -> Option<Bytes> {
        let directory = root.join("ai_review").join(run);
        for path in [
            root.parent()?,
            root,
            &root.join("ai_review"),
            &directory,
            &root.join("result_packages"),
            &root.join("run_registry"),
        ] {
            safe_directory(path)?;
        }
        let review = directory.join("ai_review_pack.json");
        let commit = root.join("result_packages").join(format!("{run}.json"));
        let registry = root.join("run_registry").join(format!("{run}.json"));
        let paths = [&commit, &registry, &review];
        let stamp = paths.map(|path| file_generation(path).flatten());
        let stamp = [stamp[0]?, stamp[1]?, stamp[2]?];
        if let Some((old, body)) = self.rows.get(run) {
            if stamp == *old {
                return Some(body.clone());
            }
        }
        let package = manifest(&read(root, &commit, stamp[0])?, run)?;
        let raw = read(root, &registry, stamp[1])?;
        let entry = decode(&raw)?;
        if package.registry_commit_hash.as_ref().is_some_and(|hash| {
            *hash != content_hash(&raw) || entry["status"] != "completed"
        }) {
            return None;
        }
        let relative = format!("ai_review/{run}/ai_review_pack.json");
        let record = package
            .records
            .iter()
            .find(|record| record["relative_path"] == relative)?;
        if entry["run_id"] != run
            || record["artifact_type"] != "ai_readable_output_json"
            || record["schema_version"] != "1.0"
            || record["row_count"] != 1
            || record["size_bytes"].as_u64()? != stamp[2].size
            || !record["candidate_id"].is_null()
        {
            return None;
        }
        let bytes = read(root, &review, stamp[2])?;
        if record["content_hash"].as_str()? != content_hash(&bytes) {
            return None;
        }
        let value = decode(&bytes)?;
        if !valid_review(&value, run)
            || paths
                .iter()
                .zip(stamp)
                .any(|(p, s)| file_generation(p) != Some(Some(s)))
        {
            return None;
        }
        let body = Bytes::from(bytes);
        if self.rows.len() >= 16 {
            self.rows.clear();
        }
        self.rows.insert(run.to_owned(), (stamp, body.clone()));
        Some(body)
    }
}
fn valid_review(value: &Value, run: &str) -> bool {
    value["schema_version"] == "1.0"
        && value["contract_id"] == "lo2cin4bt-app-ai-readable-output-v1"
        && value["run_id"] == run
        && [
            "run_registry",
            "stage_status",
            "artifact_manifest",
            "artifact_summary",
            "source_payloads",
            "snapshot_payloads",
            "metric_field_catalog",
        ]
        .iter()
        .all(|key| value[key].is_object())
        && ["artifact_index", "payload_index", "snapshot_index"]
            .iter()
            .all(|key| value[key].is_array())
}

fn query_params(query: &str) -> Option<HashMap<String, String>> {
    let mut params = HashMap::new();
    for pair in query.split('&').filter(|item| !item.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let key = key.replace('+', " ");
        let key = percent_decode_str(&key).decode_utf8().ok()?;
        let value = value.replace('+', " ");
        let value = percent_decode_str(&value).decode_utf8().ok()?;
        params.insert(key.into_owned(), value.into_owned());
    }
    Some(params)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;

    mod relocation;

    const RUN: &str = "20261208_10c18341654a";

    fn app_root(temp: &tempfile::TempDir) -> std::path::PathBuf {
        let root = temp.path().canonicalize().unwrap().join("outputs/app");
        for path in [
            "result_packages",
            "run_registry",
            "run_snapshots",
            "chart_payloads",
            "ai_review",
        ] {
            fs::create_dir_all(root.join(path)).unwrap();
        }
        root
    }

    fn commit(workflow: &str, records: &[Value]) -> Value {
        json!({
            "schema_version": "result_package_manifest.v1",
            "contract_id": "lo2cin4bt.result_package.v1",
            "status": "committed", "run_id": RUN, "workflow": workflow,
            "candidates": [{"candidate_id": "strategy:fixed", "artifact_refs": []}],
            "artifacts": records,
        })
    }

    fn write_json(root: &Path, path: &str, value: &Value) -> Vec<u8> {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let raw = serde_json::to_vec(value).unwrap();
        fs::write(path, &raw).unwrap();
        raw
    }

    fn artifact(path: &str, kind: &str, schema: &str, bytes: &[u8]) -> Value {
        json!({
            "relative_path": path, "artifact_type": kind, "schema_version": schema,
            "size_bytes": bytes.len(), "row_count": 1,
            "content_hash": content_hash(bytes),
        })
    }

    #[test]
    fn run_paths_reject_traversal_and_windows_aliases() {
        for bad in [
            "..", "a/../b", "a%2Fb", "a%5Cb", "a\\b", "a:b", "nul.json", "com9.run", "valid.",
            "a b",
        ] {
            assert!(!valid_run_id(bad), "{bad}");
        }
        for path in ["a/../b", "a\\b", "/a", "a:stream", "a/./b", "a//b"] {
            assert!(!relative_path(path), "{path}");
        }
        assert!(valid_run_id(RUN));
    }

    #[tokio::test]
    async fn wave7_source_and_replay_respect_committed_identities() {
        use http_body_util::BodyExt;

        let temp = tempfile::tempdir().unwrap();
        let root = app_root(&temp);
        let repo = root.parent().unwrap().parent().unwrap();
        let read = &ReadSide::default();
        let get = |path: String| async move {
            let uri: Uri = path.parse().unwrap();
            read.get(&Method::GET, &uri, &hyper::HeaderMap::new(), repo).await
        };
        let source = format!("/api/app/compositions/sources/{RUN}/candidates");
        let replay = format!("/api/app/runs/{RUN}/candidates/strategy%3Afixed/selected-replay");
        assert!(get(source.clone()).await.is_none());
        write_json(&root, &format!("result_packages/{RUN}.json"), &commit("single_backtest", &[]));
        let candidates = get(source).await.unwrap().into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&candidates[..], br#"{"rows":[{"candidate_id":"strategy:fixed","label":"strategy:fixed","parameters":{},"parameter_status":"unavailable"}],"page":1,"page_size":10,"total_rows":1}"#);
        let body = get(replay.clone()).await.unwrap().into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], br#"{"status":"not_started","batch_id":null}"#);
        let key = digest(format!(r#"{{"source_candidate_id":"strategy:fixed","source_run_id":"{RUN}"}}"#).as_bytes());
        write_json(
            &root,
            &format!("selected_replay_attempts/{key}.json"),
            &json!({"status":"running","batch_id":"batch","attempt_id":"attempt"}),
        );
        let body = get(replay).await.unwrap().into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], br#"{"status":"running","batch_id":"batch","attempt_id":"attempt"}"#);
        for path in [
            format!("/api/app/runs/{RUN}/candidates/x%2Fy/selected-replay"),
            "/api/app/compositions/sources/CON/candidates".to_owned(),
            "/api/app/compositions/sources/%2e%2e/selection?candidate_id=id".to_owned(),
            "/api/app/compositions/benchmarks/sources/CON/selection?candidate_id=id".to_owned(),
            "/api/app/compositions/analysis/sources/CON/selection".to_owned(),
            "/api/app/compositions/CON/tables/composition_equity/download".to_owned(),
            "/api/app/compositions/CON/export".to_owned(),
        ] {
            assert_eq!(get(path).await.unwrap().status(), StatusCode::CONFLICT);
        }
        assert_eq!(get("/api/app/compositions/benchmarks/CON/selection".into()).await.unwrap().status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn navigation_header_checks_committed_candidates_and_index_generation() {
        use http_body_util::BodyExt;
        let temp = tempfile::tempdir().unwrap();
        let root = app_root(&temp);
        let candidate = "strategy:single_backtest:fixed";
        let canonical = format!("run_snapshots/{RUN}/canonical_result_bundle.json");
        let data = write_json(&root, &canonical, &json!({
            "schema_version":"canonical_result_bundle.v1","run_id":RUN,
            "validation":{"status":"valid"},"candidates":[{"strategy_id":candidate}]
        }));
        let chart = format!("chart_payloads/{RUN}/metrics_overview_payload.json");
        let publish = |id: &str| {
            let overview = write_json(&root, &chart, &json!({
                "schema_version":"metrics_overview_index.v1","contract_id":"lo2cin4bt.metrics_overview_index.v1",
                "run_id":RUN,"series":[],"benchmark_series":null,
                "payload":{"schema_version":"1.32","run_id":RUN,"annualization":{},
                    "strategy_summary":{"time_context":{}},"rows":[{"backtest_id":id,"semantic_combo":{"period":10}}]}
            }));
            let mut package = commit("single_backtest", &[
                artifact(&canonical, "canonical_result_bundle_json", "canonical_result_bundle.v1", &data),
                artifact(&chart, "metrics_overview_payload_json", "metrics_overview_index.v1", &overview)
            ]);
            package["candidates"][0]["candidate_id"] = json!(candidate);
            write_json(&root, &format!("result_packages/{RUN}.json"), &package);
        };
        publish(candidate);
        let uri = format!("/api/app/metrics/{RUN}/overview?projection=header").parse().unwrap();
        let reader = ReadSide::default();
        let headers = hyper::HeaderMap::new();
        let get = || reader.get(&Method::GET, &uri, &headers, temp.path());
        let response = get().await.unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let header = decode(&body).unwrap();
        assert_eq!(header["projection"], "header");
        assert_eq!(header["candidates"], json!([{"backtest_id":candidate,"parameters":{"period":10}}]));
        assert_eq!(header["analytics_complete"], false);
        assert!(header.get("rows").is_none());
        fs::write(root.join(&chart), b"changed").unwrap();
        assert!(get().await.is_none());
        publish("other:single_backtest:fixed");
        assert!(get().await.is_none());
    }

    #[test]
    fn missing_and_uncommitted_artifacts_are_unavailable() {
        let temp = tempfile::tempdir().unwrap();
        let root = app_root(&temp);
        let mut cache = Reviews::default();
        assert!(cache.get(&root, RUN).is_none());
        assert!(Overviews::default().get(&root, RUN).is_none());
        write_json(
            &root,
            &format!("ai_review/{RUN}/ai_review_pack.json"),
            &json!({}),
        );
        write_json(
            &root,
            &format!("run_registry/{RUN}.json"),
            &json!({"run_id": RUN}),
        );
        write_json(
            &root,
            &format!("result_packages/{RUN}.json"),
            &commit("single_backtest", &[]),
        );
        assert!(cache.get(&root, RUN).is_none());
    }

    #[test]
    fn detail_section_checks_commit_and_invalidates_warm_page_after_tampering() {
        use self::result_reads::{Query, ResultReads};

        let temp = tempfile::tempdir().unwrap();
        let root = app_root(&temp);
        let repo = root.parent().unwrap().parent().unwrap();
        let candidate = "example:single_backtest:fixed";
        let detail_path = format!("chart_payloads/{RUN}/detail.json");
        let kind = "backtest_detail.section.trade_rows.page.1";
        let id = digest(b"[{\"fill\":1},{\"fill\":2}]");
        let page_path = format!("chart_payloads/{RUN}/shared_series/{id}.json");
        let page = write_json(&root, &page_path, &json!({
            "schema_version": "chart_shared_series.v1", "contract_id": "lo2cin4bt.chart_shared_series.v1",
            "run_id": RUN, "series_id": id, "kind": kind, "value": [{"fill": 1}, {"fill": 2}],
        }));
        let detail = write_json(&root, &detail_path, &json!({
            "schema_version": "backtest_detail_index.v2", "contract_id": "lo2cin4bt.backtest_detail_index.v2",
            "run_id": RUN, "backtest_id": candidate, "payload": {"result_type": "single_asset"},
            "section_refs": {"trade_rows": {
                "schema_version": "backtest_detail_section_ref.v2", "row_count": 2, "page_size": 500,
                "page_refs": {"1": {"schema_version": "chart_shared_series_ref.v1", "series_id": id, "kind": kind}},
            }},
        }));
        let query = || Query::parse(&format!("backtests/{RUN}/{candidate}/sections/trade_rows"), "page=2&page_size=1").unwrap();
        let mut reader = ResultReads::default();
        assert!(reader.get(repo, query()).is_none());
        let mut index_record = artifact(&detail_path, "backtest_detail_bundle_json", "backtest_detail_index.v2", &detail);
        index_record["candidate_id"] = json!(candidate);
        let mut package = commit("single_backtest", &[index_record, artifact(&page_path, "chart_shared_series_json", "chart_shared_series.v1", &page)]);
        package["candidates"] = json!([{"candidate_id": candidate, "artifact_refs": [detail_path]}]);
        write_json(&root, &format!("result_packages/{RUN}.json"), &package);
        let body = reader.get(repo, query()).unwrap();
        assert_eq!(decode(&body).unwrap()["rows"], json!([{"fill": 2}]));
        assert_eq!(reader.get(repo, query()).unwrap(), body);
        fs::write(root.join(&page_path), b"tampered").unwrap();
        assert!(reader.get(repo, query()).is_none());
    }

    #[test]
    fn review_preview_validates_overrides_before_considering_native_projection() {
        assert!(parameter_matrix::valid_preview(br#"{"ranking":{"weights":{"sharpe":1}},"acceptance":{"min_sharpe":3}}"#));
        assert!(parameter_matrix::valid_preview(br#"{"ranking":null}"#));
        for invalid in [br#"{"acceptance":[]}"#.as_slice(), br#"{"ranking":true}"#, br#"null"#, br#"{"ranking":{"value":NaN}}"#] {
            assert!(!parameter_matrix::valid_preview(invalid));
        }
    }

    #[tokio::test]
    async fn wfa_dashboard_checks_committed_sources_and_invalidates_cached_reply() {
        let temp = tempfile::tempdir().unwrap();
        let root = app_root(&temp);
        let config = format!("run_snapshots/{RUN}/wfa_run.json");
        let config_raw = write_json(
            &root,
            &config,
            &json!({"optimizer": {"primary_objective": "sharpe"}}),
        );
        let parquet = format!("run_snapshots/{RUN}/selected.parquet");
        fs::write(root.join(&parquet), b"closed source").unwrap();
        let dashboard = format!("chart_payloads/{RUN}/wfa_dashboard_payload.json");
        let raw = write_json(
            &root,
            &dashboard,
            &json!({
                "schema_version": "3.9",
                "contract_id": "lo2cin4bt-app-wfa-dashboard-payload-v1",
                "projection_revision": "saved_window_verdict.v4",
                "run_id": RUN, "rows": [{}], "strategy_summary": {},
                "artifact_source_refs": [root.join(&parquet)],
            }),
        );
        let source = artifact(&parquet, "wfa_parquet", "wfa.v1", b"closed source");
        let mut expected = decode(&raw).unwrap();
        expected["strategy_summary"] = json!({"workflow_id": "walk_forward_analysis"});
        let response = format!("chart_payloads/{RUN}/wfa_dashboard_response.json");
        let response_raw = write_json(&root, &response, &expected);
        let summary = format!("chart_payloads/{RUN}/wfa_dashboard_summary.json");
        let projected = write_json(
            &root,
            &summary,
            &json!({
                "schema_version": "wfa_dashboard_summary.v2", "run_id": RUN,
                "dashboard_hash": digest(&raw), "config_hash": digest(&config_raw),
                "response_hash": digest(&response_raw), "source_refs": [root.join(&parquet)],
                "source_hashes": {parquet.clone(): source["content_hash"]},
            }),
        );
        let mut reader = Dashboards::default();
        assert!(reader.get(&root, RUN).is_none());
        write_json(
            &root,
            &format!("result_packages/{RUN}.json"),
            &commit(
                "walk_forward_analysis",
                &[
                    source,
                    artifact(&dashboard, "wfa_dashboard_payload_json", "3.9", &raw),
                    artifact(
                        &response,
                        "wfa_dashboard_response_json",
                        "3.9",
                        &response_raw,
                    ),
                    artifact(
                        &summary,
                        "wfa_dashboard_summary_json",
                        "wfa_dashboard_summary.v2",
                        &projected,
                    ),
                ],
            ),
        );
        assert_eq!(decode(&reader.get(&root, RUN).unwrap()).unwrap(), expected);
        let route = format!("/api/app/wfa/{RUN}/dashboard");
        let original = relocation::response(temp.path(), &route).await;
        let moved = relocation::move_outputs(temp.path());
        assert_eq!(relocation::response(moved.path(), &route).await, original);
        let root = moved.path().canonicalize().unwrap().join("outputs/app");
        assert_eq!(decode(&reader.get(&root, RUN).unwrap()).unwrap(), expected);
        fs::write(root.join(parquet), b"changed source").unwrap();
        assert!(reader.get(&root, RUN).is_none());
        for path in [
            "/api/app/wfa/../dashboard",
            "/api/app/wfa/a%2Fb/dashboard",
            "/api/app/metrics/a%5Cb/series",
        ] {
            assert!(Route::parse(&path.parse().unwrap()).is_none());
        }
    }

    #[test]
    fn metrics_series_requires_committed_shards_and_preserves_sampling_schema() {
        let temp = tempfile::tempdir().unwrap();
        let root = app_root(&temp);
        let canonical = format!("run_snapshots/{RUN}/canonical_result_bundle.json");
        let canonical_raw = write_json(
            &root,
            &canonical,
            &json!({
                "schema_version": "canonical_result_bundle.v1",
                "artifact_type": "perpetual_backtest_bundle",
            }),
        );
        let curve = json!({"x": [0, 1, 2, 3, 4, 5], "y": [10, 11, 12, 13, 14, 15]});
        let id = digest(&serde_json::to_vec(&curve).unwrap());
        let shard = format!("chart_payloads/{RUN}/shared_series/{id}.json");
        let shard_raw = write_json(
            &root,
            &shard,
            &json!({
                "schema_version": "chart_shared_series.v1", "contract_id": "lo2cin4bt.chart_shared_series.v1",
                "run_id": RUN, "series_id": id, "kind": "chart_xy", "value": curve,
            }),
        );
        let index = format!("chart_payloads/{RUN}/metrics_overview_payload.json");
        let index_raw = write_json(
            &root,
            &index,
            &json!({
                "schema_version": "metrics_overview_index.v1", "contract_id": "lo2cin4bt.metrics_overview_index.v1",
                "run_id": RUN, "payload": {"schema_version": "1.32", "annualization": {},
                    "strategy_summary": {"time_context": {}}},
                "series": [{"backtest_id": "candidate", "data_ref": {
                    "schema_version": "chart_shared_series_ref.v1", "series_id": id, "kind": "chart_xy",
                }}], "benchmark_series": null,
            }),
        );
        let mut artifacts = vec![
            artifact(
                &canonical,
                "canonical_result_bundle_json",
                "canonical_result_bundle.v1",
                &canonical_raw,
            ),
            artifact(
                &index,
                "metrics_overview_payload_json",
                "metrics_overview_index.v1",
                &index_raw,
            ),
        ];
        let commit_path = format!("result_packages/{RUN}.json");
        write_json(&root, &commit_path, &commit("single_backtest", &artifacts));
        let query =
            SeriesQuery::parse(&query_params("candidate_ids=candidate&point_limit=3").unwrap())
                .unwrap();
        let mut cache = Series::default();
        assert!(cache.get(&root, RUN, query.clone()).is_none());
        artifacts.push(artifact(
            &shard,
            "chart_shared_series_json",
            "chart_shared_series.v1",
            &shard_raw,
        ));
        write_json(&root, &commit_path, &commit("single_backtest", &artifacts));
        let (status, response) = cache.get(&root, RUN, query.clone()).unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            decode(&response).unwrap(),
            json!({
                "schema_version": "metrics_series_payload.v1",
                "contract_id": "lo2cin4bt.metrics_series_payload.v1",
                "run_id": RUN, "benchmark_series": null,
                "series": [{"backtest_id": "candidate", "x": [0, 2, 5], "y": [10, 12, 15],
                    "sampling": {"mode": "uniform_with_terminal_point", "original_points": 6, "returned_points": 3}}],
                "data_delivery": {"schema_version": "metrics_response_budget.v1", "mode": "selected_series",
                    "candidate_count": 1, "point_limit": 3, "full_series_included": false, "raw_data_available": true},
            })
        );
        fs::remove_file(root.join(shard)).unwrap();
        assert!(cache.get(&root, RUN, query).is_none());
    }

    #[test]
    fn catalog_cache_invalidates_registry_snapshot_and_package_changes() {
        let temp = tempfile::tempdir().unwrap();
        let root = app_root(&temp);
        let mut cache = Catalog::default();
        let query = CatalogQuery::parse("").unwrap();
        let read_rows = |cache: &mut Catalog| decode(&cache.get(&root, &query).unwrap()).unwrap();
        let package = format!("result_packages/{RUN}.json");
        write_json(&root, &package, &commit("single_backtest", &[]));
        let registry = format!("run_registry/{RUN}.json");
        write_json(
            &root,
            &registry,
            &json!({"run_id": RUN, "display_label": "before"}),
        );
        let initial = read_rows(&mut cache);
        assert_eq!(
            initial,
            json!({
                "page": 1, "page_size": 10, "total_rows": 1, "rows": [{
                    "run_id": RUN, "label": "before", "created_at": "",
                    "candidate_count": 1, "workflow": "single_backtest",
                    "series_id": format!("isolated-package-sha256:{}", digest(RUN.as_bytes())),
                    "series_status": "isolated", "history_count": 1, "is_latest": true,
                    "series_rank": 1, "latest_run_id": RUN,
                }]
            })
        );
        write_json(
            &root,
            &registry,
            &json!({"run_id": RUN, "display_label": "after!"}),
        );
        assert_eq!(read_rows(&mut cache)["rows"][0]["label"], "after!");
        let snapshot = format!("run_snapshots/{RUN}/strategy_run.json");
        write_json(
            &root,
            &snapshot,
            &json!({"schema_version": "strategy_run", "platform": {"workflow_id": "single_backtest"}}),
        );
        assert_eq!(
            read_rows(&mut cache)["rows"][0]["series_status"],
            "verified"
        );
        fs::remove_file(root.join(package)).unwrap();
        assert_eq!(read_rows(&mut cache)["total_rows"], 0);
    }

    #[test]
    fn overview_checks_commit_and_preserves_api_schema() {
        let temp = tempfile::tempdir().unwrap();
        let root = app_root(&temp);
        let canonical = format!("run_snapshots/{RUN}/canonical_result_bundle.json");
        let canonical_raw = write_json(
            &root,
            &canonical,
            &json!({
                "schema_version": "canonical_result_bundle.v1", "artifact_type": "perpetual_backtest_bundle",
            }),
        );
        let index = format!("chart_payloads/{RUN}/metrics_overview_payload.json");
        let index_raw = write_json(
            &root,
            &index,
            &json!({
                "schema_version": "metrics_overview_index.v1",
                "contract_id": "lo2cin4bt.metrics_overview_index.v1", "run_id": RUN,
                "payload": {"schema_version": "1.32", "run_id": RUN, "annualization": {},
                    "strategy_summary": {"time_context": {}},
                    "rows": [{"backtest_id": "candidate", "result_validation": {}}],
                    "portfolio": {"runs": [{}], "summary": {"backtest_id": "candidate"}}
                },
                "series": [{"series_id": "candidate", "x": [1], "y": [2], "data_ref": {}}],
                "benchmark_series": null,
            }),
        );
        let mut cache = Overviews::default();
        assert!(cache.get(&root, RUN).is_none());
        write_json(
            &root,
            &format!("result_packages/{RUN}.json"),
            &commit(
                "single_backtest",
                &[
                    artifact(
                        &canonical,
                        "canonical_result_bundle_json",
                        "canonical_result_bundle.v1",
                        &canonical_raw,
                    ),
                    artifact(
                        &index,
                        "metrics_overview_payload_json",
                        "metrics_overview_index.v1",
                        &index_raw,
                    ),
                ],
            ),
        );
        let result = decode(&cache.get(&root, RUN).unwrap()).unwrap();
        assert_eq!(
            result,
            json!({
                "schema_version": "1.32", "run_id": RUN, "annualization": {},
                "strategy_summary": {"time_context": {}},
                "rows": [{"backtest_id": "candidate"}],
                "portfolio": {
                    "summary": {"backtest_id": "candidate"}, "run_count": 1,
                    "run_detail_endpoint_template": format!("/api/app/metrics/{RUN}/portfolio-runs/{{candidate_id}}"),
                },
                "series": [{"series_id": "candidate", "backtest_id": "candidate"}],
                "benchmark_series": null,
                "data_delivery": {
                    "schema_version": "metrics_response_budget.v1", "mode": "summary",
                    "full_series_included": false, "series_count": 1,
                    "series_endpoint": format!("/api/app/metrics/{RUN}/series"),
                    "candidate_details_included": false, "candidate_details_available": true,
                }
            })
        );
        write_json(&root, &index, &json!({}));
        assert!(cache.get(&root, RUN).is_none());
    }
}
