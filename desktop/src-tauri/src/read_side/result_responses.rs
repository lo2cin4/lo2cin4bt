use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use chrono::{Local, SecondsFormat, Utc};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::header::{HeaderName, HeaderValue};
use hyper::{HeaderMap, Method, Response, StatusCode, Uri};
use percent_encoding::percent_decode_str;
use serde::Deserialize;
use serde_json::Value;

use super::filesystem::{file_generation, hash, read, safe_directory, Generation};
use super::result_reads::candidate_id;
use super::{
    decode, digest, manifest, ordered_json, parameter_matrix, query_params, relative_path,
    valid_run_id, APP,
};
use crate::gateway::GatewayResponse;

const SCHEMA: &str = "desktop_result_response.v1";
const BODY_SCHEMA: &str = "desktop_result_response_bytes.v1";

pub(super) struct RequestKey {
    run: String,
    path: String,
    query: String,
    time: Option<Clock>,
    download: bool,
}

#[derive(Clone, Copy)]
enum Clock {
    Local,
    Utc,
}

impl RequestKey {
    pub(super) fn parse(method: &Method, uri: &Uri) -> Option<Self> {
        if uri.path().to_ascii_lowercase().contains("%2f") {
            return None;
        }
        let path = percent_decode_str(uri.path()).decode_utf8().ok()?;
        let mut pieces = path.strip_prefix(APP)?.split('/');
        let family = pieces.next()?;
        let run = pieces.next()?;
        let query = uri.query().unwrap_or("");
        if !valid_run_id(run) || query.len() > 4096 || query.as_bytes().contains(&0) {
            return None;
        }
        let remaining = pieces.collect::<Vec<_>>();
        let mut options = String::new();
        let (time, download) = match (method, family, remaining.as_slice()) {
            (&Method::GET, "backtests", [candidate, view]) => {
                // The path has already been decoded exactly once.
                if candidate_id(candidate)?.as_str() != *candidate {
                    return None;
                }
                match *view {
                    "cash-price-chart" => {
                        if let Some(symbol) = query_params(query)?.get("symbol") {
                            options = format!("={symbol}");
                        }
                        (Some(Clock::Utc), false)
                    }
                    "cash-analysis" => {
                        let query = query_params(query)?;
                        let view = query.get("view").map_or("full", String::as_str);
                        if !matches!(view, "full" | "summary") {
                            return None;
                        }
                        options = view.to_owned();
                        (None, false)
                    }
                    "perpetual-price-chart" => (Some(Clock::Utc), false),
                    "export.csv" | "export.raw" => (None, true),
                    "perpetual-trade-report"
                    | "perpetual-equity-report"
                    | "account-benchmark-report"
                    | "perpetual-benchmark-report"
                    | "market-price-reference" => (None, false),
                    _ => return None,
                }
            }
            (&Method::GET, "metrics", ["parameter-matrix"]) => {
                let parameter_matrix::View::Default {
                    include_benchmark,
                    full,
                } = parameter_matrix::View::parse(&query_params(query)?)?
                else {
                    return None;
                };
                options = format!(
                    "{}{}",
                    u8::from(include_benchmark),
                    if full { "full" } else { "basic" }
                );
                (Some(Clock::Local), false)
            }
            (&Method::POST, "metrics", ["parameter-matrix", "review-preview"]) => {
                (Some(Clock::Local), false)
            }
            (
                &Method::GET,
                "metrics",
                ["parameter-matrix", "candidates", candidate, "detail", tail @ ..],
            ) if matches!(tail, [] | ["raw"])
                && candidate_id(candidate)?.as_str() == *candidate =>
            {
                (None, !tail.is_empty())
            }
            _ => return None,
        };
        Some(Self {
            run: run.to_owned(),
            path: path.into_owned(),
            query: options,
            time,
            download,
        })
    }

    pub(super) fn admits(&self, headers: &HeaderMap) -> bool {
        // A cached whole-file response cannot satisfy a range request.
        if self.download && headers.contains_key(hyper::header::RANGE) {
            return false;
        }
        let mut identity = None;
        let mut wildcard = None;
        for value in headers.get_all(hyper::header::ACCEPT_ENCODING) {
            let Ok(value) = value.to_str() else {
                return false;
            };
            for item in value.split(',') {
                let (coding, weight) = item.trim().split_once(';').unwrap_or((item.trim(), "q=1"));
                let allowed = weight
                    .trim()
                    .strip_prefix("q=")
                    .and_then(|q| q.parse::<f32>().ok())
                    .is_some_and(|q| q > 0.0);
                if coding.trim().eq_ignore_ascii_case("identity") {
                    identity = Some(allowed);
                } else if coding.trim() == "*" {
                    wildcard = Some(allowed);
                }
            }
        }
        identity.or(wildcard).unwrap_or(true)
    }

    fn digest(&self, method: &Method, body: &[u8]) -> Option<String> {
        let normalized;
        let body = if method == Method::POST {
            normalized = ordered_json::compact(std::str::from_utf8(body).ok()?)?;
            normalized.as_bytes()
        } else {
            body
        };
        Some(digest(
            &[
                method.as_str().as_bytes(),
                self.path.as_bytes(),
                self.query.as_bytes(),
                body,
            ]
            .join(&0),
        ))
    }
}

#[derive(Default)]
pub(super) struct Responses {
    cache: HashMap<String, Projection>,
    bytes: usize,
}

impl Responses {
    pub(super) fn get(
        &mut self,
        repo: &Path,
        request: &RequestKey,
        method: &Method,
        body: &[u8],
    ) -> Option<GatewayResponse> {
        let key = request.digest(method, body)?;
        if let Some(value) = self.cache.get(&key) {
            if value.unchanged(repo) {
                return value.response();
            }
        }
        if let Some(removed) = self.cache.remove(&key) {
            self.bytes -= removed.body.len();
        }
        let value = Projection::open(repo, request, &key)?;
        let response = value.response()?;
        if self.cache.len() >= 32 || self.bytes + value.body.len() > 256 * 1024 * 1024 {
            self.cache.clear();
            self.bytes = 0;
        }
        self.bytes += value.body.len();
        self.cache.insert(key, value);
        Some(response)
    }
}

type Fingerprints = Vec<(PathBuf, Option<[u64; 6]>)>;

struct Projection {
    evidence: Fingerprints,
    headers: HeaderMap,
    body: Bytes,
    clock: Option<(Clock, usize, String)>,
}

#[derive(Deserialize)]
struct Stored<'a> {
    schema_version: &'a str,
    run_id: &'a str,
    key: &'a str,
    basis: Value,
    files: HashMap<String, Option<[u64; 6]>>,
    hashes: HashMap<String, String>,
    headers: HashMap<String, String>,
    stamp: Option<(usize, String)>,
}

impl Projection {
    fn open(repo: &Path, request: &RequestKey, key: &str) -> Option<Self> {
        let root = repo.join("outputs/app");
        let commit = root
            .join("result_packages")
            .join(format!("{}.json", request.run));
        let commit_stamp = file_generation(&commit)??;
        let commit_bytes = read(&root, &commit, commit_stamp)?;
        let package = manifest(&commit_bytes, &request.run)?;
        super::track_registry_commit(&root, &request.run, &package, &mut Vec::new())?;
        let manifest_json = decode(&commit_bytes)?;
        let read_projection = |extension, schema| {
            let relative = format!(
                "read_side/result_responses/{}/{key}.{extension}",
                request.run
            );
            let record = package
                .records
                .iter()
                .find(|row| row["relative_path"] == relative)?;
            if record["artifact_type"] != schema
                || record["schema_version"] != schema
                || record["row_count"] != 1
                || !record["candidate_id"].is_null()
            {
                return None;
            }
            let path = root.join(relative);
            let stamp = file_generation(&path)??;
            if record["size_bytes"].as_u64()? != stamp.size {
                return None;
            }
            let raw = read(&root, &path, stamp)?;
            (record["content_hash"].as_str()? == format!("sha256:{}", digest(&raw)))
                .then_some((raw, (path, Some(stamp.wire()))))
        };
        let (raw, metadata_evidence) = read_projection("json", SCHEMA)?;
        let stored: Stored<'_> = serde_json::from_slice(&raw).ok()?;
        if stored.schema_version != SCHEMA
            || stored.run_id != request.run
            || stored.key != key
            || stored.basis["workflow"] != manifest_json["workflow"]
            || stored.basis["candidates"] != manifest_json["candidates"]
            || stored.files.len() > 4096
        {
            return None;
        }
        let source_records = package
            .records
            .iter()
            .filter(|row| !matches!(row["artifact_type"].as_str(), Some(SCHEMA | BODY_SCHEMA)));
        if !source_records
            .clone()
            .eq(stored.basis["records"].as_array()?.iter())
        {
            return None;
        }
        for source in source_records {
            let name = format!("outputs/app/{}", source["relative_path"].as_str()?);
            let fingerprint = stored.files.get(&name)?.as_ref()?;
            if fingerprint[0] != source["size_bytes"].as_u64()? {
                return None;
            }
            if stored.hashes.get(&name)?.as_str() != source["content_hash"].as_str()? {
                return None;
            }
        }
        stored
            .files
            .get(&format!("outputs/app/run_registry/{}.json", request.run))?
            .as_ref()?;
        if stored.hashes.len()
            != stored
                .files
                .values()
                .filter(|stamp| stamp.is_some())
                .count()
        {
            return None;
        }
        let mut evidence = Vec::with_capacity(stored.files.len() + 3);
        for (relative, wire) in stored.files {
            if !relative_path(&relative) {
                return None;
            }
            let path = repo.join(&relative);
            // Copying changes file IDs and creation times. Authenticate every
            // byte against the committed projection before caching local stamps.
            let current = if let Some(wire) = wire {
                let source_stamp = file_generation(&path)??;
                if source_stamp.size != wire[0]
                    || &hash(repo, &path, source_stamp)? != stored.hashes.get(&relative)?
                {
                    return None;
                }
                Some(source_stamp.wire())
            } else {
                None
            };
            evidence.push((path, current));
        }
        evidence.push((commit, Some(commit_stamp.wire())));
        evidence.push(metadata_evidence);
        let headers = stored
            .headers
            .into_iter()
            .map(|(key, value)| {
                if !matches!(
                    key.as_str(),
                    "content-type"
                        | "content-length"
                        | "content-disposition"
                        | "last-modified"
                        | "etag"
                        | "accept-ranges"
                        | "x-candidate-id"
                        | "x-request-id"
                        | "x-request-hash"
                        | "x-artifact-content-hash"
                        | "x-artifact-byte-count"
                        | "vary"
                ) {
                    return None;
                }
                Some((
                    HeaderName::from_bytes(key.as_bytes()).ok()?,
                    HeaderValue::from_str(&value).ok()?,
                ))
            })
            .collect::<Option<HeaderMap>>()?;
        headers.get(hyper::header::CONTENT_TYPE)?;
        let (body, body_evidence) = read_projection("bin", BODY_SCHEMA)?;
        evidence.push(body_evidence);
        let body = Bytes::from(body);
        if let Some(length) = headers.get(hyper::header::CONTENT_LENGTH) {
            if length.to_str().ok()?.parse::<usize>().ok()? != body.len() {
                return None;
            }
        }
        let clock = match stored.stamp {
            Some((offset, old)) => {
                let end = offset.checked_add(old.len())?;
                if body.get(offset..end)? != old.as_bytes() {
                    return None;
                }
                Some((request.time?, offset, old))
            }
            None => None,
        };
        let result = Self {
            evidence,
            headers,
            body,
            clock,
        };
        result.unchanged(repo).then_some(result)
    }

    fn unchanged(&self, repo: &Path) -> bool {
        let mut checked = HashSet::new();
        self.evidence.iter().all(|(path, expected)| {
            if !path.starts_with(repo) {
                return false;
            }
            let Some(parent) = path.parent() else {
                return false;
            };
            for part in parent.ancestors().take_while(|dir| dir.starts_with(repo)) {
                if checked.contains(part) {
                    break;
                }
                if safe_directory(part).is_none() {
                    // An absent parent is valid only for an absent source.
                    if expected.is_none()
                        && part
                            .symlink_metadata()
                            .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
                    {
                        continue;
                    }
                    return false;
                }
                checked.insert(part);
            }
            file_generation(path).map(|stamp| stamp.map(Generation::wire)) == Some(*expected)
        })
    }

    fn response(&self) -> Option<GatewayResponse> {
        let mut headers = self.headers.clone();
        let body = if let Some((clock, offset, old)) = &self.clock {
            let value = match clock {
                Clock::Local => Local::now().to_rfc3339_opts(SecondsFormat::Secs, false),
                Clock::Utc => {
                    let now = Utc::now();
                    let precision = if now.timestamp_subsec_micros() == 0 {
                        SecondsFormat::Secs
                    } else {
                        SecondsFormat::Micros
                    };
                    now.to_rfc3339_opts(precision, false)
                }
            };
            let mut bytes = Vec::with_capacity(self.body.len());
            bytes.extend_from_slice(&self.body[..*offset]);
            bytes.extend_from_slice(value.as_bytes());
            bytes.extend_from_slice(&self.body[offset + old.len()..]);
            headers.insert(
                hyper::header::CONTENT_LENGTH,
                HeaderValue::from_str(&bytes.len().to_string()).ok()?,
            );
            Bytes::from(bytes)
        } else {
            self.body.clone()
        };
        let reply_body = if headers.contains_key(hyper::header::CONTENT_LENGTH) {
            Full::new(body)
                .map_err(|never| match never {})
                .boxed_unsync()
        } else {
            StreamBody::new(futures_util::stream::once(
                async move { Ok(Frame::data(body)) },
            ))
            .boxed_unsync()
        };
        headers.insert("x-lo2cin4bt-read-side", HeaderValue::from_static("native"));
        let mut response = Response::new(reply_body);
        *response.status_mut() = StatusCode::OK;
        *response.headers_mut() = headers;
        Some(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;

    const BACKTEST: &str = "/api/app/backtests/run/a%3Aparameter_matrix%3Ab";
    const MATRIX: &str = "/api/app/metrics/run/parameter-matrix";

    struct Fixture {
        repo: PathBuf,
        root: PathBuf,
        commit: PathBuf,
        manifest: Value,
        source: PathBuf,
        registry: PathBuf,
    }

    fn record(path: &str, schema: &str, bytes: &[u8]) -> Value {
        json!({
            "relative_path": path, "artifact_type": schema, "schema_version": schema,
            "row_count": 1, "size_bytes": bytes.len(),
            "content_hash": format!("sha256:{}", digest(bytes)), "candidate_id": null
        })
    }

    impl Fixture {
        fn new(dir: &tempfile::TempDir) -> Self {
            let repo = dir.path().canonicalize().unwrap();
            let root = repo.join("outputs/app");
            for name in [
                "run_registry",
                "result_packages",
                "read_side/result_responses/run",
            ] {
                fs::create_dir_all(root.join(name)).unwrap();
            }
            let source = root.join("source.json");
            let registry = root.join("run_registry/run.json");
            fs::write(&source, b"{}").unwrap();
            fs::write(&registry, b"{}").unwrap();
            let commit = root.join("result_packages/run.json");
            let manifest = json!({
                "schema_version": "result_package_manifest.v1",
                "contract_id": "lo2cin4bt.result_package.v1", "status": "committed",
                "run_id": "run", "workflow": "parameter_matrix",
                "candidates": [{"candidate_id": "a:parameter_matrix:b", "artifact_refs": []}],
                "artifacts": [record("source.json", "source.v1", b"{}")]
            });
            Self {
                repo,
                root,
                commit,
                manifest,
                source,
                registry,
            }
        }

        fn publish(
            &mut self,
            query: &RequestKey,
            method: &Method,
            request: &[u8],
            body: &[u8],
            headers: Value,
        ) -> PathBuf {
            let key = query.digest(method, request).unwrap();
            let prefix = format!("read_side/result_responses/run/{key}");
            let schema = json!({
                "schema_version": SCHEMA, "run_id": "run", "key": key,
                "basis": {
                    "workflow": self.manifest["workflow"], "candidates": self.manifest["candidates"],
                    "records": [self.manifest["artifacts"][0]]
                },
                "files": {
                    "outputs/app/source.json": file_generation(&self.source).unwrap().unwrap().wire(),
                    "outputs/app/run_registry/run.json": file_generation(&self.registry).unwrap().unwrap().wire(),
                },
                "hashes": {
                    "outputs/app/source.json": format!("sha256:{}", digest(b"{}")),
                    "outputs/app/run_registry/run.json": format!("sha256:{}", digest(b"{}")),
                },
                "headers": headers, "stamp": null,
            });
            let metadata = format!("{prefix}.json");
            let binary = format!("{prefix}.bin");
            let raw = serde_json::to_vec(&schema).unwrap();
            fs::write(self.root.join(&metadata), &raw).unwrap();
            fs::write(self.root.join(&binary), body).unwrap();
            self.manifest["artifacts"].as_array_mut().unwrap().extend([
                record(&metadata, SCHEMA, &raw),
                record(&binary, BODY_SCHEMA, body),
            ]);
            fs::write(&self.commit, serde_json::to_vec(&self.manifest).unwrap()).unwrap();
            self.root.join(binary)
        }
    }

    #[test]
    fn rejects_traversal_and_download_ranges() {
        for path in [
            "/api/app/backtests/%2e%2e/a:parameter_matrix:b/export.raw",
            "/api/app/backtests/run/a:parameter_matrix:b%2fexport.raw",
            "/api/app/backtests/run/a:parameter_matrix:%5cb/export.raw",
            "/api/app/backtests/run/a:wrong:b/export.raw",
            "/api/app/metrics/run/parameter-matrix/candidates/a:parameter_matrix:%252e%252e/detail/raw",
        ] {
            assert!(RequestKey::parse(&Method::GET, &path.parse().unwrap()).is_none());
        }
        let query = RequestKey::parse(
            &Method::GET,
            &format!("{BACKTEST}/export.raw").parse().unwrap(),
        )
        .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(hyper::header::RANGE, HeaderValue::from_static("bytes=0-4"));
        assert!(!query.admits(&headers));
    }

    #[tokio::test]
    async fn copied_projection_rechecks_hashes_and_tracks_local_generations() {
        let old = tempfile::tempdir().unwrap();
        let mut fixture = Fixture::new(&old);
        let query = RequestKey::parse(&Method::GET, &MATRIX.parse().unwrap()).unwrap();
        fixture.publish(
            &query, &Method::GET, b"", b"{}", json!({"content-type":"application/json"}),
        );
        let moved = tempfile::tempdir().unwrap();
        let repo = moved.path().canonicalize().unwrap();
        let root = repo.join("outputs/app");
        std::fs::create_dir_all(root.parent().unwrap()).unwrap();
        std::fs::rename(&fixture.root, &root).unwrap();
        // Force a new file identity even on filesystems that preserve it on rename.
        let source = root.join("source.json");
        std::fs::rename(&source, root.join("previous.json")).unwrap();
        std::fs::write(&source, b"{}").unwrap();
        let mut responses = Responses::default();
        assert_eq!(responses.get(&repo, &query, &Method::GET, b"").unwrap().status(), StatusCode::OK);
        std::fs::write(&source, b"[]").unwrap();
        assert!(responses.get(&repo, &query, &Method::GET, b"").is_none());
        assert!(Responses::default().get(&repo, &query, &Method::GET, b"").is_none());
    }

    #[tokio::test]
    async fn authenticated_wire_bytes_and_headers_cover_all_result_views() {
        let temp = tempfile::tempdir().unwrap();
        let mut fixture = Fixture::new(&temp);
        let mut responses = Responses::default();
        let paths = [
            "perpetual-trade-report",
            "perpetual-equity-report",
            "account-benchmark-report",
            "perpetual-benchmark-report",
            "market-price-reference",
            "cash-analysis?view=summary",
            "cash-price-chart?symbol=VOO",
            "perpetual-price-chart",
            "export.csv",
            "export.raw",
        ]
        .map(|suffix| format!("{BACKTEST}/{suffix}"));
        for path in paths.into_iter().chain([
            format!("{MATRIX}/candidates/a:parameter_matrix:b/detail"),
            format!("{MATRIX}/candidates/a:parameter_matrix:b/detail/raw"),
            format!("{MATRIX}?include_benchmark=false&projection=basic"),
        ]) {
            let query = RequestKey::parse(&Method::GET, &path.parse().unwrap()).unwrap();
            let (body, media_type): (&[u8], &str) = if path.ends_with(".csv") {
                (
                    b"\xef\xbb\xbfmetric,symbol\r\n1.0,VOO\r\n",
                    "text/csv; charset=utf-8",
                )
            } else if path.ends_with(".raw") {
                (b"PK\x03\x04", "application/zip")
            } else {
                (br#"{"b":1.0,"a":9007199254740993}"#, "application/json")
            };
            fixture.publish(
                &query,
                &Method::GET,
                b"",
                body,
                json!({
                    "content-type": media_type,
                    "content-disposition": "attachment; filename=\"sample\"",
                    "x-candidate-id": "a:parameter_matrix:b"
                }),
            );
            let reply = responses
                .get(&fixture.repo, &query, &Method::GET, b"")
                .unwrap();
            assert_eq!(reply.status(), StatusCode::OK);
            assert_eq!(reply.headers()["content-type"], media_type);
            assert_eq!(
                reply.headers()["content-disposition"],
                "attachment; filename=\"sample\""
            );
            assert_eq!(reply.headers()["x-candidate-id"], "a:parameter_matrix:b");
            assert_eq!(reply.into_body().collect().await.unwrap().to_bytes(), body);
        }
    }

    #[tokio::test]
    async fn ranked_override_projections_isolate_requests_and_invalidate_on_source_changes() {
        let temp = tempfile::tempdir().unwrap();
        let mut fixture = Fixture::new(&temp);
        let query = RequestKey::parse(
            &Method::POST,
            &format!("{MATRIX}/review-preview").parse().unwrap(),
        )
        .unwrap();
        let request = br#"{"acceptance":{"min_trade_count":5},"ranking":{"objective":"sharpe"}}"#;
        let high_threshold =
            br#"{"acceptance":{"min_trade_count":50},"ranking":{"objective":"sharpe"}}"#;
        let selected = br#"{"rows":[{"candidate_id":"a:parameter_matrix:b","robust_score":1.5}]}"#;
        let rejected = br#"{"rows":[]}"#;
        let headers = json!({"content-type": "application/json"});
        let binary = fixture.publish(&query, &Method::POST, request, selected, headers.clone());
        fixture.publish(&query, &Method::POST, high_threshold, rejected, headers);
        let mut cache = Responses::default();
        for (input, expected) in [
            (request.as_slice(), selected.as_slice()),
            (high_threshold.as_slice(), rejected.as_slice()),
        ] {
            let reply = cache
                .get(&fixture.repo, &query, &Method::POST, input)
                .unwrap();
            assert_eq!(
                reply.into_body().collect().await.unwrap().to_bytes(),
                expected
            );
        }
        assert!(cache
            .get(&fixture.repo, &query, &Method::POST, b"{}")
            .is_none());
        fs::write(&binary, vec![b'x'; selected.len()]).unwrap();
        assert!(cache
            .get(&fixture.repo, &query, &Method::POST, request)
            .is_none());
        assert!(Responses::default()
            .get(&fixture.repo, &query, &Method::POST, request)
            .is_none());
        let original_time = fs::metadata(&fixture.source).unwrap().modified().unwrap();
        fs::write(&fixture.source, b"[]").unwrap();
        fs::File::options()
            .write(true)
            .open(&fixture.source)
            .unwrap()
            .set_modified(original_time)
            .unwrap();
        assert!(cache
            .get(&fixture.repo, &query, &Method::POST, high_threshold)
            .is_none());
        fixture.manifest["status"] = json!("pending");
        fs::write(
            &fixture.commit,
            serde_json::to_vec(&fixture.manifest).unwrap(),
        )
        .unwrap();
        assert!(Responses::default()
            .get(&fixture.repo, &query, &Method::POST, high_threshold)
            .is_none());
    }
}
