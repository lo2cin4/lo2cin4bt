use std::collections::HashMap;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use percent_encoding::percent_decode_str;
use serde_json::Value;

use super::filesystem::read;
use super::metrics::{optional_bytes, verified_json};
use super::series::{track, track_optional, unchanged, Evidence};
use super::{
    backtests, decode, exact_json_numbers, manifest, parameter_matrix, query_params, valid_run_id,
    Package,
};

#[derive(PartialEq, Eq, Hash)]
pub(super) enum Query {
    Backtest(String, String, backtests::View),
    Portfolio(String, String),
    FixedMatrix(String, parameter_matrix::View),
}

impl Query {
    pub(super) fn parse(path: &str, raw_query: &str) -> Option<Self> {
        let mut parts = path.split('/');
        let family = parts.next()?;
        let run = parts.next()?;
        if !valid_run_id(run) {
            return None;
        }
        let remaining = parts.collect::<Vec<_>>();
        match (family, remaining.as_slice()) {
            ("backtests", [candidate, rest @ ..]) => Some(Self::Backtest(
                run.to_owned(),
                candidate_id(candidate)?,
                backtests::View::parse(rest, &query_params(raw_query)?)?,
            )),
            ("metrics", ["portfolio-runs", candidate]) => {
                Some(Self::Portfolio(run.to_owned(), candidate_id(candidate)?))
            }
            ("metrics", ["parameter-matrix"]) => Some(Self::FixedMatrix(
                run.to_owned(),
                parameter_matrix::View::parse(&query_params(raw_query)?)?,
            )),
            _ => None,
        }
    }

    fn run(&self) -> &str {
        match self {
            Self::Backtest(run, ..) | Self::Portfolio(run, ..) | Self::FixedMatrix(run, ..) => run,
        }
    }

    pub(super) fn preview(path: &str) -> Option<Self> {
        let run = path
            .strip_prefix("/api/app/metrics/")?
            .strip_suffix("/parameter-matrix/review-preview")?;
        valid_run_id(run)
            .then(|| Self::FixedMatrix(run.to_owned(), parameter_matrix::View::Preview))
    }
}

pub(super) fn candidate_id(segment: &str) -> Option<String> {
    let id = percent_decode_str(segment).decode_utf8().ok()?;
    let parts = id.split(':').collect::<Vec<_>>();
    let [_, workflow, _] = parts.as_slice() else {
        return None;
    };
    (id.len() <= 256
        && parts.iter().all(|part| valid_run_id(part))
        && matches!(
            *workflow,
            "single_backtest"
                | "parameter_matrix"
                | "walk_forward_analysis"
                | "rolling_validation"
        ))
    .then(|| id.into_owned())
}

#[derive(Default)]
pub(super) struct ResultReads {
    entries: HashMap<Query, (Evidence, Bytes)>,
    cached_bytes: usize,
}

impl ResultReads {
    pub(super) fn get(&mut self, repo: &Path, query: Query) -> Option<Bytes> {
        let root = &repo.join("outputs/app");
        if let Some((evidence, body)) = self.entries.get(&query) {
            if unchanged(root, evidence) {
                return Some(body.clone());
            }
        }
        if let Some((_, body)) = self.entries.remove(&query) {
            self.cached_bytes -= body.len();
        }
        let mut source = Source::open(root, query.run())?;
        let value = match &query {
            Query::Backtest(_, candidate, view) => backtests::project(&mut source, candidate, view),
            Query::Portfolio(_, candidate) => parameter_matrix::portfolio(&mut source, candidate),
            Query::FixedMatrix(_, view) => {
                parameter_matrix::committed_matrix(&mut source, repo, *view)
                    .or_else(|| parameter_matrix::fixed_matrix(&mut source, repo, *view))
            }
        }?;
        let evidence = source.evidence;
        if !unchanged(root, &evidence) {
            return None;
        }
        let body = Bytes::from(serde_json::to_vec(&value).ok()?);
        const CACHE_BYTES: usize = 8 * 1024 * 1024;
        if !matches!(query, Query::FixedMatrix(..)) && body.len() <= CACHE_BYTES {
            if self.entries.len() >= 64 || self.cached_bytes + body.len() > CACHE_BYTES {
                self.entries.clear();
                self.cached_bytes = 0;
            }
            self.cached_bytes += body.len();
            self.entries.insert(query, (evidence, body.clone()));
        }
        Some(body)
    }
}

pub(super) struct Source<'a> {
    pub(super) run: &'a str,
    pub(super) root: &'a Path,
    package: Package,
    evidence: Evidence,
    capture: bool,
}

impl<'a> Source<'a> {
    pub(super) fn open(root: &'a Path, run: &'a str) -> Option<Self> {
        let commit = root.join("result_packages").join(format!("{run}.json"));
        let mut evidence = Vec::new();
        let stamp = track(root, &commit, &mut evidence)?;
        let package = manifest(&read(root, &commit, stamp)?, run)?;
        super::track_registry_commit(root, run, &package, &mut evidence)?;
        Some(Self {
            run,
            root,
            package,
            evidence,
            capture: false,
        })
    }

    pub(super) fn open_capture(root: &'a Path, run: &'a str) -> Option<Self> {
        let mut source = Self::open(root, run)?;
        source.capture = true;
        Some(source)
    }

    pub(super) fn chart(&self, name: &str) -> PathBuf {
        self.root.join("chart_payloads").join(self.run).join(name)
    }

    pub(super) fn snapshot(&self, name: &str) -> PathBuf {
        self.root.join("run_snapshots").join(self.run).join(name)
    }

    pub(super) fn candidate_path(&self, candidate: &str, kinds: &[&str]) -> Option<PathBuf> {
        let refs = self.package.candidate_refs.get(candidate)?;
        let mut records = self.package.records.iter().filter(|record| {
            record["candidate_id"] == candidate
                && record["artifact_type"]
                    .as_str()
                    .is_some_and(|kind| kinds.contains(&kind))
                && record["relative_path"]
                    .as_str()
                    .is_some_and(|path| refs.contains(path))
        });
        let path = records.next()?["relative_path"].as_str()?;
        records.next().is_none().then(|| self.root.join(path))
    }

    pub(super) fn artifact_bytes(&mut self, path: &Path) -> Option<Vec<u8>> {
        let stamp = track(self.root, path, &mut self.evidence)?;
        Some(super::metrics::verified_bytes(self.root, path, stamp, &self.package)?.0)
    }

    pub(super) fn artifact(&mut self, path: &Path) -> Option<Value> {
        let stamp = track(self.root, path, &mut self.evidence)?;
        verified_json(self.root, path, stamp, &self.package)
    }

    pub(super) fn optional_json(&mut self, path: &Path) -> Option<Option<Value>> {
        let stamp = track_optional(self.root, path, &mut self.evidence)?;
        let Some(raw) = optional_bytes(self.root, path, stamp, &self.package)? else {
            return Some(None);
        };
        let raw = raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw);
        exact_json_numbers(raw)?;
        Some(Some(decode(raw)?))
    }

    pub(super) fn metrics_index(&mut self) -> Option<Value> {
        let path = self.chart("metrics_overview_payload.json");
        let index = if self.capture && self.artifact_record(&path).is_none() {
            // Legacy packages committed the canonical bundle and each series
            // shard before registering the enclosing chart index as an artifact.
            let canonical = self.canonical()?;
            if canonical["validation"]["status"] != "valid" {
                return None;
            }
            let index = self.optional_json(&path)??;
            let mut ids = std::collections::HashSet::new();
            for row in index["payload"]["rows"].as_array()? {
                let id = row["backtest_id"].as_str()?;
                if !self.has_candidate(id) || !ids.insert(id) {
                    return None;
                }
            }
            index
        } else {
            self.artifact(&path)?
        };
        if index["schema_version"] != "metrics_overview_index.v1"
            || index["contract_id"] != "lo2cin4bt.metrics_overview_index.v1"
            || index["run_id"] != self.run
            || (self.capture && index["payload"]["run_id"] != self.run)
            || index["payload"]["schema_version"] != "1.32"
            || !index["payload"]["annualization"].is_object()
            || !index["payload"]["strategy_summary"]["time_context"].is_object()
            || !index["series"].as_array()?.iter().all(Value::is_object)
            || !(index["benchmark_series"].is_object() || index["benchmark_series"].is_null())
        {
            return None;
        }
        Some(index)
    }

    pub(super) fn metrics(&mut self) -> Option<Value> {
        Some(self.metrics_index()?["payload"].take())
    }

    pub(super) fn canonical(&mut self) -> Option<Value> {
        let path = self.unique_artifact_path("canonical_result_bundle_json")
            .unwrap_or_else(|| self.snapshot("canonical_result_bundle.json"));
        self.artifact(&path)
    }

    pub(super) fn cash_metadata(&mut self, canonical: &Value, candidates: &[Value]) -> Option<Value> {
        super::cash_series::metadata(self.root, self.run, &self.package, canonical, candidates, &mut self.evidence)
    }

    pub(super) fn has_candidate(&self, candidate: &str) -> bool {
        self.package.candidate_refs.contains_key(candidate)
    }

    pub(super) fn sole_candidate(&self) -> Option<String> {
        (self.package.candidate_count == 1)
            .then(|| self.package.candidate_refs.keys().next().cloned())
            .flatten()
    }

    pub(super) fn current(&self) -> bool {
        unchanged(self.root, &self.evidence)
    }

    pub(super) fn package(&self) -> &Package {
        &self.package
    }

    pub(super) fn unique_artifact_path(&self, kind: &str) -> Option<PathBuf> {
        let mut records = self.package.records.iter().filter(|record| record["artifact_type"] == kind && record["candidate_id"].is_null());
        let path = records.next()?["relative_path"].as_str()?;
        records.next().is_none().then(|| self.root.join(path))
    }

    pub(super) fn artifact_record(&self, path: &Path) -> Option<&Value> {
        let relative = path.strip_prefix(self.root).ok()?.to_str()?.replace('\\', "/");
        self.package.records.iter().find(|row| row["relative_path"] == relative)
    }

    pub(super) fn has_matrix_summary(&self) -> bool {
        if self.capture && self.package.workflow == "single_backtest" && self.package.candidate_count == 1 {
            return false;
        }
        self.package.records.iter().any(|record| {
            record["artifact_type"] == "portfolio_matrix_summary_json"
                || (record["artifact_type"] == "portfolio_metadata_json"
                    && record["relative_path"]
                        .as_str()
                        .and_then(|path| Path::new(path).file_name())
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| {
                            let name = name.to_ascii_lowercase();
                            name.contains("portfolio_matrix_summary")
                                || name.contains("portfolio-matrix-summary")
                        }))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn result_paths_reject_traversal_and_legacy_aliases() {
        for candidate in [
            "..",
            "%2e%2e",
            "a%2fb:single_backtest:fixed",
            "a:single_backtest:%5cfoo",
            "a:single_backtest:%253a",
            "a:unknown:fixed",
            "a:single_backtest:fixed.",
        ] {
            assert!(Query::parse(&format!("backtests/run/{candidate}"), "").is_none());
        }
        assert!(Query::parse(
            "backtests/run/a%3Asingle_backtest%3Afixed/sections/%2e%2e",
            ""
        )
        .is_none());
        assert!(
            Query::parse("metrics/run/portfolio-runs/a%3Asingle_backtest%3Afixed", "").is_some()
        );
    }
}
