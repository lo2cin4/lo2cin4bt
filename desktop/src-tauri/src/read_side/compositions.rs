mod metrics_export;

use std::collections::HashMap;
use std::path::Path;

use bytes::Bytes;
use serde_json::{json, Value};

use super::filesystem::read;
use super::series::{track, track_optional, unchanged, Evidence};
use super::{decode, digest, exact_json_numbers, manifest, query_params, valid_run_id, Package};
use crate::strategy_compiler::Compiler;

const CANDIDATE: &str = "composition";
const COMPOSITION: &str = "strategy_composition_bundle.v1";
const RECONFIGURED: &str = "strategy_composition_bundle.v2";
const ANALYSIS: &str = "strategy_composition_analysis_bundle.v2";
const ROLES: &[&str] = &[
    "composition_assets",
    "composition_calendar",
    "composition_correlations",
    "composition_equity",
    "composition_rolling",
    "composition_sleeves",
    "composition_trade_attribution",
    "composition_trades",
    "composition_transfers",
];
const ANALYSIS_ROLES: &[&str] = &[
    "composition_analysis_equity",
    "composition_analysis_trade_attribution",
];

#[derive(Clone, Eq, Hash, PartialEq)]
pub(super) enum View {
    Overview,
    SavedProjection,
    Charts,
    Table {
        role: String,
        page: usize,
        size: usize,
    },
    AiReadable,
}

impl View {
    pub(super) fn parse<'a>(path: &'a str, query: &str) -> Option<(&'a str, Self)> {
        let mut parts = path.split('/');
        let run = parts.next()?;
        if !valid_run_id(run) || run == "catalog" {
            return None;
        }
        let view = match parts.next() {
            None => Self::Overview,
            Some("saved-projection") => Self::SavedProjection,
            Some("charts") => Self::Charts,
            Some("ai-readable") => Self::AiReadable,
            Some("tables") => {
                let role = parts.next()?;
                if !valid_run_id(role) {
                    return None;
                }
                let params = query_params(query)?;
                let int = |key, default| match params.get(key) {
                    Some(value) => value.trim().parse::<usize>().ok(),
                    None => Some(default),
                };
                let page = int("page", 1)?;
                let size = int("page_size", 10)?;
                if page == 0 || !matches!(size, 10 | 20 | 50) {
                    return None;
                }
                Self::Table {
                    role: role.to_owned(),
                    page,
                    size,
                }
            }
            _ => return None,
        };
        parts.next().is_none().then_some((run, view))
    }
}

#[derive(Default)]
pub(super) struct Compositions {
    cache: HashMap<(String, View), (Evidence, Bytes)>,
    engine: Compiler,
}

impl Compositions {
    pub(super) fn get(&mut self, repo: &Path, root: &Path, run: &str, view: View) -> Option<Bytes> {
        let key = (run.to_owned(), view);
        if let Some((files, body)) = self.cache.get(&key) {
            if unchanged(root, files) {
                return Some(body.clone());
            }
        }
        self.cache.remove(&key);
        let mut files = Evidence::new();
        let saved = Saved::load(root, run, &mut files)?;
        let projector = Projector {
            repo,
            root,
            engine: &self.engine,
        };
        let value = match &key.1 {
            View::Overview => saved.overview(root, &mut files),
            View::SavedProjection => projector.saved_projection(&saved, &mut files),
            View::Charts => projector.charts(&saved, &mut files),
            View::Table { role, page, size } => {
                let offset = (page - 1).saturating_mul(*size);
                let result = projector.table(
                    &saved,
                    role,
                    json!({"page": {"offset":offset,"limit":size}}),
                    &mut files,
                )?;
                let payload = json!({
                    "role": role, "columns": result.get("columns")?, "rows": result.get("rows")?,
                    "page": page, "page_size": size, "total_rows": saved.body["artifacts"][role]["row_count"],
                });
                fits_ascii_json(&payload, 512 * 1024).then_some(payload)
            }
            View::AiReadable => metrics_export::project(&saved.body, &saved.hash),
        }?;
        if !unchanged(root, &files) {
            return None;
        }
        let body = Bytes::from(serde_json::to_vec(&value).ok()?);
        // Large responses can be served without retaining them on the heap.
        if body.len() <= 2 * 1024 * 1024 {
            if self.cache.len() >= 32 {
                self.cache.clear();
            }
            self.cache.insert(key, (files, body.clone()));
        }
        Some(body)
    }
}

// Python's budgets use json.dumps with default ASCII escaping and spacing.
// A conservative numeric allowance leaves boundary cases to the worker.
fn fits_ascii_json(value: &Value, limit: usize) -> bool {
    fn string_size(value: &str) -> usize {
        2 + value
            .chars()
            .map(|c| match c {
                '"' | '\\' | '\n' | '\r' | '\t' | '\x08' | '\x0c' => 2,
                '\0'..='\x1f' | '\x7f'..='\u{ffff}' => 6,
                '\u{10000}'..=char::MAX => 12,
                _ => 1,
            })
            .sum::<usize>()
    }
    fn size(value: &Value) -> usize {
        match value {
            Value::Object(fields) => {
                2 + fields.len().saturating_sub(1) * 2
                    + fields
                        .iter()
                        .map(|(key, value)| string_size(key) + 2 + size(value))
                        .sum::<usize>()
            }
            Value::Array(items) => {
                2 + items.len().saturating_sub(1) * 2 + items.iter().map(size).sum::<usize>()
            }
            Value::String(value) => string_size(value),
            Value::Number(value) => value.to_string().len() + 2,
            Value::Null => 4,
            Value::Bool(value) => {
                if *value {
                    4
                } else {
                    5
                }
            }
        }
    }
    size(value) <= limit
}

struct Saved {
    run: String,
    package: Package,
    candidate: Value,
    body: Value,
    hash: String,
}

impl Saved {
    fn load(root: &Path, run: &str, files: &mut Evidence) -> Option<Self> {
        if !valid_run_id(run) {
            return None;
        }
        let path = root.join("result_packages").join(format!("{run}.json"));
        let raw = read(root, &path, track(root, &path, files)?)?;
        let package = manifest(&raw, run)?;
        let analysis = match package.workflow.as_str() {
            "strategy_composition" => false,
            "strategy_composition_analysis" => true,
            _ => return None,
        };
        let mut value = decode(&raw)?;
        let index = value["candidates"]
            .as_array()?
            .iter()
            .position(|row| row["candidate_id"] == CANDIDATE)?;
        let candidate = value["candidates"][index].take();
        let role = if analysis {
            "composition_analysis_manifest"
        } else {
            "composition_manifest"
        };
        let record = candidate_record(&package, &candidate, role)?;
        if record["row_count"] != 1
            || record["size_bytes"].as_u64()? > (if analysis { 256 } else { 128 }) * 1024
        {
            return None;
        }
        let path = artifact_path(root, run, record)?;
        let bytes = read(root, &path, track(root, &path, files)?)?;
        exact_json_numbers(&bytes)?;
        let hash = format!("sha256:{}", digest(&bytes));
        if record["size_bytes"].as_u64()? != bytes.len() as u64 || record["content_hash"] != hash {
            return None;
        }
        let body = decode(&bytes)?;
        let schema = body["schema_version"].as_str()?;
        if record["schema_version"] != schema
            || (analysis && (schema != ANALYSIS || body["execution_mode"] != "analyze_saved"))
            || (!analysis && !matches!(schema, COMPOSITION | RECONFIGURED))
            || (schema == RECONFIGURED && body["execution_mode"] != "reconfigure_new")
            || body["run_id"] != run
            || body["validation"]["status"] != "valid"
        {
            return None;
        }
        let artifacts = body["artifacts"].as_object()?;
        let expected = if analysis { ANALYSIS_ROLES } else { ROLES };
        let extra = usize::from(schema == RECONFIGURED);
        if artifacts.len() != expected.len() + extra
            || !expected.iter().all(|role| artifacts.contains_key(*role))
            || (extra == 1 && !artifacts.contains_key("composition_period_cash_attribution"))
        {
            return None;
        }
        Some(Self {
            run: run.to_owned(),
            package,
            candidate,
            body,
            hash,
        })
    }

    fn analysis(&self) -> bool {
        self.body["schema_version"] == ANALYSIS
    }

    fn table_ref(&self, root: &Path, role: &str, files: &mut Evidence) -> Option<Value> {
        let declared = self.body["artifacts"].get(role)?;
        let record = candidate_record(&self.package, &self.candidate, role)?;
        let path = artifact_path(root, &self.run, record)?;
        if ["row_count", "size_bytes", "content_hash"]
            .iter()
            .any(|key| declared.get(key) != record.get(key))
            || path.file_name()?.to_str()? != declared["file"].as_str()?
            || path.extension()?.to_str()? != "parquet"
            || record["size_bytes"].as_u64()? > 2 * 1024 * 1024 * 1024
            || track(root, &path, files)?.size != record["size_bytes"].as_u64()?
        {
            return None;
        }
        Some(json!({
            "relative_path": record["relative_path"], "size_bytes": record["size_bytes"],
            "content_hash": record["content_hash"], "row_count": record["row_count"],
            "selected_rows": record["row_count"],
        }))
    }

    fn overview(&self, root: &Path, files: &mut Evidence) -> Option<Value> {
        let mut output = self.body.clone();
        let fields = output.as_object_mut()?;
        for key in [
            "artifacts",
            "source_file_hashes",
            "status",
            "parent_package",
            "parent_manifest",
            "consumed_parent_roles",
        ] {
            fields.remove(key);
        }
        if let Some(benchmark) = output["benchmark"].as_object().cloned() {
            let mut benchmark = benchmark;
            benchmark.remove("consumed_hashes");
            output["benchmark"] = Value::Object(benchmark);
        }
        let mut sources = Vec::new();
        if let Some(identities) = self.body.get("identities") {
            for identity in identities.as_array()? {
                let entry = registry(root, identity["run_id"].as_str()?, files)?;
                let label = match entry.get("display_label") {
                    Some(Value::String(label)) if !label.is_empty() => label,
                    None | Some(Value::Null | Value::String(_)) => {
                        identity["candidate_id"].as_str()?
                    }
                    _ => return None,
                };
                sources.push(json!({"identity": identity, "label": label}));
            }
        }
        let tables = self.body["artifacts"]
            .as_object()?
            .iter()
            .map(|(role, record)| {
                Some((
                    role.clone(),
                    json!({"row_count": record["row_count"].as_u64()?}),
                ))
            })
            .collect::<Option<serde_json::Map<_, _>>>()?;
        let entry = registry(root, &self.run, files)?;
        output["name"] = entry
            .get("semantic_label")
            .cloned()
            .unwrap_or_else(|| json!(self.run));
        output["status"] = json!("completed");
        output["sources"] = json!(sources);
        output["tables"] = Value::Object(tables);
        Some(output)
    }
}

fn artifact_path(root: &Path, run: &str, record: &Value) -> Option<std::path::PathBuf> {
    let path = root.join(record["relative_path"].as_str()?);
    let expected = root.join("run_snapshots").join(run);
    (path.starts_with(&expected) && path != expected).then_some(path)
}

fn candidate_record<'a>(package: &'a Package, candidate: &Value, role: &str) -> Option<&'a Value> {
    let refs = candidate["artifact_refs"].as_array()?;
    let mut records = package.records.iter().filter(|record| {
        record["artifact_type"] == role
            && record["candidate_id"] == CANDIDATE
            && refs.contains(&record["relative_path"])
    });
    let record = records.next()?;
    records.next().is_none().then_some(record)
}

fn registry(root: &Path, run: &str, files: &mut Evidence) -> Option<Value> {
    if !valid_run_id(run) {
        return None;
    }
    let path = root.join("run_registry").join(format!("{run}.json"));
    match track_optional(root, &path, files)? {
        Some(stamp) => {
            let raw = read(root, &path, stamp)?;
            exact_json_numbers(&raw)?;
            decode(&raw).filter(Value::is_object)
        }
        None => Some(json!({})),
    }
}

struct Projector<'a> {
    repo: &'a Path,
    root: &'a Path,
    engine: &'a Compiler,
}

impl Projector<'_> {
    fn table(
        &self,
        saved: &Saved,
        role: &str,
        selection: Value,
        files: &mut Evidence,
    ) -> Option<Value> {
        let table = saved.table_ref(self.root, role, files)?;
        self.engine.operation(
            self.repo,
            "strategy_composition_table_view",
            json!({
                "root": self.root, "table": table, "selection": selection,
            }),
        )
    }

    fn charts(&self, saved: &Saved, files: &mut Evidence) -> Option<Value> {
        let analysis = saved.analysis();
        let role = if analysis {
            "composition_analysis_equity"
        } else {
            "composition_equity"
        };
        let count = if analysis {
            saved.body["artifacts"][role]["row_count"].as_u64()?
        } else {
            saved.body["observation_count"].as_u64()?
        };
        if !(1..=250_000).contains(&count)
            || saved.body["artifacts"][role]["row_count"].as_u64()? != count
        {
            return None;
        }
        let limit = if analysis {
            1500
        } else {
            1500.min(6000 / (saved.body["identities"].as_array()?.len() + 1))
        };
        let mut table = self.table(saved, role, json!({"sample":{"limit":limit}}), files)?;
        let equity = table.get_mut("rows")?.take();
        let times: Vec<_> = equity
            .as_array()?
            .iter()
            .map(|row| row["time_ms"].as_i64())
            .collect::<Option<_>>()?;
        let mut output = json!({"equity":equity, "source_observations":count,
            "display_observations":times.len(), "sampled": (times.len() as u64) < count});
        let at_times = |role, limit, files: &mut Evidence| {
            self.table(
                saved,
                role,
                json!({"times":{"values":times,"limit":limit}}),
                files,
            )?
            .get_mut("rows")
            .map(Value::take)
        };
        if analysis {
            output["sleeves"] = json!([]);
            output["correlations"] = saved
                .body
                .get("correlations")
                .cloned()
                .unwrap_or_else(|| json!([]));
            output["rolling"] = saved
                .body
                .get("rolling_correlations")
                .cloned()
                .unwrap_or_else(|| json!([]));
        } else {
            if saved.body["artifacts"]["composition_correlations"]["row_count"].as_u64()? > 528 {
                return None;
            }
            output["sleeves"] = at_times("composition_sleeves", 6000, files)?;
            output["rolling"] = at_times("composition_rolling", 6000, files)?;
            output["correlations"] = self
                .table(
                    saved,
                    "composition_correlations",
                    json!({"sample":{"limit":528}}),
                    files,
                )?
                .get_mut("rows")?
                .take();
        }
        if saved.body.get("benchmark").is_some() {
            output["benchmark"] = if saved.body["artifacts"]
                .get("composition_benchmark_alignment")
                .is_some()
            {
                at_times("composition_benchmark_alignment", 1500, files)?
            } else {
                json!([])
            };
        }
        Some(output)
    }

    fn saved_projection(&self, saved: &Saved, files: &mut Evidence) -> Option<Value> {
        // The Python projection first requires the same overview evidence.
        saved.overview(self.root, files)?;
        let analysis = saved.analysis();
        let body = &saved.body;
        let periods = body["metrics"]["periods_per_year"]["value"].as_f64()?;
        let config = &body[if analysis { "calculation" } else { "config" }];
        if periods <= 0.0 {
            return None;
        }
        let equity_role = if analysis {
            "composition_analysis_equity"
        } else {
            "composition_equity"
        };
        let attribution_role = if analysis {
            "composition_analysis_trade_attribution"
        } else {
            "composition_trade_attribution"
        };
        let trades = if analysis {
            let parent = Saved::load(self.root, body["parent"]["run_id"].as_str()?, files)?;
            let trades = parent.table_ref(self.root, "composition_trades", files)?;
            if trades != body["consumed_parent_roles"]["composition_trades"] {
                return None;
            }
            trades
        } else {
            saved.table_ref(self.root, "composition_trades", files)?
        };
        let cash = body
            .get("analysis_cash_attribution")
            .or_else(|| body.get("cash_attribution"))?;
        let summary = body
            .get("analysis_trade_statistics")
            .or_else(|| body.get("trade_statistics"))?;
        let mut request = json!({
            "root": self.root, "equity": saved.table_ref(self.root, equity_role, files)?,
            "trades": trades, "attribution": saved.table_ref(self.root, attribution_role, files)?,
            "expected_closed_count": cash["closed_count"].as_u64()?,
            "periods_per_year": periods, "risk_free_rate": config["risk_free_rate_annual"].as_f64()?,
        });
        if analysis {
            request["trade_window"] = json!([
                body["effective_window"]["start_time_ms"].as_i64()?,
                body["effective_window"]["end_time_ms"].as_i64()?
            ]);
        }
        let result =
            self.engine
                .operation(self.repo, "strategy_composition_saved_projection", request)?;
        for name in ["total_return", "max_drawdown"] {
            let expected = body["metrics"][name]["value"].as_f64();
            if (analysis && expected.is_none())
                || expected.is_some_and(|expected| {
                    result[name]
                        .as_f64()
                        .is_none_or(|actual| (actual - expected).abs() > 1e-9)
                })
            {
                return None;
            }
        }
        if analysis {
            let points = result["drawdown"].as_array()?;
            if points.first()?["time_ms"] != body["effective_window"]["start_time_ms"]
                || points.last()?["time_ms"] != body["effective_window"]["end_time_ms"]
            {
                return None;
            }
        }
        (result["trade_count"].as_u64()? == summary["included_count"].as_u64()?).then_some(result)
    }
}
