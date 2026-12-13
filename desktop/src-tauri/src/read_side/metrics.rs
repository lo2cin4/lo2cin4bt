use std::collections::HashMap;
use std::path::Path;

use bytes::Bytes;
use serde_json::{json, Value};

use super::filesystem::{file_generation, read, safe_directory, Generation};
use super::{decode, digest, exact_json_numbers, manifest, Package};

#[derive(Default)]
pub(super) struct Overviews {
    rows: HashMap<String, ([Option<Generation>; 5], Bytes)>,
}

impl Overviews {
    pub(super) fn get(&mut self, root: &Path, run: &str) -> Option<Bytes> {
        let snapshots = root.join("run_snapshots");
        let charts = root.join("chart_payloads");
        let commits = root.join("result_packages");
        let snapshot = snapshots.join(run);
        let chart = charts.join(run);
        for path in [
            root.parent()?,
            root,
            &snapshots,
            &charts,
            &commits,
            &snapshot,
            &chart,
        ] {
            safe_directory(path)?;
        }
        let commit = commits.join(format!("{run}.json"));
        let index = chart.join("metrics_overview_payload.json");
        let canonical = snapshot.join("canonical_result_bundle.json");
        let backtests = snapshot.join("backtest_result_index.json");
        let registry = root.join("run_registry").join(format!("{run}.json"));
        let read_stamps = || {
            Some([
                Some(file_generation(&commit)??),
                Some(file_generation(&index)??),
                Some(file_generation(&canonical)??),
                file_generation(&backtests)?,
                file_generation(&registry)?,
            ])
        };
        let no_cash_ledger = || {
            ["cash_matrix_validation.json", "cash_ledger_validation.json"]
                .iter()
                .all(|name| file_generation(&snapshot.join(name)) == Some(None))
        };
        let stamp = read_stamps()?;
        if no_cash_ledger() {
            if let Some((old, body)) = self.rows.get(run) {
                if stamp == *old {
                    return Some(body.clone());
                }
            }
        }
        let package = manifest(&read(root, &commit, stamp[0]?)?, run)?;
        super::track_registry_commit(root, run, &package, &mut Vec::new())?;
        let canonical = verified_json(root, &canonical, stamp[2]?, &package)?;
        let native_cash = canonical["artifact_type"] == "cash_spot_bundle"
            && stamp[4].and_then(|generation| read(root, &registry, generation))
                .and_then(|raw| decode(&raw))
                .is_some_and(|record| record["execution_backend"] == "rust_cash_ledger");
        // Historical cash responses require additional projections.
        let portfolio = matches!(
            canonical["artifact_type"].as_str()?,
            "perpetual_backtest_bundle" | "multi_asset_portfolio_matrix_bundle"
        ) && no_cash_ledger();
        if !portfolio && !native_cash {
            return None;
        }
        if let Some(raw) = optional_bytes(root, &backtests, stamp[3], &package)? {
            decode(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))?.as_object()?;
        }
        let index = verified_json(root, &index, stamp[1]?, &package)?;
        let mut value = project_overview(index, run)?;
        if native_cash {
            let mut evidence = Vec::new();
            value["candidate_metadata"] = super::cash_series::metadata(
                root, run, &package, &canonical, value["rows"].as_array()?, &mut evidence,
            )?;
            if !super::series::unchanged(root, &evidence) {
                return None;
            }
        }
        if stamp != read_stamps()? || !native_cash && !no_cash_ledger() {
            return None;
        }
        let body = Bytes::from(serde_json::to_vec(&value).ok()?);
        if self.rows.len() >= 16 {
            self.rows.clear();
        }
        if !native_cash {
            self.rows.insert(run.to_owned(), (stamp, body.clone()));
        }
        Some(body)
    }
}

/// Navigation needs the complete candidate list, without curves or financial detail.
pub(super) fn navigation_header(root: &Path, run: &str) -> Option<Bytes> {
    let mut source = super::result_reads::Source::open(root, run)?;
    let canonical = source.canonical()?;
    let overview = source.metrics()?;
    let rows = overview["rows"].as_array()?;
    if canonical["run_id"] != run || canonical["validation"]["status"] != "valid"
        || overview["run_id"] != run || rows.is_empty() || rows.len() != source.package().candidate_count
    {
        return None;
    }
    let mut ids = std::collections::HashSet::new();
    for candidate in canonical["candidates"].as_array()? {
        let id = candidate["strategy_id"].as_str()?;
        if !source.has_candidate(id) || !ids.insert(id) {
            return None;
        }
    }
    let mut candidates = Vec::with_capacity(rows.len());
    for row in rows {
        let id = row["backtest_id"].as_str()?;
        if !ids.remove(id) {
            return None;
        }
        candidates.push(json!({"backtest_id":id,"parameters":row["semantic_combo"].as_object()?}));
    }
    if !ids.is_empty() || !source.current() {
        return None;
    }
    let summary = &overview["strategy_summary"];
    let header = json!({
        "projection":"header","analytics_complete":false,"run_id":run,
        "strategy_summary":summary,"time_context":summary["time_context"],
        "annualization":null,"annualization_status":"unavailable",
        "unavailable_summary_fields":[],"candidates":candidates,
    });
    Some(Bytes::from(serde_json::to_vec(&header).ok()?))
}

pub(super) fn verified_json(
    root: &Path,
    path: &Path,
    stamp: Generation,
    package: &Package,
) -> Option<Value> {
    let (raw, record) = verified_bytes(root, path, stamp, package)?;
    exact_json_numbers(&raw)?;
    let value = decode(&raw)?;
    let rows = value
        .as_array()
        .or_else(|| value["rows"].as_array())
        .map_or(1, Vec::len);
    if record["row_count"].as_u64()? != rows as u64 {
        return None;
    }
    let schema = value["schema_version"].as_str()?;
    let expected = record["schema_version"].as_str()?;
    (schema == expected).then_some(value)
}

// Older packages omitted some snapshot records. Once a record exists, a missing
// file or a mismatched digest must never be treated as a legacy snapshot.
pub(super) fn optional_bytes(
    root: &Path,
    path: &Path,
    stamp: Option<Generation>,
    package: &Package,
) -> Option<Option<Vec<u8>>> {
    let relative = path.strip_prefix(root).ok()?.to_str()?.replace('\\', "/");
    if package.records.iter().any(|row| row["relative_path"] == relative) {
        return Some(Some(verified_bytes(root, path, stamp?, package)?.0));
    }
    match stamp {
        Some(stamp) => Some(Some(read(root, path, stamp)?)),
        None => Some(None),
    }
}

pub(super) fn verified_bytes<'a>(
    root: &Path,
    path: &Path,
    stamp: Generation,
    package: &'a Package,
) -> Option<(Vec<u8>, &'a Value)> {
    let relative = path.strip_prefix(root).ok()?.to_str()?.replace('\\', "/");
    let record = package
        .records
        .iter()
        .find(|record| record["relative_path"] == relative)?;
    if record["size_bytes"].as_u64()? != stamp.size {
        return None;
    }
    let raw = read(root, path, stamp)?;
    if record["content_hash"] != format!("sha256:{}", digest(&raw)) {
        return None;
    }
    Some((raw, record))
}

fn series_metadata(item: Value) -> Option<Value> {
    if item.is_null() {
        return Some(item);
    }
    let mut item = item.as_object()?.clone();
    for key in ["data_ref", "x", "y"] {
        item.remove(key);
    }
    let series_id = item.get("series_id").cloned().unwrap_or(Value::Null);
    item.entry("backtest_id").or_insert(series_id);
    Some(Value::Object(item))
}

pub(super) fn project_overview(mut index: Value, run: &str) -> Option<Value> {
    if index["schema_version"] != "metrics_overview_index.v1"
        || index["contract_id"] != "lo2cin4bt.metrics_overview_index.v1"
        || index["run_id"] != run
    {
        return None;
    }
    let mut payload = index["payload"].take().as_object()?.clone();
    if payload.get("schema_version")?.as_str()? != "1.32"
        || payload.get("run_id")? != run
        || !payload.get("annualization")?.is_object()
        || !payload
            .get("strategy_summary")?
            .get("time_context")?
            .is_object()
    {
        return None;
    }
    let series = index["series"]
        .as_array()?
        .iter()
        .cloned()
        .map(series_metadata)
        .collect::<Option<Vec<_>>>()?;
    let delivery = json!({
        "schema_version": "metrics_response_budget.v1",
        "mode": "summary", "full_series_included": false,
        "series_count": series.len(), "series_endpoint": format!("/api/app/metrics/{run}/series"),
        "candidate_details_included": false,
        "candidate_details_available": payload.get("portfolio").is_some_and(Value::is_object),
    });
    payload.insert("series".to_owned(), json!(series));
    payload.insert(
        "benchmark_series".to_owned(),
        series_metadata(index["benchmark_series"].take())?,
    );
    payload.insert("data_delivery".to_owned(), delivery);
    let raw_rows = payload.remove("rows").unwrap_or_else(|| json!([]));
    let rows: Vec<_> = raw_rows
        .as_array()?
        .iter()
        .filter_map(|row| {
            let mut row = row.as_object()?.clone();
            for key in [
                "result_validation",
                "candidate_detail_artifact",
                "candidate_detail_locator",
            ] {
                row.remove(key);
            }
            Some(Value::Object(row))
        })
        .collect();
    if let Some(Value::Object(mut portfolio)) = payload.remove("portfolio") {
        if rows.iter().any(|row| {
            row.get("backtest_id")
                .is_some_and(|id| !id.is_null() && !id.is_string())
        }) {
            return None;
        }
        let runs = portfolio.remove("runs");
        let summary = match portfolio.get("summary") {
            None => "",
            Some(value) => value
                .as_object()?
                .get("backtest_id")
                .map_or(Some(""), Value::as_str)?,
        };
        let selected = rows
            .iter()
            .find(|row| row["backtest_id"].as_str().unwrap_or("") == summary)
            .or_else(|| rows.first())
            .cloned()
            .unwrap_or_else(|| json!({}));
        portfolio.insert("summary".to_owned(), selected);
        portfolio.insert(
            "run_count".to_owned(),
            json!(runs
                .as_ref()
                .and_then(Value::as_array)
                .map_or(rows.len(), Vec::len)),
        );
        portfolio.insert(
            "run_detail_endpoint_template".to_owned(),
            json!(format!(
                "/api/app/metrics/{run}/portfolio-runs/{{candidate_id}}"
            )),
        );
        payload.insert("portfolio".to_owned(), Value::Object(portfolio));
    }
    payload.insert("rows".to_owned(), json!(rows));
    Some(Value::Object(payload))
}
