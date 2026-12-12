use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde_json::{json, Map, Value};

use super::catalog::canonical_json;
use super::digest;
use super::result_reads::Source;

mod download;
pub(super) use download::download;

const CURVES: &[&str] = &[
    "ohlc",
    "equity_series",
    "execution_equity_series",
    "drawdown_series",
    "benchmark_series",
];
const TABLES: &[&str] = &[
    "trade_rows",
    "closed_trade_rows",
    "holding_rows",
    "rebalance_rows",
    "allocation_change_rows",
    "risk_gate_rows",
    "signal_rows",
    "audit_rows",
    "bar_time_audit_rows",
    "monthly_return_rows",
    "yearly_return_rows",
    "turnover_distribution",
    "asset_contribution_rows",
];

#[derive(PartialEq, Eq, Hash)]
pub(super) enum View {
    Initial,
    Section {
        section: String,
        page: usize,
        size: usize,
    },
}

impl View {
    pub(super) fn parse(parts: &[&str], params: &HashMap<String, String>) -> Option<Self> {
        match parts {
            [] => match params.get("projection").map(String::as_str) {
                None | Some("full" | "summary") => Some(Self::Initial),
                _ => None,
            },
            ["sections", section] if CURVES.contains(section) || TABLES.contains(section) => {
                if [
                    "fill_id",
                    "side",
                    "completed",
                    "entry_from_ns",
                    "entry_to_ns",
                    "min_net_realized_atoms",
                    "sort_by",
                ]
                .iter()
                .any(|key| params.contains_key(*key))
                {
                    return None;
                }
                let page = page_arg(params, "page", 1)?;
                let size = page_arg(params, "page_size", 50)?;
                (size <= 500).then(|| Self::Section {
                    section: (*section).into(),
                    page,
                    size,
                })
            }
            _ => None,
        }
    }
}

fn page_arg(params: &HashMap<String, String>, key: &str, default: usize) -> Option<usize> {
    let n = match params.get(key) {
        Some(text) => text.parse().ok()?,
        None => default,
    };
    (n > 0).then_some(n)
}

pub(super) fn project(source: &mut Source<'_>, candidate: &str, view: &View) -> Option<Value> {
    project_index(source, candidate, view, false)
}

pub(super) fn project_index(
    source: &mut Source<'_>,
    candidate: &str,
    view: &View,
    capture: bool,
) -> Option<Value> {
    let index = detail_index(source, candidate)?;
    let payload = index["payload"].as_object()?;
    let refs = index["section_refs"].as_object()?;
    match view {
        View::Initial => initial(source, candidate, payload.clone(), refs, capture),
        View::Section {
            section,
            page,
            size,
        } => section_page(source, candidate, section, refs.get(section)?, *page, *size),
    }
}

fn detail_index(source: &mut Source<'_>, candidate: &str) -> Option<Value> {
    let path = source.candidate_path(
        candidate,
        &["backtest_detail_bundle_json", "backtest_detail_index"],
    )?;
    let index = source.artifact(&path)?;
    if index["schema_version"] != "backtest_detail_index.v2"
        || index["contract_id"] != "lo2cin4bt.backtest_detail_index.v2"
        || index["run_id"] != source.run
        || index["backtest_id"] != candidate
    {
        return None;
    }
    let payload = index["payload"].as_object()?;
    if payload.get("result_type")?.as_str()? == "portfolio"
        && payload.get("projection_revision")?.as_str()? != "indexed_detail.v3"
    {
        return None;
    }
    let refs = index["section_refs"].as_object()?;
    if refs.iter().any(|(field, desc)| {
        !(CURVES.contains(&field.as_str()) || TABLES.contains(&field.as_str()))
            || desc["schema_version"] != "backtest_detail_section_ref.v2"
            || !desc["page_refs"].is_object()
    }) {
        return None;
    }
    Some(index)
}

// Native publications keep candidate details in the verified detail index.
pub(super) fn portfolio(
    source: &mut Source<'_>,
    candidate: &str,
    summary: &Value,
) -> Option<Value> {
    let index = detail_index(source, candidate)?;
    let payload = index["payload"].as_object()?;
    let refs = index["section_refs"].as_object()?;
    if payload.get("result_type")? != "portfolio" || summary["backtest_id"] != candidate {
        return None;
    }
    let detail = initial(source, candidate, payload.clone(), refs, false)?;
    let mut quality = detail["data_quality"].clone();
    quality["status"] = summary["result_validation"]["status"].clone();
    quality["result_validation"] = summary["result_validation"].clone();
    let mut turnover = detail["turnover_summary"].clone();
    turnover["avg_trade_turnover"] = summary["avg_turnover"].clone();
    let changes = refs.get("allocation_change_rows")?;
    let total = count(changes, "row_count")?;
    if total > 50
        && changes["page_refs"].as_object()?.len()
            != total.div_ceil(count(changes, "page_size")?.max(1))
    {
        return None;
    }
    let rows = if total <= 50 {
        detail["allocation_change_rows"].clone()
    } else {
        section_page(
            source,
            candidate,
            "allocation_change_rows",
            changes,
            1,
            total,
        )?
        .get_mut("rows")?
        .take()
    };
    if rows.as_array()?.len() != total {
        return None;
    }
    Some(json!({
        "summary":summary,"allocation_change_rows":rows,"data_quality":quality,
        "turnover_summary":turnover,"benchmark_label":detail["benchmark_label"]
    }))
}

fn section_page(
    source: &mut Source<'_>,
    candidate: &str,
    field: &str,
    descriptor: &Value,
    page: usize,
    size: usize,
) -> Option<Value> {
    let total = count(descriptor, "row_count")?;
    let storage_size = count(descriptor, "page_size")?;
    if !(1..=500).contains(&storage_size) {
        return None;
    }
    let start = (page - 1).checked_mul(size)?;
    let end = start.checked_add(size)?;
    let bounded = end.min(total);
    let mut rows = Vec::new();
    if start < bounded {
        for number in start / storage_size..=(bounded - 1) / storage_size {
            let data = storage_page(source, field, descriptor, number + 1)?;
            let storage_start = number * storage_size;
            let left = start.saturating_sub(storage_start).min(data.len());
            let right = (bounded - storage_start).min(data.len());
            rows.extend_from_slice(&data[left..right]);
        }
    }
    Some(json!({
        "schema_version": "backtest_detail_section.v1",
        "contract_id": "lo2cin4bt.backtest_detail_section.v1",
        "run_id": source.run, "backtest_id": candidate, "section": field, "rows": rows,
        "pagination": {"page": page, "page_size": size, "total_rows": total,
            "total_pages": total.div_ceil(size).max(1), "has_next": end < total},
        "data_delivery": {"schema_version": "metrics_response_budget.v1",
            "mode": "section_page", "raw_data_available": true},
    }))
}

fn count(descriptor: &Value, key: &str) -> Option<usize> {
    usize::try_from(descriptor[key].as_u64()?).ok()
}

fn storage_page(
    source: &mut Source<'_>,
    field: &str,
    descriptor: &Value,
    page: usize,
) -> Option<Vec<Value>> {
    let reference = &descriptor["page_refs"][page.to_string()];
    if reference.is_null() {
        return Some(Vec::new());
    }
    let data = shared(
        source,
        reference,
        &format!("backtest_detail.section.{field}.page.{page}"),
    )?;
    data.as_array().cloned()
}

fn shared(source: &mut Source<'_>, reference: &Value, kind: &str) -> Option<Value> {
    let id = reference["series_id"].as_str()?;
    if reference["schema_version"] != "chart_shared_series_ref.v1"
        || reference["kind"] != kind
        || !is_hash(id)
    {
        return None;
    }
    let path = source.chart("shared_series").join(format!("{id}.json"));
    let mut envelope = source.artifact(&path)?;
    if envelope["schema_version"] != "chart_shared_series.v1"
        || envelope["contract_id"] != "lo2cin4bt.chart_shared_series.v1"
        || envelope["run_id"] != source.run
        || envelope["series_id"] != id
        || envelope["kind"] != kind
    {
        return None;
    }
    let data = envelope.get_mut("value")?.take();
    let mut canonical = String::new();
    canonical_json(&data, &mut canonical)?;
    if digest(canonical.as_bytes()) != id {
        canonical.push('\0');
        canonical.push_str(kind);
        if digest(canonical.as_bytes()) != id {
            return None;
        }
    }
    Some(data)
}

fn is_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

fn initial(
    source: &mut Source<'_>,
    candidate: &str,
    mut payload: Map<String, Value>,
    refs: &Map<String, Value>,
    capture: bool,
) -> Option<Value> {
    for name in ["cash_matrix_validation.json", "cash_ledger_validation.json"] {
        if source
            .optional_json(&source.snapshot(name))?
            .is_some_and(|validation| {
                !capture
                    || validation["performance_claims"] == false
                    || validation["candidates"][candidate]["ledger"]["performance_claims"] == false
            })
        {
            return None;
        }
    }
    if let Some(index) = source.optional_json(&source.snapshot("backtest_result_index.json"))? {
        if index["backtests"]
            .as_array()?
            .iter()
            .any(|row| row["backtest_id"] == candidate && row["result_type"] == "usdt_perpetual")
        {
            return None;
        }
    }
    let mut sections = Map::new();
    for (field, descriptor) in refs {
        let curve = CURVES.contains(&field.as_str());
        let data = if curve {
            let kind = format!("backtest_detail.section.{field}.sample");
            let kind = match descriptor["sample_kind"].as_str() {
                Some(text) if !text.is_empty() => text,
                _ => &kind,
            };
            shared(source, &descriptor["sample_ref"], kind)?
        } else {
            Value::Array(
                storage_page(source, field, descriptor, 1)?
                    .into_iter()
                    .take(50)
                    .collect(),
            )
        };
        payload.insert(field.clone(), data);
        sections.insert(field.clone(), json!({
            "total_rows": count(descriptor, "row_count")?, "mode": if curve {"downsampled"} else {"page"},
            "page_size": 50, "raw_data_available": true,
        }));
    }
    if !valid_initial(&payload, source.run, candidate) {
        return None;
    }
    let canonical_path = source.snapshot("canonical_result_bundle.json");
    if !payload
        .get("artifact_source_refs")?
        .as_array()?
        .iter()
        .any(|raw| {
            raw.as_str()
                .is_some_and(|path| same_path(path, &canonical_path))
        })
    {
        return None;
    }
    let canonical = source.artifact(&canonical_path)?;
    if canonical["schema_version"] != "canonical_result_bundle.v1"
        || canonical["validation"]["status"] != "valid"
        || Some(&canonical["result_hashes"]) != payload.get("source_hashes")
    {
        return None;
    }
    let overview = source.metrics()?;
    let row = overview["rows"]
        .as_array()?
        .iter()
        .find(|row| row["backtest_id"] == candidate)?;
    let summary = &overview["strategy_summary"];
    if summary["time_context"].as_object()?.is_empty() {
        return None;
    }
    payload.extend(json!({
        "api_projection_schema_version": "backtest_detail_api.v2",
        "strategy_summary": summary, "time_context": summary["time_context"],
        "annualization": overview["annualization"],
        "projected_session_count": row["projected_session_count"],
        "projected_return_interval_count": row["projected_return_interval_count"],
        "data_delivery": {"schema_version": "metrics_response_budget.v1", "mode": "initial",
            "curve_point_limit": 2000, "row_page_size": 50, "sections": sections, "raw_data_available": true,
            "section_endpoint": "/sections/{section}", "raw_download": "export.csv"},
    }).as_object()?.clone());
    Some(Value::Object(payload))
}

fn same_path(raw: &str, expected: &Path) -> bool {
    let path = PathBuf::from(raw);
    path.is_absolute() && path.canonicalize().is_ok_and(|path| path == expected)
}

fn valid_initial(payload: &Map<String, Value>, run: &str, candidate: &str) -> bool {
    let Some(hashes) = payload.get("source_hashes").and_then(Value::as_array) else {
        return false;
    };
    let value = |key| payload.get(key).unwrap_or(&Value::Null);
    if value("schema_version") != "backtest_detail_bundle.v3"
        || value("contract_id") != "lo2cin4bt.backtest_detail_bundle.v3"
        || value("run_id") != run
        || value("backtest_id") != candidate
        || value("ohlc").as_array().is_none_or(Vec::is_empty)
        || hashes.is_empty()
        || !hashes.iter().all(|hash| hash.as_str().is_some_and(is_hash))
    {
        return false;
    }
    if value("result_type") != "portfolio" {
        return true;
    }
    // The engine omits undefined ratios, return moments and trade statistics
    // when a series is flat or there are no closed trades.
    [
        (
            "metrics_matrix",
            &[
                "total_return",
                "cagr",
                "sharpe",
                "max_drawdown",
                "trade_count",
                "avg_holdings",
                "avg_gross_exposure",
                "avg_turnover",
                "annualized_std",
                "max_drawdown_duration_days",
            ][..],
        ),
        ("parameter_summary", &[]),
        (
            "data_quality",
            &["expected_symbols", "loaded_symbols", "missing_symbols"],
        ),
        ("turnover_summary", &["checkpoint_events", "trade_events"]),
        (
            "risk_diagnostics",
            &[
                "serial_correlation",
                "profit_concentration",
                "recovery_time",
            ],
        ),
        (
            "asset_contribution_summary",
            &[
                "portfolio_total_return",
                "total_asset_contribution",
                "residual_and_compounding",
            ],
        ),
    ]
    .iter()
    .all(|(field, required)| {
        value(field)
            .as_object()
            .is_some_and(|object| required.iter().all(|key| object.contains_key(*key)))
    }) && value("asset_contribution_rows")
        .as_array()
        .is_some_and(|rows| {
            let zero_total = value("asset_contribution_summary")["total_asset_contribution"]
                .as_f64()
                .is_some_and(|total| total.abs() <= 1e-12);
            rows.iter().all(|row| {
                row.get("contribution_share").is_some()
                    || (zero_total && row["return_contribution"].is_number())
            })
        })
}
