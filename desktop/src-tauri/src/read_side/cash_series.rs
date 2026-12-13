use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde_json::{json, value::RawValue, Map, Value};

use super::metrics::{optional_bytes, verified_bytes};
use super::saved_result_path::snapshot_relative;
use super::series::{track, track_optional, Evidence};
use super::{decode, exact_json_numbers, Package};

const COPIED_FIELDS: [&str; 22] = [
    "instrument_policies",
    "holdings",
    "stock_margin",
    "stock_margin_policy",
    "account_model",
    "asset_contribution_rows",
    "asset_contribution_summary",
    "attribution_source",
    "execution_timing",
    "timing_assumption",
    "dividend_reinvestment",
    "request_hash",
    "source_bundle_id",
    "source_content_hash",
    "decision_price_basis",
    "execution_price_basis",
    "dividends",
    "splits",
    "settlement_policy",
    "settlement_provenance",
    "corporate_action_knowledge",
    "dividend_withholding_tax",
];

pub(super) fn metadata(
    root: &Path,
    run: &str,
    package: &Package,
    canonical: &Value,
    series: &[Value],
    evidence: &mut Evidence,
) -> Option<Value> {
    let candidates = canonical["candidates"].as_array()?;
    if candidates.is_empty() || canonical["validation"]["status"] != "valid" {
        return None;
    }
    let mut output = json!({});
    if series.is_empty() {
        return Some(output);
    }
    let snapshot = root.join("run_snapshots").join(run);
    let index = snapshot_json(root, &snapshot.join("backtest_result_index.json"), package, evidence)?;
    let matrix = snapshot_json(
        root,
        &snapshot.join("cash_matrix_validation.json"),
        package,
        evidence,
    )?;
    let single = if matrix["schema_version"] == "cash_matrix_validation.v1" {
        if matrix["status"] != "valid" {
            return None;
        }
        Value::Null
    } else {
        snapshot_json(
            root,
            &snapshot.join("cash_ledger_validation.json"),
            package,
            evidence,
        )?
    };
    let mut ids = HashSet::new();
    for item in series {
        let id = item["backtest_id"].as_str()?;
        if id.is_empty() || !ids.insert(id) {
            return None;
        }
        let mut matched = candidates.iter().filter(|row| row["strategy_id"] == id);
        let native = matched.next()?;
        if matched.next().is_some() {
            return None;
        }
        let validation = if single.is_null() {
            &matrix["candidates"][id]["ledger"]
        } else {
            &single
        };
        if validation["schema_version"] != "cash_ledger_validation.v1"
            || validation["status"] != "valid"
            || validation["performance_claims"] != false
            || validation["candidate_id"] != id
            || !index["backtests"].as_array()?.iter().any(|item| {
                item["result_type"] == "cash_ledger_only"
                    && item["performance_claims"] == false
                    && item["backtest_id"] == id
            })
        {
            return None;
        }
        let relative = snapshot_relative(native["table_paths"]["equity_curve"].as_str()?, run)?;
        if !relative.starts_with(&format!("run_snapshots/{run}/managed_artifacts/")) {
            return None;
        }
        let curve = root.join(relative);
        let performance = curve.with_file_name("cash_performance.v1.json");
        let stamp = track(root, &performance, evidence)?;
        let (raw, record) = verified_bytes(root, &performance, stamp, package)?;
        let authority = performance_authority(&raw)?;
        let stamp = track(root, &curve, evidence)?;
        let (_, curve_record) = verified_bytes(root, &curve, stamp, package)?;
        let report = &native["run_validation"]["result_validation"];
        let curve_hash = authority["equity_curve"]["sha256"].as_str()?;
        if authority["schema_version"] != "cash_performance.v1"
            || record["schema_version"] != "cash_performance.v1"
            || record["row_count"] != 1
            || authority["candidate_id"] != id
            || ["request_hash", "source_bundle_id", "source_content_hash"]
                .iter()
                .any(|key| !authority[key].is_string() || authority[key] != native[key])
            || authority["source_content_hash"] != validation["source_content_hash"]
            || report["status"] != "valid"
            || authority.get("result_hash")? != report.get("result_hash")?
            || !canonical["result_hashes"]
                .as_array()?
                .contains(&authority["result_hash"])
            || curve_record["content_hash"] != format!("sha256:{curve_hash}")
            || curve_record["row_count"] != authority["equity_curve"]["row_count"]
        {
            return None;
        }
        let mut fields = json!({
            "result_type": "cash_spot",
            "currency": authority.get("currency")?,
            "money_scale": authority.get("money_scale")?,
            "performance_source_hash": record["content_hash"],
            "curve_source_hash": curve_record["content_hash"],
            "curve_row_count": authority["equity_curve"]["row_count"],
            "native_result_hash": authority["result_hash"],
            "account_scope": authority.get("account_scope").cloned().unwrap_or(json!("single_instrument")),
            "corporate_actions": authority.get("corporate_actions").cloned().unwrap_or(json!({"status": "unspecified_legacy_result"})),
            "metrics_status": {"status": "available", "source": "rust_cash_nav_performance.v1"},
        });
        for field in COPIED_FIELDS {
            fields[field] = authority[field].clone();
        }
        output[id] = fields;
    }
    Some(output)
}

fn performance_authority(raw: &[u8]) -> Option<Value> {
    // The package hashes the complete artifact. Series needs its identity and
    // account facts, so leave the potentially large rebalance audit unparsed.
    let stored: HashMap<&str, &RawValue> = serde_json::from_slice(raw).ok()?;
    if stored.contains_key("rows") {
        return None;
    }
    let fields = COPIED_FIELDS
        .into_iter()
        .chain([
            "schema_version",
            "candidate_id",
            "result_hash",
            "equity_curve",
            "currency",
            "money_scale",
            "account_scope",
            "corporate_actions",
        ])
        .filter_map(|field| Some((field, stored.get(field)?)));
    let mut result = Map::new();
    for (field, value) in fields {
        let bytes = value.get().as_bytes();
        exact_json_numbers(bytes)?;
        result.insert(field.to_owned(), decode(bytes)?);
    }
    Some(Value::Object(result))
}

fn snapshot_json(root: &Path, path: &Path, package: &Package, evidence: &mut Evidence) -> Option<Value> {
    let stamp = track_optional(root, path, evidence)?;
    match optional_bytes(root, path, stamp, package)? {
        Some(raw) => {
            let value = decode(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))?;
            value.is_object().then_some(value)
        }
        None => Some(json!({})),
    }
}
