//! Verified reader for immutable saved composition results.
use super::{io, FileRef, Row, SavedSource};
use crate::composition::{
    AnalysisCalculation, AnalysisWindow, CompositionConfig, CompositionInput, CompositionRow,
    SamplingPeriod, SourceIdentity,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Read;
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavedCompositionIdentity {
    pub run_id: String,
    pub composition_output_hash: String,
    pub manifest_content_hash: String,
    pub result_package_hash: String,
    pub metric_contract_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalysisFileRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub benchmark: Option<super::benchmark::BenchmarkDescriptor>,
    pub schema_version: String,
    pub execution_mode: String,
    pub app_root: std::path::PathBuf,
    pub run_id: String,
    pub parent: SavedCompositionIdentity,
    pub parent_package: FileRef,
    pub parent_manifest: FileRef,
    pub requested_window: AnalysisWindow,
    pub effective_window: AnalysisWindow,
    pub calculation: AnalysisCalculation,
    pub parent_roles: BTreeMap<String, FileRef>,
    pub sources: Vec<SavedSource>,
}

#[derive(Debug, Deserialize)]
struct ParentManifest {
    schema_version: String,
    run_id: String,
    config: CompositionConfig,
    identities: Vec<SourceIdentity>,
    weights_bps: Vec<u32>,
    source_currencies: Vec<String>,
    aligned_period: SamplingPeriod,
    start_time_ms: i64,
    end_time_ms: i64,
    observation_count: usize,
    metric_contract_version: String,
    artifacts: BTreeMap<String, ManifestArtifact>,
}

#[derive(Debug, Deserialize)]
struct ManifestArtifact {
    file: String,
    content_hash: String,
    size_bytes: u64,
    row_count: usize,
}

pub struct LoadedAnalysis {
    pub input: CompositionInput,
    pub period: SamplingPeriod,
    pub times: Vec<i64>,
    pub indices: Vec<Vec<usize>>,
    pub rows: Vec<CompositionRow>,
    pub initial_saved_equity: f64,
    pub monetary_scale: f64,
    pub excluded_first_row_rebalance_fee: f64,
}

fn hash_bytes(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}

fn valid_hash(value: &str) -> bool {
    value
        .strip_prefix("sha256:")
        .is_some_and(|value| value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn read_json(root: &Path, reference: &FileRef, limit: u64) -> Result<(Value, Vec<u8>), String> {
    if reference.selected_rows != 1 || reference.row_count != 1 || reference.size_bytes > limit {
        return Err("saved composition metadata exceeds read budget".into());
    }
    let path = io::confined(root, &reference.relative_path)?;
    let mut file = File::open(path).map_err(|e| e.to_string())?;
    if file.metadata().map_err(|e| e.to_string())?.len() != reference.size_bytes
        || io::digest(&mut file, &|| false)? != reference.content_hash
    {
        return Err("saved composition metadata hash/size mismatch".into());
    }
    let mut bytes = Vec::with_capacity(reference.size_bytes as usize);
    use std::io::{Seek, SeekFrom};
    file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    let value = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    Ok((value, bytes))
}

pub(super) fn output_identity(value: &Value) -> Result<String, String> {
    let object = value
        .as_object()
        .ok_or("parent composition manifest must be an object")?;
    let mut projection = serde_json::Map::new();
    projection.insert(
        "identity_algorithm".into(),
        Value::String("strategy_composition_output_identity.v1".into()),
    );
    for key in [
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
    ] {
        projection.insert(key.into(), object.get(key).cloned().unwrap_or(Value::Null));
    }
    let bytes = super::desktop::python_bytes(&Value::Object(projection))?;
    Ok(hash_bytes(&bytes))
}

fn optional_number(row: &Row, key: &str) -> Result<Option<f64>, String> {
    match row.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_f64()
            .filter(|v| v.is_finite())
            .map(Some)
            .ok_or_else(|| format!("nonfinite saved value: {key}")),
    }
}

fn role<'a>(request: &'a AnalysisFileRequest, name: &str) -> Result<&'a FileRef, String> {
    request
        .parent_roles
        .get(name)
        .ok_or_else(|| format!("saved composition role missing: {name}"))
}

pub fn load(
    root: &Path,
    request: &AnalysisFileRequest,
    cancelled: &dyn Fn() -> bool,
) -> Result<LoadedAnalysis, String> {
    if request.schema_version != "strategy_composition_analysis_files.v2"
        || request.execution_mode != "analyze_saved"
        || !io::safe_id(&request.run_id)
        || !io::safe_id(&request.parent.run_id)
        || request.run_id == request.parent.run_id
        || request.requested_window.start_time_ms > request.requested_window.end_time_ms
        || request.effective_window.start_time_ms > request.effective_window.end_time_ms
        || request.effective_window.start_time_ms < request.requested_window.start_time_ms
        || request.effective_window.end_time_ms > request.requested_window.end_time_ms
        || ![
            &request.parent.composition_output_hash,
            &request.parent.manifest_content_hash,
            &request.parent.result_package_hash,
        ]
        .iter()
        .all(|value| valid_hash(value))
    {
        return Err("invalid saved composition analysis request".into());
    }
    request.calculation.validate().map_err(|e| e.to_string())?;
    let (package, package_bytes) = read_json(root, &request.parent_package, 16 * 1024 * 1024)?;
    if hash_bytes(&package_bytes) != request.parent.result_package_hash
        || package.get("status").and_then(Value::as_str) != Some("committed")
        || package.get("run_id").and_then(Value::as_str) != Some(&request.parent.run_id)
        || package.get("workflow").and_then(Value::as_str) != Some("strategy_composition")
    {
        return Err("saved composition result package identity mismatch".into());
    }
    let (manifest_value, manifest_bytes) = read_json(root, &request.parent_manifest, super::MANIFEST_LIMIT)?;
    if hash_bytes(&manifest_bytes) != request.parent.manifest_content_hash
        || output_identity(&manifest_value)? != request.parent.composition_output_hash
    {
        return Err("saved composition manifest identity mismatch".into());
    }
    let manifest: ParentManifest =
        serde_json::from_value(manifest_value.clone()).map_err(|e| e.to_string())?;
    if !matches!(
        manifest.schema_version.as_str(),
        "strategy_composition_bundle.v1" | "strategy_composition_bundle.v2"
    ) || manifest.run_id != request.parent.run_id
        || manifest.metric_contract_version != request.parent.metric_contract_version
        || manifest.identities.len() != request.sources.len()
        || manifest.weights_bps.len() != request.sources.len()
        || manifest.source_currencies.len() != request.sources.len()
        || manifest.observation_count == 0
        || manifest.start_time_ms > request.effective_window.start_time_ms
        || manifest.end_time_ms < request.effective_window.end_time_ms
    {
        return Err("saved composition manifest contract mismatch".into());
    }
    let mut required: BTreeSet<_> = [
        "composition_equity",
        "composition_sleeves",
        "composition_assets",
        "composition_transfers",
        "composition_trades",
        "composition_trade_attribution",
    ]
    .into_iter()
    .collect();
    if manifest.schema_version == "strategy_composition_bundle.v2" {
        required.insert("composition_period_cash_attribution");
    }
    if request
        .parent_roles
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>()
        != required
    {
        return Err("saved composition roles are incomplete or unknown".into());
    }
    for name in &required {
        let reference = role(request, name)?;
        let declared = manifest
            .artifacts
            .get(*name)
            .ok_or("manifest role missing")?;
        if reference.content_hash != declared.content_hash
            || reference.size_bytes != declared.size_bytes
            || reference.row_count != declared.row_count
            || !reference.relative_path.ends_with(&declared.file)
        {
            return Err(format!("saved composition role mismatch: {name}"));
        }
    }
    let package_artifacts = package
        .get("artifacts")
        .and_then(Value::as_array)
        .ok_or("package artifacts missing")?;
    let candidate = package
        .get("candidates")
        .and_then(Value::as_array)
        .and_then(|rows| {
            rows.iter()
                .find(|r| r.get("candidate_id").and_then(Value::as_str) == Some("composition"))
        })
        .ok_or("package composition candidate missing")?;
    let refs = candidate
        .get("artifact_refs")
        .and_then(Value::as_array)
        .ok_or("package references missing")?;
    for reference in request
        .parent_roles
        .values()
        .chain(std::iter::once(&request.parent_manifest))
    {
        if !refs
            .iter()
            .any(|v| v.as_str() == Some(reference.relative_path.as_str()))
            || !package_artifacts.iter().any(|r| {
                r.get("relative_path").and_then(Value::as_str)
                    == Some(reference.relative_path.as_str())
                    && r.get("candidate_id").and_then(Value::as_str) == Some("composition")
                    && r.get("content_hash").and_then(Value::as_str)
                        == Some(reference.content_hash.as_str())
                    && r.get("size_bytes").and_then(Value::as_u64) == Some(reference.size_bytes)
                    && r.get("row_count").and_then(Value::as_u64)
                        == Some(reference.row_count as u64)
            })
        {
            return Err("parent package does not pin the exact requested role".into());
        }
    }
    let mut budget = io::ReadBudget::default();
    let equity = io::read(
        root,
        role(request, "composition_equity")?,
        None,
        &mut budget,
        cancelled,
    )?;
    let sleeves = io::read(
        root,
        role(request, "composition_sleeves")?,
        None,
        &mut budget,
        cancelled,
    )?;
    let assets = io::read(
        root,
        role(request, "composition_assets")?,
        None,
        &mut budget,
        cancelled,
    )?;
    // Hash/read the remaining authoritative roles even when their rows are not
    // needed for NAV statistics.  Boundary attribution must never trust an
    // unverified aggregate.
    for name in [
        "composition_transfers",
        "composition_trades",
        "composition_trade_attribution",
    ] {
        io::read(root, role(request, name)?, None, &mut budget, cancelled)?;
    }
    let selected_equity: Vec<&Row> = equity
        .iter()
        .filter(|row| {
            io::millis(row, "time_ms").is_ok_and(|time| {
                time >= request.effective_window.start_time_ms
                    && time <= request.effective_window.end_time_ms
            })
        })
        .collect();
    if selected_equity.is_empty()
        || io::millis(selected_equity[0], "time_ms")? != request.effective_window.start_time_ms
        || io::millis(selected_equity.last().expect("nonempty"), "time_ms")?
            != request.effective_window.end_time_ms
    {
        return Err("analysis_window_insufficient".into());
    }
    let first_equity = io::number(selected_equity[0], "equity")?;
    if first_equity <= 0.0 {
        return Err("saved composition first NAV is nonpositive".into());
    }
    let scale = 100.0 / first_equity;
    let excluded_first_row_rebalance_fee = io::number(selected_equity[0], "rebalance_fee")? * scale;
    let source_count = request.sources.len();
    let mut rows: Vec<CompositionRow> = Vec::with_capacity(selected_equity.len());
    let mut times = Vec::with_capacity(selected_equity.len());
    for (position, row) in selected_equity.into_iter().enumerate() {
        let time = io::millis(row, "time_ms")?;
        if times.last().is_some_and(|before| *before >= time) {
            return Err("saved composition clock is not strictly ordered".into());
        }
        times.push(time);
        let mut sleeve_rows: Vec<&Row> = sleeves
            .iter()
            .filter(|candidate| io::millis(candidate, "time_ms") == Ok(time))
            .collect();
        sleeve_rows
            .sort_by_key(|candidate| io::number(candidate, "source_index").unwrap_or(-1.0) as i64);
        if sleeve_rows.len() != source_count {
            return Err("saved composition sleeve state is incomplete".into());
        }
        let mut sleeve_values = Vec::with_capacity(source_count);
        let mut normalized_source_nav = Vec::with_capacity(source_count);
        let mut weights_after_rebalance = Vec::with_capacity(source_count);
        let mut sleeve_pnl = Vec::with_capacity(source_count);
        for (source_index, sleeve) in sleeve_rows.into_iter().enumerate() {
            if io::number(sleeve, "source_index")? != source_index as f64 {
                return Err("saved composition sleeve index is invalid".into());
            }
            sleeve_values.push(io::number(sleeve, "sleeve_value")? * scale);
            normalized_source_nav.push(io::number(sleeve, "normalized_source_nav")?);
            weights_after_rebalance.push(io::number(sleeve, "weight")?);
            sleeve_pnl.push(if position == 0 {
                0.0
            } else {
                io::number(sleeve, "sleeve_pnl")? * scale
            });
        }
        let mut asset_weights = BTreeMap::new();
        let mut asset_gross_weights = BTreeMap::new();
        for asset in assets
            .iter()
            .filter(|candidate| io::millis(candidate, "time_ms") == Ok(time))
        {
            let name = io::text(asset, "asset")?.to_owned();
            if asset_weights
                .insert(name.clone(), io::number(asset, "weight")?)
                .is_some()
            {
                return Err("duplicate saved composition asset weight".into());
            }
            if let Some(gross) = optional_number(asset, "gross_weight")? {
                asset_gross_weights.insert(name, gross);
            }
        }
        let equity_value = io::number(row, "equity")? * scale;
        let period_return = if position == 0 {
            0.0
        } else {
            equity_value / rows.last().expect("prior row").equity - 1.0
        };
        let fee = if position == 0 {
            0.0
        } else {
            io::number(row, "rebalance_fee")? * scale
        };
        let sleeve_total: f64 = sleeve_values.iter().sum();
        let tolerance = 1e-8 * equity_value.abs().max(1.0);
        if !equity_value.is_finite()
            || equity_value <= 0.0
            || !fee.is_finite()
            || !sleeve_total.is_finite()
            || (sleeve_total - equity_value).abs() > tolerance
        {
            return Err(
                "saved_composition_boundary_evidence_insufficient: saved sleeve/NAV mismatch"
                    .into(),
            );
        }
        if let Some(previous) = rows.last() {
            let pnl: f64 = sleeve_pnl.iter().sum();
            if !pnl.is_finite() || (equity_value - previous.equity - pnl + fee).abs() > tolerance {
                return Err("saved_composition_boundary_evidence_insufficient: saved interval cash/NAV mismatch".into());
            }
        }
        rows.push(CompositionRow {
            rebalance_scheduled: position > 0
                && row
                    .get("rebalance_scheduled")
                    .and_then(Value::as_bool)
                    .ok_or("missing saved rebalance flag")?,
            asset_gross_weights: Some(asset_gross_weights),
            time_ms: time,
            equity: equity_value,
            period_return,
            normalized_source_nav,
            sleeve_values,
            weights_after_rebalance,
            sleeve_pnl,
            rebalance_fee: if position == 0 {
                0.0
            } else {
                io::number(row, "rebalance_fee")? * scale
            },
            gross_transfer_notional: if position == 0 {
                0.0
            } else {
                io::number(row, "gross_transfer_notional")? * scale
            },
            long_exposure: optional_number(row, "long_exposure")?,
            short_exposure: optional_number(row, "short_exposure")?,
            cash_weight: optional_number(row, "cash_weight")?,
            receivable_weight: optional_number(row, "receivable_weight")?,
            position_value_weight: optional_number(row, "position_value_weight")?,
            valuation_basis: match row.get("valuation_basis").and_then(Value::as_str) {
                None | Some("market_value") => crate::composition::PositionValuationBasis::MarketValue,
                Some("separate_position_value") => crate::composition::PositionValuationBasis::SeparatePositionValue,
                _ => return Err("saved valuation basis invalid".into()),
            },
            asset_weights: Some(asset_weights),
        });
    }
    let mut sources = Vec::with_capacity(source_count);
    let mut indices = Vec::with_capacity(source_count);
    for (index, descriptor) in request.sources.iter().enumerate() {
        if descriptor.identity != manifest.identities[index]
            || descriptor.weight_bps != manifest.weights_bps[index]
            || descriptor.valuation_currency != manifest.source_currencies[index]
        {
            return Err("saved source identity differs from parent manifest".into());
        }
        let source = super::source::load(root, descriptor, &mut budget, cancelled)?;
        let mut selected = Vec::with_capacity(times.len());
        let mut cursor = 0;
        for time in &times {
            while cursor + 1 < source.observations.len()
                && source.observations[cursor + 1].time_ms <= *time
            {
                cursor += 1;
            }
            let observation = &source.observations[cursor];
            if observation.time_ms > *time || observation.valid_until_ms < *time {
                return Err("saved_composition_boundary_evidence_insufficient".into());
            }
            selected.push(cursor);
        }
        sources.push(source);
        indices.push(selected);
    }
    if manifest.schema_version == "strategy_composition_bundle.v2" {
        let ledger = io::read(
            root,
            role(request, "composition_period_cash_attribution")?,
            None,
            &mut budget,
            cancelled,
        )?;
        let mut stored: BTreeMap<(i64, usize, String), [f64; 4]> = BTreeMap::new();
        let mut stored_income: BTreeMap<(i64, usize, String), [f64; 2]> = BTreeMap::new();
        for row in &ledger {
            let time = io::millis(row, "time_ms")?;
            if time <= times[0] || time > *times.last().unwrap() {
                continue;
            }
            let source_index = row
                .get("source_index")
                .and_then(Value::as_u64)
                .ok_or("invalid period source index")? as usize;
            if source_index >= sources.len() || !times.contains(&time) {
                return Err("period ledger clock/source mismatch".into());
            }
            if row.get("scope").and_then(Value::as_str) == Some("account_income") {
                if row.get("trade_id").is_some_and(|v| !v.is_null()) {
                    return Err("account income must not reference a trade".into());
                }
                let policy = io::text(row, "tax_policy")?.to_owned();
                let income = io::number(row, "account_income")? * scale;
                let tax = optional_number(row, "withholding_tax")?.map(|v| v * scale);
                if !matches!(policy.as_str(), "not_modeled" | "modeled")
                    || (policy == "not_modeled" && tax.is_some())
                    || (policy == "modeled" && tax.is_none_or(|v| v < 0.0))
                    || (income - tax.unwrap_or(0.0) - io::number(row, "net_pnl")? * scale).abs() > 1e-8 {
                    return Err("period account income mismatch".into());
                }
                let amount = stored_income.entry((time, source_index, policy)).or_insert([0.0;2]);
                amount[0] += income; amount[1] += tax.unwrap_or(0.0);
                continue;
            }
            let key = (time, source_index, io::text(row, "trade_id")?.to_owned());
            let values = [
                io::number(row, "gross_pnl")? * scale,
                io::number(row, "source_trade_cost")? * scale,
                io::number(row, "source_borrow_cost")? * scale,
                optional_number(row, "source_funding_pnl")?.unwrap_or(0.0) * scale,
            ];
            if (values[0] - values[1] - values[2] + values[3] - io::number(row, "net_pnl")? * scale).abs()
                > 1e-8
            {
                return Err("period ledger net mismatch".into());
            }
            let amount = stored.entry(key).or_insert([0.0; 4]);
            for k in 0..4 {
                amount[k] += values[k];
            }
        }
        let mut proved: BTreeMap<(i64, usize, String), [f64; 4]> = BTreeMap::new();
        let mut proved_income: BTreeMap<(i64, usize, String), [f64; 2]> = BTreeMap::new();
        for (source_index, source) in sources.iter().enumerate() {
            let ledger = source
                .attribution
                .as_ref()
                .ok_or("source cash ledger missing")?;
            for interval in 1..times.len() {
                let lo = indices[source_index][interval - 1];
                let hi = indices[source_index][interval];
                let units =
                    rows[interval - 1].sleeve_values[source_index] / source.observations[lo].nav;
                for flow in ledger
                    .flows
                    .iter()
                    .filter(|f| f.observation_index > lo && f.observation_index <= hi)
                {
                    let key = (
                        times[interval],
                        source_index,
                        ledger.cycles[flow.cycle_index].trade_id.clone(),
                    );
                    let amount = proved.entry(key).or_insert([0.0; 4]);
                    for (k, value) in [flow.gross_pnl, flow.trade_cost, flow.borrow_cost, flow.funding_pnl]
                        .iter()
                        .enumerate()
                    {
                        amount[k] += value * units;
                    }
                }
                for flow in ledger.account_income.iter().filter(|f| f.observation_index > lo && f.observation_index <= hi) {
                    let amount = proved_income.entry((times[interval], source_index, flow.tax_policy.clone())).or_insert([0.0;2]);
                    amount[0] += flow.dividend_income * units;
                    amount[1] += flow.withholding_tax.unwrap_or(0.0) * units;
                }
            }
        }
        if stored_income.len() != proved_income.len() || proved_income.iter().any(|(key, amount)|
            stored_income.get(key).is_none_or(|actual| (0..2).any(|k| !actual[k].is_finite()
                || (actual[k] - amount[k]).abs() > 1e-8 * amount[k].abs().max(1.0)))) {
            return Err("saved_composition_boundary_evidence_insufficient: account income mismatch".into());
        }
        if stored.len() != proved.len()
            || proved.iter().any(|(key, amount)| {
                stored.get(key).is_none_or(|actual| {
                    (0..4).any(|k| {
                        !actual[k].is_finite()
                            || (actual[k] - amount[k]).abs() > 1e-8 * amount[k].abs().max(1.0)
                    })
                })
            })
        {
            return Err("saved_composition_boundary_evidence_insufficient: period ledger/source flow mismatch".into());
        }
    }
    Ok(LoadedAnalysis {
        input: CompositionInput {
            config: manifest.config,
            sources,
        },
        period: manifest.aligned_period,
        times,
        indices,
        rows,
        initial_saved_equity: first_equity,
        monetary_scale: scale,
        excluded_first_row_rebalance_fee,
    })
}
