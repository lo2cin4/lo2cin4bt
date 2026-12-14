use super::{io, AnalysisFileRequest, CompositionFileRequest, Row};
use crate::artifact_tables::SharedResultTableWriter;
use crate::composition::{CompositionOutput, SavedAnalysisOutput};
use fs2::FileExt;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

fn flat(value: Value) -> Result<Row, String> {
    let object = value.as_object().ok_or("expected row object")?;
    if object.values().any(|v| v.is_array() || v.is_object()) {
        return Err("nested composition table row".into());
    }
    Ok(object.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
}

fn write_table<I: Iterator<Item = Result<Row, String>>>(
    stage: &Path,
    role: &str,
    rows: I,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let path = stage.join(format!("{role}.parquet"));
    let mut writer = SharedResultTableWriter::create(&path, role, &[])?;
    let mut batch = Vec::with_capacity(2048);
    let mut count = 0;
    for row in rows {
        if cancelled() {
            return Err("composition cancelled".into());
        }
        batch.push(row?);
        count += 1;
        if batch.len() == 2048 {
            writer.append(&batch)?;
            batch.clear();
        }
    }
    writer.append(&batch)?;
    writer.finish()?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())?;
    Ok(json!({"file":format!("{role}.parquet"), "row_count":count,
        "size_bytes":file.metadata().map_err(|e| e.to_string())?.len(), "content_hash":io::digest(&mut file,cancelled)?}))
}

fn prepare_parent(root: &Path, run_id: &str) -> Result<PathBuf, String> {
    let mut path = root.to_owned();
    for part in ["run_snapshots", run_id, "managed_artifacts"] {
        path.push(part);
        match fs::create_dir(&path) {
            Ok(()) => (),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e.to_string()),
        }
        if fs::symlink_metadata(&path)
            .map_err(|e| e.to_string())?
            .file_type()
            .is_symlink()
            || !path
                .canonicalize()
                .map_err(|e| e.to_string())?
                .starts_with(root)
        {
            return Err("composition output path escaped managed root".into());
        }
    }
    Ok(path)
}

pub(super) fn save(
    root: &Path,
    request: &CompositionFileRequest,
    output: &CompositionOutput,
    source_hashes: BTreeMap<String, String>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    save_composition(root, request, output, source_hashes, None, cancelled)
}

pub(super) fn save_reconfigured(
    root: &Path,
    request: &super::ReconfigureFileRequest,
    output: &crate::composition::ReconfiguredOutput,
    proofs: BTreeMap<String, String>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let legacy = CompositionFileRequest {
        schema_version: super::CONTRACT.into(),
        app_root: request.app_root.clone(),
        run_id: request.run_id.clone(),
        config: request.config.clone(),
        sources: request.sources.clone(),
    };
    save_composition(
        root,
        &legacy,
        &output.composition,
        proofs,
        Some((request, &output.period_cash_attribution)),
        cancelled,
    )
}

fn save_composition(
    root: &Path,
    request: &CompositionFileRequest,
    output: &CompositionOutput,
    source_hashes: BTreeMap<String, String>,
    reconfigured: Option<(
        &super::ReconfigureFileRequest,
        &[crate::composition::PeriodCashAttributionRow],
    )>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let parent = prepare_parent(root, &request.run_id)?;
    let lock_path = parent.join(".composition.lock");
    if lock_path.is_symlink() {
        return Err("composition lock symlink is forbidden".into());
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|e| e.to_string())?;
    lock.try_lock_exclusive()
        .map_err(|_| "composition publication already running")?;
    let destination = parent.join("composition");
    if destination.exists() {
        return Err("composition results are immutable; use a new run".into());
    }
    let stage = tempfile::Builder::new()
        .prefix(".composition-stage-")
        .tempdir_in(&parent)
        .map_err(|e| e.to_string())?;
    let mut artifacts = BTreeMap::new();
    let mut table = |role, rows| -> Result<(), String> {
        artifacts.insert(role, write_table(stage.path(), role, rows, cancelled)?);
        Ok(())
    };
    // Boxed iterators keep the writer streaming while each table has a fixed schema.
    type Iter<'a> = Box<dyn Iterator<Item = Result<Row, String>> + 'a>;
    table("composition_equity", Box::new(output.rows.iter().map(|r| flat(json!({
        "time_ms":r.time_ms,"equity":r.equity,"period_return":r.period_return,"rebalance_fee":r.rebalance_fee,
        "rebalance_scheduled":r.rebalance_scheduled,
        "gross_transfer_notional":r.gross_transfer_notional,"long_exposure":r.long_exposure,
        "short_exposure":r.short_exposure,"cash_weight":r.cash_weight,"receivable_weight":r.receivable_weight,"position_value_weight":r.position_value_weight,"valuation_basis":r.valuation_basis
    })))) as Iter)?;
    table("composition_sleeves", Box::new(output.rows.iter().flat_map(|r| (0..r.sleeve_values.len()).map(move |i| flat(json!({
        "time_ms":r.time_ms,"source_index":i,"sleeve_value":r.sleeve_values[i],"weight":r.weights_after_rebalance[i],
        "normalized_source_nav":r.normalized_source_nav[i],"sleeve_pnl":r.sleeve_pnl[i]
    }))))) as Iter)?;
    table(
        "composition_assets",
        Box::new(output.rows.iter().flat_map(|r| {
            r.asset_weights.iter().flat_map(move |weights| {
                weights.iter().map(move |(asset, weight)| {
                    flat(json!({"time_ms":r.time_ms,"asset":asset,"weight":weight,
                        "gross_weight":r.asset_gross_weights.as_ref().and_then(|gross|gross.get(asset))}))
                })
            })
        })) as Iter,
    )?;
    table(
        "composition_transfers",
        Box::new(output.transfers.iter().map(|r| flat(json!(r)))) as Iter,
    )?;
    table("composition_calendar", Box::new([("monthly",&output.monthly_returns),("yearly",&output.yearly_returns)].into_iter().flat_map(|(kind,rows)| rows.iter().map(move |r| flat(json!({"kind":kind,"period":r.period,"net_return":r.net_return,"interval_count":r.interval_count}))))) as Iter)?;
    table("composition_correlations", Box::new(output.correlations.iter().map(|r| flat(json!({
        "left":r.left,"right":r.right,"sample_count":r.sample_count,
        "pearson":r.pearson.value,"pearson_reason":r.pearson.unavailable_reason,
        "spearman":r.spearman.value,"spearman_reason":r.spearman.unavailable_reason,
        "joint_loss_frequency":r.joint_loss_frequency.value,"joint_loss_reason":r.joint_loss_frequency.unavailable_reason,
        "joint_drawdown_frequency":r.joint_drawdown_frequency.value,"joint_drawdown_reason":r.joint_drawdown_frequency.unavailable_reason
    })))) as Iter)?;
    table(
        "composition_rolling",
        Box::new(output.rolling_correlations.iter().map(|r| {
            flat(json!({
                "time_ms":r.time_ms,"left":r.left,"right":r.right,"sample_count":r.sample_count,
                "pearson":r.pearson.value,"pearson_reason":r.pearson.unavailable_reason
            }))
        })) as Iter,
    )?;
    table("composition_trades", Box::new(output.trades.iter().map(|r| flat(json!({
        "source_index":r.source_index,"trade_id":r.trade.trade_id,"asset":r.trade.asset,
        "entry_time_ms":r.trade.entry_time_ms,"exit_time_ms":r.trade.exit_time_ms,"net_return":r.trade.net_return
    })))) as Iter)?;
    table(
        "composition_trade_attribution",
        Box::new(
            output
                .attributed_trades
                .iter()
                .map(|r| flat(serde_json::to_value(r).map_err(|e| e.to_string())?)),
        ) as Iter,
    )?;
    let mut manifest = json!({"schema_version":"strategy_composition_bundle.v1","status":"artifacts_ready",
        "run_id":request.run_id,"config":output.config,"identities":output.identities,
        "weights_bps":request.sources.iter().map(|s|s.weight_bps).collect::<Vec<_>>(),
        "source_currencies":output.source_currencies,"aligned_period":output.aligned_period,
        "start_time_ms":output.start_time_ms,"end_time_ms":output.end_time_ms,
        "observation_count":output.rows.len(),"metrics":output.metrics,
        "metric_contract_version":output.metric_contract_version,"metric_definitions":output.metric_definitions,
        "cumulative_sleeve_pnl":output.cumulative_sleeve_pnl,"total_rebalance_fees":output.total_rebalance_fees,
        "variance_contributions":output.variance_contributions,"trade_statistics":output.trade_statistics,
        "cash_attribution":output.cash_attribution,
        "source_file_hashes":source_hashes,"artifacts":artifacts,
        "validation":{"status":"valid","checks":["source_identity_and_hash","complete_execution_clock",
            "asset_ledger_reconciliation","actual_weight_evidence","composition_capital_reconciliation","per_valuation_trade_cash_reconciliation"]}});
    if let Some(matrix) = &output.correlation_matrix {
        manifest["correlation_matrix"] = json!(matrix);
    }
    if let Some((v2, ledger)) = reconfigured {
        let role = "composition_period_cash_attribution";
        let record = write_table(
            stage.path(),
            role,
            ledger
                .iter()
                .map(|row| flat(serde_json::to_value(row).map_err(|e| e.to_string())?)),
            cancelled,
        )?;
        manifest["artifacts"][role] = record;
        manifest["schema_version"] = json!("strategy_composition_bundle.v2");
        manifest["execution_mode"] = json!("reconfigure_new");
        manifest["requested_window"] = json!(v2.requested_window);
        manifest["effective_window"] =
            json!({"start_time_ms":output.start_time_ms,"end_time_ms":output.end_time_ms});
        manifest["calculation"] = json!(v2.calculation);
        if let Some(descriptor) = &v2.benchmark {
            let (benchmark, alignment) = super::benchmark::evaluate(
                root,
                descriptor,
                &v2.sources,
                &output.rows,
                v2.calculation.risk_free_rate_annual,
                cancelled,
            )?;
            manifest["benchmark"] = benchmark;
            manifest["artifacts"]["composition_benchmark_alignment"] = write_table(
                stage.path(),
                "composition_benchmark_alignment",
                alignment.into_iter().map(Ok),
                cancelled,
            )?;
            manifest["benchmark_contract_version"] = json!("composition_benchmark_comparison.v1");
            selected_benchmark_applicability(&mut manifest);
        }
        manifest["initial_allocation_fee_policy"] = json!("no_initial_allocation_fee");
        manifest["boundary_trade_policy"] =
            json!("entry_time_strictly_after_first_effective_row.v1");
        manifest["period_ledger_contract"] = json!("composition_period_cash_attribution.v2");
        let object = manifest.as_object_mut().expect("manifest object");
        let trades = object.remove("trade_statistics").expect("trade statistics");
        let cash = object.remove("cash_attribution").expect("cash attribution");
        object.insert("analysis_trade_statistics".into(), trades);
        object.insert("analysis_cash_attribution".into(), cash);
    }
    let bytes = serde_json::to_vec(&manifest).map_err(|e| e.to_string())?;
    if bytes.len() as u64 > super::MANIFEST_LIMIT {
        return Err("composition manifest exceeds metadata budget".into());
    }
    let mut file = File::create(stage.path().join("manifest.json")).map_err(|e| e.to_string())?;
    file.write_all(&bytes)
        .and_then(|_| file.sync_all())
        .map_err(|e| e.to_string())?;
    drop(file);
    let mut file = File::open(stage.path().join("manifest.json")).map_err(|e| e.to_string())?;
    let hash = io::digest(&mut file, cancelled)?;
    drop(file);
    if cancelled() {
        return Err("composition cancelled".into());
    }
    fs::rename(stage.path(), &destination).map_err(|e| e.to_string())?;
    Ok(
        json!({"schema_version":if reconfigured.is_some() { "strategy_composition_bundle_ref.v2" } else { "strategy_composition_bundle_ref.v1" },"status":"artifacts_ready",
        "run_id":request.run_id,"manifest_path":destination.join("manifest.json"),"content_hash":hash,
        "observation_count":output.rows.len(),"source_count":output.identities.len()}),
    )
}

pub(super) fn save_analysis(
    root: &Path,
    request: &AnalysisFileRequest,
    output: &SavedAnalysisOutput,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let parent = prepare_parent(root, &request.run_id)?;
    let lock_path = parent.join(".composition-analysis.lock");
    if lock_path.is_symlink() {
        return Err("composition analysis lock symlink is forbidden".into());
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|e| e.to_string())?;
    lock.try_lock_exclusive()
        .map_err(|_| "composition analysis publication already running")?;
    let destination = parent.join("composition_analysis");
    if destination.exists() {
        return Err("composition analysis results are immutable; use a new run".into());
    }
    let stage = tempfile::Builder::new()
        .prefix(".composition-analysis-stage-")
        .tempdir_in(&parent)
        .map_err(|e| e.to_string())?;
    let mut artifacts = BTreeMap::new();
    artifacts.insert(
        "composition_analysis_equity",
        write_table(
            stage.path(),
            "composition_analysis_equity",
            output.rows.iter().map(|row| {
                flat(json!({
                    "time_ms":row.time_ms,"equity":row.equity,
                    "period_return":row.period_return,"rebalance_fee":row.rebalance_fee,
                    "rebalance_scheduled":row.rebalance_scheduled,
                    "gross_transfer_notional":row.gross_transfer_notional,
                    "long_exposure":row.long_exposure,"short_exposure":row.short_exposure,
                    "cash_weight":row.cash_weight,"receivable_weight":row.receivable_weight,"position_value_weight":row.position_value_weight,"valuation_basis":row.valuation_basis
                }))
            }),
            cancelled,
        )?,
    );
    artifacts.insert(
        "composition_analysis_trade_attribution",
        write_table(
            stage.path(),
            "composition_analysis_trade_attribution",
            output
                .attributed_trades
                .iter()
                .map(|row| flat(serde_json::to_value(row).map_err(|e| e.to_string())?)),
            cancelled,
        )?,
    );
    let mut manifest = json!({
        "schema_version":"strategy_composition_analysis_bundle.v2",
        "status":"artifacts_ready",
        "run_id":request.run_id,
        "execution_mode":"analyze_saved",
        "identities":request.sources.iter().map(|s| &s.identity).collect::<Vec<_>>(),
        "weights_bps":request.sources.iter().map(|s| s.weight_bps).collect::<Vec<_>>(),
        "parent":request.parent,
        "parent_package":request.parent_package,
        "parent_manifest":request.parent_manifest,
        "consumed_parent_roles":request.parent_roles,
        "requested_window":output.requested_window,
        "effective_window":output.effective_window,
        "return_interval_count":output.return_interval_count,
        "interval_boundary":"left_open_right_closed",
        "boundary_trade_policy":"entry_time_strictly_after_first_effective_row.v1",
        "analysis_metric_namespaces":["metrics","analysis_cash_attribution","analysis_trade_statistics"],
        "initial_allocation_fee_policy":"no_initial_allocation_fee",
        "normalization":{
            "initial_saved_equity":output.initial_saved_equity,
            "normalized_initial_nav":output.normalized_initial_nav,
            "monetary_scale":output.monetary_scale,
            "monetary_unit":output.monetary_unit,
            "position_semantics":"scaled_research_index_holdings_not_raw_positions"
        },
        "excluded_first_row_rebalance_fee":output.excluded_first_row_rebalance_fee,
        "calculation":output.calculation,
        "metric_contract_version":output.metric_contract_version,
        "metrics":output.metrics,
        "metric_definitions":output.metric_definitions,
        "monthly_returns":output.monthly_returns,
        "yearly_returns":output.yearly_returns,
        "correlations":output.correlations,
        "rolling_correlations":output.rolling_correlations,
        "variance_contributions":output.variance_contributions,
        "analysis_trade_statistics":output.trade_statistics,
        "analysis_cash_attribution":output.cash_attribution,
        "artifacts":artifacts,
        "validation":{"status":"valid","checks":[
            "immutable_parent_package_and_manifest_hashes",
            "saved_role_hashes",
            "pinned_source_ledger_hashes",
            "left_open_right_closed_cost_reconciliation",
            "no_initial_allocation_fee",
            "no_allocation_rerun"
        ]}
    });
    if let Some(matrix) = &output.correlation_matrix {
        manifest["correlation_matrix"] = json!(matrix);
    }
    if let Some(descriptor) = &request.benchmark {
        let (benchmark, alignment) = super::benchmark::evaluate(
            root,
            descriptor,
            &request.sources,
            &output.rows,
            request.calculation.risk_free_rate_annual,
            cancelled,
        )?;
        manifest["benchmark"] = benchmark;
        manifest["artifacts"]["composition_benchmark_alignment"] = write_table(
            stage.path(),
            "composition_benchmark_alignment",
            alignment.into_iter().map(Ok),
            cancelled,
        )?;
        manifest["benchmark_contract_version"] = json!("composition_benchmark_comparison.v1");
        selected_benchmark_applicability(&mut manifest);
    }
    let bytes = serde_json::to_vec(&manifest).map_err(|e| e.to_string())?;
    if bytes.len() as u64 > super::ANALYSIS_MANIFEST_LIMIT {
        return Err("composition analysis manifest exceeds metadata budget".into());
    }
    let path = stage.path().join("manifest.json");
    let mut file = File::create(&path).map_err(|e| e.to_string())?;
    file.write_all(&bytes)
        .and_then(|_| file.sync_all())
        .map_err(|e| e.to_string())?;
    drop(file);
    let mut file = File::open(&path).map_err(|e| e.to_string())?;
    let hash = io::digest(&mut file, cancelled)?;
    drop(file);
    if cancelled() {
        return Err("composition cancelled".into());
    }
    fs::rename(stage.path(), &destination).map_err(|e| e.to_string())?;
    Ok(json!({
        "schema_version":"strategy_composition_analysis_bundle_ref.v2",
        "status":"artifacts_ready","run_id":request.run_id,
        "manifest_path":destination.join("manifest.json"),"content_hash":hash,
        "observation_count":output.rows.len(),
        "return_interval_count":output.return_interval_count
    }))
}

fn selected_benchmark_applicability(manifest: &mut Value) {
    let passive = manifest["benchmark"]["selection"]["kind"] == "passive_total_return_price";
    let namespace = if passive {
        "benchmark_passive"
    } else {
        "benchmark_strategy"
    };
    let mut mappings = serde_json::Map::new();
    for (old, new, bah) in [
        ("bah_total_return", "total_return", true),
        ("bah_cagr", "cagr", true),
        ("bah_sharpe", "sharpe_annualized", true),
        ("benchmark_correlation", "correlation", false),
        ("excess_return", "excess_return", false),
        ("alpha", "alpha_period", false),
        ("beta", "beta", false),
    ] {
        let reason = if bah && !passive {
            "strategy_comparator_not_passive"
        } else {
            "benchmark_value_in_versioned_namespace"
        };
        manifest["metrics"][old] = json!({"value":null,"unavailable_reason":reason});
        mappings.insert(format!("metrics.{old}"), json!({"applicability":reason,
            "value_path": if bah && !passive { None } else { Some(format!("benchmark.comparison.metrics.{new}")) },
            "formula_id": if bah && !passive { None } else { Some(format!("{namespace}.{new}.v1")) }}));
    }
    manifest["benchmark"]["legacy_slot_applicability"] = Value::Object(mappings);
}
