use super::{io, CompositionFileRequest, Row};
use crate::artifact_tables::SharedResultTableWriter;
use crate::composition::CompositionOutput;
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
        "gross_transfer_notional":r.gross_transfer_notional,"long_exposure":r.long_exposure,
        "short_exposure":r.short_exposure,"cash_weight":r.cash_weight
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
                    flat(json!({"time_ms":r.time_ms,"asset":asset,"weight":weight}))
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
    let manifest = json!({"schema_version":"strategy_composition_bundle.v1","status":"artifacts_ready",
        "run_id":request.run_id,"config":output.config,"identities":output.identities,
        "weights_bps":request.sources.iter().map(|s|s.weight_bps).collect::<Vec<_>>(),
        "source_currencies":output.source_currencies,"aligned_period":output.aligned_period,
        "start_time_ms":output.start_time_ms,"end_time_ms":output.end_time_ms,
        "observation_count":output.rows.len(),"metrics":output.metrics,
        "cumulative_sleeve_pnl":output.cumulative_sleeve_pnl,"total_rebalance_fees":output.total_rebalance_fees,
        "variance_contributions":output.variance_contributions,"trade_statistics":output.trade_statistics,
        "cash_attribution":output.cash_attribution,
        "source_file_hashes":source_hashes,"artifacts":artifacts,
        "validation":{"status":"valid","checks":["source_identity_and_hash","complete_execution_clock",
            "asset_ledger_reconciliation","actual_weight_evidence","composition_capital_reconciliation","per_valuation_trade_cash_reconciliation"]}});
    let bytes = serde_json::to_vec(&manifest).map_err(|e| e.to_string())?;
    if bytes.len() > 128 * 1024 {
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
        json!({"schema_version":"strategy_composition_bundle_ref.v1","status":"artifacts_ready",
        "run_id":request.run_id,"manifest_path":destination.join("manifest.json"),"content_hash":hash,
        "observation_count":output.rows.len(),"source_count":output.identities.len()}),
    )
}
