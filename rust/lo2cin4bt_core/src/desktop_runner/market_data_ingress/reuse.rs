//! Offline acquisition from a committed, workspace-local run. Only canonical
//! snapshot keys are opened. Package and lineage paths are evidence, never roots.
use super::{check_cancel, err, publish, write_app_evidence};
use crate::desktop_runner::{
    backtest::ingress::provider_window,
    selected_replay::{fenced, load_package, measure, one, rows},
};
use crate::market_data_kernel::{
    read_sealed_manifest, replay_market_data_bundle_v3_with_cancellation,
    stock_receipts::{location, receipts},
    MarketDataBundleV3, MarketDataBundleV3ReplayInput, MAX_BATCH_ROWS,
};
use crate::preflight::{bind_manifest, SealedBundleReuse};
use crate::strategy_sources::content_hash;
use serde_json::{json, Value};
use std::{collections::BTreeSet, fs, path::Path};

struct Committed<'a> {
    app: &'a Path,
    snapshot: String,
    records: &'a [Value],
    registry: Value,
    canceled: &'a dyn Fn() -> bool,
}

impl Committed<'_> {
    fn record(&self, key: &str, kind: &str) -> Result<&Value, String> {
        let path = format!("{}/{key}", self.snapshot);
        let record =
            one(self.records, |r| r["relative_path"] == path).map_err(|e| format!("{key}: {e}"))?;
        if record["artifact_type"] != kind {
            return Err(format!("Unexpected artifact type for {key}"));
        }
        Ok(record)
    }

    fn json(&self, key: &str, kind: &str) -> Result<Value, String> {
        let record = self.record(key, kind)?;
        let path = fenced(
            self.app,
            Path::new(record["relative_path"].as_str().unwrap()),
        )?;
        let bytes = fs::read(path).map_err(|e| format!("{key}: {e}"))?;
        if record["size_bytes"] != bytes.len() || record["content_hash"] != content_hash(&bytes) {
            return Err(format!("Committed SHA-256 or size mismatch: {key}"));
        }
        serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes)).map_err(err)
    }

    // Verify the exact copy that the new run will consume. A hard link would
    // let a later edit to the old snapshot silently invalidate the new one.
    fn copy(&self, stage: &Path, relative: &str, kind: &str) -> Result<(), String> {
        check_cancel(self.canceled)?;
        if !crate::saved_result_path::relative_path(relative) {
            return Err(format!("Unsafe sealed file path: {relative}"));
        }
        let key = format!("market_data_bundle/{relative}");
        let record = self.record(&key, kind)?;
        let path = record["relative_path"].as_str().unwrap();
        let from = fenced(self.app, Path::new(path))?;
        let to = stage.join(relative);
        fs::create_dir_all(to.parent().unwrap()).map_err(err)?;
        fs::copy(from, &to).map_err(|e| format!("{key}: {e}"))?;
        let (size, hash) = measure(&to, self.canceled)?;
        if record["size_bytes"] != size || record["content_hash"] != hash {
            return Err(format!("Committed SHA-256 or size mismatch: {key}"));
        }
        if let Some(inputs) = self.registry["immutable_inputs"].as_array() {
            if kind == "managed_artifact"
                && one(inputs, |r| r["relative_path"] == path)?["content_hash"] != hash
            {
                return Err(format!("Registry SHA-256 mismatch: {key}"));
            }
        }
        Ok(())
    }

    fn check_lineage(
        &self,
        pin: &SealedBundleReuse,
        lineage: &Value,
        manifest: &MarketDataBundleV3,
    ) -> Result<(), String> {
        let stream = &manifest.execution_stream;
        let input = &lineage["input_sources"][0];
        let details = &lineage["transformations"][0]["details"];
        let consumed = &lineage["consumed_data_snapshot"];
        let execution = format!(
            "market_data_bundle/{}/{}",
            pin.bundle_id, manifest.tables.execution_rows.path
        );
        let hash = &self.record(&execution, "managed_artifact")?["content_hash"];
        if lineage["contract_id"] != "lo2cin4bt-app-data-lineage-manifest-v1"
            || lineage["run_id"] != pin.source_run_id
            || lineage["module"] != self.registry["module"]
            || input["provider"] != stream.provider_id
            || input["symbols"] != json!(stream.symbols)
            || input["calendar_id"] != stream.calendar_id
            || input["content_hash"] != *hash
            || details["bundle_id"] != pin.bundle_id
            || details["seal_hash"] != pin.content_hash
            || consumed["path"] != execution
            || consumed["content_hash"] != *hash
            || consumed["row_count"] != manifest.tables.execution_rows.row_count
        {
            return Err("Committed data lineage does not match the sealed execution stream".into());
        }
        let links = rows(&lineage["linked_artifacts"])?;
        let check = |path: &str, kind: &str| -> Result<(), String> {
            let link = one(links, |r| r["path"] == path)?;
            if link["status"] != "recorded"
                || link["content_hash"] != self.record(path, kind)?["content_hash"]
            {
                return Err(format!("Lineage SHA-256 mismatch: {path}"));
            }
            Ok(())
        };
        check("dataloader_health.json", "dataloader_health_json")?;
        check(
            &format!("market_data_bundle/{}/manifest.json", pin.bundle_id),
            "managed_artifact",
        )?;
        for spec in super::linked_tables(manifest) {
            check(
                &format!("market_data_bundle/{}/{}", pin.bundle_id, spec.path),
                "managed_artifact",
            )?;
        }
        Ok(())
    }
}

// Include auxiliary Parquet inputs and perpetual account data. Reject extras
// instead of recursively trusting arbitrary files under the source directory.
fn inventory(root: &Path, manifest: &MarketDataBundleV3) -> Result<BTreeSet<String>, String> {
    let mut expected: BTreeSet<String> = manifest
        .sealed_inputs()
        .into_iter()
        .map(str::to_owned)
        .collect();
    expected.insert("manifest.json".into());
    let mut directories = vec![root.to_owned()];
    let mut files = BTreeSet::new();
    while let Some(dir) = directories.pop() {
        for entry in fs::read_dir(dir).map_err(err)? {
            let path = entry.map_err(err)?.path();
            let key = path.strip_prefix(root).map_err(err)?;
            let name = key
                .to_str()
                .ok_or("Invalid bundle filename")?
                .replace('\\', "/");
            let path = fenced(root, key)?;
            if path.is_dir() && expected.iter().any(|s| s.starts_with(&format!("{name}/"))) {
                directories.push(path);
            } else if path.is_file() && expected.contains(&name) {
                files.insert(name);
            } else {
                return Err(format!("Unexpected sealed bundle entry: {name}"));
            }
        }
    }
    if let Some(missing) = expected.difference(&files).next() {
        return Err(format!("Missing sealed bundle file: {missing}"));
    }
    Ok(files)
}

fn compatible_window(
    source: &Committed<'_>,
    manifest: &MarketDataBundleV3,
    lineage: &Value,
    candidates: &mut [Value],
) -> Result<(Value, Value), String> {
    let request = &candidates[0];
    let data = &request["data_requirements"];
    let stream = &manifest.execution_stream;
    if data["symbols"] != json!(stream.symbols) {
        return Err(format!(
            "Execution symbols differ: requested {}, sealed {:?}",
            data["symbols"], stream.symbols
        ));
    }
    if data["provider"] != stream.provider_id
        || data["bar_time"]["session_model"]["calendar_id"] != stream.calendar_id
    {
        return Err("Execution provider or calendar differs from sealed bundle".into());
    }
    let typed = serde_json::from_value(request.clone()).map_err(err)?;
    bind_manifest(&typed, manifest)
        .map_err(|e| format!("Incompatible bar_time or sealed evidence: {}", e.message))?;

    // The provider request may include history before the user's start_date.
    // Check both bounds so those seed bars cannot extend a new scoring window.
    let saved = if source.registry["module"] == "validation_workflow" {
        source.json("strategy_run.json", "managed_artifact")?["data"].take()
    } else {
        let raw = source.json("bound_engine_request.json", "managed_artifact")?;
        raw.as_array().and_then(|a| a.first()).unwrap_or(&raw)["data_requirements"].clone()
    };
    for key in ["calendar", "asset_calendars", "calendar_overrides"] {
        if data[key] != saved[key] {
            return Err(format!("Incompatible data.{key}"));
        }
    }
    for key in ["price_model", "session_model", "timestamp_model"] {
        if data["bar_time"][key] != saved["bar_time"][key] {
            return Err(format!("Incompatible data.bar_time.{key}"));
        }
    }
    let options = &data["provider_config"];
    let saved_options = saved.get("provider_config").unwrap_or(&saved);
    // A host, port or client ID is irrelevant offline. Instrument mapping,
    // quote selection and adjustment settings still identify the bars.
    for key in [
        "market",
        "symbol_map",
        "adjustment_policy",
        "exchange",
        "currency",
        "primary_exchange",
        "primaryExch",
        "sec_type",
        "secType",
        "use_rth",
        "what_to_show",
        "market_type",
        "account_inputs",
        "daily_inputs",
        "adjusted_daily",
    ] {
        let option = |settings: &Value| {
            settings["provider_options"]
                .get(key)
                .unwrap_or(&settings[key])
                .clone()
        };
        if option(options) != option(saved_options) {
            return Err(format!("Incompatible source provider setting: {key}"));
        }
    }
    for key in ["calendar_id", "logical_rows_hash", "rules_version"] {
        if options["session_window_authority"][key]
            != saved_options["session_window_authority"][key]
        {
            return Err("Session window authority differs from the source calendar".into());
        }
    }
    let local = matches!(stream.provider_id.as_str(), "csv" | "parquet");
    let input = &lineage["input_sources"][0];
    if local
        && data["start_date"].is_null()
        && data["end_date"].is_null()
        && saved["start_date"].is_null()
        && saved["end_date"].is_null()
    {
        return Ok((Value::Null, Value::Null));
    }
    let date = |v: &Value| {
        crate::strategy_compiler::instant(v.as_str().ok_or("Missing committed date window")?)
            .map_err(err)
    };
    let (start, end) = (date(&data["start_date"])?, date(&data["end_date"])?);
    let (first, last) = (date(&saved["start_date"])?, date(&saved["end_date"])?);
    let bounds = provider_window(request)?;
    let history = bounds.requested_start;
    let execution_end = bounds.end;
    if start < first
        || end > last
        || start >= end
        || (!local
            && (history < date(&input["requested_start"])? || execution_end > date(&input["requested_end"])?))
    {
        return Err(format!("Requested date window or history is outside the sealed source window [{first}, {last})"));
    }
    let daily = stream.bar_spec.unit == "day"
        && start.time() == chrono::NaiveTime::MIN
        && end.time() == chrono::NaiveTime::MIN;
    let narrower = start != first || end != last;
    if narrower && !daily {
        return Err("Sub-day reuse requires the original provider window".into());
    }
    // The source may itself have reused a wider physical bundle. Keep the
    // bounds even when two successive requests have the same dates.
    if narrower || (daily && saved_options.get("sealed_bundle_reuse").is_some()) {
        // Workflow end is inclusive. Never let extra rows in the immutable
        // source expand a shorter request, including during WFA planning.
        let window = json!({"history_start":history.date_naive().to_string(), "start":start.date_naive().to_string(),
            "end":end.date_naive().pred_opt().ok_or("Invalid exclusive end")?.to_string()});
        for candidate in candidates {
            if candidate["workflow"]["window"].is_null() {
                candidate["workflow"]["window"] = window.clone();
                candidate.as_object_mut().unwrap().remove("request_hash");
                candidate["request_hash"] = json!(crate::strategy_compiler::hash(candidate, false));
            }
        }
    }
    Ok(if local {
        (Value::Null, Value::Null)
    } else {
        (json!(history.to_rfc3339()), json!(execution_end.to_rfc3339()))
    })
}

pub(in crate::desktop_runner) fn reuse(
    pin: &SealedBundleReuse,
    snapshot: &Path,
    module: &str,
    candidates: &mut [Value],
    canceled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    check_cancel(canceled)?;
    // snapshot was exclusively created under the fenced active workspace.
    let app = snapshot
        .parent()
        .and_then(Path::parent)
        .ok_or("Missing app root")?;
    let run = &pin.source_run_id;
    let id = &pin.bundle_id;
    let package = load_package(
        &fenced(app, Path::new(&format!("result_packages/{run}.json")))?,
        run,
    )
    .map_err(|e| format!("Missing or invalid committed source package: {e}"))?;
    let bytes =
        fs::read(fenced(app, Path::new(&format!("run_registry/{run}.json")))?).map_err(err)?;
    let registry: Value = serde_json::from_slice(&bytes).map_err(err)?;
    let prefix = format!("run_snapshots/{run}");
    let manifest_key = format!("{prefix}/market_data_bundle/{id}/manifest.json");
    if package["registry_commit_hash"] != content_hash(&bytes)
        || registry["contract_id"] != "lo2cin4bt-app-run-registry-v1"
        || registry["status"] != "completed"
        || registry["run_id"] != *run
        || registry["config_snapshot_dir"] != prefix
        || registry["market_data_bundle_manifest"] != manifest_key
        || registry["market_data_bundle_id"] != *id
        || registry["market_data_bundle_hash"] != pin.content_hash
        || registry["data_lineage_manifest_path"] != format!("{prefix}/data_lineage_manifest.json")
    {
        return Err("Committed source registry does not match the requested sealed bundle".into());
    }
    let source = Committed {
        app,
        snapshot: prefix,
        records: rows(&package["artifacts"])?,
        registry,
        canceled,
    };
    let reference = source.json("market_data_bundle_ref.json", "managed_artifact")?;
    if reference["schema_version"] != "market_data_bundle.v3"
        || reference["bundle_id"] != *id
        || reference["content_hash"] != pin.content_hash
        || reference["manifest_path"] != manifest_key
    {
        return Err(
            "Committed market_data_bundle_ref.json does not match the requested bundle".into(),
        );
    }
    let lineage = source.json("data_lineage_manifest.json", "data_lineage_manifest_json")?;
    if source.json("dataloader_health.json", "dataloader_health_json")?["run_id"] != *run {
        return Err("Wrong dataloader health run_id".into());
    }

    let workspace = tempfile::tempdir_in(snapshot).map_err(err)?;
    let stage = workspace.path().join("publication");
    let bundle = stage.join(id);
    source.copy(&stage, &format!("{id}/manifest.json"), "managed_artifact")?;
    let manifest = read_sealed_manifest(&bundle)?;
    if manifest.bundle_id != *id || manifest.seal.content_hash != pin.content_hash {
        return Err("Sealed manifest bundle_id or content_hash mismatch".into());
    }
    source.check_lineage(pin, &lineage, &manifest)?;
    let window = compatible_window(&source, &manifest, &lineage, candidates)?;
    let root = fenced(
        app,
        Path::new(&format!("{}/market_data_bundle", source.snapshot)),
    )?;
    let original = fenced(&root, Path::new(id))?;
    for file in inventory(&original, &manifest)? {
        if file != "manifest.json" {
            source.copy(&stage, &format!("{id}/{file}"), "managed_artifact")?;
        }
    }
    if let Some(policy) = manifest
        .tables
        .stock_basis_action_evidence
        .as_ref()
        .and_then(|t| t.stock_price_basis_policy.as_ref())
    {
        for receipt in receipts(policy)? {
            let key = location(receipt, &root)?
                .to_str()
                .ok_or("Invalid receipt name")?
                .replace('\\', "/");
            let record =
                source.record(&format!("market_data_bundle/{key}"), "stock_source_receipt")?;
            if record["content_hash"] != format!("sha256:{}", receipt["sha256"].as_str().unwrap()) {
                return Err(format!("Sealed stock receipt SHA-256 mismatch: {key}"));
            }
            source.copy(&stage, &key, "stock_source_receipt")?;
        }
    }
    replay_market_data_bundle_v3_with_cancellation(
        MarketDataBundleV3ReplayInput {
            manifest: manifest.clone(),
            bundle_root: bundle.to_string_lossy().into_owned(),
            batch_rows: MAX_BATCH_ROWS,
        },
        canceled,
    )?;
    let run_id = snapshot
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or("Missing destination run_id")?;
    write_app_evidence(
        &stage,
        run_id,
        module,
        window,
        &manifest,
        &lineage["transformations"][0]["details"]["source_evidence"],
        Some(pin),
    )?;
    publish(
        &stage,
        &snapshot.join("market_data_bundle"),
        &manifest,
        canceled,
    )
}
