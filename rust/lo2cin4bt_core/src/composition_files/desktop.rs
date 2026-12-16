use super::{FileRef, SavedSource, benchmark, io, saved};
use crate::composition::{
    self, AnalysisCalculation, AnalysisWindow, CompositionConfig, SourceIdentity,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

pub(crate) mod selection;
pub(super) mod periodic;
mod sources;

const METADATA: u64 = 128 * 1024;
const PACKAGE_LIMIT: u64 = 16 * 1024 * 1024;
const DEPENDENCIES: &str = "CREATE TABLE IF NOT EXISTS result_dependencies (
    dependent_run_id TEXT NOT NULL, source_run_id TEXT NOT NULL,
    candidate_id TEXT NOT NULL, content_hash TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('reserved', 'retained')),
    PRIMARY KEY (dependent_run_id, source_run_id, candidate_id));
    CREATE INDEX IF NOT EXISTS dependency_source ON result_dependencies(source_run_id);";
const REPLAY_UNAVAILABLE: &str =
    "這次提交已有紀錄，但即時批次已不可讀。未有重新建立；請到執行中心及已儲存組合核對。";

type Pins = BTreeMap<(String, String), String>;

fn decode<T: DeserializeOwned>(value: &Value) -> Result<T, String> {
    serde_json::from_value(value.clone()).map_err(error)
}

fn error(err: impl std::fmt::Display) -> String {
    err.to_string()
}

fn string(value: &Value) -> Result<&str, String> {
    value
        .as_str()
        .ok_or_else(|| "Missing composition metadata string".into())
}

fn keys(value: &Value, names: &[&str]) -> bool {
    value
        .as_object()
        .is_some_and(|obj| obj.len() == names.len() && names.iter().all(|k| obj.contains_key(*k)))
}

fn response(status: u16, code: &str, message: &str) -> Value {
    json!({"status":status,"body":{"error":{"code":code,"message":message}}})
}

fn contract(message: &str) -> Value {
    response(422, "composition_contract", message)
}

fn hash(data: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(data))
}

fn plain_hash(value: &Value) -> Result<&str, String> {
    let value = string(value)?;
    let value = value.strip_prefix("sha256:").unwrap_or(value);
    if value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        Ok(value)
    } else {
        Err("Invalid source hash".into())
    }
}

pub(super) fn python_bytes(value: &Value) -> Result<Vec<u8>, String> {
    fn write(value: &Value, out: &mut String) -> Result<(), String> {
        match value {
            Value::Object(object) => {
                out.push('{');
                let sorted: BTreeMap<_, _> = object.iter().collect();
                for (i, (key, value)) in sorted.into_iter().enumerate() {
                    if i != 0 {
                        out.push(',');
                    }
                    out.push_str(&serde_json::to_string(key).map_err(error)?);
                    out.push(':');
                    write(value, out)?;
                }
                out.push('}');
            }
            Value::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i != 0 {
                        out.push(',');
                    }
                    write(item, out)?;
                }
                out.push(']');
            }
            Value::Number(number) if number.is_f64() => {
                let number = number.as_f64().ok_or("Invalid float")?;
                let text = format!("{number:?}");
                if let Some((mantissa, exponent)) = text.split_once('e') {
                    out.push_str(mantissa);
                    let exponent: i32 = exponent.parse().map_err(error)?;
                    out.push_str(&format!("e{exponent:+03}"));
                } else {
                    out.push_str(&text);
                }
            }
            _ => out.push_str(&serde_json::to_string(value).map_err(error)?),
        }
        Ok(())
    }
    let mut text = String::new();
    write(value, &mut text)?;
    Ok(text.into_bytes())
}

fn safe_path(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(meta) if io::redirected(&meta) => Err("Composition storage cannot be redirected".into()),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(error(err)),
    }
}

fn directory(parent: &Path, name: &str) -> Result<PathBuf, String> {
    let path = parent.join(name);
    safe_path(&path)?;
    match fs::create_dir(&path) {
        Ok(()) => (),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(err) => return Err(error(err)),
    }
    if path.canonicalize().map_err(error)? != path {
        return Err("Composition storage escaped its managed directory".into());
    }
    Ok(path)
}

fn open_db(root: &Path, file: &str) -> Result<Connection, String> {
    let path = root.join(file);
    safe_path(&path)?;
    for suffix in ["-journal", "-wal", "-shm"] {
        safe_path(&root.join(format!("{file}{suffix}")))?;
    }
    let connection = Connection::open(path).map_err(error)?;
    connection
        .busy_timeout(Duration::from_secs(10))
        .map_err(error)?;
    connection
        .execute_batch("PRAGMA synchronous=FULL")
        .map_err(error)?;
    Ok(connection)
}

fn read_meta(root: &Path, relative: &str, limit: u64) -> Result<(Value, FileRef), String> {
    let file = File::open(io::confined(root, relative)?).map_err(error)?;
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(error)?;
    if bytes.len() as u64 > limit {
        return Err("Composition metadata exceeds read budget".into());
    }
    let body = serde_json::from_slice(&bytes).map_err(error)?;
    Ok((
        body,
        FileRef {
            relative_path: relative.into(),
            content_hash: hash(&bytes),
            size_bytes: bytes.len() as u64,
            row_count: 1,
            selected_rows: 1,
        },
    ))
}

fn open_package(root: &Path, run: &str) -> Result<(Value, FileRef), String> {
    if !io::safe_id(run) {
        return Err("Invalid composition run identity".into());
    }
    let (body, proof) = read_meta(root, &format!("result_packages/{run}.json"), PACKAGE_LIMIT)?;
    if body["run_id"] != run
        || body["schema_version"] != "result_package_manifest.v1"
        || body["contract_id"] != "lo2cin4bt.result_package.v1"
        || body["status"] != "committed"
        || !body["candidates"].is_array()
        || !body["artifacts"].is_array()
    {
        return Err("Invalid committed result package".into());
    }
    Ok((body, proof))
}

fn unique<'a>(values: impl Iterator<Item = &'a Value>) -> Result<&'a Value, String> {
    let mut values = values;
    let value = values
        .next()
        .ok_or("Missing committed composition evidence")?;
    if values.next().is_some() {
        return Err("Ambiguous committed composition evidence".into());
    }
    Ok(value)
}

fn records(package: &Value) -> impl Iterator<Item = &Value> {
    package["artifacts"].as_array().into_iter().flatten()
}

fn candidate_role<'a>(
    package: &'a Value,
    candidate: &str,
    role: &str,
) -> Result<&'a Value, String> {
    let candidate_row = unique(
        package["candidates"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|v| v["candidate_id"] == candidate),
    )?;
    let refs = candidate_row["artifact_refs"]
        .as_array()
        .ok_or("Candidate artifact refs missing")?;
    unique(records(package).filter(|r| {
        r["artifact_type"] == role
            && r["candidate_id"] == candidate
            && refs.contains(&r["relative_path"])
    }))
}

fn reference(
    root: &Path,
    run: &str,
    record: &Value,
    selected: Option<usize>,
) -> Result<FileRef, String> {
    let relative = string(&record["relative_path"])?;
    if !relative.starts_with(&format!("run_snapshots/{run}/")) {
        return Err("Artifact lies outside the committed run snapshot".into());
    }
    io::confined(root, relative)?;
    let count: usize = decode(&record["row_count"])?;
    let size: u64 = decode(&record["size_bytes"])?;
    let selected_rows = selected.unwrap_or(count);
    plain_hash(&record["content_hash"])?;
    if selected_rows > count || selected_rows > 2_000_000 || size > 2 * 1024 * 1024 * 1024 {
        return Err("Composition artifact exceeds read budget".into());
    }
    Ok(FileRef {
        relative_path: relative.into(),
        content_hash: string(&record["content_hash"])?.into(),
        size_bytes: size,
        row_count: count,
        selected_rows,
    })
}

fn identity(value: &Value) -> Result<SourceIdentity, Value> {
    let identity: SourceIdentity =
        decode(value).map_err(|_| contract("Invalid composition source identity"))?;
    if value.as_object().unwrap().values().any(|v| {
        v.as_str()
            .is_none_or(|s| s.is_empty() || s.chars().count() > 512)
    }) {
        return Err(contract("Invalid composition source identity"));
    }
    if !io::safe_id(&identity.run_id) {
        return Err(response(
            409,
            "source_identity_invalid",
            "Invalid composition run identity",
        ));
    }
    Ok(identity)
}

fn portfolio_job(job: &Value) -> Result<(), Value> {
    let sources = job["sources"]
        .as_array()
        .filter(|s| (1..=32).contains(&s.len()))
        .ok_or_else(|| contract("Invalid composition job config"))?;
    if !job["config"].is_object() {
        return Err(contract("Invalid composition job config"));
    }
    if !keys(
        &job["config"],
        &[
            "schema_version",
            "mode",
            "rebalance_schedule",
            "rebalance_fee_bps",
            "risk_free_rate_annual",
            "rolling_window",
            "rolling_pairs",
            "valuation_mode",
        ],
    ) {
        return Err(contract(
            "Composition requires the complete versioned calculation config",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut weights = Vec::new();
    for source in sources {
        let weight = source["weight_bps"]
            .as_u64()
            .filter(|w| (1..=10000).contains(w));
        if !keys(source, &["identity", "weight_bps"]) || weight.is_none() {
            return Err(contract("Invalid composition source selection"));
        }
        let id = identity(&source["identity"])?;
        if !seen.insert((id.run_id, id.candidate_id)) {
            return Err(contract("Duplicate composition source"));
        }
        weights.push(weight.unwrap() as u32);
    }
    if weights.iter().sum::<u32>() != 10000 {
        return Err(contract("Composition allocations must sum to 10000 bps"));
    }
    let config = &job["config"];
    let mut controls = config.clone();
    controls["rolling_pairs"] = json!([]);
    let invalid_mode = || contract("Invalid composition mode, schedule, fee or metrics settings");
    let controls = decode::<CompositionConfig>(&controls).map_err(|_| invalid_mode())?;
    composition::validate_controls(&controls, &weights).map_err(|_| invalid_mode())?;
    let pairs = config["rolling_pairs"]
        .as_array()
        .filter(|items| items.len() <= 4)
        .ok_or_else(|| contract("Select at most four rolling correlation pairs"))?;
    let mut seen_pairs = BTreeSet::new();
    for pair in pairs {
        let invalid = || contract("Invalid or duplicate rolling correlation pair");
        let [a, b]: [usize; 2] = decode(pair).map_err(|_| invalid())?;
        if a >= b || b >= sources.len() || !seen_pairs.insert((a, b)) {
            return Err(invalid());
        }
    }
    Ok(())
}

fn validate_job(job: &Value, analysis_route: bool) -> Result<(), Value> {
    let name_ok = job["name"]
        .as_str()
        .is_some_and(|s| (1..=120).contains(&s.trim().chars().count()));
    if !analysis_route && job["schema_version"] != "strategy_composition_job.v2" {
        if !keys(job, &["schema_version", "name", "config", "sources"])
            || !name_ok
            || job["schema_version"] != "strategy_composition_job.v1"
        {
            return Err(contract("Invalid composition job config"));
        }
        return portfolio_job(job);
    }
    let mut fields = vec![
        "schema_version",
        "name",
        "execution_mode",
        "analysis_window",
        "calculation",
    ];
    if let Some(selection) = job.get("benchmark") {
        let kind = selection["kind"].as_str().unwrap_or_default();
        let valid = benchmark::validate_selection(selection, kind).is_ok()
            && match kind {
                "saved_strategy_nav" => {
                    identity(&selection["identity"]).is_ok()
                        && plain_hash(&selection["identity"]["result_hash"]).is_ok()
                        && plain_hash(&selection["identity"]["parameter_hash"]).is_ok()
                        && selection["identity"]["data_version"]
                            .as_str()
                            .and_then(|s| s.strip_prefix("mdbv3-sha256-"))
                            .is_some_and(|s| plain_hash(&json!(s)).is_ok())
                }
                "passive_total_return_price" => {
                    plain_hash(&selection["attestation_content_hash"]).is_ok()
                }
                _ => false,
            };
        if !valid {
            return Err(response(
                400,
                "composition_benchmark_request_invalid",
                "Invalid immutable benchmark selection",
            ));
        }
        fields.push("benchmark");
    }
    let reconfigure = job["execution_mode"] == "reconfigure_new";
    let invalid_calc = |msg| response(400, "composition_analysis_calculation_invalid", msg);
    if reconfigure {
        fields.extend(["sources", "config"]);
        if !keys(job, &fields) {
            return Err(contract("Invalid reconfiguration job fields"));
        }
        if !job["config"]["risk_free_rate_annual"]
            .as_f64()
            .is_some_and(|x| x > -1.0)
        {
            return Err(invalid_calc("Invalid reconfiguration rate"));
        }
        if !name_ok {
            return Err(contract("Invalid composition job config"));
        }
        portfolio_job(job)?;
    } else {
        fields.push("saved_composition_identity");
        if !keys(job, &fields) || !name_ok || job["execution_mode"] != "analyze_saved" {
            return Err(contract("Invalid saved composition analysis job"));
        }
        let parent = &job["saved_composition_identity"];
        if !keys(
            parent,
            &[
                "run_id",
                "composition_output_hash",
                "manifest_content_hash",
                "result_package_hash",
                "metric_contract_version",
            ],
        ) || [
            "composition_output_hash",
            "manifest_content_hash",
            "result_package_hash",
        ]
        .iter()
        .any(|k| {
            !parent[*k]
                .as_str()
                .is_some_and(|s| s.starts_with("sha256:"))
                || plain_hash(&parent[*k]).is_err()
        }) || !parent["metric_contract_version"]
            .as_str()
            .is_some_and(|s| (1..=128).contains(&s.chars().count()))
        {
            return Err(contract("Invalid saved composition identity"));
        }
        if !parent["run_id"].as_str().is_some_and(io::safe_id) {
            return Err(response(
                409,
                "source_identity_invalid",
                "Invalid composition run identity",
            ));
        }
    }
    if job["schema_version"] != "strategy_composition_job.v2" {
        return Err(contract("Invalid saved composition analysis job"));
    }
    let window = decode::<AnalysisWindow>(&job["analysis_window"]);
    if window.is_err() || window.is_ok_and(|w| w.start_time_ms > w.end_time_ms) {
        return Err(response(
            400,
            "composition_analysis_window_invalid",
            "Invalid inclusive UTC int64 analysis window",
        ));
    }
    if decode::<AnalysisCalculation>(&job["calculation"])
        .map_or(true, |calc| calc.validate().is_err())
    {
        return Err(invalid_calc("Invalid saved analysis calculation contract"));
    }
    if reconfigure
        && job["config"]["risk_free_rate_annual"].as_f64()
            != job["calculation"]["risk_free_rate_annual"].as_f64()
    {
        return Err(invalid_calc("Reconfiguration risk-free rates must match"));
    }
    Ok(())
}
fn parquet_meta(
    root: &Path,
    proof: &FileRef,
) -> Result<ParquetRecordBatchReaderBuilder<File>, String> {
    let path = io::confined(root, &proof.relative_path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(error)?)
        .map_err(error)?;
    if builder.metadata().file_metadata().num_rows() != proof.row_count as i64 {
        return Err("Committed table row count changed".into());
    }
    Ok(builder)
}

fn dependency_connection(root: &Path) -> Result<Connection, String> {
    let db = open_db(root, "result_dependencies.sqlite3")?;
    db.execute_batch(DEPENDENCIES).map_err(error)?;
    Ok(db)
}

fn add_source_pin(pins: &mut Pins, id: &SourceIdentity) -> Result<(), String> {
    let key = (id.run_id.clone(), id.candidate_id.clone());
    if pins
        .insert(key, id.result_hash.clone())
        .is_some_and(|previous| previous != id.result_hash)
    {
        return Err("Conflicting benchmark/source dependency".into());
    }
    Ok(())
}

fn imported_benchmark(root: &Path, selection: &Value) -> Result<(FileRef, String), String> {
    let id = string(&selection["benchmark_id"])?;
    if !io::safe_id(id) {
        return Err("Invalid benchmark identity".into());
    }
    let (attestation, proof) = read_meta(
        root,
        &format!("benchmark_imports/{id}/attestation.json"),
        METADATA,
    )?;
    if proof.content_hash != selection["attestation_content_hash"]
        || attestation["benchmark_id"] != id
    {
        return Err("Benchmark attestation identity changed".into());
    }
    let (evidence, ref_file) = read_meta(
        root,
        &format!("benchmark_imports/{id}/evidence.json"),
        METADATA,
    )?;
    if ref_file.content_hash != attestation["files"]["evidence"]["content_hash"] {
        return Err("Benchmark evidence identity changed".into());
    }
    Ok((proof, string(&evidence["valuation_currency"])?.into()))
}

fn benchmark_request(
    root: &Path,
    selection: &Value,
    sources: &[SavedSource],
    pins: &mut Pins,
    canceled: &dyn Fn() -> bool,
) -> Result<benchmark::BenchmarkDescriptor, String> {
    let (benchmark, currency) = if selection["kind"] == "saved_strategy_nav" {
        let identity: SourceIdentity = decode(&selection["identity"])?;
        let (_, package) = open_package(root, &identity.run_id)?;
        let source = sources::describe(root, &identity, 10000, canceled)?;
        if open_package(root, &identity.run_id)?.1.content_hash != package.content_hash {
            return Err("Benchmark committed snapshot changed during admission".into());
        }
        let currency = source.valuation_currency.clone();
        add_source_pin(pins, &identity)?;
        (
            benchmark::BenchmarkDescriptor::SavedStrategyNav {
                selection: selection.clone(),
                source,
                package,
            },
            currency,
        )
    } else {
        let (attestation, currency) = imported_benchmark(root, selection)?;
        pins.insert(
            (
                string(&selection["benchmark_id"])?.into(),
                "benchmark".into(),
            ),
            attestation.content_hash.clone(),
        );
        (
            benchmark::BenchmarkDescriptor::PassiveTotalReturnPrice {
                selection: selection.clone(),
                attestation,
            },
            currency,
        )
    };
    if currency.trim().is_empty() || sources.iter().any(|s| s.valuation_currency != currency) {
        return Err(
            "Portfolio and benchmark require one identical explicitly evidenced valuation currency"
                .into(),
        );
    }
    Ok(benchmark)
}

fn selected_sources(
    root: &Path,
    job: &Value,
    canceled: &dyn Fn() -> bool,
) -> Result<Vec<SavedSource>, String> {
    job["sources"]
        .as_array()
        .ok_or("Missing composition sources")?
        .iter()
        .map(|selection| {
            sources::describe(
                root,
                &decode(&selection["identity"])?,
                decode(&selection["weight_bps"])?,
                canceled,
            )
        })
        .collect()
}

fn verify_file(root: &Path, proof: &FileRef, canceled: &dyn Fn() -> bool) -> Result<(), String> {
    let path = io::confined(root, &proof.relative_path)?;
    let mut file = File::open(path).map_err(error)?;
    if file.metadata().map_err(error)?.len() != proof.size_bytes
        || io::digest(&mut file, canceled)? != proof.content_hash
    {
        return Err("Composition artifact hash or size changed".into());
    }
    Ok(())
}

fn parent_request(
    root: &Path,
    id: &str,
    job: &Value,
    db: &Connection,
    canceled: &dyn Fn() -> bool,
) -> Result<saved::AnalysisFileRequest, String> {
    let parent: saved::SavedCompositionIdentity = decode(&job["saved_composition_identity"])?;
    let run = &parent.run_id;
    let (package, parent_package) = open_package(root, run)?;
    if package["workflow"] != "strategy_composition"
        || parent_package.content_hash != parent.result_package_hash
    {
        return Err("Saved composition package changed or unsupported".into());
    }
    let parent_manifest = reference(
        root,
        run,
        candidate_role(&package, "composition", "composition_manifest")?,
        Some(1),
    )?;
    let (manifest, manifest_proof) = read_meta(root, &parent_manifest.relative_path, super::MANIFEST_LIMIT)?;
    if parent_manifest.content_hash != parent.manifest_content_hash
        || manifest_proof.content_hash != parent_manifest.content_hash
        || manifest_proof.size_bytes != parent_manifest.size_bytes
        || saved::output_identity(&manifest)? != parent.composition_output_hash
        || manifest["run_id"] != *run
        || manifest["validation"]["status"] != "valid"
        || manifest["metric_contract_version"] != parent.metric_contract_version
    {
        return Err("Saved composition manifest changed".into());
    }
    let mut roles = vec![
        "composition_equity",
        "composition_sleeves",
        "composition_assets",
        "composition_transfers",
        "composition_trades",
        "composition_trade_attribution",
    ];
    match manifest["schema_version"].as_str() {
        Some("strategy_composition_bundle.v2") => roles.push("composition_period_cash_attribution"),
        Some("strategy_composition_bundle.v1") => (),
        _ => return Err("Invalid parent composition manifest".into()),
    }
    let mut parent_roles = BTreeMap::new();
    for role in roles {
        let record = candidate_role(&package, "composition", role)?;
        let declared = &manifest["artifacts"][role];
        if ["content_hash", "size_bytes", "row_count"]
            .iter()
            .any(|k| record[*k] != declared[*k])
        {
            return Err("Parent role differs from committed evidence".into());
        }
        let proof = reference(root, run, record, None)?;
        if Path::new(&proof.relative_path)
            .file_name()
            .and_then(|s| s.to_str())
            != declared["file"].as_str()
        {
            return Err("Invalid parent role path".into());
        }
        verify_file(root, &proof, canceled)?;
        parent_roles.insert(role.into(), proof);
    }
    let equity = &parent_roles["composition_equity"];
    if !(2..=250_000).contains(&equity.row_count) {
        return Err("Parent equity row count is invalid".into());
    }
    let requested_window: AnalysisWindow = decode(&job["analysis_window"])?;
    let builder = parquet_meta(root, equity)?;
    let column = builder.schema().index_of("time_ms").map_err(error)?;
    let projection = parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), [column]);
    let mut start = None;
    let mut end = None;
    let mut previous = None;
    for batch in builder.with_projection(projection).build().map_err(error)? {
        if canceled() {
            return Err("composition cancelled".into());
        }
        let batch = batch.map_err(error)?;
        use arrow_array::{Array, Int64Array};
        let times = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("Parent equity clock is unavailable")?;
        for time in times.iter() {
            let time = time.ok_or("Parent equity clock is unavailable")?;
            if previous.is_some_and(|value| time <= value) {
                return Err("Parent equity clock is not strictly ordered".into());
            }
            previous = Some(time);
            if (requested_window.start_time_ms..=requested_window.end_time_ms).contains(&time) {
                start.get_or_insert(time);
                end = Some(time);
            }
        }
        if times.null_count() != 0 {
            return Err("Parent equity clock is unavailable".into());
        }
    }
    let effective_window = AnalysisWindow {
        start_time_ms: start.ok_or("Analysis window has no saved rows")?,
        end_time_ms: end.ok_or("Analysis window has no saved rows")?,
    };
    let identities: Vec<SourceIdentity> = decode(&manifest["identities"])?;
    let weights: Vec<u32> = decode(&manifest["weights_bps"])?;
    if identities.is_empty() || identities.len() != weights.len() {
        return Err("Incorrect parent source population".into());
    }
    let mut expected = Pins::new();
    for identity in &identities {
        add_source_pin(&mut expected, identity)?;
    }
    let selected = &manifest["benchmark"]["selection"];
    match selected["kind"].as_str() {
        Some("saved_strategy_nav") => {
            add_source_pin(&mut expected, &decode(&selected["identity"])?)?
        }
        Some("passive_total_return_price") => {
            expected.insert(
                (
                    string(&selected["benchmark_id"])?.into(),
                    "benchmark".into(),
                ),
                string(&selected["attestation_content_hash"])?.into(),
            );
        }
        _ => (),
    }
    let actual: Pins = db.prepare("SELECT source_run_id,candidate_id,content_hash FROM result_dependencies WHERE dependent_run_id=? AND state='retained'")
        .map_err(error)?.query_map([run],|row|Ok(((row.get(0)?,row.get(1)?),row.get(2)?))).map_err(error)?
        .collect::<Result<_,_>>().map_err(error)?;
    if expected != actual {
        return Err("Parent composition does not retain its exact source ledgers".into());
    }
    let sources = identities
        .iter()
        .zip(weights)
        .map(|(identity, weight)| sources::describe(root, identity, weight, canceled))
        .collect::<Result<_, _>>()?;
    verify_file(root, &parent_package, canceled)?;
    verify_file(root, &parent_manifest, canceled)?;
    Ok(saved::AnalysisFileRequest {
        benchmark: None,
        schema_version: super::ANALYSIS_CONTRACT.into(),
        execution_mode: "analyze_saved".into(),
        app_root: root.into(),
        run_id: id.into(),
        parent,
        parent_package,
        parent_manifest,
        requested_window,
        effective_window,
        calculation: decode(&job["calculation"])?,
        parent_roles,
        sources,
    })
}

enum Prepared {
    Initial(super::CompositionFileRequest),
    Analysis(Box<super::CompositionAnalysisRequest>),
}

fn prepare(
    root: &Path,
    id: &str,
    job: &Value,
    db: &Connection,
    canceled: &dyn Fn() -> bool,
) -> Result<(Prepared, Pins), String> {
    let mut pins = Pins::new();
    if job["execution_mode"] == "analyze_saved" {
        let mut request = parent_request(root, id, job, db, canceled)?;
        pins.insert(
            (request.parent.run_id.clone(), "composition".into()),
            request.parent.composition_output_hash.clone(),
        );
        if let Some(selection) = job.get("benchmark") {
            request.benchmark = Some(benchmark_request(
                root,
                selection,
                &request.sources,
                &mut pins,
                canceled,
            )?);
        }
        return Ok((
            Prepared::Analysis(Box::new(super::CompositionAnalysisRequest::Analyze(
                request,
            ))),
            pins,
        ));
    }
    let sources = selected_sources(root, job, canceled)?;
    for source in &sources {
        add_source_pin(&mut pins, &source.identity)?;
        if job.get("benchmark").is_none()
            && db
                .query_row(
                    "SELECT 1 FROM result_dependencies WHERE dependent_run_id=? LIMIT 1",
                    [&source.identity.run_id],
                    |_| Ok(()),
                )
                .optional()
                .map_err(error)?
                .is_some()
        {
            return Err("Nested composition sources are not supported".into());
        }
    }
    let config = decode(&job["config"])?;
    let request = if job["execution_mode"] == "reconfigure_new" {
        let benchmark = job
            .get("benchmark")
            .map(|selection| benchmark_request(root, selection, &sources, &mut pins, canceled))
            .transpose()?;
        Prepared::Analysis(Box::new(super::CompositionAnalysisRequest::Reconfigure(
            super::ReconfigureFileRequest {
                benchmark,
                schema_version: super::ANALYSIS_CONTRACT.into(),
                execution_mode: "reconfigure_new".into(),
                app_root: root.into(),
                run_id: id.into(),
                requested_window: decode(&job["analysis_window"])?,
                calculation: decode(&job["calculation"])?,
                config,
                sources,
            },
        )))
    } else {
        Prepared::Initial(super::CompositionFileRequest {
            schema_version: super::CONTRACT.into(),
            app_root: root.into(),
            run_id: id.into(),
            config,
            sources,
        })
    };
    Ok((request, pins))
}

fn roots(payload: &Value) -> Result<(PathBuf, PathBuf), String> {
    let repo = Path::new(string(&payload["repo_root"])?)
        .canonicalize()
        .map_err(error)?;
    let root = directory(&directory(&repo, "outputs")?, "app")?;
    Ok((repo, root))
}

fn plain_path(path: &Path) -> Result<String, String> {
    let path = path.to_str().ok_or("Non-UTF-8 composition path")?;
    if let Some(unc) = path.strip_prefix(r"\\?\UNC\") {
        return Ok(format!("\\\\{unc}"));
    }
    Ok(path.strip_prefix(r"\\?\").unwrap_or(path).into())
}

pub(crate) fn admit(payload: Value) -> Result<Value, String> {
    let analysis = payload["analysis_route"] == true;
    let job = &payload["job"];
    if let Err(rejection) = validate_job(job, analysis) {
        return Ok(rejection);
    }
    let prefix = if analysis {
        "composition_analysis_submission"
    } else {
        "composition_submission"
    };
    let key = payload["key"].as_str().filter(|s| {
        !s.is_empty()
            && s.len() <= 128
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    });
    let Some(key) = key else {
        let message = if analysis {
            "A valid composition analysis submission key is required"
        } else {
            "需要有效的提交識別碼，請重新整理介面。"
        };
        return Ok(response(422, &format!("{prefix}_key"), message));
    };
    let session = string(&payload["session_id"])?;
    let batch = string(&payload["batch_id"])?;
    let nonce = string(&payload["nonce"])?;
    if nonce.len() != 32 || !nonce.bytes().all(|c| c.is_ascii_hexdigit()) || !io::safe_id(batch) {
        return Err("Invalid native composition submission identity".into());
    }
    let (repo, root) = roots(&payload)?;
    let data = python_bytes(job)?;
    let digest = format!("{:x}", Sha256::digest(&data));
    let dbname = format!("{prefix}s.sqlite3");
    if safe_path(&root.join(&dbname)).is_err() {
        return Ok(response(
            if analysis { 409 } else { 503 },
            &format!("{prefix}_storage"),
            if analysis {
                "Analysis receipt path is invalid"
            } else {
                "提交紀錄路徑無效。"
            },
        ));
    }
    let mut db = open_db(&root, &dbname)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(error)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS submissions (
        key TEXT PRIMARY KEY, request_hash TEXT NOT NULL, session_id TEXT NOT NULL, batch_id TEXT
    )",
    )
    .map_err(error)?;
    if payload["confirm"] == true {
        let changed = tx.execute(
            "UPDATE submissions SET batch_id=? WHERE key=? AND request_hash=? AND session_id=? AND batch_id IS NULL",
            params![batch, key, digest, session],
        ).map_err(error)?;
        if changed != 1 {
            return Err("Composition submission claim cannot be confirmed".into());
        }
        tx.commit().map_err(error)?;
        return Ok(json!({"confirmed":true}));
    }
    let previous: Option<(String, String, Option<String>)> = tx
        .query_row(
            "SELECT request_hash,session_id,batch_id FROM submissions WHERE key=?",
            [key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(error)?;
    if let Some((old_digest, old_session, old_batch)) = previous {
        if old_digest != digest {
            return Ok(response(
                409,
                &format!("{prefix}_conflict"),
                if analysis {
                    "Submission key has another request"
                } else {
                    "同一提交識別碼不能用於不同配置。"
                },
            ));
        }
        if !analysis && old_batch.is_none() {
            return Ok(response(
                409,
                "composition_submission_unconfirmed",
                "提交仍在處理或結果未能確認，未有重新建立。請稍後重試，或到執行中心核對。",
            ));
        }
        if old_session != session || old_batch.is_none() {
            return Ok(response(
                409,
                &format!("{prefix}_unavailable"),
                if analysis {
                    "Saved analysis submission is not available"
                } else {
                    REPLAY_UNAVAILABLE
                },
            ));
        }
        return Ok(json!({"replay":old_batch}));
    }
    // V1 submissions admit only their explicitly selected strategy sources.
    if !analysis && job["execution_mode"] == "analyze_saved" {
        return Ok(contract("Use the composition analysis endpoint for saved compositions."));
    }
    let admitted = if analysis {
        let mut db = dependency_connection(&root)?;
        let pinned = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(error)?;
        prepare(&root, nonce, job, &pinned, &|| false).map(|_| ())
    } else {
        selected_sources(&root, job, &|| false).map(|_| ())
    };
    if let Err(reason) = admitted {
        return Ok(contract(&reason));
    }
    if analysis && data.len() as u64 > METADATA {
        return Ok(contract(
            "Composition analysis request exceeds metadata budget",
        ));
    }
    let workspace = directory(&repo, "workspace")?;
    let (folder, stem) = if analysis {
        ("composition_analysis", "analysis")
    } else {
        ("compositions", "composition")
    };
    let path = directory(&workspace, folder)?.join(format!("{stem}-{nonce}.json"));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .map_err(error)?;
    file.write_all(&data)
        .and_then(|_| file.sync_all())
        .map_err(error)?;
    tx.execute(
        "INSERT INTO submissions VALUES (?, ?, ?, NULL)",
        params![key, digest, session],
    )
    .map_err(error)?;
    tx.commit().map_err(error)?;
    Ok(json!({"config_path":plain_path(&path)?}))
}

fn time() -> String {
    chrono::DateTime::<chrono::Utc>::from(SystemTime::now())
        .to_rfc3339_opts(chrono::SecondsFormat::Micros, false)
}

fn atomic_json(directory: &Path, name: &str, value: &Value, replace: bool) -> Result<(), String> {
    let path = directory.join(name);
    safe_path(&path)?;
    let mut staged = tempfile::NamedTempFile::new_in(directory).map_err(error)?;
    staged
        .write_all(&python_bytes(value)?)
        .and_then(|_| staged.as_file().sync_all())
        .map_err(error)?;
    if replace {
        staged.persist(path).map_err(error)?;
    } else {
        staged.persist_noclobber(path).map_err(error)?;
    }
    #[cfg(unix)]
    File::open(directory)
        .and_then(|file| file.sync_all())
        .map_err(error)?;
    Ok(())
}

fn publish_package(
    root: &Path,
    id: &str,
    job: &Value,
    workflow: &str,
    produced: &Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<(), String> {
    let analyze = workflow == "strategy_composition_analysis";
    let v2 = job["schema_version"] == "strategy_composition_job.v2";
    let folder = if analyze {
        "composition_analysis"
    } else {
        "composition"
    };
    let base = format!("run_snapshots/{id}/managed_artifacts/{folder}");
    let (manifest, proof) = read_meta(
        root,
        &format!("{base}/manifest.json"),
        if analyze { super::ANALYSIS_MANIFEST_LIMIT } else { super::MANIFEST_LIMIT },
    )?;
    let manifest_schema = if analyze {
        "strategy_composition_analysis_bundle.v2"
    } else if v2 {
        "strategy_composition_bundle.v2"
    } else {
        "strategy_composition_bundle.v1"
    };
    let table_schema = if analyze {
        "strategy_composition_analysis_tables.v2"
    } else if v2 {
        "strategy_composition_tables.v2"
    } else {
        "strategy_composition_tables.v1"
    };
    let mut roles = if analyze {
        vec![
            "composition_analysis_equity",
            "composition_analysis_trade_attribution",
        ]
    } else {
        vec![
            "composition_equity",
            "composition_sleeves",
            "composition_assets",
            "composition_transfers",
            "composition_calendar",
            "composition_correlations",
            "composition_rolling",
            "composition_trades",
            "composition_trade_attribution",
        ]
    };
    if v2 && !analyze {
        roles.push("composition_period_cash_attribution");
    }
    if job.get("benchmark").is_some() {
        roles.push("composition_benchmark_alignment");
    }
    if produced["run_id"] != id
        || produced["status"] != "artifacts_ready"
        || produced["content_hash"] != proof.content_hash
        || manifest["schema_version"] != manifest_schema
        || manifest["run_id"] != id
        || manifest["status"] != "artifacts_ready"
        || manifest["validation"]["status"] != "valid"
        || !keys(&manifest["artifacts"], &roles)
        || manifest["benchmark"]["selection"] != job["benchmark"]
    {
        return Err(
            "Composition publication manifest identity or completeness check failed".into(),
        );
    }
    let artifact = |proof: &FileRef, role: &str, schema: &str| {
        json!({"relative_path":proof.relative_path,"artifact_type":role,
        "schema_version":schema,"row_count":proof.row_count,"size_bytes":proof.size_bytes,"content_hash":proof.content_hash,"candidate_id":"composition"})
    };
    let mut records = vec![artifact(
        &proof,
        &format!("{folder}_manifest"),
        manifest_schema,
    )];
    roles.sort_unstable();
    for role in roles {
        let file_name = format!("{role}.parquet");
        let declared = &manifest["artifacts"][role];
        if declared["file"] != file_name {
            return Err("Invalid composition table file".into());
        }
        let mut record = declared.clone();
        record["relative_path"] = json!(format!("{base}/{file_name}"));
        let proof = reference(root, id, &record, None)?;
        progress(
            json!({"step":"composition_publish","message":format!("正在核對完整資料表：{role}")}),
        );
        verify_file(root, &proof, canceled)?;
        parquet_meta(root, &proof)?;
        records.push(artifact(&proof, role, table_schema));
    }
    if analyze {
        for (name, limit) in [
            ("parent_package", PACKAGE_LIMIT),
            ("parent_manifest", super::MANIFEST_LIMIT),
        ] {
            let reference: FileRef = decode(&manifest[name])?;
            let (_, current) = read_meta(root, &reference.relative_path, limit)?;
            if current.content_hash != reference.content_hash {
                return Err("Saved parent changed while publishing analysis".into());
            }
        }
    }
    let packages = directory(root, "result_packages")?;
    let package = json!({"schema_version":"result_package_manifest.v1","contract_id":"lo2cin4bt.result_package.v1",
        "status":"committed","run_id":id,"workflow":workflow,"candidates":[{"candidate_id":"composition",
        "artifact_refs":records.iter().map(|r|&r["relative_path"]).collect::<Vec<_>>()}],"artifacts":records});
    if canceled() {
        return Err("composition cancelled".into());
    }
    atomic_json(&packages, &format!("{id}.json"), &package, false)
}

pub(crate) fn run(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    let (_, root) = roots(&payload)?;
    let job = &payload["job"];
    let id = string(&payload["run_id"])?;
    if !io::safe_id(id) {
        return Err("Invalid composition run identity".into());
    }
    validate_job(job, false).map_err(|v| v.to_string())?;
    if canceled() {
        return Err("composition cancelled".into());
    }
    let mut db = dependency_connection(&root)?;
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(error)?;
    progress(json!({"step":"composition_preflight","message":"正在核對已儲存策略及來源版本"}));
    let (prepared, pins) = prepare(&root, id, job, &tx, canceled)?;
    let registry = directory(&root, "run_registry")?;
    let package_dir = directory(&root, "result_packages")?;
    let filename = format!("{id}.json");
    let commit = package_dir.join(&filename);
    if commit.exists() || registry.join(&filename).exists() {
        return Err("Composition run identity already exists".into());
    }
    for ((source, candidate), digest) in pins {
        if source == id || !io::safe_id(&source) {
            return Err("Invalid composition dependency".into());
        }
        tx.execute(
            "INSERT INTO result_dependencies VALUES (?, ?, ?, ?, 'reserved')",
            params![id, source, candidate, digest],
        )
        .map_err(error)?;
    }
    tx.commit().map_err(error)?;
    let analyzed = job["execution_mode"] == "analyze_saved";
    let workflow = if analyzed {
        "strategy_composition_analysis"
    } else {
        "strategy_composition"
    };
    let mut entry = json!({"run_id":id,"module":"composition","workflow":workflow,
        "semantic_label":job["name"],"status":"running","created_at":time(),
        "owner_pid":payload["owner_pid"],"owner_process_started_at":payload["owner_process_started_at"]});
    if job["schema_version"] == "strategy_composition_job.v2" {
        entry["parent_run_id"] = job["saved_composition_identity"]["run_id"].clone();
    }
    let result = (|| {
        atomic_json(&registry, &filename, &entry, false)?;
        let produced = match prepared {
            Prepared::Initial(request) => super::run_composition_files(request, canceled, progress),
            Prepared::Analysis(request) => {
                super::run_composition_analysis_files(*request, canceled, progress)
            }
        }?;
        // The HTTP scheduler keeps the same stripe protocol as FastAPI.
        let coordination = directory(&root, ".runtime-coordination")?;
        let key = if cfg!(windows) {
            id.to_ascii_lowercase()
        } else {
            id.into()
        };
        let stripe = 48 + Sha256::digest(format!("{key}\0"))[0] % 16;
        let lock_path = coordination.join(format!("v1-{stripe:02}.lock"));
        safe_path(&lock_path)?;
        let mut lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(error)?;
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            match fs2::FileExt::try_lock_exclusive(&lock) {
                Ok(()) => break,
                Err(err)
                    if err.raw_os_error() == fs2::lock_contended_error().raw_os_error()
                        && !canceled()
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10))
                }
                Err(err) => return Err(error(err)),
            }
        }
        match lock.metadata().map_err(error)?.len() {
            0 => lock
                .write_all(b"0")
                .and_then(|_| lock.sync_all())
                .map_err(error)?,
            1 => (),
            _ => return Err("Invalid result-package stripe size".into()),
        }
        publish_package(&root, id, job, workflow, &produced, canceled, progress)?;
        db.execute(
            "UPDATE result_dependencies SET state='retained' WHERE dependent_run_id=?",
            [id],
        )
        .map_err(error)?;
        entry["status"] = json!("completed");
        entry["completed_at"] = json!(time());
        atomic_json(&registry, &filename, &entry, true)?;
        Ok(json!({"run_id":id,"status":"completed","module":"composition"}))
    })();
    if result.is_err() {
        let committed = commit.is_file();
        if !committed {
            db.execute(
                "DELETE FROM result_dependencies WHERE dependent_run_id=? AND state='reserved'",
                [id],
            )
            .map_err(error)?;
        }
        entry["status"] = json!(if committed {
            "recovery_required"
        } else {
            "failed"
        });
        let _ = atomic_json(&registry, &filename, &entry, true);
    }
    result
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn commit_source(root: &Path, id: &str, returns: [f64; 4]) -> Value {
        let source = super::super::tests::fixture(root, id, returns);
        let config = json!({"simulation":{"account":{"balance_mode":"normalized_equity","base_currency":"USD"}}});
        let seal = "c".repeat(64);
        let data_version = format!("mdbv3-sha256-{seal}");
        let parameter_hash = hash(&python_bytes(&config).unwrap())[7..].to_owned();
        let relative = format!("run_snapshots/{id}/managed_artifacts");
        let mut artifacts = Vec::new();
        let mut paths = BTreeMap::new();
        let mut counts = BTreeMap::new();
        for (role, proof) in &source.tables {
            artifacts.push(json!({"relative_path":proof.relative_path,"row_count":proof.row_count,
                "size_bytes":proof.size_bytes,"content_hash":proof.content_hash,"artifact_type":role,
                "schema_version":"fixture_table.v1"}));
            paths.insert(role, root.join(&proof.relative_path));
            counts.insert(role, proof.row_count);
        }
        let canonical = json!({"schema_version":"canonical_result_bundle.v1","bundle_paths":paths,
            "candidates":[{"strategy_id":source.identity.candidate_id,"config":config,
                "run_validation":{"status":"valid","result_validation":{"status":"valid",
                    "result_hash":source.identity.result_hash,"table_row_counts":counts}}}]});
        let market = json!({"schema_version":"market_data_bundle.v3","bundle_id":data_version,"seal":{"state":"sealed","content_hash":seal},
            "execution_stream":{"stream_id":"daily","calendar_id":"CRYPTO_24_7","symbols":["A"],
                "table":"execution_rows","session_window_table":"CRYPTO_24_7","bar_spec":{"aggregation":"time","unit":"day","step":1},
                "timestamp_semantics":{"timestamp_convention":"bar_close","availability_policy":"bar_close","interval_boundary":"left_open_right_closed"}},
            "tables":{"execution_rows":{"path":"execution_rows.parquet","row_count":4},
                "session_windows":{"CRYPTO_24_7":{"path":"session_windows.parquet","row_count":4}}}});
        for (file, body) in [("canonical.json", canonical), ("market.json", market)] {
            let bytes = python_bytes(&body).unwrap();
            let path = format!("{relative}/{file}");
            fs::write(root.join(&path), &bytes).unwrap();
            artifacts.push(json!({"relative_path":path,"row_count":1,"size_bytes":bytes.len(),
                "content_hash":hash(&bytes),"artifact_type":file,"schema_version":body["schema_version"]}));
        }
        let directory = directory(root, "result_packages").unwrap();
        atomic_json(&directory,&format!("{id}.json"),&json!({
            "schema_version":"result_package_manifest.v1","contract_id":"lo2cin4bt.result_package.v1",
            "status":"committed","run_id":id,"workflow":"single_backtest",
            "candidates":[{"candidate_id":source.identity.candidate_id,"artifact_refs":[]}],"artifacts":artifacts,
        }),false).unwrap();
        json!({"identity":{"run_id":id,"candidate_id":source.identity.candidate_id,"result_hash":source.identity.result_hash,
            "parameter_hash":parameter_hash,"data_version":data_version},"weight_bps":5000})
    }

    #[test]
    fn composition_selection_rejects_incomplete_and_changed_evidence() {
        let repo = tempfile::tempdir().unwrap();
        let (_, root) = roots(&json!({"repo_root":repo.path()})).unwrap();
        let source = commit_source(&root, "one", [0.0, 0.2, 0.0, 0.0]);
        let candidate = &source["identity"]["candidate_id"];
        let select = |id: &Value| selection::select(
            json!({"repo_root":repo.path(),"run_id":"one","candidate_id":id}), &|| false,
        ).unwrap();
        let verified = select(candidate);
        assert_eq!(verified["status"], 200, "{verified}");
        assert_eq!(verified["body"]["identity"], source["identity"]);
        let reject = |id: &Value, code: &str| {
            let result = select(id);
            assert_eq!(result["status"], 409, "{result}");
            assert_eq!(result["body"]["error"]["code"], code, "{result}");
            assert!(result["body"]["error"]["message"].is_string());
            assert!(result.get("files").is_none());
        };
        reject(&json!("unknown"), "source_identity_invalid");
        let (original, commit) = open_package(&root, "one").unwrap();
        let save = |body: &Value| fs::write(root.join(&commit.relative_path), body.to_string()).unwrap();
        for (kind, code) in [
            ("asset_pnl_ledger", "source_ledger_missing"),
            ("execution_equity_curve", "source_actual_holdings_missing"),
            ("market.json", "source_provenance_missing"),
            ("canonical.json", "source_provenance_missing"),
        ] {
            let mut package = original.clone();
            package["artifacts"].as_array_mut().unwrap().retain(|r| r["artifact_type"] != kind);
            save(&package);
            reject(candidate, code);
        }
        let mut package = original.clone();
        package["status"] = json!("pending");
        save(&package);
        reject(candidate, "source_provenance_missing");
        let mut package = original;
        let record = package["artifacts"].as_array_mut().unwrap().iter_mut()
            .find(|r| r["artifact_type"] == "canonical.json").unwrap();
        let path = root.join(record["relative_path"].as_str().unwrap());
        let mut canonical: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        canonical["candidates"][0]["run_validation"]["result_validation"]["status"] = json!("invalid");
        let bytes = python_bytes(&canonical).unwrap();
        fs::write(path, &bytes).unwrap();
        record["content_hash"] = json!(hash(&bytes));
        record["size_bytes"] = json!(bytes.len());
        save(&package);
        reject(candidate, "source_not_validated");
    }

    #[test]
    fn composition_resolves_committed_tables_after_moving_the_workspace() {
        let old = tempfile::tempdir().unwrap();
        let new = tempfile::tempdir().unwrap();
        let (_, root) = roots(&json!({"repo_root":old.path()})).unwrap();
        let source = commit_source(&root, "one", [0.0, 0.2, 0.0, 0.0]);
        let identity = decode(&source["identity"]).unwrap();
        let describe = |root: &Path| sources::describe(root, &identity, 5000, &|| false).unwrap();
        let before = describe(&root);
        fs::rename(old.path().join("outputs"), new.path().join("outputs")).unwrap();
        let (_, moved) = roots(&json!({"repo_root":new.path()})).unwrap();
        let after = describe(&moved);
        assert_eq!(json!(before.tables), json!(after.tables));
        fs::write(moved.join("run_snapshots/one/managed_artifacts/canonical.json"), b"corrupt").unwrap();
        assert!(sources::describe(&moved, &identity, 5000, &|| false).is_err());
    }

    fn fixture_call(repo: &Path) -> Value {
        let mut call = json!({"repo_root":repo,"run_id":"portfolio","owner_pid":1,"owner_process_started_at":1.0,
            "batch_id":"batch-one","session_id":"session","key":"key","nonce":"a".repeat(32)});
        let (_, root) = roots(&call).unwrap();
        call["job"] = json!({"schema_version":"strategy_composition_job.v1","name":"Native fixture",
            "sources":[commit_source(&root,"one",[0.0,0.2,0.0,0.0]),commit_source(&root,"two",[0.0,-0.2,0.25,0.0])],
            "config":{"schema_version":"strategy_composition.v1","mode":"initial_only","rebalance_schedule":null,
                "rebalance_fee_bps":0,"risk_free_rate_annual":0.04,"rolling_window":3,"rolling_pairs":[[0,1]],
                "valuation_mode":"unconverted_return_index"}});
        call
    }

    pub(crate) fn relocation_fixture(repo: &Path) {
        let call = fixture_call(repo);
        admit(call.clone()).unwrap();
        let mut confirmation = call.clone();
        confirmation["confirm"] = json!(true);
        assert_eq!(admit(confirmation).unwrap()["confirmed"],true);
        assert_eq!(run(call, &||false,&|_|{}).unwrap()["status"],"completed");
    }

    #[test]
    fn periodic_receipt_uses_verified_committed_candidates_and_is_immutable() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        fixture_call(repo);
        let request = repo.join("request.json");
        let receipt = repo.join("receipt.json");
        let candidate = "example:single_backtest:fixed";
        let mut input = json!({
            "run_id":"pair",
            "config":{
                "calendar_id":"CRYPTO_24_7","start_date":"2026-01-01","end_date":"2026-01-04",
                "schedule":{"kind":"explicit","dates":["2026-01-02"]},
                "initial_capital":10000.0,"rebalance_fee_bps":5.0,"risk_free_rate_annual":0.0,
                "cash_replacements":[{"run_id":"one","candidate_id":candidate}]
            },
            "sources":[{"run_id":"one","candidate_id":candidate,"weight_bps":5000},
                       {"run_id":"two","candidate_id":candidate,"weight_bps":5000}]
        });
        let run = |input: &Value| {
            fs::write(&request, input.to_string()).unwrap();
            periodic::run_periodic_files(repo, &request, &receipt, &|| false)
        };
        input["sources"][1]["run_id"] = json!("missing_leg");
        assert!(run(&input).unwrap_err().contains("missing_leg"));
        assert!(!receipt.exists());
        input["sources"][1]["run_id"] = json!("two");
        let result = run(&input).unwrap();
        let bytes = fs::read(&receipt).unwrap();
        let document: Value = serde_json::from_slice(&bytes).unwrap();
        let report = &document["report"];
        assert_eq!(result["receipt_sha256"], document["receipt_sha256"]);
        assert_eq!(result["session_count"], 4);
        assert_eq!(report["sessions"][1]["strategy"]["fee"], 1.0);
        assert_eq!(report["sessions"][1]["cash_control"]["sleeves"][0]["fee"], 0.0);
        assert_eq!(report["sessions"][3]["date"], "2026-01-04");
        assert!(run(&input).is_err());
        assert_eq!(fs::read(&receipt).unwrap(), bytes);
        fs::write(repo.join("outputs/app/run_snapshots/two/managed_artifacts/canonical.json"),
            b"corrupt").unwrap();
        let other = repo.join("other.json");
        let error = periodic::run_periodic_files(repo, &request, &other, &|| false).unwrap_err();
        assert!(error.contains("two") && !other.exists());
    }

    pub(crate) fn verify_relocated(root:&Path) {
        let (package, _) = open_package(root, "portfolio").unwrap();
        let proof = reference(root, "portfolio", candidate_role(&package, "composition", "composition_manifest").unwrap(), None).unwrap();
        let (manifest, _) = read_meta(root, &proof.relative_path, METADATA).unwrap();
        assert_eq!(manifest["observation_count"],4);
        assert_eq!(records(&package).count(),10);
    }

    #[test]
    fn g17_composition_correlation_matrix_publish_and_relocate() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("original");
        fs::create_dir(&repo).unwrap();
        let mut call = json!({"repo_root":repo,"run_id":"g17","owner_pid":1,"owner_process_started_at":1.0,
            "batch_id":"batch-g17","session_id":"session","key":"key","nonce":"a".repeat(32)});
        let (_, root) = roots(&call).unwrap();
        let sources = [
            ("alpha", [0., -0.25, 0.25, 0.25], 5000),
            ("beta", [0., -0.25, 0., 0.5], 2500),
            ("gamma", [0., 0.25, -0.25, -0.25], 2500),
        ].map(|(id, returns, weight)| {
            let mut member = commit_source(&root, id, returns);
            member["weight_bps"] = json!(weight);
            member
        });
        call["job"] = json!({"schema_version":"strategy_composition_job.v1","name":"G17",
            "sources":sources,
            "config":{"schema_version":"strategy_composition.v1","mode":"initial_only","rebalance_schedule":null,
                "rebalance_fee_bps":0,"risk_free_rate_annual":0.04,"rolling_window":3,"rolling_pairs":[],
                "valuation_mode":"unconverted_return_index"}});
        admit(call.clone()).unwrap();
        let mut confirmation = call.clone();
        confirmation["confirm"] = json!(true);
        assert_eq!(admit(confirmation).unwrap()["confirmed"], true);
        assert_eq!(run(call, &|| false, &|_| {}).unwrap()["status"], "completed");

        // When testing both crates, pass a fresh, caller-owned path to the desktop
        // test. Standalone core tests keep the entire fixture in the tempdir.
        let moved = std::env::var_os("LO2CIN4BT_G17_FIXTURE_DIR").map(PathBuf::from)
            .unwrap_or_else(|| temp.path().join("G17 relocated 組合"));
        assert!(!moved.exists());
        fs::rename(&repo, &moved).unwrap();
        let app = moved.join("outputs/app").canonicalize().unwrap();
        let (package, _) = open_package(&app, "g17").unwrap();
        for record in records(&package) {
            let proof = reference(&app, "g17", record, None).unwrap();
            assert!(Path::new(&proof.relative_path).is_relative());
            verify_file(&app, &proof, &|| false).unwrap();
        }
        let record = candidate_role(&package, "composition", "composition_manifest").unwrap();
        let (saved, _) = read_meta(&app, record["relative_path"].as_str().unwrap(), METADATA).unwrap();
        let matrix = &saved["correlation_matrix"];
        assert_eq!(matrix["overlap_return_count"], 3);
        assert!((matrix["average_pairwise_correlation"].as_f64().unwrap() + 1./3.).abs() < 1e-12);
        assert!((matrix["diversification_ratio"].as_f64().unwrap() - (6. + 7_f64.sqrt()) / 19_f64.sqrt()).abs() < 1e-12);
    }

    #[test]
    fn durable_admission_commit_analysis_and_cancellation() {
        let repo = tempfile::tempdir().unwrap();
        let mut call = fixture_call(repo.path());
        let (_,root)=roots(&call).unwrap();
        assert!(admit(call.clone()).unwrap()["config_path"].is_string());
        assert_eq!(
            admit(call.clone()).unwrap()["body"]["error"]["code"],
            "composition_submission_unconfirmed"
        );
        let mut confirmation = call.clone();
        confirmation["confirm"] = json!(true);
        assert_eq!(admit(confirmation).unwrap()["confirmed"],true);
        assert_eq!(admit(call.clone()).unwrap()["replay"], "batch-one");
        let mut changed = call.clone();
        changed["job"]["name"] = json!("Different request");
        assert_eq!(
            admit(changed).unwrap()["body"]["error"]["code"],
            "composition_submission_conflict"
        );
        let mut another_session = call.clone();
        another_session["session_id"] = json!("restarted");
        assert_eq!(
            admit(another_session).unwrap()["body"]["error"]["code"],
            "composition_submission_unavailable"
        );
        let mut traversal = call.clone();
        traversal["job"]["sources"][0]["identity"]["run_id"] = json!("../outside");
        assert_eq!(
            admit(traversal).unwrap()["body"]["error"]["code"],
            "source_identity_invalid"
        );

        let canceled = std::cell::Cell::new(false);
        let mut interrupted = call.clone();
        interrupted["run_id"] = json!("interrupted");
        assert!(
            run(interrupted, &|| canceled.get(), &|event| {
                if event["step"] == "composition_publish" {
                    canceled.set(true);
                }
            })
            .is_err()
        );
        assert!(!root.join("result_packages/interrupted.json").exists());
        let db = dependency_connection(&root).unwrap();
        let count: u32 = db
            .query_row(
                "SELECT COUNT(*) FROM result_dependencies WHERE dependent_run_id='interrupted'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);

        assert_eq!(
            run(call.clone(), &|| false, &|_| {}).unwrap()["status"],
            "completed"
        );
        let (package, package_proof) = open_package(&root, "portfolio").unwrap();
        let manifest_proof = reference(
            &root,
            "portfolio",
            candidate_role(&package, "composition", "composition_manifest").unwrap(),
            None,
        )
        .unwrap();
        let (manifest, _) = read_meta(&root, &manifest_proof.relative_path, METADATA).unwrap();
        assert_eq!(records(&package).count(), 10);
        for record in records(&package) {
            verify_file(
                &root,
                &reference(&root, "portfolio", record, None).unwrap(),
                &|| false,
            )
            .unwrap();
        }
        assert_eq!(manifest["observation_count"], 4);
        call["run_id"] = json!("analysis");
        call["analysis_route"] = json!(true);
        call["nonce"] = json!("b".repeat(32));
        call["job"] = json!({"schema_version":"strategy_composition_job.v2","name":"Saved fixture analysis",
            "execution_mode":"analyze_saved","saved_composition_identity":{"run_id":"portfolio",
                "composition_output_hash":saved::output_identity(&manifest).unwrap(),"manifest_content_hash":manifest_proof.content_hash,
                "result_package_hash":package_proof.content_hash,"metric_contract_version":manifest["metric_contract_version"]},
            "analysis_window":{"start_time_ms":manifest["start_time_ms"],"end_time_ms":manifest["end_time_ms"]},
            "calculation":{"schema_version":"strategy_composition_analysis.v2","risk_free_rate_annual":0.04,
                "minimum_acceptable_return_annual":0,"interval_boundary":"left_open_right_closed",
                "initial_allocation_fee_policy":"no_initial_allocation_fee"}});
        assert!(admit(call.clone()).unwrap()["config_path"].is_string());
        assert_eq!(
            run(call, &|| false, &|_| {}).unwrap()["status"],
            "completed"
        );
        let (package, _) = open_package(&root, "analysis").unwrap();
        let proof = candidate_role(&package, "composition", "composition_analysis_manifest").unwrap();
        let (analysis, _) = read_meta(&root, proof["relative_path"].as_str().unwrap(), super::super::ANALYSIS_MANIFEST_LIMIT).unwrap();
        assert_eq!(analysis["identities"], manifest["identities"]);
        assert_eq!(analysis["correlation_matrix"]["overlap_return_count"], 3);
        assert_eq!(analysis["correlation_matrix"], manifest["correlation_matrix"]);
        assert_eq!(package["workflow"], "strategy_composition_analysis");
        for record in records(&package) {
            verify_file(
                &root,
                &reference(&root, "analysis", record, None).unwrap(),
                &|| false,
            )
            .unwrap();
        }
    }
}
