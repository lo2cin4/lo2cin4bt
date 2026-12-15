use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{
    new_null_array, Array, ArrayRef, BooleanArray, Int64Array, LargeStringArray, RecordBatch,
    StringArray,
};
use arrow_schema::DataType;
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::engine_runtime::{
    execute_engine_request_v3_retained_with_callbacks, EngineRequestExecutionV3Input,
    ResultMaterializationV1,
};

const RESULT: &str = "perpetual_backtest_result.v1";
const MATRIX: &str = "portfolio_matrix_summary_json";

fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn string(value: &Value) -> Result<&str, String> {
    value
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Missing replay identity or path".into())
}

pub(super) fn fenced(root: &Path, relative: &Path) -> Result<PathBuf, String> {
    let mut path = root.to_owned();
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return Err("Invalid replay relative path".into());
        };
        if name.to_string_lossy().contains(':') {
            return Err("Invalid replay path component".into());
        }
        path.push(name);
        match fs::symlink_metadata(&path) {
            Ok(metadata) => {
                #[cfg(windows)]
                {
                    use std::os::windows::fs::MetadataExt;
                    if metadata.file_attributes() & 0x400 != 0 {
                        return Err("Redirected replay path".into());
                    }
                }
                if metadata.file_type().is_symlink() {
                    return Err("Redirected replay path".into());
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(err(error)),
        }
    }
    Ok(path)
}

pub(super) fn display(path: &Path) -> String {
    let text = path.to_string_lossy();
    #[cfg(windows)]
    {
        if let Some(rest) = text.strip_prefix(r"\\?\UNC\") {
            return format!(r"\\{rest}");
        }
        if let Some(rest) = text.strip_prefix(r"\\?\") {
            return rest.into();
        }
    }
    text.into_owned()
}

pub(super) fn read_json(path: &Path) -> Result<Value, String> {
    let bytes = fs::read(path).map_err(err)?;
    serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes)).map_err(err)
}

fn check_cancel(canceled: &dyn Fn() -> bool) -> Result<(), String> {
    if canceled() {
        Err("Selected replay canceled".into())
    } else {
        Ok(())
    }
}

pub(super) fn measure(path: &Path, canceled: &dyn Fn() -> bool) -> Result<(u64, String), String> {
    measure_file(&mut File::open(path).map_err(err)?, canceled)
}

fn measure_file(file: &mut File, canceled: &dyn Fn() -> bool) -> Result<(u64, String), String> {
    let mut hash = Sha256::new();
    let mut size = 0;
    let mut buffer = vec![0; 128 * 1024];
    loop {
        check_cancel(canceled)?;
        let count = file.read(&mut buffer).map_err(err)?;
        if count == 0 {
            break;
        }
        size += count as u64;
        hash.update(&buffer[..count]);
    }
    Ok((size, format!("sha256:{:x}", hash.finalize())))
}

pub(super) fn one<'a>(values: &'a [Value], matches: impl Fn(&Value) -> bool) -> Result<&'a Value, String> {
    let mut found = values.iter().filter(|v| matches(v));
    let first = found.next().ok_or("Required replay evidence is missing")?;
    if found.next().is_some() {
        return Err("Required replay evidence is not unique".into());
    }
    Ok(first)
}

pub(super) fn rows(value: &Value) -> Result<&[Value], String> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| "Invalid replay evidence list".into())
}

pub(super) fn record_path(
    root: &Path,
    record: &Value,
    canceled: &dyn Fn() -> bool,
) -> Result<PathBuf, String> {
    verified_record(root, record, canceled).map(|(path, _)| path)
}

/// Keep the verified handle for readers that parse the file after hashing it.
pub(super) fn verified_record(
    root: &Path,
    record: &Value,
    canceled: &dyn Fn() -> bool,
) -> Result<(PathBuf, File), String> {
    let relative = string(&record["relative_path"])?;
    if !crate::saved_result_path::relative_path(relative) {
        return Err("Invalid committed artifact path".into());
    }
    let path = fenced(root, Path::new(relative))?;
    let mut file = File::open(&path).map_err(err)?;
    let (size, hash) = measure_file(&mut file, canceled)?;
    if record["size_bytes"] != size || record["content_hash"] != hash {
        return Err(format!("artifact_hash: {relative}"));
    }
    file.rewind().map_err(err)?;
    Ok((path, file))
}

fn lock_package(root: &Path, run: &str, canceled: &dyn Fn() -> bool) -> Result<File, String> {
    let identity = if cfg!(windows) {
        run.to_ascii_lowercase()
    } else {
        run.into()
    };
    let stripe = 48 + Sha256::digest(format!("{identity}\0"))[0] % 16;
    let directory = fenced(root, Path::new(".runtime-coordination"))?;
    fs::create_dir_all(directory).map_err(err)?;
    let path = fenced(
        root,
        Path::new(&format!(".runtime-coordination/v1-{stripe:02}.lock")),
    )?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(err)?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        check_cancel(canceled)?;
        match file.try_lock() {
            Ok(()) => break,
            Err(std::fs::TryLockError::WouldBlock) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => return Err(err(error)),
        }
    }
    match file.metadata().map_err(err)?.len() {
        0 => file
            .rewind()
            .and_then(|()| file.write_all(b"0"))
            .and_then(|()| file.sync_all())
            .map_err(err)?,
        1 => (),
        _ => return Err("Invalid package coordination stripe".into()),
    }
    Ok(file)
}

pub(super) fn relative(root: &Path, path: &Path) -> Result<String, String> {
    Ok(path
        .strip_prefix(root)
        .map_err(err)?
        .to_string_lossy()
        .replace('\\', "/"))
}

pub(super) fn load_package(path: &Path, run: &str) -> Result<Value, String> {
    let package = read_json(path)?;
    if package["schema_version"] != "result_package_manifest.v1"
        || package["contract_id"] != "lo2cin4bt.result_package.v1"
        || package["status"] != "committed"
        || package["run_id"] != run
    {
        return Err("Invalid committed replay package".into());
    }
    Ok(package)
}

fn source_record<'a>(package: &'a Value, attempt: &Value) -> Result<&'a Value, String> {
    let candidate = one(rows(&package["candidates"])?, |r| {
        r["candidate_id"] == attempt["source_candidate_id"]
    })?;
    let source = one(rows(&package["artifacts"])?, |r| {
        r["artifact_type"] == RESULT && r["candidate_id"] == attempt["source_candidate_id"]
    })?;
    if source["relative_path"] != attempt["source_artifact_relative"]
        || source["content_hash"] != attempt["source_artifact_hash"]
        || !rows(&candidate["artifact_refs"])?.contains(&source["relative_path"])
    {
        return Err("Committed Summary changed before replay publication".into());
    }
    Ok(source)
}

pub(crate) fn run(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    check_cancel(canceled)?;
    let root = Path::new(string(&payload["app_root"])?)
        .canonicalize()
        .map_err(err)?;
    let stage_relative = Path::new(string(&payload["stage_relative"])?);
    let stage = fenced(&root, stage_relative)?;
    let attempt = read_json(&fenced(&root, &stage_relative.join("request.json"))?)?;
    let run = string(&attempt["source_run_id"])?;
    let candidate = string(&attempt["source_candidate_id"])?;
    let id = string(&attempt["attempt_id"])?;
    let stable = format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&json!({
                "source_candidate_id":candidate,"source_run_id":run,
            }))
            .map_err(err)?
        )
    );
    if attempt["status"] != "active"
        || attempt["batch_id"] != payload["batch_id"]
        || attempt["stable_key"] != stable
        || id.len() != 32
        || !id.bytes().all(|b| b.is_ascii_hexdigit())
        || stage_relative != Path::new(&format!("selected_replay_stages/{}/{id}", &stable[..16]))
        || !run
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        || matches!(run, "." | "..")
    {
        return Err("Invalid selected replay attempt ownership".into());
    }
    let active = fenced(
        &root,
        Path::new(&format!("selected_replay_attempts/{stable}.json")),
    )?;
    if read_json(&active)? != attempt {
        return Err("Selected replay attempt is no longer active".into());
    }
    let package_path = fenced(&root, Path::new(&format!("result_packages/{run}.json")))?;
    let package = load_package(&package_path, run)?;
    let source = record_path(&root, source_record(&package, &attempt)?, canceled)?;
    let original = read_json(&source)?;
    if original["result_materialization"] != "summary_only" || original["candidate_id"] != candidate
    {
        return Err("Invalid selected replay Summary".into());
    }
    let entry = read_json(&fenced(
        &root,
        Path::new(&format!("run_registry/{run}.json")),
    )?)?;
    if entry["immutable_provenance"] != attempt["immutable_provenance"]
        || entry["immutable_inputs"] != attempt["immutable_inputs"]
        || entry["status"] != "completed"
        || entry["run_id"] != run
    {
        return Err("provenance_mismatch: committed replay inputs changed".into());
    }
    let inputs = rows(&entry["immutable_inputs"])?;
    let manifests: Vec<_> = inputs
        .iter()
        .filter(|r| {
            r["relative_path"].as_str().is_some_and(|p| {
                Path::new(p)
                    .file_name()
                    .is_some_and(|n| n == "manifest.json")
            })
        })
        .collect();
    if entry["replay_request_collection"].is_null() || manifests.is_empty() {
        return Err("immutable_input_unavailable: rerun the source strategy with sealed inputs".into());
    }
    if manifests.len() != 1 {
        return Err("immutable_input_unavailable: original sealed manifest is not unique".into());
    }
    let binary = std::env::current_exe().map_err(err)?;
    let (_, binary_hash) = measure(&binary, canceled)?;
    if entry["immutable_provenance"]["native_sha256"] != &binary_hash["sha256:".len()..] {
        return Err(
            "compatible_engine_unavailable: original native binary identity is unavailable".into(),
        );
    }
    let emit = |step: &str, message: &str| progress(json!({"step":step,"message":message}));
    emit("replay_inputs", "Verifying original sealed inputs");
    for input in inputs {
        let relative = string(&input["relative_path"])?;
        let path = fenced(&root, Path::new(relative))?;
        if !path.is_file() {
            return Err(format!("immutable_input_unavailable: {relative}"));
        }
        if input["content_hash"] != measure(&path, canceled)?.1 {
            return Err(format!("immutable_input_mismatch: {relative}"));
        }
    }
    let collection = one(rows(&package["artifacts"])?, |r| {
        r["relative_path"] == entry["replay_request_collection"]
    })?;
    let requests = read_json(&record_path(&root, collection, canceled)?)?;
    let request = one(rows(&requests)?, |r| {
        r["strategy"]["strategy_id"] == candidate
    })?;
    let manifest_path = fenced(&root, Path::new(string(&manifests[0]["relative_path"])?))?;
    let manifest = read_json(&manifest_path)?;
    if manifest["schema_version"] != "market_data_bundle.v3" {
        return Err("immutable_input_unavailable: rerun the source strategy with market_data_bundle.v3".into());
    }
    if manifest["bundle_id"] != entry["immutable_provenance"]["source_bundle_id"]
        || manifest["seal"]["content_hash"] != entry["immutable_provenance"]["source_content_hash"]
    {
        return Err("immutable_input_mismatch: sealed bundle identity".into());
    }
    let output = fenced(
        &root,
        Path::new(&format!(
            "run_snapshots/{run}/managed_artifacts/selected_replays/{id}"
        )),
    )?;
    let input: EngineRequestExecutionV3Input = serde_json::from_value(json!({
        "engine_request":request,"market_data_bundle":manifest,"market_data_bundle_root":manifest_path.parent(),
        "artifact_output_dir":output,"artifact_run_id":original["run_id"],
    })).map_err(err)?;
    crate::preflight::execution_guard(&input.engine_request, &input.market_data_bundle, None)
        .map_err(|diagnostic| format!("{}: {}", diagnostic.code, diagnostic.message))?;
    fs::create_dir_all(output.parent().unwrap()).map_err(err)?;
    fs::create_dir(&output).map_err(err)?;
    let outcome = (|| {
        emit(
            "replay_engine",
            "Materializing selected candidate through the original Rust engine",
        );
        let envelope = execute_engine_request_v3_retained_with_callbacks(
            input,
            ResultMaterializationV1::Full,
            canceled,
            &|event| {
                emit(
                    "replay_engine",
                    event["message"]
                        .as_str()
                        .unwrap_or("Running selected candidate"),
                );
            },
        )
        .map_err(err)?;
        let full = &envelope["perpetual_backtest_result"];
        let report = &envelope["result_validation"];
        for field in [
            "run_id",
            "candidate_id",
            "request_id",
            "request_hash",
            "source_bundle_id",
            "source_content_hash",
            "execution_spec",
            "receipt",
            "summary",
        ] {
            if full[field].is_null() || full[field] != original[field] {
                return Err(format!("financial_identity_mismatch: {field}"));
            }
        }
        let saved_report = one(rows(&package["artifacts"])?, |r| {
            r["candidate_id"] == candidate
                && r["artifact_type"] == "perpetual_execution_envelope.v1"
        })?;
        let saved = read_json(&record_path(&root, saved_report, canceled)?)?;
        if full["result_materialization"].as_str().unwrap_or("full") != "full"
            || report["status"] != "valid"
            || report["table_row_counts"] != saved["result_validation"]["table_row_counts"]
        {
            return Err("financial_identity_mismatch: table_row_counts".into());
        }
        emit("replay_publish", "Publishing verified selected detail");
        let _lock = lock_package(&root, run, canceled)?;
        if read_json(&active)? != attempt || read_json(&stage.join("request.json"))? != attempt {
            return Err("Selected replay attempt lost ownership before publication".into());
        }
        let mut package = load_package(&package_path, run)?;
        source_record(&package, &attempt)?;
        publish(
            &root,
            &package_path,
            &mut package,
            &output,
            full,
            &attempt,
            canceled,
        )?;
        Ok(json!({"run_id":run,"candidate_id":candidate,"attempt_id":id,"status":"completed"}))
    })();
    if outcome.is_err() {
        let _ = fs::remove_dir_all(&output);
    }
    outcome
}

fn parquet_count(path: &Path) -> Result<u64, String> {
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(err)?).map_err(err)?;
    u64::try_from(reader.metadata().file_metadata().num_rows()).map_err(err)
}

pub(super) fn artifact(
    root: &Path,
    path: &Path,
    kind: &str,
    candidate: Option<&str>,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let (size, hash) = measure(path, canceled)?;
    let mut schema = kind.to_owned();
    let count = match path.extension().and_then(|s| s.to_str()) {
        Some("parquet") => parquet_count(path)?,
        Some("json") => {
            let json = read_json(path)?;
            if let Some(value) = json["schema_version"].as_str() {
                schema = value.into();
            }
            json.as_array()
                .or_else(|| json["rows"].as_array())
                .map_or(1, |rows| rows.len() as u64)
        }
        _ => 1,
    };
    let mut record = json!({"relative_path":relative(root,path)?,"artifact_type":kind,"schema_version":schema,
        "row_count":count,"size_bytes":size,"content_hash":hash});
    if let Some(candidate) = candidate {
        record["candidate_id"] = json!(candidate);
    }
    Ok(record)
}

fn replace_index(
    path: &Path,
    destination: &Path,
    candidate: &str,
    tables: &serde_json::Map<String, Value>,
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(err)?).map_err(err)?;
    let schema = reader.schema().clone();
    let candidate_column = schema.index_of("candidate_id").map_err(err)?;
    let kind_column = schema.index_of("record_kind").map_err(err)?;
    let mut writer = ArrowWriter::try_new(
        File::create_new(destination).map_err(err)?,
        schema.clone(),
        None,
    )
    .map_err(err)?;
    let mut base = None;
    for batch in reader.build().map_err(err)? {
        check_cancel(canceled)?;
        let batch = batch.map_err(err)?;
        let mut keep = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let selected = index_text(batch.column(candidate_column), row)? == Some(candidate);
            if selected {
                if base.is_some()
                    || index_text(batch.column(kind_column), row)? != Some("verified_summary")
                {
                    return Err("Selected current index is not a unique Summary".into());
                }
                base = Some(batch.slice(row, 1));
            }
            keep.push(!selected);
        }
        let keep = BooleanArray::from(keep);
        writer
            .write(&arrow_select::filter::filter_record_batch(&batch, &keep).map_err(err)?)
            .map_err(err)?;
    }
    let base = base.ok_or("Selected candidate missing from current index")?;
    for (role, reference) in tables {
        let mut columns = base.columns().to_vec();
        for (index, field) in schema.fields().iter().enumerate() {
            columns[index] = match field.name().as_str() {
                "table_name" => index_string(field.data_type(), role)?,
                "path" => index_string(field.data_type(), string(&reference["path"])?)?,
                "row_count" => Arc::new(Int64Array::from(vec![reference["row_count"]
                    .as_i64()
                    .ok_or("Invalid detail table count")?])),
                "record_kind" => index_string(field.data_type(), "table")?,
                "detail_available" => Arc::new(BooleanArray::from(vec![true])),
                "summary_sha256"
                | "request_hash"
                | "source_content_hash"
                | "execution_spec_json" => new_null_array(field.data_type(), 1),
                _ => continue,
            };
        }
        writer
            .write(&RecordBatch::try_new(schema.clone(), columns).map_err(err)?)
            .map_err(err)?;
    }
    writer.close().map_err(err)?;
    OpenOptions::new()
        .write(true)
        .open(destination)
        .and_then(|file| file.sync_all())
        .map_err(err)
}

fn index_text(array: &ArrayRef, row: usize) -> Result<Option<&str>, String> {
    if array.is_null(row) {
        return Ok(None);
    }
    if let Some(text) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(Some(text.value(row)));
    }
    if let Some(text) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(Some(text.value(row)));
    }
    Err("Invalid candidate detail index string column".into())
}

fn index_string(ty: &DataType, value: &str) -> Result<ArrayRef, String> {
    match ty {
        DataType::Utf8 => Ok(Arc::new(StringArray::from(vec![value]))),
        DataType::LargeUtf8 => Ok(Arc::new(LargeStringArray::from(vec![value]))),
        _ => Err("Invalid candidate detail index string type".into()),
    }
}

pub(super) fn write_json(path: &Path, value: &Value) -> Result<(), String> {
    let mut file = File::create_new(path).map_err(err)?;
    serde_json::to_writer(&mut file, value).map_err(err)?;
    file.sync_all().map_err(err)
}

fn publish(
    root: &Path,
    package_path: &Path,
    package: &mut Value,
    output: &Path,
    full: &Value,
    attempt: &Value,
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    let candidate = string(&attempt["source_candidate_id"])?;
    let artifacts = rows(&package["artifacts"])?;
    let source = source_record(package, attempt)?;
    record_path(root, source, canceled)?;
    let summary = one(artifacts, |r| r["artifact_type"] == MATRIX)?;
    let summary_path = record_path(root, summary, canceled)?;
    let mut metadata = read_json(&summary_path)?;
    let index_relative = crate::saved_result_path::snapshot_relative(
        string(&metadata["shared_artifact_metadata"]["index_path"])?,
        string(&package["run_id"])?,
    ).ok_or("Invalid saved candidate index locator")?;
    let index = one(artifacts, |r| r["relative_path"] == index_relative)?;
    let index_path = record_path(root, index, canceled)?;
    if metadata["shared_artifact_metadata"]["index_content_hash"] != index["content_hash"] {
        return Err("Invalid current candidate index identity".into());
    }
    let mut tables = full["artifacts"]
        .as_object()
        .filter(|v| !v.is_empty())
        .ok_or("Missing Full detail tables")?.clone();
    let owner = output.join(format!("perpetual_{}", string(&full["run_id"])?));
    let mut replacement = Vec::new();
    for (role, reference) in &mut tables {
        let path = owner.join(format!("{role}.parquet"));
        if !crate::native_paths::matches(&reference["path"],&path)
        {
            return Err("Full detail table owner differs".into());
        }
        let kind = format!(
            "perpetual_{}.v1",
            role.strip_prefix("perpetual_").unwrap_or(role)
        );
        let record = artifact(root, &path, &kind, Some(candidate), canceled)?;
        if record["content_hash"] != reference["sha256"]
            || record["row_count"] != reference["row_count"]
        {
            return Err("Full detail table hash or count differs".into());
        }
        reference["path"] = record["relative_path"].clone();
        replacement.push(record);
    }
    let journal = owner.join("period.sqlite");
    let record = artifact(
        root,
        &journal,
        "perpetual_account_journal.v1",
        Some(candidate),
        canceled,
    )?;
    if record["content_hash"] != full["journal_sha256"]
        || !crate::native_paths::matches(&full["journal_path"],&journal)
        || !crate::native_paths::matches(&full["locator_path"],&owner.join("candidate_detail_locator.json"))
    {
        return Err("Full detail journal or locator identity differs".into());
    }
    replacement.push(record);
    let result_path = owner.join(format!("{RESULT}.json"));
    if read_json(&result_path)? != *full {
        return Err("Saved Full detail differs from engine response".into());
    }
    replacement.push(artifact(
        root,
        &result_path,
        RESULT,
        Some(candidate),
        canceled,
    )?);

    let new_index = output.join("current_candidate_detail_index.parquet");
    replace_index(&index_path, &new_index, candidate, &tables, canceled)?;
    let index_record = artifact(
        root,
        &new_index,
        string(&index["artifact_type"])?,
        None,
        canceled,
    )?;
    metadata["shared_artifact_metadata"]["index_path"] = index_record["relative_path"].clone();
    metadata["shared_artifact_metadata"]["index_content_hash"] =
        index_record["content_hash"].clone();
    for row in metadata["rows"]
        .as_array_mut()
        .ok_or("Invalid matrix metadata rows")?
    {
        if row["strategy_id"] == candidate || row["backtest_id"] == candidate {
            row["result_materialization"] = json!("full");
            row["detail_available"] = json!(true);
        }
    }
    let new_summary = output.join("portfolio_matrix_summary.json");
    write_json(&new_summary, &metadata)?;
    let mut summary_history = summary.clone();
    summary_history["artifact_type"] = json!("portfolio_matrix_summary_history_json");
    if summary["schema_version"] == MATRIX {
        summary_history["schema_version"] = summary_history["artifact_type"].clone();
    }
    let mut source_history = source.clone();
    source_history["artifact_type"] = json!("perpetual_summary_backtest_result.v1");
    let mut index_history = index.clone();
    index_history["artifact_type"] = json!("candidate_detail_index_history_parquet");
    index_history["schema_version"] = index_history["artifact_type"].clone();
    let final_records: Vec<_> = artifacts
        .iter()
        .filter(|row| {
            row["artifact_type"] != MATRIX
                && row["artifact_type"] != index["artifact_type"]
                && row["relative_path"] != source["relative_path"]
        })
        .cloned()
        .chain(replacement)
        .chain([
            summary_history,
            source_history,
            index_history,
            index_record,
            artifact(root, &new_summary, MATRIX, None, canceled)?,
        ])
        .collect();
    let mut paths = BTreeSet::new();
    let mut types = BTreeSet::new();
    for row in &final_records {
        if !paths.insert(string(&row["relative_path"])?)
            || (row["candidate_id"].is_string()
                && !types.insert((
                    string(&row["candidate_id"])?,
                    string(&row["artifact_type"])?,
                )))
        {
            return Err("Duplicate candidate publication artifact".into());
        }
    }
    for row in package["candidates"]
        .as_array_mut()
        .ok_or("Invalid committed candidates")?
    {
        row["artifact_refs"] = Value::Array(
            final_records
                .iter()
                .filter(|r| r["candidate_id"] == row["candidate_id"])
                .map(|r| r["relative_path"].clone())
                .collect(),
        );
    }
    package["artifacts"] = json!(final_records);
    let mut staged =
        tempfile::NamedTempFile::new_in(package_path.parent().unwrap()).map_err(err)?;
    serde_json::to_writer(&mut staged, package).map_err(err)?;
    staged.as_file().sync_all().map_err(err)?;
    check_cancel(canceled)?;
    staged.persist(package_path).map_err(err)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_index_keeps_its_arrow_string_type() {
        for data_type in [DataType::Utf8, DataType::LargeUtf8] {
            let column = index_string(&data_type, "verified_summary").unwrap();
            assert_eq!(column.data_type(), &data_type);
            assert_eq!(index_text(&column, 0).unwrap(), Some("verified_summary"));
            assert_eq!(index_text(&new_null_array(&data_type, 1), 0).unwrap(), None);
        }
    }

    #[test]
    fn replay_cancels_before_reading_an_attempt() {
        assert_eq!(
            run(Value::Null, &|| true, &|_| panic!("unexpected progress")).unwrap_err(),
            "Selected replay canceled"
        );
    }

    #[test]
    fn verify_committed_artifact_rejects_modified_missing_and_redirected_inputs() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("manifest.json");
        fs::write(&path, b"sealed").unwrap();
        let (size, hash) = measure(&path, &|| false).unwrap();
        let record = json!({"relative_path":"manifest.json","size_bytes":size,"content_hash":hash});
        assert_eq!(record_path(root.path(), &record, &|| false).unwrap(), path);
        fs::write(&path, b"forged").unwrap();
        assert_eq!(
            record_path(root.path(), &record, &|| false).unwrap_err(),
            "artifact_hash: manifest.json"
        );
        fs::remove_file(&path).unwrap();
        assert!(record_path(root.path(), &record, &|| false).is_err());
        assert!(fenced(root.path(), Path::new("../manifest.json")).is_err());
    }
}
