use std::path::Path;
use std::sync::Arc;

use arrow_array::{BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Map, Value};

use super::super::super::selected_replay::{artifact, display, relative};
use super::{charts::string, checkpoint, error, read_json};

pub(super) struct DetailIndex {
    pub metadata: Value,
    pub record: Value,
    pub tables: Map<String, Value>,
    pub indices: Map<String, Value>,
}

pub(super) fn write(
    app: &Path,
    path: &Path,
    run: &str,
    candidates: usize,
    tables: &Map<String, Value>,
    canceled: &dyn Fn() -> bool,
) -> Result<DetailIndex, String> {
    let locator = read_json(path)?;
    // Keep the live absolute paths for the in-process projector only.
    let app_display = display(app);
    let saved_path = |file: &str| {
        if crate::saved_result_path::relative_path(file) && file.starts_with("run_snapshots/") {
            Ok(file.to_owned())
        } else {
            relative(Path::new(&app_display), Path::new(file))
        }
    };
    let rows = locator["candidates"]
        .as_array()
        .ok_or("Missing detail candidates")?;
    if locator["schema_version"] != "candidate_detail_locator_manifest.v1"
        || locator["run_id"] != run
        || locator["candidate_count"] != candidates
        || rows.len() != candidates
    {
        return Err("Engine locator identity differs".into());
    }
    let mut ids = Vec::new();
    let mut indices = Vec::new();
    let mut roles = Vec::new();
    let mut paths = Vec::new();
    let mut counts = Vec::new();
    let mut kinds = Vec::new();
    let mut available = Vec::new();
    let mut summary_hashes = Vec::new();
    let mut request_hashes = Vec::new();
    let mut source_hashes = Vec::new();
    let mut execution_specs = Vec::new();
    let mut detail_tables = Map::new();
    let mut detail_indices = Map::new();
    let mut used_indices = std::collections::BTreeSet::new();
    for row in rows {
        checkpoint(canceled)?;
        let id = string(&row["candidate_id"])?;
        let index = row["candidate_index"]
            .as_i64()
            .filter(|index| *index >= 0 && (*index as usize) < candidates)
            .ok_or("Invalid candidate index")?;
        if !used_indices.insert(index) || detail_indices.insert(id.into(), json!(index)).is_some() {
            return Err("Engine locator has duplicate candidate identity".into());
        }
        let mut refs = Map::new();
        if row["result_materialization"] == "summary_only" {
            if !row["tables"].as_object().is_some_and(Map::is_empty)
                || row["detail_available"] != false
            {
                return Err("Invalid Summary locator".into());
            }
            ids.push(id);
            indices.push(index);
            roles.push("verified_summary");
            paths.push(saved_path(&display(Path::new(string(&row["summary_path"])?)))?);
            counts.push(1);
            kinds.push("verified_summary");
            available.push(false);
            summary_hashes.push(Some(string(&row["summary_sha256"])?));
            request_hashes.push(Some(string(&row["request_hash"])?));
            source_hashes.push(Some(string(&row["source_content_hash"])?));
            execution_specs.push(Some(row["execution_spec"].to_string()));
        }
        for (role, selected) in row["tables"]
            .as_object()
            .ok_or("Missing candidate table map")?
        {
            let path = display(&app.join(string(&selected["path"])?));
            let mut record = tables
                .get(role)
                .and_then(Value::as_array)
                .and_then(|parts| parts.iter().find(|part| part["path"] == path))
                .ok_or("Locator references an uncommitted table")?
                .clone();
            let count = selected["row_count"]
                .as_i64()
                .filter(|count| *count >= 0 && Some(*count) <= record["total_row_count"].as_i64())
                .ok_or("Invalid selected table row count")?;
            record["row_count"] = json!(count);
            refs.insert(role.clone(), json!([record]));
            ids.push(id);
            indices.push(index);
            roles.push(role.as_str());
            paths.push(saved_path(&path)?);
            counts.push(count);
            kinds.push("table");
            available.push(true);
            summary_hashes.push(None);
            request_hashes.push(None);
            source_hashes.push(None);
            execution_specs.push(None);
        }
        detail_tables.insert(id.into(), json!(refs));
    }
    let len = ids.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("schema_version", DataType::Utf8, false),
        Field::new("storage_run_id", DataType::Utf8, false),
        Field::new("candidate_count", DataType::Int64, false),
        Field::new("candidate_id", DataType::Utf8, false),
        Field::new("candidate_index", DataType::Int64, false),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("row_count", DataType::Int64, false),
        Field::new("record_kind", DataType::Utf8, false),
        Field::new("detail_available", DataType::Boolean, false),
        Field::new("summary_sha256", DataType::Utf8, true),
        Field::new("request_hash", DataType::Utf8, true),
        Field::new("source_content_hash", DataType::Utf8, true),
        Field::new("execution_spec_json", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["candidate_detail_index.v1"; len])),
            Arc::new(StringArray::from(vec![run; len])),
            Arc::new(Int64Array::from(vec![candidates as i64; len])),
            Arc::new(StringArray::from(ids)),
            Arc::new(Int64Array::from(indices)),
            Arc::new(StringArray::from(roles)),
            Arc::new(StringArray::from(paths)),
            Arc::new(Int64Array::from(counts)),
            Arc::new(StringArray::from(kinds)),
            Arc::new(BooleanArray::from(available)),
            Arc::new(StringArray::from(summary_hashes)),
            Arc::new(StringArray::from(request_hashes)),
            Arc::new(StringArray::from(source_hashes)),
            Arc::new(StringArray::from(execution_specs)),
        ],
    )
    .map_err(error)?;
    let index = path.with_file_name("candidate_detail_index.parquet");
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create_new(&index).map_err(error)?,
        schema,
        None,
    )
    .map_err(error)?;
    writer.write(&batch).map_err(error)?;
    writer.close().map_err(error)?;
    let record = artifact(
        app,
        &index,
        "candidate_detail_index_parquet",
        None,
        canceled,
    )?;
    let metadata = json!({"schema_version":"shared_matrix_artifact_metadata.v2",
        "storage_run_id":run,"candidate_count":candidates,"index_schema":"candidate_detail_index.v1",
        "index_path":record["relative_path"],"index_content_hash":record["content_hash"],
        "hash_algorithm":"sha256","reader":"shared_backtest_detail_reader.v1"});
    Ok(DetailIndex {
        metadata,
        record,
        tables: detail_tables,
        indices: detail_indices,
    })
}
