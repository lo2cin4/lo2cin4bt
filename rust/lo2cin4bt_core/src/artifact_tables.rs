#[cfg(test)]
use crate::arrow_table::{read_parquet as read_arrow_parquet};
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

const SHARED_BATCH_ROWS: usize = 8192;
const SHARED_BATCH_BYTES: usize = 16 * 1024 * 1024;
const SHARED_FOOTER_BYTES: u64 = 16 * 1024 * 1024;
const SHARED_COLUMNS: usize = 4096;
const SHARED_ROW_GROUPS: usize = 4096;

struct SerializedRowBudget {
    bytes: usize,
}
impl std::io::Write for SerializedRowBudget {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .ok_or_else(|| std::io::Error::other("shared row byte budget overflow"))?;
        if self.bytes > SHARED_BATCH_BYTES {
            return Err(std::io::Error::other("shared row byte budget exceeded"));
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn shared_row_bytes(row: &BTreeMap<String, Value>, columns: usize) -> Result<usize, String> {
    let mut writer = SerializedRowBudget {
        bytes: columns
            .checked_mul(9)
            .ok_or("shared schema byte budget overflow")?,
    };
    serde_json::to_writer(&mut writer, row).map_err(|e| e.to_string())?;
    Ok(writer.bytes)
}

#[derive(Clone, Copy, Debug)]
enum ColumnKind {
    Integer,
    UnsignedInteger,
    Float,
    Bool,
    String,
    SessionDate,
}

fn session_midnight(value: &Value) -> Option<i64> {
    chrono::NaiveDate::parse_from_str(value.as_str()?, "%Y-%m-%d")
        .ok()?.and_hms_opt(0, 0, 0)?.and_utc().timestamp_nanos_opt()
}

/// Explicit valuation evidence; unlike target instructions these are the
/// accounting kernel's resulting/drifted holdings at the observation itself.
pub(crate) fn append_actual_position(
    row: &mut BTreeMap<String, Value>,
    weights: &BTreeMap<String, f64>,
    assets: &std::collections::BTreeSet<String>,
) {
    row.insert(
        "Observation_basis".into(),
        Value::from("post_execution_drifted_weights.v1"),
    );
    row.insert(
        "Actual_cash_weight".into(),
        Value::from(1.0 - weights.values().sum::<f64>()),
    );
    for asset in assets {
        row.insert(
            format!("Actual_weight_{asset}"),
            Value::from(*weights.get(asset).unwrap_or(&0.0)),
        );
    }
}

pub(crate) fn shared_locator_manifest(
    run_id: &str,
    table_paths: &BTreeMap<String, Vec<String>>,
    candidates: Vec<Value>,
) -> Value {
    serde_json::json!({
        "schema_version": "candidate_detail_locator_manifest.v1",
        "contract_id": "lo2cin4bt.candidate_detail_locator_manifest.v1",
        "reader": "shared_backtest_detail_reader.v1",
        "source": "managed_rust_result_tables",
        "status": "source_tables_ready",
        "run_id": run_id,
        "result_table_kernel": "rust_arrow_parquet_bundle.v1",
        "candidate_count": candidates.len(),
        "table_paths": table_paths,
        "candidates": candidates,
    })
}

pub(crate) struct SharedResultTableWriter {
    table_key: String,
    columns: Vec<(String, ColumnKind)>,
    writer: Option<ArrowWriter<File>>,
    failed: bool,
    path: std::path::PathBuf,
    rows_written: usize,
    content_digest: Sha256,
    row_groups_written: usize,
}

impl std::fmt::Debug for SharedResultTableWriter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedResultTableWriter")
            .field("table_key", &self.table_key)
            .field("columns", &self.columns)
            .field("open", &self.writer.is_some())
            .finish()
    }
}

impl SharedResultTableWriter {
    pub(crate) fn create(
        path: &Path,
        table_key: &str,
        exemplar_rows: &[BTreeMap<String, Value>],
    ) -> Result<Self, String> {
        Self::create_from_source(
            path,
            table_key,
            &crate::result_validator::SliceResultRows(exemplar_rows),
            &|| false,
        )
    }

    pub(crate) fn create_from_source(
        path: &Path,
        table_key: &str,
        source: &dyn crate::result_validator::ResultRowSource,
        canceled: &dyn Fn() -> bool,
    ) -> Result<Self, String> {
        let columns = resolved_source_schema(table_key, source, canceled)?;
        let schema = arrow_schema_for_columns(&columns);
        let file = File::create(path).map_err(|exc| exc.to_string())?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_max_row_group_row_count(Some(8_192))
            .set_max_row_group_bytes(Some(32 * 1024 * 1024))
            .build();
        let writer =
            ArrowWriter::try_new(file, schema, Some(properties)).map_err(|exc| exc.to_string())?;
        Ok(Self {
            table_key: table_key.to_string(),
            columns,
            writer: Some(writer),
            failed: false,
            path: path.to_path_buf(),
            rows_written: 0,
            content_digest: Sha256::new(),
            row_groups_written: 0,
        })
    }

    pub(crate) fn append(&mut self, rows: &[BTreeMap<String, Value>]) -> Result<(), String> {
        if self.failed {
            return Err(format!(
                "shared result table writer failed: {}",
                self.table_key
            ));
        }
        if rows.is_empty() {
            return Ok(());
        }
        // Any rejected batch permanently blocks subsequent finalization.
        self.failed = true;
        let mut start = 0;
        while start < rows.len() {
            let mut end = start;
            let mut bytes = 0;
            while end < rows.len() && end - start < SHARED_BATCH_ROWS {
                let row_bytes = shared_row_bytes(&rows[end], self.columns.len())?;
                if end > start && row_bytes > SHARED_BATCH_BYTES - bytes {
                    break;
                }
                bytes += row_bytes;
                end += 1;
            }
            let groups = self
                .row_groups_written
                .checked_add(1)
                .ok_or("shared row group count overflow")?;
            let group_metadata_bytes = self
                .columns
                .iter()
                .try_fold(0usize, |sum, (name, _)| {
                    sum.checked_add(512 + name.len() * 2)
                })
                .ok_or("shared metadata byte budget overflow")?;
            if groups > SHARED_ROW_GROUPS
                || groups
                    .checked_mul(group_metadata_bytes)
                    .is_none_or(|bytes| bytes > SHARED_FOOTER_BYTES as usize)
            {
                return Err("shared writer metadata budget exceeded".into());
            }
            let batch =
                result_rows_record_batch(&rows[start..end], &self.table_key, &self.columns)?;
            let writer = self.writer.as_mut().ok_or_else(|| {
                format!("shared result table is already closed: {}", self.table_key)
            })?;
            writer.write(&batch).map_err(|exc| exc.to_string())?;
            // A row group cannot concatenate bounded batches into an amplified decode.
            writer.flush().map_err(|exc| exc.to_string())?;
            self.row_groups_written = groups;
            digest_result_batch(&batch, &mut self.content_digest, &|| false)?;
            self.rows_written = self
                .rows_written
                .checked_add(batch.num_rows())
                .ok_or("shared result row count overflow")?;
            start = end;
        }
        self.failed = false;
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<(), String> {
        self.finish_with_control(&|| false)
    }

    pub(crate) fn rows_written(&self) -> usize {
        self.rows_written
    }

    pub(crate) fn finish_with_control(self, canceled: &dyn Fn() -> bool) -> Result<(), String> {
        self.finish_with_progress(canceled, &|_| {})
    }
    pub(crate) fn finish_with_progress(
        mut self,
        canceled: &dyn Fn() -> bool,
        progress: &dyn Fn(usize),
    ) -> Result<(), String> {
        if self.failed {
            return Err(format!(
                "shared result table writer failed: {}",
                self.table_key
            ));
        }
        if canceled() {
            return Err("canceled".into());
        }
        self.writer
            .take()
            .ok_or_else(|| format!("shared result table is already closed: {}", self.table_key))?
            .close()
            .map_err(|exc| exc.to_string())?;
        verify_shared_table_readback_with_progress(
            &self.path,
            arrow_schema_for_columns(&self.columns),
            self.rows_written,
            self.content_digest.finalize().into(),
            canceled,
            progress,
        )
    }
}

pub(crate) fn write_result_rows_parquet(
    path: &Path,
    rows: &[BTreeMap<String, Value>],
    table_key: &str,
) -> Result<(), String> {
    write_result_source_parquet(
        path,
        &crate::result_validator::SliceResultRows(rows),
        table_key,
        &|| false,
        &|_| {},
    )
}

pub(crate) fn write_result_source_parquet(
    path: &Path,
    source: &dyn crate::result_validator::ResultRowSource,
    table_key: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
) -> Result<(), String> {
    use crate::result_validator::ResultValidationError;
    let mut writer =
        SharedResultTableWriter::create_from_source(path, table_key, source, canceled)?;
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    let mut count = 0usize;
    source
        .visit(&mut |row| {
            if canceled() {
                return Err(ResultValidationError("canceled".into()));
            }
            let size =
                shared_row_bytes(row, writer.columns.len()).map_err(ResultValidationError)?;
            if !rows.is_empty()
                && (rows.len() == SHARED_BATCH_ROWS || size > SHARED_BATCH_BYTES - bytes)
            {
                writer.append(&rows).map_err(ResultValidationError)?;
                rows.clear();
                bytes = 0;
                progress(count);
                if canceled() {
                    return Err(ResultValidationError("canceled".into()));
                }
            }
            rows.push(row.clone());
            bytes += size;
            count += 1;
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    if count != source.row_count() {
        return Err("source row count changed".into());
    }
    if canceled() {
        return Err("canceled".into());
    }
    writer.append(&rows)?;
    drop(rows);
    progress(count);
    writer.finish_with_progress(canceled, progress)
}

// Hash projected physical values in row order, independently of batch boundaries.
// The existing financial validator remains the authority for accounting correctness.
fn digest_result_batch(
    batch: &RecordBatch,
    digest: &mut Sha256,
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    use arrow_array::Array;
    for row in 0..batch.num_rows() {
        if row % 1024 == 0 && canceled() {
            return Err("canceled".into());
        }
        for array in batch.columns() {
            if array.is_null(row) {
                digest.update([0]);
                continue;
            }
            digest.update([1]);
            match array.data_type() {
                DataType::Timestamp(TimeUnit::Nanosecond, None) => digest.update(
                    array.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap()
                        .value(row).to_le_bytes(),
                ),
                DataType::Int64 => digest.update(
                    array
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(row)
                        .to_le_bytes(),
                ),
                DataType::UInt64 => digest.update(
                    array
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .unwrap()
                        .value(row)
                        .to_le_bytes(),
                ),
                DataType::Float64 => digest.update(
                    array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(row)
                        .to_bits()
                        .to_le_bytes(),
                ),
                DataType::Boolean => digest.update([u8::from(
                    array
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .unwrap()
                        .value(row),
                )]),
                DataType::Utf8 => {
                    let value = array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(row)
                        .as_bytes();
                    digest.update((value.len() as u64).to_le_bytes());
                    digest.update(value);
                }
                other => {
                    return Err(format!(
                        "unsupported shared result physical type: {other:?}"
                    ))
                }
            }
        }
    }
    if canceled() {
        return Err("canceled".into());
    }
    Ok(())
}

fn bounded_parquet_metadata(
    path: &Path,
) -> Result<(File, parquet::arrow::arrow_reader::ArrowReaderMetadata), String> {
    use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
    use std::io::{Read, Seek, SeekFrom};
    let mut file = File::open(path).map_err(|e| e.to_string())?;
    let size = file.metadata().map_err(|e| e.to_string())?.len();
    if size < 12 {
        return Err("invalid shared parquet footer".into());
    }
    file.seek(SeekFrom::End(-8)).map_err(|e| e.to_string())?;
    let mut footer = [0u8; 8];
    file.read_exact(&mut footer).map_err(|e| e.to_string())?;
    let footer_bytes = u32::from_le_bytes(footer[..4].try_into().unwrap()) as u64;
    if footer_bytes > SHARED_FOOTER_BYTES {
        return Err("shared parquet footer byte budget exceeded".into());
    }
    if &footer[4..] != b"PAR1" || footer_bytes > size - 12 {
        return Err("invalid shared parquet footer".into());
    }
    file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default())
        .map_err(|e| e.to_string())?;
    if metadata.schema().fields().len() > SHARED_COLUMNS
        || metadata.metadata().row_groups().len() > SHARED_ROW_GROUPS
    {
        return Err("shared parquet metadata entry budget exceeded".into());
    }
    for group in metadata.metadata().row_groups() {
        if group.num_rows() < 0
            || group.num_rows() > SHARED_BATCH_ROWS as i64
            || group.total_byte_size() < 0
            || group.total_byte_size() > 64 * 1024 * 1024
        {
            return Err("shared parquet row group budget exceeded".into());
        }
    }
    Ok((file, metadata))
}
#[cfg(test)]
fn verify_shared_table_readback(
    path: &Path,
    schema: Arc<Schema>,
    rows: usize,
    digest: [u8; 32],
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    verify_shared_table_readback_with_progress(path, schema, rows, digest, canceled, &|_| {})
}
fn verify_shared_table_readback_with_progress(
    path: &Path,
    schema: Arc<Schema>,
    rows: usize,
    expected_digest: [u8; 32],
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
) -> Result<(), String> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    if canceled() {
        return Err("canceled".into());
    }
    let (file, metadata) = bounded_parquet_metadata(path)?;
    if metadata.schema().fields() != schema.fields() {
        return Err("shared result readback schema differs".into());
    }
    let mut count = 0usize;
    let mut digest = Sha256::new();
    for group in 0..metadata.metadata().row_groups().len() {
        if canceled() {
            return Err("canceled".into());
        }
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            file.try_clone().map_err(|e| e.to_string())?,
            metadata.clone(),
        )
        .with_row_groups(vec![group])
        .with_batch_size(SHARED_BATCH_ROWS)
        .build()
        .map_err(|e| e.to_string())?;
        for batch in reader {
            if canceled() {
                return Err("canceled".into());
            }
            let batch = batch.map_err(|e| e.to_string())?;
            if batch.get_array_memory_size() > 64 * 1024 * 1024 {
                return Err("shared readback array byte budget exceeded".into());
            }
            count = count
                .checked_add(batch.num_rows())
                .ok_or("shared result readback count overflow")?;
            if count > rows {
                return Err("extra shared result rows on readback".into());
            }
            digest_result_batch(&batch, &mut digest, canceled)?;
            progress(count);
            if canceled() {
                return Err("canceled".into());
            }
        }
    }
    if canceled() {
        return Err("canceled".into());
    }
    if count != rows {
        return Err("missing shared result rows on readback".into());
    }
    let actual: [u8; 32] = digest.finalize().into();
    if actual != expected_digest {
        return Err("shared result readback content differs".into());
    }
    progress(count);
    if canceled() {
        return Err("canceled".into());
    }
    Ok(())
}

/// Independently derived expected rows must come from the owning source and
/// financial validator. Hash checks alone cannot authorize changed table values.
#[cfg(test)]
pub(crate) fn validate_result_rows_parquet(
    path: &Path,
    rows: &[BTreeMap<String, Value>],
    table_key: &str,
) -> Result<(), String> {
    validate_result_source_parquet(
        path,
        &crate::result_validator::SliceResultRows(rows),
        table_key,
        &|| false,
        &|_| {},
    )
}

pub(crate) fn validate_result_source_parquet(
    path: &Path,
    source: &dyn crate::result_validator::ResultRowSource,
    table_key: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(usize),
) -> Result<(), String> {
    use crate::result_validator::ResultValidationError;
    use arrow_array::Array;
    use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
    let columns = resolved_source_schema(table_key, source, canceled)?;
    let (file, metadata) = bounded_parquet_metadata(path)?;
    if metadata.schema().fields() != arrow_schema_for_columns(&columns).fields() {
        return Err(format!("result table schema differs: {table_key}"));
    }
    if metadata.metadata().file_metadata().num_rows() != source.row_count() as i64 {
        return Err(format!("result row count differs: {table_key}"));
    }
    let mut group = 0;
    let mut reader: Option<ParquetRecordBatchReader> = None;
    let mut current: Option<RecordBatch> = None;
    let mut index = 0;
    let mut offset = 0;
    source
        .visit(&mut |expected| {
            if canceled() {
                return Err(ResultValidationError("canceled".into()));
            }
            while current.as_ref().is_none_or(|b| index >= b.num_rows()) {
                if let Some(batch) = reader.as_mut().and_then(|r| r.next()) {
                    let batch = batch.map_err(|e| ResultValidationError(e.to_string()))?;
                    if batch.get_array_memory_size() > 64 * 1024 * 1024 {
                        return Err(ResultValidationError(
                            "shared readback array byte budget exceeded".into(),
                        ));
                    }
                    current = Some(batch);
                    index = 0;
                    continue;
                }
                if group >= metadata.metadata().row_groups().len() {
                    return Err(ResultValidationError(format!(
                        "missing result row: {table_key}"
                    )));
                }
                reader = Some(
                    ParquetRecordBatchReaderBuilder::new_with_metadata(
                        file.try_clone()
                            .map_err(|e| ResultValidationError(e.to_string()))?,
                        metadata.clone(),
                    )
                    .with_row_groups(vec![group])
                    .with_batch_size(SHARED_BATCH_ROWS)
                    .build()
                    .map_err(|e| ResultValidationError(e.to_string()))?,
                );
                group += 1;
            }
            let batch = current.as_ref().unwrap();
            for (column, (name, kind)) in columns.iter().enumerate() {
                let array = batch.column(column);
                let value = expected.get(name).unwrap_or(&Value::Null);
                let equal = if array.is_null(index) {
                    value.is_null()
                } else {
                    match kind {
                        ColumnKind::SessionDate => session_midnight(value) == Some(
                            array.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(index)
                        ),
                        ColumnKind::String => value_as_string(value).is_some_and(|value| {
                            array
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .value(index)
                                == value
                        }),
                        ColumnKind::UnsignedInteger => {
                            value.as_u64()
                                == Some(
                                    array
                                        .as_any()
                                        .downcast_ref::<UInt64Array>()
                                        .unwrap()
                                        .value(index),
                                )
                        }
                        ColumnKind::Integer => {
                            value.as_i64()
                                == Some(
                                    array
                                        .as_any()
                                        .downcast_ref::<Int64Array>()
                                        .unwrap()
                                        .value(index),
                                )
                        }
                        ColumnKind::Bool => {
                            value.as_bool()
                                == Some(
                                    array
                                        .as_any()
                                        .downcast_ref::<BooleanArray>()
                                        .unwrap()
                                        .value(index),
                                )
                        }
                        ColumnKind::Float => value_as_f64(value).is_some_and(|value| {
                            array
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .unwrap()
                                .value(index)
                                .to_bits()
                                == value.to_bits()
                        }),
                    }
                };
                if !equal {
                    return Err(crate::result_validator::ResultValidationError(format!(
                        "result value differs: {table_key}, row {offset}, {name}"
                    )));
                }
            }
            index += 1;
            offset += 1;
            if offset % 1024 == 0 {
                progress(offset);
            }
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    if offset != source.row_count() {
        return Err(format!("missing result rows: {table_key}"));
    }
    progress(offset);
    if canceled() {
        return Err("canceled".into());
    }
    Ok(())
}

#[cfg(test)]
fn resolved_table_schema(
    table_key: &str,
    rows: &[BTreeMap<String, Value>],
) -> Result<Vec<(String, ColumnKind)>, String> {
    resolved_source_schema(
        table_key,
        &crate::result_validator::SliceResultRows(rows),
        &|| false,
    )
}

fn resolved_source_schema(
    table_key: &str,
    source: &dyn crate::result_validator::ResultRowSource,
    canceled: &dyn Fn() -> bool,
) -> Result<Vec<(String, ColumnKind)>, String> {
    let canonical = table_schema(table_key);
    if canonical.is_empty() {
        return Err(format!("unknown canonical result table: {table_key}"));
    }
    let mut extensions = BTreeMap::<String, (bool, bool)>::new();
    if canceled() {
        return Err("canceled".into());
    }
    let mut name_bytes = canonical.iter().map(|(name, _)| name.len()).sum::<usize>();
    source
        .visit(&mut |row| {
            if canceled() {
                return Err(crate::result_validator::ResultValidationError(
                    "canceled".into(),
                ));
            }
            for (column, value) in row {
                if !canonical.iter().any(|(name, _)| *name == column) {
                    if !extensions.contains_key(column) {
                        name_bytes = name_bytes.checked_add(column.len()).ok_or_else(|| {
                            crate::result_validator::ResultValidationError(
                                "shared schema name budget overflow".into(),
                            )
                        })?;
                        if canonical.len() + extensions.len() >= SHARED_COLUMNS
                            || name_bytes > 1024 * 1024
                        {
                            return Err(crate::result_validator::ResultValidationError(
                                "shared schema metadata budget exceeded".into(),
                            ));
                        }
                    }
                    let flags = extensions.entry(column.clone()).or_default();
                    // A whole candidate may remain in cash. Later candidates
                    // still append numeric weights to the same nullable column.
                    flags.0 |= value_as_f64(value).is_some()
                        || table_key == "equity_curve" && column.starts_with("Weight_");
                    flags.1 |= value_as_bool(value).is_some();
                }
            }
            Ok(())
        })
        .map_err(|error| error.to_string())?;
    if canceled() {
        return Err("canceled".into());
    }
    let mut columns = canonical
        .iter()
        .map(|(name, kind)| ((*name).to_string(), *kind))
        .collect::<Vec<_>>();
    columns.extend(extensions.into_iter().map(|(column, (numeric, boolean))| {
        (
            column,
            if numeric {
                ColumnKind::Float
            } else if boolean {
                ColumnKind::Bool
            } else {
                ColumnKind::String
            },
        )
    }));
    Ok(columns)
}

fn arrow_schema_for_columns(columns: &[(String, ColumnKind)]) -> Arc<Schema> {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|(name, kind)| {
                Field::new(
                    name,
                    match kind {
                        ColumnKind::Integer => DataType::Int64,
                        ColumnKind::UnsignedInteger => DataType::UInt64,
                        ColumnKind::Float => DataType::Float64,
                        ColumnKind::Bool => DataType::Boolean,
                        ColumnKind::String => DataType::Utf8,
                        ColumnKind::SessionDate => DataType::Timestamp(TimeUnit::Nanosecond, None),
                    },
                    true,
                )
            })
            .collect::<Vec<_>>(),
    ))
}

fn result_rows_record_batch(
    rows: &[BTreeMap<String, Value>],
    table_key: &str,
    columns: &[(String, ColumnKind)],
) -> Result<RecordBatch, String> {
    for row in rows {
        for column in row.keys() {
            if !columns.iter().any(|(name, _)| name == column) {
                return Err(format!(
                    "canonical result table {table_key} contains undeclared column: {column}"
                ));
            }
        }
    }
    let arrays = columns
        .iter()
        .map(|(name, kind)| -> ArrayRef {
            match kind {
                ColumnKind::SessionDate => Arc::new(TimestampNanosecondArray::from(
                    rows.iter().map(|row| row.get(name).and_then(session_midnight)).collect::<Vec<_>>(),
                )),
                ColumnKind::Integer => Arc::new(Int64Array::from(
                    rows.iter()
                        .map(|row| row.get(name).and_then(Value::as_i64))
                        .collect::<Vec<_>>(),
                )),
                ColumnKind::UnsignedInteger => Arc::new(UInt64Array::from(
                    rows.iter()
                        .map(|row| row.get(name).and_then(Value::as_u64))
                        .collect::<Vec<_>>(),
                )),
                ColumnKind::Float => Arc::new(Float64Array::from(
                    rows.iter()
                        .map(|row| row.get(name).and_then(value_as_f64))
                        .collect::<Vec<_>>(),
                )),
                ColumnKind::Bool => Arc::new(BooleanArray::from(
                    rows.iter()
                        .map(|row| row.get(name).and_then(value_as_bool))
                        .collect::<Vec<_>>(),
                )),
                ColumnKind::String => Arc::new(StringArray::from(
                    rows.iter()
                        .map(|row| row.get(name).and_then(value_as_string))
                        .collect::<Vec<_>>(),
                )),
            }
        })
        .collect::<Vec<_>>();
    RecordBatch::try_new(arrow_schema_for_columns(columns), arrays).map_err(|exc| exc.to_string())
}

fn table_schema(table_key: &str) -> &'static [(&'static str, ColumnKind)] {
    use ColumnKind::{Float as F, Integer as I, String as S, UnsignedInteger as U};
    match table_key {
        "perpetual_account_history" | "perpetual_valuation_series" => {
            return &[
                ("Backtest_id", S),
                ("journal_cursor", U),
                ("operation_key", S),
                ("event_kind", S),
                ("event_time_ns", S),
                ("sequence_decimal", S),
                ("canonical_payload", S),
                ("session_label", S),
                ("source_row_id", S),
                ("observation_time_ns", S),
                ("opening_equity_anchor", ColumnKind::Bool),
                ("wallet_atoms", S),
                ("position_quantity_atoms", S),
                ("position_basis_atoms", S),
                ("realized_pnl_atoms", S),
                ("fees_atoms", S),
                ("funding_net_atoms", S),
                ("mark_price_atoms", S),
                ("unrealized_pnl_atoms", S),
                ("equity_atoms", S),
                ("initial_margin_atoms", S),
                ("maintenance_margin_atoms", S),
                ("available_position_margin_atoms", S),
                ("reserved_margin_atoms", S),
                ("available_margin_atoms", S),
                ("liquidation_required", ColumnKind::Bool),
            ]
        }
        "perpetual_orders" => {
            return &[
                ("Backtest_id", S),
                ("order_id", S),
                ("side", S),
                ("requested_quantity_atoms", S),
                ("filled_quantity_atoms", S),
                ("canceled_quantity_atoms", S),
                ("remaining_quantity_atoms", S),
                ("submitted_time_ns", S),
                ("activation_time_ns", S),
                ("event_time_ns", S),
                ("sequence_decimal", S),
                ("state", S),
                ("reason", S),
            ]
        }
        "perpetual_trade_cycles" => {
            return &[
                ("Backtest_id", S),
                ("cycle_id", S),
                ("side", S),
                ("entry_time_ns", S),
                ("exit_time_ns", S),
                ("completed", ColumnKind::Bool),
                ("opened_quantity_atoms", S),
                ("closed_quantity_atoms", S),
                ("realized_pnl_atoms", S),
                ("fees_atoms", S),
                ("funding_atoms", S),
                ("net_realized_atoms", S),
                ("fee_attribution_policy", S),
                ("instrument", S),
                ("currency", S),
                ("money_scale", U),
                ("price_scale", U),
                ("quantity_scale", U),
                ("position_quantity_atoms", S),
                ("position_basis_atoms", S),
                ("unrealized_pnl_atoms", S),
                ("total_pnl_atoms", S),
                ("valuation_unavailable_reason", S),
            ]
        }
        "perpetual_fills" => {
            return &[
                ("Backtest_id", S),
                ("fill_id", S),
                ("order_id", S),
                ("side", S),
                ("quantity_atoms", S),
                ("price_atoms", S),
                ("raw_price_atoms", S),
                ("fee_atoms", S),
                ("close_cycle_id", S),
                ("open_cycle_id", S),
                ("closed_fee_atoms", S),
                ("open_fee_atoms", S),
                ("event_time_ns", S),
                ("sequence_decimal", S),
                ("prior_capacity_source_id", S),
                ("prior_capacity_available_ns", S),
            ]
        }
        "cash_execution_projection" => {
            return &[
                ("Backtest_id", S),
                ("record_order", U),
                ("record_kind", S),
                ("event_id", S),
                ("order_id", S),
                ("fill_id", S),
                ("cycle_id", S),
                ("projection_json", S),
            ]
        }
        "cash_runtime_audit" => {
            return &[
                ("record_order", U),
                ("record_id", S),
                ("record_kind", S),
                ("outcome", S),
                ("status", S),
                ("order_id", S),
                ("fill_id", S),
                ("side", S),
                ("reason_code", S),
                ("effective_time_decimal", S),
                ("sequence_decimal", S),
                ("requested_quantity_atoms", S),
                ("accepted_quantity_atoms", S),
                ("filled_quantity_atoms", S),
                ("canceled_quantity_atoms", S),
                ("remaining_quantity_atoms", S),
                ("reserved_buy_cash_atoms", S),
                ("reserved_sell_quantity_atoms", S),
                ("mark_price_atoms", S),
                ("mark_available", ColumnKind::Bool),
                ("unavailable_reason", S),
                ("source_row_id", S),
                ("source_identity", S),
            ]
        }
        "cash_financial_events" => {
            return &[
                ("stable_event_id", S),
                ("event_order", U),
                ("fill_id", S),
                ("event_kind", S),
                ("effective_time_decimal", S),
                ("sequence_decimal", S),
                ("canonical_payload", S),
            ]
        }
        "cash_fill_lineage" => {
            return &[
                ("target_timing_json", S),
                ("fill_id", S),
                ("execution_source_row_id", S),
                ("destination_row_id", S),
                ("prior_capacity_source_row_id", S),
                ("prior_capacity_source_identity", S),
            ]
        }
        "cash_valuation_series" => {
            return &[
                ("stable_mark_event_id", S),
                ("source_row_id", S),
                ("source_identity", S),
                ("event_time_ns", S),
                ("available_time_ns", S),
                ("sequence_decimal", S),
                ("mark_price_atoms", S),
                ("cash_atoms", S),
                ("position_quantity_atoms", S),
                ("position_basis_atoms", S),
                ("entry_fee_pool_atoms", S),
                ("market_value_atoms", S),
                ("unrealized_atoms", S),
                ("nav_atoms", S),
                ("currency", S),
                ("currency_source_identity", S),
                ("price_scale", S),
                ("price_basis", S),
                ("corporate_action_status", S),
            ]
        }
        "composition_benchmark_alignment" => {
            return &[
                ("time_ms", I),
                ("portfolio_nav", F),
                ("benchmark_value", F),
                ("benchmark_normalized_nav", F),
                ("benchmark_available_time_ms", I),
                ("benchmark_valid_until_ms", I),
                ("paired_interval", ColumnKind::Bool),
                ("unavailable_reason", S),
            ]
        }
        "composition_equity" | "composition_analysis_equity" => {
            return &[
                ("time_ms", I),
                ("equity", F),
                ("period_return", F),
                ("rebalance_fee", F),
                ("gross_transfer_notional", F),
                ("rebalance_scheduled", ColumnKind::Bool),
                ("long_exposure", F),
                ("short_exposure", F),
                ("cash_weight", F),
                ("receivable_weight", F),
                ("position_value_weight", F),
                ("valuation_basis", S),
            ]
        }
        "composition_period_cash_attribution" => {
            return &[
                ("time_ms", I),
                ("source_index", I),
                ("trade_id", S),
                ("scope", S),
                ("gross_pnl", F),
                ("source_trade_cost", F),
                ("source_borrow_cost", F),
                ("source_funding_pnl", F),
                ("net_pnl", F),
                ("account_income", F),
                ("withholding_tax", F),
                ("tax_policy", S),
            ]
        }
        "composition_sleeves" => {
            return &[
                ("time_ms", I),
                ("source_index", I),
                ("sleeve_value", F),
                ("weight", F),
                ("normalized_source_nav", F),
                ("sleeve_pnl", F),
            ]
        }
        "composition_assets" => {
            return &[
                ("time_ms", I),
                ("asset", S),
                ("weight", F),
                ("gross_weight", F),
            ]
        }
        "composition_transfers" => {
            return &[
                ("time_ms", I),
                ("source_index", I),
                ("before_value", F),
                ("after_value", F),
                ("cash_transfer", F),
            ]
        }
        "composition_calendar" => {
            return &[
                ("kind", S),
                ("period", S),
                ("net_return", F),
                ("interval_count", I),
            ]
        }
        "composition_correlations" => {
            return &[
                ("left", I),
                ("right", I),
                ("sample_count", I),
                ("pearson", F),
                ("pearson_reason", S),
                ("spearman", F),
                ("spearman_reason", S),
                ("joint_loss_frequency", F),
                ("joint_loss_reason", S),
                ("joint_drawdown_frequency", F),
                ("joint_drawdown_reason", S),
            ]
        }
        "composition_rolling" => {
            return &[
                ("time_ms", I),
                ("left", I),
                ("right", I),
                ("sample_count", I),
                ("pearson", F),
                ("pearson_reason", S),
            ]
        }
        "composition_trades" => {
            return &[
                ("source_index", I),
                ("trade_id", S),
                ("asset", S),
                ("entry_time_ms", I),
                ("exit_time_ms", I),
                ("net_return", F),
            ]
        }
        "composition_trade_attribution" | "composition_analysis_trade_attribution" => {
            return &[
                ("source_index", I),
                ("trade_id", S),
                ("asset", S),
                ("side", S),
                ("entry_time_ms", I),
                ("exit_time_ms", I),
                ("scope", S),
                ("gross_pnl", F),
                ("source_trade_cost", F),
                ("source_borrow_cost", F),
                ("source_funding_pnl", F),
                ("net_pnl", F),
                ("scaled_new_entry_notional", F),
            ]
        }
        _ => (),
    }
    match table_key {
        "wfa_window_rows" => &[
            ("window_id", ColumnKind::Integer),
            ("wfa_row_type", ColumnKind::String),
            ("semantic_combo", ColumnKind::String),
            ("train_start", ColumnKind::SessionDate),
            ("train_end", ColumnKind::SessionDate),
            ("test_start", ColumnKind::SessionDate),
            ("test_end", ColumnKind::SessionDate),
        ],
        "equity_curve" | "execution_equity_curve" => &[
            ("Backtest_id", ColumnKind::String),
            ("Time", ColumnKind::String),
            ("Session_label", ColumnKind::String),
            ("Equity_value", ColumnKind::Float),
            ("Portfolio_return", ColumnKind::Float),
            ("Turnover", ColumnKind::Float),
            ("Trade_cost", ColumnKind::Float),
            ("Borrow_cost", ColumnKind::Float),
            ("Cost_drag", ColumnKind::Float),
            ("Selected_count", ColumnKind::Float),
            ("Gross_exposure", ColumnKind::Float),
            ("Cash_weight", ColumnKind::Float),
        ],
        "holdings" => &[
            ("Backtest_id", ColumnKind::String),
            ("Time", ColumnKind::String),
            ("Asset", ColumnKind::String),
            ("Rank", ColumnKind::Float),
            ("Selected", ColumnKind::Bool),
            ("Eligible", ColumnKind::Bool),
            ("Score", ColumnKind::Float),
            ("Target_weight", ColumnKind::Float),
        ],
        "rebalance_audit" => &[
            ("Backtest_id", ColumnKind::String),
            ("Time", ColumnKind::String),
            ("Rebalance", ColumnKind::Bool),
            ("Selected_assets", ColumnKind::String),
            ("Selected_count", ColumnKind::Float),
            ("Ranked_candidates", ColumnKind::String),
            ("Turnover", ColumnKind::Float),
            ("Cost_rate", ColumnKind::Float),
            ("Trade_cost", ColumnKind::Float),
            ("Borrow_cost", ColumnKind::Float),
            ("Equity_value", ColumnKind::Float),
        ],
        "rebalance_trades" => &[
            ("Backtest_id", ColumnKind::String),
            ("Time", ColumnKind::String),
            ("Asset", ColumnKind::String),
            ("Before_weight", ColumnKind::Float),
            ("Target_weight", ColumnKind::Float),
            ("Trade_delta", ColumnKind::Float),
            ("Action", ColumnKind::String),
            ("Trade_turnover", ColumnKind::Float),
            ("Allocated_cost", ColumnKind::Float),
            ("Selected", ColumnKind::Bool),
            ("Eligible", ColumnKind::Bool),
            ("Rank", ColumnKind::Float),
            ("Score", ColumnKind::Float),
            ("Reason", ColumnKind::String),
            // Required fill identity must exist even if the first candidate
            // has no trades. Keep its original populated-schema position.
            ("Order_id", ColumnKind::String),
        ],
        "risk_gate_events" => &[
            ("Backtest_id", ColumnKind::String),
            ("Time", ColumnKind::String),
            ("Gate", ColumnKind::String),
            ("Threshold", ColumnKind::Float),
            ("Observed", ColumnKind::Float),
            ("Action", ColumnKind::String),
            ("Affected_assets", ColumnKind::String),
            ("Resulting_target_weights", ColumnKind::String),
        ],
        "settlements" => &[
            ("Backtest_id", ColumnKind::String),
            ("Order_id", ColumnKind::String),
            ("Asset", ColumnKind::String),
            ("Remaining_sessions", ColumnKind::Float),
            ("Cash_delta", ColumnKind::Float),
            ("Status", ColumnKind::String),
        ],
        "bar_time_audit" => &[
            ("Backtest_id", ColumnKind::String),
            ("Section", ColumnKind::String),
            ("Row_index", ColumnKind::Float),
            ("Payload", ColumnKind::String),
        ],
        "asset_trade_ledger" => &[
            ("Backtest_id", ColumnKind::String),
            ("Ledger_contract", ColumnKind::String),
            ("Trade_id", ColumnKind::String),
            ("Asset", ColumnKind::String),
            ("Side", ColumnKind::String),
            ("Status", ColumnKind::String),
            ("Entry_time", ColumnKind::String),
            ("Entry_phase", ColumnKind::String),
            ("Exit_time", ColumnKind::String),
            ("Exit_phase", ColumnKind::String),
            ("Entry_notional", ColumnKind::Float),
            ("Gross_pnl", ColumnKind::Float),
            ("Trade_cost", ColumnKind::Float),
            ("Borrow_cost", ColumnKind::Float),
            ("Net_pnl", ColumnKind::Float),
            ("Net_return", ColumnKind::Float),
            ("Fill_count", ColumnKind::Float),
        ],
        "asset_fill_ledger" => &[
            ("Backtest_id", ColumnKind::String),
            ("Ledger_contract", ColumnKind::String),
            ("Time", ColumnKind::String),
            ("Phase", ColumnKind::String),
            ("Order_id", ColumnKind::String),
            ("Asset", ColumnKind::String),
            ("Before_weight", ColumnKind::Float),
            ("Target_weight", ColumnKind::Float),
            ("Filled_delta", ColumnKind::Float),
            ("Filled_notional", ColumnKind::Float),
            ("Pre_fill_equity", ColumnKind::Float),
            ("Allocated_cost", ColumnKind::Float),
            ("Closed_trade_id", ColumnKind::String),
            ("Opened_trade_id", ColumnKind::String),
            ("Position_trade_id", ColumnKind::String),
        ],
        "asset_ledger_summary" => &[
            ("Fill_notional_basis", ColumnKind::String),
            ("Backtest_id", ColumnKind::String),
            ("Ledger_contract", ColumnKind::String),
            ("Status", ColumnKind::String),
            ("Trade_basis", ColumnKind::String),
            ("Value_unit", ColumnKind::String),
            ("Start_equity", ColumnKind::Float),
            ("End_equity", ColumnKind::Float),
            ("Closed_count", ColumnKind::Float),
            ("Open_count", ColumnKind::Float),
            ("Fill_count", ColumnKind::Float),
            ("Win_count", ColumnKind::Float),
            ("Gross_pnl", ColumnKind::Float),
            ("Trade_cost", ColumnKind::Float),
            ("Borrow_cost", ColumnKind::Float),
            ("Closed_net_pnl", ColumnKind::Float),
            ("Open_cycle_net_pnl", ColumnKind::Float),
            ("Pnl_contract", ColumnKind::String),
            ("Pnl_row_count", ColumnKind::Float),
            ("Valuation_count", ColumnKind::Float),
        ],
        "asset_pnl_ledger" => &[
            ("Backtest_id", ColumnKind::String),
            ("Ledger_contract", ColumnKind::String),
            ("Pnl_contract", ColumnKind::String),
            ("Sequence", ColumnKind::Integer),
            ("Observation_index", ColumnKind::Integer),
            ("Time", ColumnKind::String),
            ("Trade_id", ColumnKind::String),
            ("Asset", ColumnKind::String),
            ("Gross_pnl", ColumnKind::Float),
            ("Trade_cost", ColumnKind::Float),
            ("Borrow_cost", ColumnKind::Float),
            ("Entry_notional", ColumnKind::Float),
            ("Net_pnl", ColumnKind::Float),
        ],
        _ => &[],
    }
}

fn value_as_f64(value: &Value) -> Option<f64> {
    value.as_f64().filter(|item| item.is_finite())
}

fn value_as_bool(value: &Value) -> Option<bool> {
    value.as_bool()
}

fn value_as_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        other => Some(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use std::fs;

    #[test]
    fn analysis_roles_roundtrip_required_values_and_nullable_types() {
        use arrow_array::Array;
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        for role in [
            "composition_benchmark_alignment",
            "composition_analysis_equity",
            "composition_analysis_trade_attribution",
            "composition_period_cash_attribution",
        ] {
            let columns = resolved_table_schema(role, &[]).unwrap();
            let row: BTreeMap<String, Value> = columns
                .iter()
                .map(|(name, kind)| {
                    let value = if name == "exit_time_ms" {
                        Value::Null
                    } else {
                        match kind {
                            ColumnKind::SessionDate => Value::from("2024-01-01"),
                            ColumnKind::Integer => Value::from(if name == "source_index" {
                                0i64
                            } else {
                                1_767_225_600_000i64
                            }),
                            ColumnKind::UnsignedInteger => Value::from(1u64),
                            ColumnKind::Float => Value::from(2.75),
                            ColumnKind::Bool => Value::from(false),
                            ColumnKind::String => Value::from(if name == "scope" {
                                "open_at_end"
                            } else {
                                "cycle-or-asset"
                            }),
                        }
                    };
                    (name.clone(), value)
                })
                .collect();
            // Retain these focused artifacts for evidence; scratch root is set by the harness.
            for empty in [true, false] {
                let path =
                    std::env::temp_dir().join(format!("phase23a-{role}-{stamp}-{empty}.parquet"));
                let mut writer = SharedResultTableWriter::create(&path, role, &[]).unwrap();
                if !empty {
                    writer.append(std::slice::from_ref(&row)).unwrap();
                }
                writer.finish().unwrap();
                let builder =
                    ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
                assert_eq!(
                    builder.schema().as_ref(),
                    arrow_schema_for_columns(&columns).as_ref()
                );
                let batches = builder
                    .build()
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert_eq!(
                    batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                    usize::from(!empty)
                );
                if empty {
                    continue;
                }
                let batch = &batches[0];
                for (index, (name, kind)) in columns.iter().enumerate() {
                    let column = batch.column(index);
                    let expected = &row[name];
                    assert_eq!(column.is_null(0), expected.is_null(), "{role}.{name}");
                    if expected.is_null() {
                        continue;
                    }
                    match kind {
                        ColumnKind::SessionDate => assert_eq!(
                            column.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap()
                                .value(0),
                            session_midnight(&Value::from("2024-01-01")).unwrap(),
                        ),
                        ColumnKind::Integer => assert_eq!(
                            column
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .value(0),
                            expected.as_i64().unwrap()
                        ),
                        ColumnKind::UnsignedInteger => assert_eq!(
                            column
                                .as_any()
                                .downcast_ref::<UInt64Array>()
                                .unwrap()
                                .value(0),
                            expected.as_u64().unwrap()
                        ),
                        ColumnKind::Float => assert_eq!(
                            column
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .unwrap()
                                .value(0),
                            expected.as_f64().unwrap()
                        ),
                        ColumnKind::Bool => assert_eq!(
                            column
                                .as_any()
                                .downcast_ref::<BooleanArray>()
                                .unwrap()
                                .value(0),
                            expected.as_bool().unwrap()
                        ),
                        ColumnKind::String => assert_eq!(
                            column
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .value(0),
                            expected.as_str().unwrap()
                        ),
                    }
                }
            }
        }
    }

    #[test]
    fn analysis_publication_roles_preserve_typed_empty_and_populated_batches() {
        for (analysis, legacy) in [
            ("composition_analysis_equity", "composition_equity"),
            (
                "composition_analysis_trade_attribution",
                "composition_trade_attribution",
            ),
        ] {
            let new_columns = resolved_table_schema(analysis, &[]).unwrap();
            let old_columns = resolved_table_schema(legacy, &[]).unwrap();
            assert_eq!(
                arrow_schema_for_columns(&new_columns),
                arrow_schema_for_columns(&old_columns)
            );
            let empty = result_rows_record_batch(&[], analysis, &new_columns).unwrap();
            assert_eq!(empty.num_rows(), 0);
        }
        let role = "composition_period_cash_attribution";
        let columns = resolved_table_schema(role, &[]).unwrap();
        assert_eq!(columns.len(), 12);
        let row = BTreeMap::from([
            ("time_ms".into(), Value::from(1_767_225_600_000i64)),
            ("source_index".into(), Value::from(0)),
            ("trade_id".into(), Value::from("cycle-1")),
            ("scope".into(), Value::from("boundary_closed")),
            ("gross_pnl".into(), Value::from(3.0)),
            ("source_trade_cost".into(), Value::from(0.2)),
            ("source_borrow_cost".into(), Value::from(0.1)),
            ("source_funding_pnl".into(), Value::from(0.0)),
            ("net_pnl".into(), Value::from(2.7)),
            ("account_income".into(), Value::from(0.0)),
            ("withholding_tax".into(), Value::from(0.0)),
            ("tax_policy".into(), Value::from("none")),
        ]);
        let batch = result_rows_record_batch(&[row], role, &columns).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1_767_225_600_000
        );
        assert_eq!(batch.schema().field(2).data_type(), &DataType::Utf8);
        assert_eq!(batch.schema().field(8).data_type(), &DataType::Float64);
        assert_eq!(
            batch
                .column(8)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            2.7
        );
        assert_eq!(batch.schema().field(11).data_type(), &DataType::Utf8);
        assert!(batch
            .schema()
            .fields()
            .iter()
            .all(|field| field.is_nullable()));
        assert_eq!(
            result_rows_record_batch(&[], role, &columns)
                .unwrap()
                .num_rows(),
            0
        );
    }

    #[test]
    fn full_export_uses_the_same_filterable_utf8_schema_as_shared_export() {
        let path = std::env::temp_dir().join(format!(
            "lo2cin4bt-full-export-utf8-{}.parquet",
            std::process::id()
        ));
        let rows = vec![BTreeMap::from([
            (
                "Backtest_id".into(),
                Value::from("example:single_backtest:fixed"),
            ),
            ("Time".into(), Value::from("2026-01-01T00:00:00Z")),
            ("Equity_value".into(), Value::from(100.0)),
        ])];
        write_result_rows_parquet(&path, &rows, "equity_curve").unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
        assert_eq!(
            reader
                .schema()
                .field_with_name("Backtest_id")
                .unwrap()
                .data_type(),
            &DataType::Utf8
        );
        assert_eq!(
            reader.schema().field_with_name("Time").unwrap().data_type(),
            &DataType::Utf8
        );
        assert_eq!(
            reader.schema().as_ref(),
            arrow_schema_for_columns(&resolved_table_schema("equity_curve", &rows).unwrap())
                .as_ref()
        );
        drop(reader);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn empty_canonical_table_keeps_its_schema() {
        let path = std::env::temp_dir().join(format!(
            "lo2cin4bt-empty-risk-table-{}.parquet",
            std::process::id()
        ));
        write_result_rows_parquet(&path, &[], "risk_gate_events").unwrap();
        let file = File::open(&path).unwrap();
        let frame = read_arrow_parquet(file).unwrap();
        assert_eq!(frame.height(), 0);
        assert!(frame
            .get_column_names()
            .any(|name| name.as_str() == "Gate"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn shared_writer_appends_candidates_without_losing_identity() {
        let path = std::env::temp_dir().join(format!(
            "lo2cin4bt-shared-equity-table-{}.parquet",
            std::process::id()
        ));
        let _ = fs::remove_file(&path);
        let row = |candidate: &str, equity: f64| {
            BTreeMap::from([
                (
                    "Backtest_id".to_string(),
                    Value::String(candidate.to_string()),
                ),
                ("Time".to_string(), Value::String("2026-01-01".to_string())),
                ("Equity_value".to_string(), Value::from(equity)),
            ])
        };
        let first = vec![row("candidate-a", 100.0)];
        let mut writer = SharedResultTableWriter::create(&path, "equity_curve", &first).unwrap();
        writer.append(&first).unwrap();
        writer.append(&[row("candidate-b", 101.0)]).unwrap();
        writer.finish().unwrap();

        let frame = read_arrow_parquet(File::open(&path).unwrap())
            .unwrap();
        assert_eq!(frame.height(), 2);
        let ids = frame
            .column("Backtest_id")
            .unwrap()
            .str()
            .unwrap()
            .iter()
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(ids, vec!["candidate-a", "candidate-b"]);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn shared_writer_failed_append_cannot_finish_or_accept_even_empty_batches() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("partial.parquet");
        let good = vec![BTreeMap::from([("Time".into(), Value::from("2026-01-01"))])];
        let mut writer = SharedResultTableWriter::create(&path, "equity_curve", &good).unwrap();
        writer.append(&good).unwrap();
        let bad = vec![BTreeMap::from([("Undeclared".into(), Value::from(1))])];
        assert!(writer.append(&bad).is_err());
        assert!(
            writer.append(&[]).is_err(),
            "failed writer accepted an empty batch"
        );
        assert!(
            writer.finish().is_err(),
            "partial table was finalized after a rejected batch"
        );
    }

    #[test]
    fn shared_writer_readback_rejects_wrong_counts_and_cancellation() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("readback.parquet");
        let rows = vec![BTreeMap::from([("Time".into(), Value::from("\u{754c}"))])];
        write_result_rows_parquet(&path, &rows, "equity_curve").unwrap();
        let schema =
            arrow_schema_for_columns(&resolved_table_schema("equity_curve", &rows).unwrap());
        assert!(
            verify_shared_table_readback(&path, schema.clone(), 2, [0; 32], &|| false).is_err(),
            "incorrect row count accepted"
        );
        assert!(
            verify_shared_table_readback(&path, schema, 1, [0; 32], &|| true).is_err(),
            "cancel was ignored"
        );
    }

    #[test]
    fn shared_writer_readback_preserves_types_bits_and_batch_independent_order() {
        let columns = vec![
            ("signed".into(), ColumnKind::Integer),
            ("unsigned".into(), ColumnKind::UnsignedInteger),
            ("float".into(), ColumnKind::Float),
            ("bool".into(), ColumnKind::Bool),
            ("text".into(), ColumnKind::String),
        ];
        let schema = arrow_schema_for_columns(&columns);
        let rows = (0..9001)
            .map(|i| {
                BTreeMap::from([
                    ("signed".into(), Value::from(i64::MIN + i)),
                    ("unsigned".into(), Value::from(u64::MAX - i as u64)),
                    (
                        "float".into(),
                        if i % 2 == 0 {
                            Value::from(-0.0)
                        } else {
                            Value::Null
                        },
                    ),
                    ("bool".into(), Value::from(i % 2 == 0)),
                    ("text".into(), Value::from(format!("\u{754c}\n\"{i}"))),
                ])
            })
            .collect::<Vec<_>>();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("typed.parquet");
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(8192))
            .build();
        let mut writer = ArrowWriter::try_new(
            File::create(&path).unwrap(),
            schema.clone(),
            Some(properties),
        )
        .unwrap();
        let mut expected = Sha256::new();
        for chunk in rows.chunks(17) {
            let batch = result_rows_record_batch(chunk, "test", &columns).unwrap();
            digest_result_batch(&batch, &mut expected, &|| false).unwrap();
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
        let expected: [u8; 32] = expected.finalize().into();
        verify_shared_table_readback(&path, schema.clone(), rows.len(), expected, &|| false)
            .unwrap();
        assert!(verify_shared_table_readback(
            &path,
            schema.clone(),
            rows.len() - 1,
            expected,
            &|| false
        )
        .is_err());
        assert!(
            verify_shared_table_readback(&path, schema.clone(), rows.len(), [0; 32], &|| false)
                .unwrap_err()
                .contains("content differs")
        );
        let calls = std::cell::Cell::new(0);
        assert!(
            verify_shared_table_readback(&path, schema.clone(), rows.len(), expected, &|| {
                calls.set(calls.get() + 1);
                calls.get() > 5
            })
            .unwrap_err()
            .contains("canceled")
        );
        let mut reversed = rows;
        reversed.reverse();
        let mut other = Sha256::new();
        digest_result_batch(
            &result_rows_record_batch(&reversed, "test", &columns).unwrap(),
            &mut other,
            &|| false,
        )
        .unwrap();
        assert!(verify_shared_table_readback(
            &path,
            schema.clone(),
            reversed.len(),
            other.finalize().into(),
            &|| false
        )
        .is_err());
        assert!(verify_shared_table_readback(
            &path,
            Arc::new(Schema::empty()),
            reversed.len(),
            expected,
            &|| false
        )
        .is_err());
        std::fs::write(&path, b"broken").unwrap();
        assert!(
            verify_shared_table_readback(&path, schema, reversed.len(), expected, &|| false)
                .is_err()
        );
    }

    #[test]
    fn shared_writer_canceled_finish_never_finalizes_and_empty_readback_is_valid() {
        let directory = tempfile::tempdir().unwrap();
        let writer = SharedResultTableWriter::create(
            &directory.path().join("cancel.parquet"),
            "equity_curve",
            &[],
        )
        .unwrap();
        assert!(writer
            .finish_with_control(&|| true)
            .unwrap_err()
            .contains("canceled"));
        let writer = SharedResultTableWriter::create(
            &directory.path().join("empty.parquet"),
            "equity_curve",
            &[],
        )
        .unwrap();
        writer.finish().unwrap();
    }

    #[test]
    fn readback_rejects_oversized_row_group_before_decoding_rows() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("oversize.parquet");
        let columns = vec![("n".into(), ColumnKind::UnsignedInteger)];
        let schema = arrow_schema_for_columns(&columns);
        let rows = (0..8193)
            .map(|n| BTreeMap::from([("n".into(), Value::from(n as u64))]))
            .collect::<Vec<_>>();
        let batch = result_rows_record_batch(&rows, "test", &columns).unwrap();
        let mut digest = Sha256::new();
        digest_result_batch(&batch, &mut digest, &|| false).unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        assert!(verify_shared_table_readback(
            &path,
            schema,
            rows.len(),
            digest.finalize().into(),
            &|| false
        )
        .unwrap_err()
        .contains("row group budget"));
    }

    #[test]
    fn shared_writer_rejects_schema_drift_before_publication() {
        let path = std::env::temp_dir().join(format!(
            "lo2cin4bt-shared-schema-drift-{}.parquet",
            std::process::id()
        ));
        let _ = fs::remove_file(&path);
        let first = vec![BTreeMap::from([
            (
                "Backtest_id".to_string(),
                Value::String("candidate-a".to_string()),
            ),
            ("Time".to_string(), Value::String("2026-01-01".to_string())),
            ("Contribution_AAA".to_string(), Value::from(0.1)),
        ])];
        let mut writer = SharedResultTableWriter::create(&path, "equity_curve", &first).unwrap();
        writer.append(&first).unwrap();
        let drifted = vec![BTreeMap::from([
            (
                "Backtest_id".to_string(),
                Value::String("candidate-b".to_string()),
            ),
            ("Time".to_string(), Value::String("2026-01-02".to_string())),
            ("Contribution_BBB".to_string(), Value::from(0.2)),
        ])];
        let error = writer.append(&drifted).unwrap_err();
        assert!(error.contains("undeclared column: Contribution_BBB"));
        drop(writer);
        fs::remove_file(path).unwrap();
    }
}

#[cfg(test)]
mod bounded_source_tests {
    use super::*;
    use crate::result_validator::{JsonLinesResultWriter, ResultRowSource};
    #[test]
    fn source_writer_preserves_all_rows_and_cancels_inside_readback() {
        let directory = tempfile::tempdir().unwrap();
        let mut spool =
            JsonLinesResultWriter::create(directory.path().join("expected.jsonl"), 4096).unwrap();
        for n in 0..9001 {
            spool
                .append(&BTreeMap::from([
                    ("Time".into(), Value::from(n.to_string())),
                    ("Extension".into(), Value::from(n as u64)),
                ]))
                .unwrap();
        }
        let source = spool.finish().unwrap();
        let path = directory.path().join("table.parquet");
        write_result_source_parquet(&path, &source, "equity_curve", &|| false, &|_| {}).unwrap();
        validate_result_source_parquet(&path, &source, "equity_curve", &|| false, &|_| {}).unwrap();
        assert_eq!(source.row_count(), 9001);
        let canceled = std::cell::Cell::new(false);
        let seen = std::cell::Cell::new(0);
        let error = validate_result_source_parquet(
            &path,
            &source,
            "equity_curve",
            &|| canceled.get(),
            &|rows| {
                seen.set(rows);
                canceled.set(true);
            },
        )
        .unwrap_err();
        assert!(error.contains("canceled"));
        assert_eq!(seen.get(), 1024);
    }
    #[test]
    fn row_byte_and_footer_limits_fail_closed_before_decode() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("footer.parquet");
        let mut bytes = b"PAR1".to_vec();
        bytes.extend_from_slice(&((SHARED_FOOTER_BYTES + 1) as u32).to_le_bytes());
        bytes.extend_from_slice(b"PAR1");
        std::fs::write(&path, bytes).unwrap();
        assert!(bounded_parquet_metadata(&path)
            .unwrap_err()
            .contains("footer byte budget"));
        let row = BTreeMap::from([(
            "Time".into(),
            Value::from("x".repeat(SHARED_BATCH_BYTES + 1)),
        )]);
        let mut writer = SharedResultTableWriter::create(
            &directory.path().join("large.parquet"),
            "equity_curve",
            &[],
        )
        .unwrap();
        assert!(writer
            .append(&[row])
            .unwrap_err()
            .contains("row byte budget"));
        assert!(writer.finish().is_err());
    }
}

#[cfg(test)]
mod metadata_growth_tests {
    use super::*;
    #[test]
    fn repeated_small_appends_bound_metadata_and_poison_failed_writer() {
        let directory = tempfile::tempdir().unwrap();
        let mut row = BTreeMap::from([("Time".into(), Value::from("2026-01-01"))]);
        for column in 0..128 {
            row.insert(format!("extension_{column}"), Value::Bool(true));
        }
        let rows = vec![row];
        let mut writer = SharedResultTableWriter::create(
            &directory.path().join("wide.parquet"),
            "equity_curve",
            &rows,
        )
        .unwrap();
        let mut failed = false;
        for _ in 0..4097 {
            if let Err(error) = writer.append(&rows) {
                assert!(error.contains("metadata budget"));
                failed = true;
                break;
            }
        }
        assert!(failed);
        assert!(writer.rows_written() > 0);
        assert!(writer.rows_written() < 4097);
        assert!(writer.append(&[]).is_err());
        assert!(writer.finish().is_err());
    }
}
