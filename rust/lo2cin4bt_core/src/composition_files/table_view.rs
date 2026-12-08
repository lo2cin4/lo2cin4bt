use super::{io, FileRef};
use arrow_array::Array;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{collections::HashSet, fs::File, path::PathBuf};

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Selection {
    Page { offset: usize, limit: usize },
    Sample { limit: usize },
    Times { values: HashSet<i64>, limit: usize },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    root: PathBuf,
    table: FileRef,
    selection: Selection,
}

pub(crate) fn run(request: Request, canceled: &dyn Fn() -> bool) -> Result<Value, String> {
    let Request {
        root,
        table,
        selection,
    } = request;
    let error = |err: std::io::Error| err.to_string();
    if table.size_bytes > 2 * 1024 * 1024 * 1024 || table.row_count > 10_000_000 {
        return Err("Composition table exceeds the read budget.".into());
    }
    let root = root.canonicalize().map_err(error)?;
    let path = io::confined(&root, &table.relative_path)?;
    let mut file = File::open(path).map_err(error)?;
    if file.metadata().map_err(error)?.len() != table.size_bytes
        || io::digest(&mut file, canceled)? != table.content_hash
    {
        return Err("Composition table integrity check failed.".into());
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(file.try_clone().map_err(error)?)
        .map_err(|err| err.to_string())?;
    let metadata = builder.metadata();
    if usize::try_from(metadata.file_metadata().num_rows()).ok() != Some(table.row_count)
        || metadata
            .row_groups()
            .iter()
            .any(|group| group.total_byte_size() > 64 * 1024 * 1024)
    {
        return Err("Invalid composition table metadata.".into());
    }
    let fields = builder.schema().fields();
    if fields.iter().any(|field| {
        !matches!(
            field.data_type(),
            arrow_schema::DataType::Null
                | arrow_schema::DataType::Boolean
                | arrow_schema::DataType::Float64
                | arrow_schema::DataType::Int64
                | arrow_schema::DataType::UInt64
                | arrow_schema::DataType::Utf8
                | arrow_schema::DataType::LargeUtf8
                | arrow_schema::DataType::Utf8View
        )
    }) {
        return Err("Unsupported composition table column type.".into());
    }
    let columns: Vec<_> = fields.iter().map(|field| field.name().clone()).collect();
    let mut selected = HashSet::new();
    let mut groups = None;
    let mut offset = 0;
    let mut time_column = None;
    let limit = match &selection {
        Selection::Page {
            offset: first,
            limit,
        } if (1..=50).contains(limit) => {
            let end = first.saturating_add(*limit).min(table.row_count);
            selected.extend(*first..end);
            let mut found = Vec::new();
            let mut start = 0;
            for (index, group) in metadata.row_groups().iter().enumerate() {
                let next =
                    start + usize::try_from(group.num_rows()).map_err(|err| err.to_string())?;
                if next > *first && start < end && *first < end {
                    if found.is_empty() {
                        offset = start;
                    }
                    found.push(index);
                }
                start = next;
            }
            groups = Some(found);
            *limit
        }
        Selection::Sample { limit } if (2..=6000).contains(limit) => {
            let limit = (*limit).min(table.row_count);
            selected
                .extend((0..limit).map(|index| index * (table.row_count - 1) / (limit - 1).max(1)));
            limit
        }
        Selection::Times { values, limit }
            if values.len() <= 1500 && (1..=6000).contains(limit) =>
        {
            time_column = Some(
                columns
                    .iter()
                    .position(|column| column == "time_ms")
                    .ok_or("Missing time_ms")?,
            );
            *limit
        }
        _ => return Err("Invalid composition table selection.".into()),
    };
    let builder = match groups {
        Some(groups) => builder.with_row_groups(groups),
        None => builder,
    };
    let reader = builder
        .with_batch_size(512)
        .build()
        .map_err(|err| err.to_string())?;
    let mut rows = Vec::new();
    for batch in reader {
        if canceled() {
            return Err("Composition read canceled.".into());
        }
        let batch = batch.map_err(|err| err.to_string())?;
        for index in 0..batch.num_rows() {
            let keep = match (&selection, time_column) {
                (Selection::Times { values, .. }, Some(column)) => {
                    io::cell(batch.column(column).as_ref(), index)?
                        .as_i64()
                        .is_some_and(|time| values.contains(&time))
                }
                _ => selected.contains(&(offset + index)),
            };
            if !keep {
                continue;
            }
            if rows.len() >= limit {
                return Err("Composition chart exceeds the point budget.".into());
            }
            let mut row = Map::new();
            for (column, array) in columns.iter().zip(batch.columns()) {
                if let Some(array) = array.as_any().downcast_ref::<arrow_array::Float64Array>() {
                    if !array.is_null(index) && !array.value(index).is_finite() {
                        return Err("Non-finite composition table cell.".into());
                    }
                }
                row.insert(column.clone(), io::cell(array.as_ref(), index)?);
            }
            rows.push(Value::Object(row));
        }
        offset += batch.num_rows();
    }
    if io::digest(&mut file, canceled)? != table.content_hash {
        return Err("Composition table changed during the read.".into());
    }
    Ok(json!({"columns": columns, "rows": rows}))
}
