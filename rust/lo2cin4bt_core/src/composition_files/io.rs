use super::{FileRef, Row, Rows};
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, LargeStringArray, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, UInt64Array,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Component, Path, PathBuf};

// Fail before excessive allocation; these limits never sample or truncate data.
const MAX_SELECTED_CELLS: usize = 4_000_000;
const MAX_SELECTED_TEXT: usize = 128 * 1024 * 1024;
const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
#[derive(Default)]
pub(super) struct ReadBudget {
    cells: usize,
    text: usize,
}

pub(super) fn safe_id(id: &str) -> bool {
    let stem = id.split('.').next().unwrap_or_default().to_ascii_uppercase();
    let device = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || (stem.len() == 4
            && (stem.starts_with("COM") || stem.starts_with("LPT"))
            && matches!(stem.as_bytes()[3], b'1'..=b'9'));
    !id.is_empty()
        && id.len() <= 255
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && !device
        && !id.ends_with('.')
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
}

pub(super) fn confined(root: &Path, relative: &str) -> Result<PathBuf, String> {
    let part = Path::new(relative);
    if part
        .components()
        .any(|c| !matches!(c, Component::Normal(_)))
        || relative.contains(':')
    {
        return Err("source path must be a managed relative path".into());
    }
    let mut walk = root.to_path_buf();
    for component in part.components() {
        walk.push(component);
        if redirected(&std::fs::symlink_metadata(&walk).map_err(|e| e.to_string())?) {
            return Err("source symlink is forbidden".into());
        }
    }
    let path = walk.canonicalize().map_err(|e| e.to_string())?;
    if !path.starts_with(root) || !path.is_file() {
        return Err("source path escaped managed root".into());
    }
    Ok(path)
}

pub(super) fn redirected(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        metadata.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    {
        metadata.file_type().is_symlink()
    }
}

pub(super) fn digest(file: &mut File, cancelled: &dyn Fn() -> bool) -> Result<String, String> {
    file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 65536];
    loop {
        if cancelled() {
            return Err("composition cancelled".into());
        }
        let n = file.read(&mut buffer).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(format!("sha256:{:x}", hash.finalize()))
}

pub(super) fn read_control_json(root:&Path, reference:&FileRef, cancelled:&dyn Fn()->bool)->Result<Value,String> {
    if reference.row_count!=1 || reference.selected_rows!=1 {
        return Err("cash control file row count invalid".into());
    }
    read_control_collection(root,reference,cancelled)
}

pub(super) fn read_control_collection(root:&Path, reference:&FileRef, cancelled:&dyn Fn()->bool)->Result<Value,String> {
    if reference.size_bytes>16*1024*1024 || reference.selected_rows!=reference.row_count || reference.row_count>50_000 {
        return Err("cash control file budget or row count invalid".into());
    }
    let path=confined(root,&reference.relative_path)?;
    let mut file=File::open(path).map_err(|e|e.to_string())?;
    if file.metadata().map_err(|e|e.to_string())?.len()!=reference.size_bytes || digest(&mut file,cancelled)?!=reference.content_hash {
        return Err("cash control file hash/size mismatch".into());
    }
    file.seek(SeekFrom::Start(0)).map_err(|e|e.to_string())?;
    let mut bytes=Vec::new();file.read_to_end(&mut bytes).map_err(|e|e.to_string())?;
    if digest(&mut file,cancelled)?!=reference.content_hash {return Err("cash control file changed while reading".into());}
    serde_json::from_slice(&bytes).map_err(|e|e.to_string())
}

pub(super) fn cell(array: &dyn Array, row: usize) -> Result<Value, String> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    macro_rules! value {
        ($type:ty) => {
            if let Some(a) = array.as_any().downcast_ref::<$type>() {
                return Ok(json!(a.value(row)));
            }
        };
    }
    value!(StringArray);
    value!(LargeStringArray);
    value!(StringViewArray);
    value!(Float64Array);
    value!(Int64Array);
    value!(UInt64Array);
    value!(BooleanArray);
    macro_rules! timestamp {
        ($type:ty, $divisor:expr) => {
            if let Some(a) = array.as_any().downcast_ref::<$type>() {
                let n = a.value(row);
                if n % $divisor != 0 {
                    return Err("sub-millisecond source time is not supported".into());
                }
                return Ok(json!(n / $divisor));
            }
        };
    }
    timestamp!(TimestampNanosecondArray, 1_000_000);
    timestamp!(TimestampMicrosecondArray, 1_000);
    value!(TimestampMillisecondArray);
    Err(format!(
        "unsupported source Arrow type: {:?}",
        array.data_type()
    ))
}

pub(super) fn read(
    root: &Path,
    reference: &FileRef,
    candidate: Option<&str>,
    budget: &mut ReadBudget,
    cancelled: &dyn Fn() -> bool,
) -> Result<Rows, String> {
    if reference.size_bytes > MAX_FILE_BYTES
        || reference.row_count > 10_000_000
        || reference.selected_rows > crate::composition::MAX_SOURCE_POINTS
        || reference.selected_rows > reference.row_count
    {
        return Err("composition source exceeds read budget".into());
    }
    let path = confined(root, &reference.relative_path)?;
    let mut file = File::open(path).map_err(|e| e.to_string())?;
    if file.metadata().map_err(|e| e.to_string())?.len() != reference.size_bytes
        || digest(&mut file, cancelled)? != reference.content_hash
    {
        return Err("composition source file hash/size mismatch".into());
    }
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(file.try_clone().map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    if builder.metadata().file_metadata().num_rows() as usize != reference.row_count {
        return Err("composition source file row count mismatch".into());
    }
    if builder
        .metadata()
        .row_groups()
        .iter()
        .any(|g| g.total_byte_size() > 256 * 1024 * 1024)
    {
        return Err("composition source row group exceeds memory budget".into());
    }
    let width = builder.schema().fields().len();
    budget.cells = budget
        .cells
        .checked_add(width.saturating_mul(reference.selected_rows))
        .ok_or("source cell count overflow")?;
    if budget.cells > MAX_SELECTED_CELLS {
        return Err("composition source cell budget exceeded".into());
    }
    let reader = builder
        .with_batch_size(2048)
        .build()
        .map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for batch in reader {
        if cancelled() {
            return Err("composition cancelled".into());
        }
        let batch = batch.map_err(|e| e.to_string())?;
        let id = if candidate.is_some() {
            Some(
                batch
                    .schema()
                    .index_of("Backtest_id")
                    .map_err(|e| e.to_string())?,
            )
        } else {
            None
        };
        for r in 0..batch.num_rows() {
            if let (Some(expected), Some(c)) = (candidate, id) {
                if cell(batch.column(c).as_ref(), r)?.as_str() != Some(expected) {
                    continue;
                }
            }
            if rows.len() == reference.selected_rows {
                return Err("extra source candidate rows".into());
            }
            let mut row = Row::new();
            for (c, field) in batch.schema().fields().iter().enumerate() {
                let v = cell(batch.column(c).as_ref(), r)?;
                if let Some(text) = v.as_str() {
                    budget.text += text.len();
                }
                if budget.text > MAX_SELECTED_TEXT {
                    return Err("composition source text budget exceeded".into());
                }
                row.insert(field.name().clone(), v);
            }
            rows.push(row);
        }
    }
    if rows.len() != reference.selected_rows {
        return Err("composition source candidate row count mismatch".into());
    }
    if digest(&mut file, cancelled)? != reference.content_hash {
        return Err("composition source changed while reading".into());
    }
    Ok(rows)
}

pub(super) fn text<'a>(row: &'a Row, key: &str) -> Result<&'a str, String> {
    row.get(key)
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("missing source text: {key}"))
}
pub(super) fn number(row: &Row, key: &str) -> Result<f64, String> {
    row.get(key)
        .and_then(Value::as_f64)
        .filter(|n| n.is_finite())
        .ok_or_else(|| format!("missing/nonfinite source value: {key}"))
}
pub(super) fn millis(row: &Row, key: &str) -> Result<i64, String> {
    row.get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| format!("missing source UTC milliseconds: {key}"))
}
