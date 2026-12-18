use super::{PitDataset, PitError, PitReadOptions, PitRow, SeriesKey};
use crate::{exchange_calendar::parse_strict_iso_date, market_data_kernel::vintage::timestamp_ns};
use arrow_array::{cast::AsArray, types::*, Array, ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, TimeUnit};
use chrono::{Duration, NaiveDate};
use parquet::{
    arrow::arrow_reader::ParquetRecordBatchReaderBuilder, basic::Compression,
    file::reader::ChunkReader,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    path::Path,
};

/// Read one immutable snapshot per file. A directory consists of its immediate
/// .parquet files in UTF-8 filename order. Hash length-prefixed names and file
/// digests so relocation is safe and renames, additions and removals are visible.
pub fn read_pit_parquet(path: &Path) -> Result<PitDataset, PitError> {
    read_snapshot(path, PitReadOptions::default(), false)
}

/// Read a CSV file or a ZSTD Parquet snapshot with an explicit timing policy.
pub fn read_pit(path: &Path, options: PitReadOptions) -> Result<PitDataset, PitError> {
    read_snapshot(
        path,
        options,
        path.extension()
            .is_some_and(|s| s.eq_ignore_ascii_case("csv")),
    )
}

fn read_snapshot(path: &Path, options: PitReadOptions, csv: bool) -> Result<PitDataset, PitError> {
    let mut dataset = PitDataset::new(options);
    dataset.source_sha256 = if path.is_dir() {
        let mut files = Vec::new();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let file = entry.path();
            if file
                .extension()
                .is_some_and(|s| s.eq_ignore_ascii_case("parquet"))
            {
                if !entry.file_type()?.is_file() {
                    return Err(PitError::Invalid("expected a regular Parquet file"));
                }
                let name = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| PitError::Invalid("non-UTF8 filename"))?;
                files.push((name, file));
            }
        }
        files.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut digest = Sha256::new();
        for (name, file) in files {
            digest.update((name.len() as u64).to_be_bytes());
            digest.update(name.as_bytes());
            digest.update(
                read_file(&file, &mut dataset)
                    .map_err(|e| PitError::Data(format!("{name}: {e}")))?,
            );
        }
        format!("{:x}", digest.finalize())
    } else if csv {
        let bytes = fs::read(path)?;
        decode_csv(&bytes, series_name(path)?, &mut dataset)?;
        format!("{:x}", Sha256::digest(&bytes))
    } else {
        format!("{:x}", read_file(path, &mut dataset)?)
    };
    if dataset.series.is_empty() {
        return Err(PitError::Invalid("empty PIT dataset"));
    }
    Ok(dataset)
}

fn series_name(path: &Path) -> Result<&str, PitError> {
    path.file_stem()
        .and_then(|v| v.to_str())
        .ok_or(PitError::Invalid("missing series name"))
}

// Batch CSV cells into nullable UTF-8 columns for the same schema decoder.
fn decode_csv(bytes: &[u8], stem: &str, dataset: &mut PitDataset) -> Result<(), PitError> {
    let mut reader = csv::Reader::from_reader(bytes);
    let error = |e: csv::Error| PitError::Data(e.to_string());
    let names = reader.headers().map_err(error)?.clone();
    if names.iter().collect::<BTreeSet<_>>().len() != names.len() {
        return Err(PitError::Invalid("ambiguous CSV column"));
    }
    let mut records = reader.records();
    loop {
        let rows = records
            .by_ref()
            .take(8192)
            .collect::<Result<Vec<_>, _>>()
            .map_err(error)?;
        if rows.is_empty() {
            return Ok(());
        }
        let columns = names.iter().enumerate().map(|(j, name)| {
            let col =
                StringArray::from_iter(rows.iter().map(|row| row.get(j).filter(|v| !v.is_empty())));
            (name, std::sync::Arc::new(col) as ArrayRef)
        });
        decode(&RecordBatch::try_from_iter(columns)?, stem, dataset)?;
    }
}

fn read_file(
    path: &Path,
    dataset: &mut PitDataset,
) -> Result<sha2::digest::Output<Sha256>, PitError> {
    let stem = series_name(path)?;
    let file = File::open(path)?;
    let size =
        usize::try_from(file.metadata()?.len()).map_err(|_| PitError::Invalid("oversize file"))?;
    let bytes = file.get_bytes(0, size)?;
    let digest = Sha256::digest(&bytes);
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    if builder.metadata().file_metadata().num_rows() == 0 {
        return Err(PitError::Invalid("empty Parquet file"));
    }
    for group in builder.metadata().row_groups() {
        if group
            .columns()
            .iter()
            .any(|c| !matches!(c.compression(), Compression::ZSTD(_)))
        {
            return Err(PitError::Invalid("pit_data.v1 requires ZSTD compression"));
        }
    }
    let mut names = BTreeSet::new();
    if builder
        .schema()
        .fields()
        .iter()
        .any(|f| !names.insert(f.name()))
    {
        return Err(PitError::Invalid("ambiguous Parquet column"));
    }
    for batch in builder.build()? {
        decode(&batch?, stem, dataset)?;
    }
    Ok(digest)
}

fn decode(batch: &RecordBatch, stem: &str, dataset: &mut PitDataset) -> Result<(), PitError> {
    let required = |name: &str| {
        batch
            .column_by_name(name)
            .ok_or_else(|| PitError::Data(format!("missing PIT column {name}")))
    };
    let periods = batch.column_by_name("obs_date").is_none();
    let series = if periods {
        Some(required("series")?)
    } else {
        batch.column_by_name("series_id")
    };
    let entity = batch.column_by_name("entity_id");
    let obs = required(if periods { "period" } else { "obs_date" })?;
    let released = required("released_at")?;
    let seen = required("first_seen_at")?;
    let available = required("available_at")?;
    let visible = batch.column_by_name("visible_ts");
    let mode = batch.column_by_name("ingest_mode");
    let finality = required(if periods { "tentative" } else { "is_final" })?;
    let revision = required(if periods { "revision" } else { "revision_seq" })?;
    let numeric = batch.column_by_name("value_numeric").filter(|_| periods);
    let value = batch.column_by_name("value");
    if numeric.is_none() && value.is_none() {
        return Err(PitError::Invalid("missing PIT value column"));
    }
    for i in 0..batch.num_rows() {
        let flag = match finality.data_type() {
            DataType::Boolean if finality.is_valid(i) => finality.as_boolean().value(i),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => match text(finality, i)? {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => return Err(PitError::Invalid("invalid finality flag")),
            },
            _ => match unsigned(finality, i)? {
                0 => false,
                1 => true,
                _ => return Err(PitError::Invalid("invalid finality flag")),
            },
        };
        // A tentative row need not have any release evidence.
        let is_final = if periods { !flag } else { flag };
        if !is_final {
            continue;
        }
        let id = series.map(|col| text(col, i)).transpose()?.unwrap_or(stem);
        if id.is_empty() || id.trim() != id {
            return Err(PitError::Invalid("invalid series id"));
        }
        let key = SeriesKey {
            series_id: id.to_owned(),
            entity_id: entity
                .map(|col| text(col, i).map(str::to_owned))
                .transpose()?,
        };
        let obs_date = match obs.data_type() {
            DataType::Date32 if obs.is_valid(i) => NaiveDate::from_ymd_opt(1970, 1, 1)
                .unwrap()
                .checked_add_signed(Duration::days(i64::from(
                    obs.as_primitive::<Date32Type>().value(i),
                )))
                .ok_or(PitError::Invalid("invalid Date32"))?,
            _ => parse_strict_iso_date(text(obs, i)?).map_err(PitError::Data)?,
        };
        let backfill = mode
            .filter(|col| col.is_valid(i))
            .map(|col| text(col, i))
            .transpose()?
            == Some("backfill");
        let value = numeric
            .filter(|col| col.is_valid(i))
            .or(value)
            .map(|col| number(col, i))
            .transpose()?
            .flatten();
        dataset.push(
            key,
            PitRow {
                obs_date,
                released_at: timestamp(released, i)?,
                first_seen_at: timestamp(seen, i)?,
                available_at: timestamp(available, i)?,
                visible_ts: visible.map(|col| timestamp(col, i)).transpose()?.flatten(),
                is_final,
                revision_seq: unsigned(revision, i)?,
                value,
            },
            backfill,
        )?;
    }
    Ok(())
}

fn text(col: &ArrayRef, i: usize) -> Result<&str, PitError> {
    if col.is_null(i) {
        return Err(PitError::Invalid("null text field"));
    }
    let s = match col.data_type() {
        DataType::Utf8 => col.as_string::<i32>().value(i),
        DataType::LargeUtf8 => col.as_string::<i64>().value(i),
        DataType::Utf8View => col.as_string_view().value(i),
        _ => return Err(PitError::Invalid("expected UTF-8")),
    };
    if s.is_empty() || s.trim() != s {
        return Err(PitError::Invalid("empty or padded text field"));
    }
    Ok(s)
}

fn timestamp(col: &ArrayRef, i: usize) -> Result<Option<i64>, PitError> {
    if col.is_null(i) {
        return Ok(None);
    }
    let ns = match col.data_type() {
        DataType::Timestamp(unit, Some(_)) => match unit {
            TimeUnit::Nanosecond => Some(col.as_primitive::<TimestampNanosecondType>().value(i)),
            TimeUnit::Microsecond => col
                .as_primitive::<TimestampMicrosecondType>()
                .value(i)
                .checked_mul(1_000),
            TimeUnit::Millisecond => col
                .as_primitive::<TimestampMillisecondType>()
                .value(i)
                .checked_mul(1_000_000),
            TimeUnit::Second => col
                .as_primitive::<TimestampSecondType>()
                .value(i)
                .checked_mul(1_000_000_000),
        }
        .ok_or(PitError::Invalid("timestamp overflow"))?,
        DataType::Timestamp(_, None) => return Err(PitError::Invalid("timezone required")),
        _ => timestamp_ns(text(col, i)?).map_err(PitError::Data)?,
    };
    Ok(Some(ns))
}

fn integer(col: &ArrayRef, i: usize) -> Result<i128, PitError> {
    if col.is_null(i) {
        return Err(PitError::Invalid("null integer"));
    }
    Ok(match col.data_type() {
        DataType::Int8 => col.as_primitive::<Int8Type>().value(i).into(),
        DataType::Int16 => col.as_primitive::<Int16Type>().value(i).into(),
        DataType::Int32 => col.as_primitive::<Int32Type>().value(i).into(),
        DataType::Int64 => col.as_primitive::<Int64Type>().value(i).into(),
        DataType::UInt8 => col.as_primitive::<UInt8Type>().value(i).into(),
        DataType::UInt16 => col.as_primitive::<UInt16Type>().value(i).into(),
        DataType::UInt32 => col.as_primitive::<UInt32Type>().value(i).into(),
        DataType::UInt64 => col.as_primitive::<UInt64Type>().value(i).into(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => text(col, i)?
            .parse()
            .map_err(|_| PitError::Invalid("expected integer"))?,
        _ => return Err(PitError::Invalid("expected integer")),
    })
}

fn unsigned(col: &ArrayRef, i: usize) -> Result<u64, PitError> {
    u64::try_from(integer(col, i)?).map_err(|_| PitError::Invalid("negative integer"))
}

fn number(col: &ArrayRef, i: usize) -> Result<Option<f64>, PitError> {
    if col.is_null(i) {
        return Ok(None);
    }
    let value = match col.data_type() {
        DataType::Float64 => col.as_primitive::<Float64Type>().value(i),
        DataType::Float32 => col.as_primitive::<Float32Type>().value(i).into(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => text(col, i)?
            .parse()
            .map_err(|_| PitError::Invalid("expected numeric value"))?,
        _ => {
            let v = integer(col, i)?;
            if v as f64 as i128 != v {
                return Err(PitError::Invalid("lossy integer value"));
            }
            v as f64
        }
    };
    if !value.is_finite() {
        return Err(PitError::Invalid("non-finite value"));
    }
    Ok(Some(value))
}
