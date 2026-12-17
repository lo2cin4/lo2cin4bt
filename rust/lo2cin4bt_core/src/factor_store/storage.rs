use super::{FactorError, FactorManifest, FactorRow, FactorTable, Partition, VERSION};
use arrow_array::{
    cast::AsArray, types::*, Array, Float64Array, RecordBatch, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter},
    basic::Compression,
    file::{properties::WriterProperties, reader::ChunkReader},
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
    sync::Arc,
};
use tempfile::NamedTempFile;

pub(super) const MANIFEST: &str = "factor_manifest.json";

fn schema() -> Schema {
    let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    Schema::new(vec![
        Field::new("decision_ts", timestamp.clone(), false),
        Field::new("visible_ts", timestamp, true),
        Field::new("value", DataType::Float64, true),
    ])
}

// All filenames are derived here. Reject links even when the link target
// happens to be inside the store, including a redirected manifest.
fn regular_file(root: &Path, name: &str) -> Result<File, FactorError> {
    let path = root.join(name);
    if !fs::symlink_metadata(&path)?.is_file()
        || path.canonicalize()?.parent() != Some(root.canonicalize()?.as_path())
    {
        return Err(FactorError::InvalidPath);
    }
    Ok(File::open(path)?)
}

pub(super) fn lock(root: &Path) -> Result<File, FactorError> {
    fs::create_dir_all(root)?;
    let name = ".factor.lock";
    let file = match File::create_new(root.join(name)) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => regular_file(root, name)?,
        Err(e) => return Err(e.into()),
    };
    file.lock()?;
    Ok(file)
}

fn part_name(digest: &str) -> String {
    format!("part-{digest}.parquet")
}

fn sha256_form(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) fn write_partition(root: &Path, rows: &[FactorRow]) -> Result<Partition, FactorError> {
    let mut temp = NamedTempFile::new_in(root)?;
    let schema = Arc::new(schema());
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer = ArrowWriter::try_new(temp.as_file_mut(), schema.clone(), Some(props))?;
    for chunk in rows.chunks(8192) {
        let decisions =
            TimestampNanosecondArray::from_iter_values(chunk.iter().map(|r| r.decision_ts))
                .with_timezone("UTC");
        let visible = TimestampNanosecondArray::from_iter(chunk.iter().map(|r| r.visible_ts))
            .with_timezone("UTC");
        let values = Float64Array::from_iter(chunk.iter().map(|r| r.value));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(decisions), Arc::new(visible), Arc::new(values)],
        )?;
        writer.write(&batch)?;
    }
    writer.close()?;
    temp.as_file().sync_all()?;
    let mut digest = Sha256::new();
    io::copy(&mut temp.reopen()?, &mut digest)?;
    let parquet_sha256 = format!("{:x}", digest.finalize());
    let parquet_relative_path = part_name(&parquet_sha256);
    // A failed manifest switch can leave an unreferenced partition. Only
    // reuse an exact byte match on retry, never replace a published part.
    if let Err(e) = temp.persist_noclobber(root.join(&parquet_relative_path)) {
        if e.error.kind() != io::ErrorKind::AlreadyExists {
            return Err(e.error.into());
        }
        let mut digest = Sha256::new();
        io::copy(
            &mut regular_file(root, &parquet_relative_path)?,
            &mut digest,
        )?;
        if format!("{:x}", digest.finalize()) != parquet_sha256 {
            return Err(FactorError::ParquetHashMismatch);
        }
    }
    Ok(Partition {
        parquet_relative_path,
        parquet_sha256,
    })
}

fn read_partition(
    root: &Path,
    name: &str,
    sha: &str,
    rows: &mut Vec<FactorRow>,
) -> Result<(), FactorError> {
    if !sha256_form(sha) || name != part_name(sha) {
        return Err(FactorError::InvalidPath);
    }
    let file = regular_file(root, name)?;
    let size = usize::try_from(file.metadata()?.len())
        .map_err(|_| FactorError::Invalid("oversize partition"))?;
    // Parse the exact bytes just hashed. Never reopen a verified part.
    let bytes = file.get_bytes(0, size)?;
    if format!("{:x}", Sha256::digest(&bytes)) != sha {
        return Err(FactorError::ParquetHashMismatch);
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    let count = builder.metadata().file_metadata().num_rows();
    if count <= 0
        || builder.schema().as_ref() != &schema()
        || builder
            .metadata()
            .row_groups()
            .iter()
            .flat_map(|group| group.columns())
            .any(|column| !matches!(column.compression(), Compression::ZSTD(_)))
    {
        return Err(FactorError::Invalid(
            "expected nonempty factor_table.v1 ZSTD partition",
        ));
    }
    let start = rows.len();
    for batch in builder.build()? {
        let batch = batch?;
        let times = batch.column(0).as_primitive::<TimestampNanosecondType>();
        let visible = batch.column(1).as_primitive::<TimestampNanosecondType>();
        let values = batch.column(2).as_primitive::<Float64Type>();
        for i in 0..batch.num_rows() {
            let decision_ts = times.value(i);
            let visible_ts = visible.is_valid(i).then(|| visible.value(i));
            let value = values.is_valid(i).then(|| values.value(i));
            if times.is_null(i)
                || rows.last().is_some_and(|r| r.decision_ts >= decision_ts)
                || visible_ts.is_some_and(|ts| ts > decision_ts)
                || value.is_some() != visible_ts.is_some()
                || value.is_some_and(|v| !v.is_finite())
            {
                return Err(FactorError::Invalid("invalid factor clock, order or value"));
            }
            rows.push(FactorRow {
                decision_ts,
                visible_ts,
                value,
            });
        }
    }
    if (rows.len() - start) as i64 != count {
        return Err(FactorError::RowCountMismatch);
    }
    Ok(())
}

// Commit both the complete descriptor (including ordered file digests) and
// the logical row stream. Blank the self-reference for hashing.
fn content_hash(table: &mut FactorTable) -> Result<String, FactorError> {
    table.manifest.content_hash.clear();
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, &table.manifest)?;
    for row in &table.rows {
        hash.update(row.decision_ts.to_be_bytes());
        if let (Some(ts), Some(x)) = (row.visible_ts, row.value) {
            hash.update([1]);
            hash.update(ts.to_be_bytes());
            hash.update(x.to_bits().to_be_bytes());
        } else {
            hash.update([0]);
        }
    }
    Ok(format!("{:x}", hash.finalize()))
}

pub(super) fn publish(
    root: &Path,
    mut table: FactorTable,
    append: bool,
) -> Result<FactorTable, FactorError> {
    table.manifest.content_hash = content_hash(&mut table)?;
    let mut file = NamedTempFile::new_in(root)?;
    file.write_all(&serde_json::to_vec(&table.manifest)?)?;
    file.as_file().sync_all()?;
    let path = root.join(MANIFEST);
    if append {
        file.persist(path).map_err(|e| e.error)?;
    } else {
        file.persist_noclobber(path).map_err(|e| {
            if e.error.kind() == io::ErrorKind::AlreadyExists {
                FactorError::AlreadySealed
            } else {
                e.error.into()
            }
        })?;
    }
    Ok(table)
}

/// Load only committed partitions. Check the manifest's canonical bytes,
/// physical hashes and encoding before returning the verified logical rows.
pub fn read_factor(root: &Path) -> Result<FactorTable, FactorError> {
    let file = regular_file(root, MANIFEST).map_err(|e| match e {
        FactorError::Io(ref err) if err.kind() == io::ErrorKind::NotFound => {
            FactorError::MissingManifest
        }
        _ => e,
    })?;
    let bytes = io::read_to_string(file)?;
    let manifest: FactorManifest = serde_json::from_str(&bytes)?;
    if manifest.schema_version != VERSION
        || !manifest.future_perturbation_verified
        || !sha256_form(&manifest.input_fingerprints.pit_data_sha256)
        || !sha256_form(&manifest.input_fingerprints.aligned_sha256)
        || !manifest
            .spec
            .inputs
            .values()
            .all(|key| manifest.pit_policy.contains_key(&key.series_id))
    {
        return Err(FactorError::Invalid("unverified or invalid manifest"));
    }
    manifest.spec.compile()?;
    let mut rows = Vec::new();
    read_partition(
        root,
        &manifest.parquet_relative_path,
        &manifest.parquet_sha256,
        &mut rows,
    )?;
    for part in &manifest.tail_partitions {
        read_partition(
            root,
            &part.parquet_relative_path,
            &part.parquet_sha256,
            &mut rows,
        )?;
    }
    if rows.len() != manifest.row_count || rows.len() < 2 {
        return Err(FactorError::RowCountMismatch);
    }
    let mut table = FactorTable { manifest, rows };
    let expected = std::mem::take(&mut table.manifest.content_hash);
    table.manifest.content_hash = content_hash(&mut table)?;
    if table.manifest.content_hash != expected || serde_json::to_string(&table.manifest)? != bytes {
        return Err(FactorError::ContentHashMismatch);
    }
    Ok(table)
}
