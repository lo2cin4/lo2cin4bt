use super::{digest, hash_json};
use arrow_array::{
    cast::AsArray, types::*, Array, Float64Array, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter},
    basic::Compression,
    file::{properties::WriterProperties, reader::ChunkReader},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Write},
    path::Path,
    sync::Arc,
};
use tempfile::NamedTempFile;

pub type AlphaResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const VERSION: &str = "alpha_signal.v1";
const MANIFEST: &str = "signal_manifest.json";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FoldPolicy {
    pub warmup_bars: usize,
    pub fold_bars: usize,
    pub horizon_bars: usize,
    pub embargo_bars: usize,
    pub holdout_start_ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalSource {
    pub signal_id: String,
    pub model_kind: String,
    pub model_hash: String,
    pub dataset_sha256: String,
    /// Ordered feature columns within each symbol.
    pub factor_hashes: BTreeMap<String, Vec<String>>,
    /// Missing decisions cancel even unexpired positions at the next open.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub missing_feature_origins: BTreeMap<String, Vec<usize>>,
    pub fold_policy: FoldPolicy,
    pub trial_count: usize,
    pub holdout_sealed: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SignalManifest {
    pub schema_version: String,
    #[serde(flatten)]
    pub source: SignalSource,
    pub parquet_relative_path: String,
    pub parquet_sha256: String,
    pub row_count: usize,
    pub content_hash: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SignalRow {
    pub symbol: String,
    pub decision_ts: i64,
    pub available_ts: i64,
    pub horizon_end_ts: i64,
    pub score: f64,
    pub meta_prob: Option<f64>,
    pub bet_size: Option<f64>,
    pub fold_id: u32,
}

#[derive(Debug)]
pub struct SignalTable {
    pub manifest: SignalManifest,
    pub rows: Vec<SignalRow>,
}

fn schema() -> Schema {
    let ts = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("decision_ts", ts.clone(), false),
        Field::new("available_ts", ts.clone(), false),
        Field::new("horizon_end_ts", ts, false),
        Field::new("score", DataType::Float64, false),
        Field::new("meta_prob", DataType::Float64, true),
        Field::new("bet_size", DataType::Float64, true),
        Field::new("fold_id", DataType::UInt32, false),
    ])
}

pub(super) fn is_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn validate(source: &SignalSource, rows: &[SignalRow]) -> AlphaResult<()> {
    let p = &source.fold_policy;
    let invalid = |s: &str| s.is_empty() || s.trim() != s;
    let width = source.factor_hashes.values().next().map_or(0, Vec::len);
    if invalid(&source.signal_id)
        || invalid(&source.model_kind)
        || source.trial_count == 0
        || !is_digest(&source.model_hash)
        || !is_digest(&source.dataset_sha256)
        || width == 0
        || source
            .factor_hashes
            .iter()
            .any(|(k, h)| invalid(k) || h.len() != width || h.iter().any(|v| !is_digest(v)))
        || p.warmup_bars == 0
        || p.fold_bars == 0
        || p.horizon_bars == 0
        || source
            .missing_feature_origins
            .iter()
            .any(|(symbol, origins)| {
                !source.factor_hashes.contains_key(symbol)
                    || origins.first().is_none_or(|&i| i < p.warmup_bars)
                    || origins.windows(2).any(|w| w[0] >= w[1])
            })
        || rows.is_empty()
    {
        return Err("invalid alpha provenance or empty signal".into());
    }
    for (i, r) in rows.iter().enumerate() {
        if !source.factor_hashes.contains_key(&r.symbol)
            || r.available_ts < r.decision_ts
            || r.horizon_end_ts <= r.decision_ts
            || !r.score.is_finite()
            || r.meta_prob.is_some_and(|v| !(0.0..=1.).contains(&v))
            || r.bet_size.is_some_and(|v| !(-1.0..=1.).contains(&v))
        {
            return Err("invalid alpha symbol, timestamps or values".into());
        }
        if i > 0 {
            let prev = &rows[i - 1];
            if (prev.decision_ts, &prev.symbol) >= (r.decision_ts, &r.symbol)
                || prev.fold_id > r.fold_id
                || (prev.decision_ts == r.decision_ts && prev.fold_id != r.fold_id)
            {
                return Err("duplicate, unordered or split alpha decision".into());
            }
        }
    }
    Ok(())
}

pub(super) fn regular_file(root: &Path, name: &str) -> AlphaResult<File> {
    let path = root.join(name);
    if !path.symlink_metadata()?.is_file()
        || path.canonicalize()?.parent() != Some(root.canonicalize()?.as_path())
    {
        return Err("uncontained alpha path".into());
    }
    Ok(File::open(path)?)
}

pub(super) fn publish_json(root: &Path, name: &str, data: &impl Serialize) -> AlphaResult<()> {
    let mut temp = NamedTempFile::new_in(root)?;
    serde_json::to_writer(&mut temp, data)?;
    temp.flush()?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(root.join(name))
        .map_err(|e| e.error)?;
    Ok(())
}

/// The immutable part is committed by a single no-replace manifest switch.
pub fn seal_signal(
    root: &Path,
    source: SignalSource,
    rows: &[SignalRow],
) -> AlphaResult<SignalManifest> {
    validate(&source, rows)?;
    fs::create_dir_all(root)?;
    if root.join(MANIFEST).try_exists()? {
        return Err("alpha signal already sealed".into());
    }
    let mut temp = NamedTempFile::new_in(root)?;
    let schema = Arc::new(schema());
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer = ArrowWriter::try_new(temp.as_file_mut(), schema.clone(), Some(props))?;
    for chunk in rows.chunks(8192) {
        let ts = |get: fn(&SignalRow) -> i64| {
            Arc::new(
                TimestampNanosecondArray::from_iter_values(chunk.iter().map(get))
                    .with_timezone("UTC"),
            )
        };
        writer.write(&RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    chunk.iter().map(|r| &r.symbol),
                )),
                ts(|r| r.decision_ts),
                ts(|r| r.available_ts),
                ts(|r| r.horizon_end_ts),
                Arc::new(Float64Array::from_iter_values(
                    chunk.iter().map(|r| r.score),
                )),
                Arc::new(Float64Array::from_iter(chunk.iter().map(|r| r.meta_prob))),
                Arc::new(Float64Array::from_iter(chunk.iter().map(|r| r.bet_size))),
                Arc::new(UInt32Array::from_iter_values(
                    chunk.iter().map(|r| r.fold_id),
                )),
            ],
        )?)?;
    }
    writer.close()?;
    temp.as_file().sync_all()?;
    let mut hash = sha2::Sha256::default();
    io::copy(&mut temp.reopen()?, &mut hash)?;
    let parquet_sha256 = format!("{:x}", sha2::Digest::finalize(hash));
    let parquet_relative_path = format!("signal-{parquet_sha256}.parquet");
    let mut manifest = SignalManifest {
        schema_version: VERSION.into(),
        source,
        parquet_relative_path,
        parquet_sha256,
        row_count: rows.len(),
        content_hash: String::new(),
    };
    manifest.content_hash = hash_json(&manifest)?;
    temp.persist_noclobber(root.join(&manifest.parquet_relative_path))
        .map_err(|e| e.error)?;
    publish_json(root, MANIFEST, &manifest)?;
    Ok(manifest)
}

/// Hash and decode the same bytes. Reject non-canonical metadata, redirection,
/// schema drift and any non-ZSTD column before exposing rows to execution.
pub fn read_signal(root: &Path) -> AlphaResult<SignalTable> {
    let text = io::read_to_string(regular_file(root, MANIFEST)?)?;
    let mut m: SignalManifest = serde_json::from_str(&text)?;
    if m.schema_version != VERSION
        || !is_digest(&m.parquet_sha256)
        || m.parquet_relative_path != format!("signal-{}.parquet", m.parquet_sha256)
        || serde_json::to_string(&m)? != text
    {
        return Err("invalid alpha manifest or path".into());
    }
    let expected = std::mem::take(&mut m.content_hash);
    m.content_hash = hash_json(&m)?;
    if expected != m.content_hash {
        return Err("alpha content hash mismatch".into());
    }
    let file = regular_file(root, &m.parquet_relative_path)?;
    let bytes = file.get_bytes(0, usize::try_from(file.metadata()?.len())?)?;
    if digest(&bytes) != m.parquet_sha256 {
        return Err("alpha Parquet SHA-256 mismatch".into());
    }
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    if builder.schema().as_ref() != &schema()
        || usize::try_from(builder.metadata().file_metadata().num_rows())? != m.row_count
        || builder
            .metadata()
            .row_groups()
            .iter()
            .flat_map(|g| g.columns())
            .any(|c| !matches!(c.compression(), Compression::ZSTD(_)))
    {
        return Err("invalid alpha ZSTD Parquet schema or row count".into());
    }
    let mut rows = Vec::new();
    for batch in builder.build()? {
        let b = batch?;
        if [0, 1, 2, 3, 4, 7]
            .iter()
            .any(|&i| b.column(i).null_count() != 0)
        {
            return Err("null required alpha column".into());
        }
        let symbol = b.column(0).as_string::<i32>();
        let ts = |col| b.column(col).as_primitive::<TimestampNanosecondType>();
        let score = b.column(4).as_primitive::<Float64Type>();
        let prob = b.column(5).as_primitive::<Float64Type>();
        let bet = b.column(6).as_primitive::<Float64Type>();
        let fold = b.column(7).as_primitive::<UInt32Type>();
        for i in 0..b.num_rows() {
            rows.push(SignalRow {
                symbol: symbol.value(i).into(),
                decision_ts: ts(1).value(i),
                available_ts: ts(2).value(i),
                horizon_end_ts: ts(3).value(i),
                score: score.value(i),
                meta_prob: prob.is_valid(i).then(|| prob.value(i)),
                bet_size: bet.is_valid(i).then(|| bet.value(i)),
                fold_id: fold.value(i),
            });
        }
    }
    if rows.len() != m.row_count {
        return Err("alpha row count mismatch".into());
    }
    validate(&m.source, &rows)?;
    Ok(SignalTable { manifest: m, rows })
}
