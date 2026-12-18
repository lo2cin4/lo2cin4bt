//! One factor and decision clock per directory. Only a verified calculation
//! can publish a partition. The manifest is the sole commit point.
mod admission;
mod compute;
mod storage;

pub use admission::{verify_future_perturbation_invariance, FactorInputs};
pub use storage::read_factor;

use crate::pit_pipeline::{
    BackfillAudit, PitDataset, PitError, PitManifest, PitVersion, SeriesKey, SeriesPolicy,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

const VERSION: &str = "factor_table.v1";

#[derive(Debug, thiserror::Error)]
pub enum FactorError {
    #[error("invalid factor: {0}")]
    Invalid(&'static str),
    #[error("factor formula: {0}")]
    Formula(String),
    #[error("future input changed the decision at {decision_ts} (cutoff {cutoff_ts})")]
    LookAhead { decision_ts: i64, cutoff_ts: i64 },
    #[error("missing factor_manifest.json")]
    MissingManifest,
    #[error("factor store already sealed")]
    AlreadySealed,
    #[error("invalid or uncontained factor path")]
    InvalidPath,
    #[error("factor Parquet SHA-256 mismatch")]
    ParquetHashMismatch,
    #[error("factor row count mismatch")]
    RowCountMismatch,
    #[error("factor content hash mismatch")]
    ContentHashMismatch,
    #[error("append changes the sealed history or PIT policy")]
    HistoryMismatch,
    #[error("signal replay differs from the sealed decision")]
    ReplayMismatch,
    #[error(transparent)]
    Pit(#[from] PitError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactorSpec {
    pub factor_id: String,
    pub version: String,
    pub clock: String,
    pub unit: String,
    /// Exact alias to series/entity bindings in a single pit_data.v1 snapshot.
    pub inputs: BTreeMap<String, SeriesKey>,
    pub expression_or_template: FactorTemplate,
    /// Optional frozen FFD per input alias. No fitting occurs during replay.
    pub stationarity_params: BTreeMap<String, FfdParams>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "template", rename_all = "snake_case", deny_unknown_fields)]
pub enum FactorTemplate {
    UsdNetLiquidity {
        walcl_scale: f64,
        treasury_cash_scale: f64,
        on_rrp_scale: f64,
    },
    Spread {
        left: String,
        right: String,
    },
    Ratio {
        numerator: String,
        denominator: String,
    },
    Formula {
        expression: String,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FfdParams {
    pub d: f64,
    pub threshold: f64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputFingerprints {
    pub pit_data_sha256: String,
    pub aligned_sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Partition {
    pub parquet_relative_path: String,
    pub parquet_sha256: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FactorManifest {
    pub schema_version: String,
    #[serde(flatten)]
    pub spec: FactorSpec,
    pub input_fingerprints: InputFingerprints,
    pub pit_policy: BTreeMap<String, SeriesPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backfill: Option<BackfillAudit>,
    pub future_perturbation_verified: bool,
    pub parquet_relative_path: String,
    pub parquet_sha256: String,
    pub tail_partitions: Vec<Partition>,
    pub row_count: usize,
    pub content_hash: String,
}

#[derive(Debug, Clone, Copy)]
pub struct FactorRow {
    pub decision_ts: i64,
    pub visible_ts: Option<i64>,
    pub value: Option<f64>,
}

impl FactorRow {
    fn identical(&self, other: &Self) -> bool {
        self.decision_ts == other.decision_ts
            && self.visible_ts == other.visible_ts
            && self.value.map(f64::to_bits) == other.value.map(f64::to_bits)
    }
}

#[derive(Debug)]
pub struct FactorTable {
    pub manifest: FactorManifest,
    pub rows: Vec<FactorRow>,
}

/// Seal a new factor on an increasing UTC nanosecond grid. At least two
/// decisions are needed for a nonempty past and future admission probe.
pub fn seal_factor(
    root: &Path,
    spec: &FactorSpec,
    source: &PitDataset,
    policy: &PitManifest,
    decisions: &[i64],
) -> Result<FactorTable, FactorError> {
    let frame = compute::Frame::align(spec, source, policy, decisions)?;
    let rows = frame.admit(decisions, &[])?;
    let _lock = storage::lock(root)?;
    if root.join(storage::MANIFEST).try_exists()? {
        return Err(FactorError::AlreadySealed);
    }
    let base = storage::write_partition(root, &rows)?;
    let manifest = FactorManifest {
        schema_version: VERSION.into(),
        spec: spec.clone(),
        input_fingerprints: frame.fingerprints(decisions.len()),
        pit_policy: policy.series.clone(),
        backfill: source.backfill_audit(spec.inputs.values(), decisions[decisions.len() - 1]),
        future_perturbation_verified: true,
        parquet_relative_path: base.parquet_relative_path,
        parquet_sha256: base.parquet_sha256,
        tail_partitions: Vec::new(),
        row_count: rows.len(),
        content_hash: String::new(),
    };
    storage::publish(root, FactorTable { manifest, rows }, false)
}

/// Add strictly later decisions using the complete updated PIT snapshot.
/// Existing partitions remain immutable. A corrected historical input
/// requires a separate seal, even when its factor value would be unchanged.
pub fn append_factor(
    root: &Path,
    source: &PitDataset,
    policy: &PitManifest,
    tail: &[i64],
) -> Result<FactorTable, FactorError> {
    let _lock = storage::lock(root)?;
    let mut table = read_factor(root)?;
    let manifest = &mut table.manifest;
    if policy.series != manifest.pit_policy
        || source.backfill_audit(
            manifest.spec.inputs.values(),
            table.rows.last().unwrap().decision_ts,
        ) != manifest.backfill
    {
        return Err(FactorError::HistoryMismatch);
    }
    if tail.is_empty() {
        return Err(FactorError::Invalid("empty append"));
    }
    let decisions: Vec<_> = table
        .rows
        .iter()
        .map(|r| r.decision_ts)
        .chain(tail.iter().copied())
        .collect();
    let frame = compute::Frame::align(&manifest.spec, source, policy, &decisions)?;
    if frame.fingerprints(table.rows.len()).aligned_sha256
        != manifest.input_fingerprints.aligned_sha256
    {
        return Err(FactorError::HistoryMismatch);
    }
    let rows = frame.admit(&decisions, &table.rows)?;
    manifest.input_fingerprints = frame.fingerprints(decisions.len());
    manifest.backfill =
        source.backfill_audit(manifest.spec.inputs.values(), *decisions.last().unwrap());
    manifest
        .tail_partitions
        .push(storage::write_partition(root, &rows)?);
    table.rows.extend(rows);
    manifest.row_count = table.rows.len();
    storage::publish(root, table, true)
}

/// Reconstruct one exact decision from the pinned source and the stored
/// policy. Only the decision prefix is supplied to the formula evaluator.
pub fn replay_signal(
    root: &Path,
    source: &PitDataset,
    decision_ts: i64,
) -> Result<FactorRow, FactorError> {
    let FactorTable { manifest, rows } = read_factor(root)?;
    if source.backfill_audit(
        manifest.spec.inputs.values(),
        rows.last().unwrap().decision_ts,
    ) != manifest.backfill
    {
        return Err(FactorError::HistoryMismatch);
    }
    let i = rows
        .binary_search_by_key(&decision_ts, |r| r.decision_ts)
        .map_err(|_| FactorError::Invalid("decision absent from factor grid"))?;
    let policy = PitManifest {
        schema_version: PitVersion::V1,
        source_sha256: manifest.input_fingerprints.pit_data_sha256,
        series: manifest.pit_policy,
    };
    let decisions: Vec<_> = rows[..=i].iter().map(|r| r.decision_ts).collect();
    let frame = compute::Frame::align(&manifest.spec, source, &policy, &decisions)?;
    let replayed = frame.replay(&decisions)?;
    if !replayed.identical(&rows[i]) {
        return Err(FactorError::ReplayMismatch);
    }
    Ok(replayed)
}
